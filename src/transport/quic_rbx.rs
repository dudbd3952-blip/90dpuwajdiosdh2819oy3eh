//! QUIC rbx-rtcio client config.
//! UDMUX requires RUPP on every UDP datagram — use RuppUdp I/O around quinn-proto
//! or a custom AsyncUdpSocket. High-level Endpoint::connect alone will time out.
//!
//! TLS: UDMUX cert is pinned via certHashes, not public CAs → SkipServerVerification for now.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use quinn::{ClientConfig, Connection, Endpoint, TransportConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, Error as TlsError, SignatureScheme};

#[derive(Debug)]
pub enum QuicError {
    Io(std::io::Error),
    Connect(String),
    Crypto(String),
}

impl std::fmt::Display for QuicError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io: {e}"),
            Self::Connect(s) | Self::Crypto(s) => write!(f, "{s}"),
        }
    }
}

impl From<std::io::Error> for QuicError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

pub struct RbxQuicConfig {
    pub udmux: SocketAddr,
    pub caps_hex: String,
    pub sni: String,
}

fn caps_to_le_bytes(caps_hex: &str) -> Result<[u8; 8], QuicError> {
    let v = u64::from_str_radix(caps_hex.trim(), 16)
        .map_err(|e| QuicError::Crypto(format!("caps hex: {e}")))?;
    Ok(v.to_le_bytes())
}

#[derive(Debug)]
struct SkipServerVerification;

impl ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ED25519,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PKCS1_SHA256,
        ]
    }
}

pub fn build_client_config(caps_hex: &str) -> Result<ClientConfig, QuicError> {
    let _caps = caps_to_le_bytes(caps_hex)?;

    let provider = rustls::crypto::ring::default_provider();
    let crypto = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .map_err(|e| QuicError::Crypto(e.to_string()))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(SkipServerVerification))
        .with_no_client_auth();

    let mut crypto = crypto;
    crypto.alpn_protocols = vec![b"rbx-rtcio".to_vec()];

    // TODO: inject ClientHello extensions:
    //   0xFF00 = caps as 8-byte LE
    //   0xFF02 = caps + transport flags
    // Requires rustls ClientHelloDecorator / custom CryptoProvider — next cut.

    let mut transport = TransportConfig::default();
    transport.datagram_receive_buffer_size(Some(1024 * 1024));
    transport.keep_alive_interval(Some(Duration::from_secs(5)));
    transport.max_idle_timeout(Some(Duration::from_secs(30).try_into().unwrap()));

    let mut client = ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(crypto)
            .map_err(|e| QuicError::Crypto(e.to_string()))?,
    ));
    client.transport_config(Arc::new(transport));
    Ok(client)
}

pub struct RbxQuic {
    pub endpoint: Endpoint,
    pub connection: Connection,
    pub caps_le: [u8; 8],
}

impl RbxQuic {
    /// High-level connect WITHOUT RUPP — will time out against real UDMUX.
    /// Kept for local/dev; production path must drive quinn-proto over RuppUdp.
    pub async fn connect(cfg: RbxQuicConfig) -> Result<Self, QuicError> {
        let caps_le = caps_to_le_bytes(&cfg.caps_hex)?;
        let client_cfg = build_client_config(&cfg.caps_hex)?;

        let mut endpoint =
            Endpoint::client("0.0.0.0:0".parse().unwrap()).map_err(QuicError::from)?;
        endpoint.set_default_client_config(client_cfg);

        eprintln!(
            "[quic] connecting to {} SNI={} ALPN=rbx-rtcio caps={:02x?} (no RUPP on this path)",
            cfg.udmux, cfg.sni, caps_le
        );

        let connection = endpoint
            .connect(cfg.udmux, &cfg.sni)
            .map_err(|e| QuicError::Connect(e.to_string()))?
            .await
            .map_err(|e| QuicError::Connect(e.to_string()))?;

        eprintln!(
            "[quic] connected id={:?} remote={:?}",
            connection.stable_id(),
            connection.remote_address()
        );

        Ok(Self {
            endpoint,
            connection,
            caps_le,
        })
    }
}
