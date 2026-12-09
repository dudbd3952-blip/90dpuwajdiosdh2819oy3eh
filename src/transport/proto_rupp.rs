//! quinn-proto 0.11 client over RuppUdp.
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use quinn_proto::{
    ClientConfig as ProtoClientConfig, ConnectionEvent, ConnectionHandle, DatagramEvent,
    Endpoint, EndpointConfig, Event, TransportConfig,
};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, Error as TlsError, SignatureScheme};

use super::quic_rbx::QuicError;
use super::rupp::RuppState;
use super::rupp_udp::RuppUdp;

#[derive(Debug)]
struct SkipServerVerification;

impl ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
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

fn proto_client_config() -> Result<ProtoClientConfig, QuicError> {
    let provider = rustls::crypto::ring::default_provider();
    let mut crypto = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .map_err(|e| QuicError::Crypto(e.to_string()))?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(SkipServerVerification))
        .with_no_client_auth();
    crypto.alpn_protocols = vec![b"rbx-rtcio".to_vec()];

    let quic_crypto = quinn_proto::crypto::rustls::QuicClientConfig::try_from(crypto)
        .map_err(|e| QuicError::Crypto(e.to_string()))?;

    let mut transport = TransportConfig::default();
    transport.datagram_receive_buffer_size(Some(1024 * 1024));
    transport.max_idle_timeout(Some(Duration::from_secs(20).try_into().unwrap()));

    let mut cfg = ProtoClientConfig::new(Arc::new(quic_crypto));
    cfg.transport_config(Arc::new(transport));
    Ok(cfg)
}

pub struct ProtoSession {
    pub rupp_udp: RuppUdp,
    pub remote: SocketAddr,
}

impl ProtoSession {
    pub async fn bind(local: &str, rupp: RuppState, remote: SocketAddr) -> Result<Self, QuicError> {
        Ok(Self {
            rupp_udp: RuppUdp::bind(local, rupp).await?,
            remote,
        })
    }

    pub async fn run_handshake(&self, sni: &str, timeout: Duration) -> Result<(), QuicError> {
        let now0 = Instant::now();
        let mut endpoint = Endpoint::new(Arc::new(EndpointConfig::default()), None, true, None);
        let client_cfg = proto_client_config()?;

        let (ch, mut conn) = endpoint
            .connect(now0, client_cfg, self.remote, sni)
            .map_err(|e| QuicError::Connect(format!("connect: {e:?}")))?;

        eprintln!(
            "[proto] started ch={ch:?} remote={} sni={sni}",
            self.remote
        );

        let start = Instant::now();
        let mut rx_buf = [0u8; 2048];
        let mut tx_scratch = Vec::with_capacity(2048);
        let mut handle_scratch = Vec::with_capacity(2048);
        let mut tx_count: u32 = 0;

        loop {
            if start.elapsed() > timeout {
                return Err(QuicError::Connect("handshake timeout".into()));
            }

            let now = Instant::now();

            // 1) transmits
            loop {
                tx_scratch.clear();
                match conn.poll_transmit(now, 1, &mut tx_scratch) {
                    Some(t) => {
                        let payload = &tx_scratch[..t.size];
                        let n = self
                            .rupp_udp
                            .send_to(payload, t.destination)
                            .await
                            .map_err(QuicError::from)?;
                        tx_count += 1;
                        if tx_count == 1 {
                            let hex: String = payload.iter().map(|b| format!("{b:02x}")).collect::<Vec<_>>().join("");
                            eprintln!("[proto] TX#{tx_count} len={} hex={}", payload.len(), hex);
                        } else {
                            eprintln!(
                                "[proto] TX#{tx_count} {n} RUPP→{} first4={:02x?}",
                                t.destination,
                                &payload[..payload.len().min(4)]
                            );
                        }
                    }
                    None => break,
                }
            }

            // 2) endpoint events from connection
            while let Some(ee) = conn.poll_endpoint_events() {
                if let Some(ce) = endpoint.handle_event(ch, ee) {
                    conn.handle_event(ce);
                }
            }

            // 3) app events
            while let Some(ev) = conn.poll() {
                match ev {
                    Event::HandshakeDataReady => eprintln!("[proto] HandshakeDataReady"),
                    Event::Connected => {
                        eprintln!("[proto] Connected!");
                        return Ok(());
                    }
                    Event::ConnectionLost { reason } => {
                        return Err(QuicError::Connect(format!("lost: {reason:?}")));
                    }
                    other => eprintln!("[proto] event {other:?}"),
                }
            }

            // 4) recv
            match tokio::time::timeout(Duration::from_millis(150), self.rupp_udp.recv_from(&mut rx_buf))
                .await
            {
                Ok(Ok((n, from))) => {
                    eprintln!(
                        "[proto] RX {n} from {from} first4={:02x?}",
                        &rx_buf[..n.min(4)]
                    );
                    let now = Instant::now();
                    handle_scratch.clear();
                    if let Some(de) = endpoint.handle(
                        now,
                        from,
                        None,
                        None,
                        BytesMut::from(&rx_buf[..n]),
                        &mut handle_scratch,
                    ) {
                        match de {
                            DatagramEvent::ConnectionEvent(ch2, ce) if ch2 == ch => {
                                conn.handle_event(ce);
                            }
                            DatagramEvent::NewConnection(ch2) => {
                                eprintln!("[proto] NewConnection {ch2:?}");
                            }
                            _ => {}
                        }
                    }
                }
                Ok(Err(e)) => eprintln!("[proto] recv err: {e}"),
                Err(_) => {
                    if let Some(at) = conn.poll_timeout() {
                        if Instant::now() >= at {
                            conn.handle_timeout(Instant::now());
                        }
                    }
                }
            }

            if let Some(at) = conn.poll_timeout() {
                if Instant::now() >= at {
                    conn.handle_timeout(Instant::now());
                }
            }
        }
    }
}


