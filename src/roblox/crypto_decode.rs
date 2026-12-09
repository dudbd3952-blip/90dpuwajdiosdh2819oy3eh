//! Decode joinScript crypto/network fields for RUPP + QUIC.
use base64::{engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}, Engine};
use serde::Deserialize;
use serde_json::Value;
use std::net::Ipv4Addr;

use crate::transport::rupp::{RuppState, RuppError, TOKEN_LEN};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetStackConfigParsed {
    pub pub_key: Option<String>,
    pub port: Option<u16>,
    pub caps: Option<String>,
    pub cert_hashes: Option<Vec<String>>,
}

#[derive(Debug)]
pub enum DecodeError {
    Token(String),
    Ip(String),
    Config(String),
    Rupp(RuppError),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Token(s) | Self::Ip(s) | Self::Config(s) => write!(f, "{s}"),
            Self::Rupp(e) => write!(f, "{e}"),
        }
    }
}

/// Try standard base64, then URL-safe, then raw hex.
pub fn decode_token_16(s: &str) -> Result<[u8; TOKEN_LEN], DecodeError> {
    let s = s.trim();
    let attempts: &[fn(&str) -> Result<Vec<u8>, String>] = &[
        |x| STANDARD.decode(x).map_err(|e| e.to_string()),
        |x| URL_SAFE_NO_PAD.decode(x).map_err(|e| e.to_string()),
        |x| {
            // pad if needed
            let mut t = x.to_string();
            while t.len() % 4 != 0 {
                t.push('=');
            }
            STANDARD.decode(&t).map_err(|e| e.to_string())
        },
        |x| {
            if x.len() == 32 && x.chars().all(|c| c.is_ascii_hexdigit()) {
                (0..16)
                    .map(|i| u8::from_str_radix(&x[i * 2..i * 2 + 2], 16).map_err(|e| e.to_string()))
                    .collect()
            } else {
                Err("not hex16".into())
            }
        },
    ];

    for decode in attempts {
        if let Ok(bytes) = decode(s) {
            if bytes.len() == TOKEN_LEN {
                let mut out = [0u8; TOKEN_LEN];
                out.copy_from_slice(&bytes);
                return Ok(out);
            }
        }
    }
    Err(DecodeError::Token(format!(
        "cannot decode 16-byte token from len={} prefix={:?}",
        s.len(),
        &s.chars().take(24).collect::<String>()
    )))
}

pub fn parse_net_stack_config(raw: &str) -> Result<NetStackConfigParsed, DecodeError> {
    // may be percent-encoded
    let decoded = percent_decode(raw);
    serde_json::from_str(&decoded).map_err(|e| DecodeError::Config(e.to_string()))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Ok(h), Ok(l)) = (
                u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 2]).unwrap_or(""), 16),
                u8::from_str_radix(std::str::from_utf8(&bytes[i + 2..i + 3]).unwrap_or(""), 16),
            ) {
                out.push((h << 4) | l);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn rupp_from_join(
    token_str: &str,
    machine_address: &str,
    net_stack_port: u16,
) -> Result<RuppState, DecodeError> {
    let token = decode_token_16(token_str)?;
    let ip: Ipv4Addr = machine_address
        .parse()
        .map_err(|e| DecodeError::Ip(format!("{machine_address}: {e}")))?;
    RuppState::new(&token, ip, net_stack_port).map_err(DecodeError::Rupp)
}

/// Debug dump of token decode + config for live joinScript.
pub fn dump_join_crypto(info: &crate::roblox::join::JoinScriptInfo) {
    if let Some(tok) = &info.net_stack_token_value {
        match decode_token_16(tok) {
            Ok(b) => eprintln!(
                "[crypto] NetStackTokenValue -> 16 bytes hex={}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
            Err(e) => eprintln!("[crypto] NetStackTokenValue decode fail: {e}"),
        }
    }
    if let Some(tok) = &info.token_value {
        match decode_token_16(tok) {
            Ok(b) => eprintln!(
                "[crypto] TokenValue -> 16 bytes hex={}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
            Err(e) => eprintln!("[crypto] TokenValue decode fail: {e} (len={})", tok.len()),
        }
    }
    if let Some(cfg) = &info.net_stack_config {
        match parse_net_stack_config(cfg) {
            Ok(p) => eprintln!(
                "[crypto] NetStackConfig pub_key={:?} port={:?} caps={:?} certs={}",
                p.pub_key.as_ref().map(|s| s.chars().take(16).collect::<String>()),
                p.port,
                p.caps,
                p.cert_hashes.as_ref().map(|v| v.len()).unwrap_or(0)
            ),
            Err(e) => eprintln!("[crypto] NetStackConfig parse fail: {e}"),
        }
    }
    if let (Some(tok), Some(ip), Some(port)) = (
        info.net_stack_token_value.as_deref(),
        info.machine_address.as_deref(),
        info.net_stack_port,
    ) {
        match rupp_from_join(tok, ip, port) {
            Ok(st) => eprintln!(
                "[crypto] RUPP ready version={} rcc={}:{}",
                st.version, st.rcc_ip, st.rcc_port
            ),
            Err(e) => eprintln!("[crypto] RUPP build fail: {e}"),
        }
    }
}
