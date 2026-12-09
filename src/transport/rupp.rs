//! UDMUX RUPP header (MD Bước 2).
//! Send: fixed 31-byte header 0x1f. Recv: strip by hlen, rotate token on v bump.

use std::net::Ipv4Addr;

pub const RUPP_SEND_HLEN: usize = 0x1f; // 31
pub const TOKEN_LEN: usize = 16;

#[derive(Debug, Clone)]
pub struct RuppState {
    pub version: u8,
    pub token: [u8; TOKEN_LEN],
    pub rcc_ip: Ipv4Addr,
    pub rcc_port: u16,
}

#[derive(Debug)]
pub enum RuppError {
    TokenLen,
    TooShort,
    BadMagic,
}

impl std::fmt::Display for RuppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TokenLen => write!(f, "token must be 16 bytes"),
            Self::TooShort => write!(f, "datagram shorter than RUPP header"),
            Self::BadMagic => write!(f, "unexpected RUPP header layout"),
        }
    }
}

impl RuppState {
    /// token: raw 16 bytes (decode hex/base64 upstream if needed).
    pub fn new(token: &[u8], rcc_ip: Ipv4Addr, rcc_port: u16) -> Result<Self, RuppError> {
        if token.len() != TOKEN_LEN {
            return Err(RuppError::TokenLen);
        }
        let mut t = [0u8; TOKEN_LEN];
        t.copy_from_slice(token);
        Ok(Self {
            version: 1,
            token: t,
            rcc_ip,
            rcc_port,
        })
    }

    /// Build 31-byte RUPP header + payload.
    pub fn wrap(&self, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(RUPP_SEND_HLEN + payload.len());
        // [0] flag
        out.push(0x01);
        // [1:3]
        out.push(0x00);
        out.push(0x00);
        // [3] header_len
        out.push(0x1f);
        // [4:6] Token TLV tag + len=17 (version + 16 token)
        out.push(0x01);
        out.push(0x11);
        // [6] version
        out.push(self.version);
        // [7:23] token
        out.extend_from_slice(&self.token);
        // [23:25] IPv4 TLV tag + len=6
        out.push(0x02);
        out.push(0x06);
        // [25:29] rcc_ip
        out.extend_from_slice(&self.rcc_ip.octets());
        // [29:31] rcc_port BE
        out.extend_from_slice(&self.rcc_port.to_be_bytes());
        // payload
        out.extend_from_slice(payload);
        out
    }

    /// Strip RUPP header. On token TLV present, rotate version+token if server bumped.
    /// Returns inner payload slice indices into the same buffer (start, end).
    pub fn unwrap_inplace<'a>(&mut self, udp: &'a [u8]) -> Result<&'a [u8], RuppError> {
        if udp.len() < 4 {
            return Err(RuppError::TooShort);
        }
        let hlen = udp[3] as usize;
        if udp.len() < hlen {
            return Err(RuppError::TooShort);
        }
        // optional token rotation when hlen >= 23 and TLV 01 11
        if hlen >= 23 && udp[4] == 0x01 && udp[5] == 0x11 {
            let ver = udp[6];
            let tok = &udp[7..23];
            if ver != self.version || tok != self.token {
                self.version = ver;
                self.token.copy_from_slice(tok);
            }
        }
        Ok(&udp[hlen..])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrap_len_and_roundtrip_token() {
        let mut st = RuppState::new(&[0xABu8; 16], "10.12.4.220".parse().unwrap(), 63289).unwrap();
        let pkt = st.wrap(b"hello");
        assert_eq!(pkt.len(), 31 + 5);
        assert_eq!(pkt[3], 0x1f);
        assert_eq!(pkt[6], 1);
        let inner = st.unwrap_inplace(&pkt).unwrap();
        assert_eq!(inner, b"hello");
    }
}
