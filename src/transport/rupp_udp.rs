//! Tokio UDP + RUPP wrap/unwrap for every datagram.
use std::io;
use std::net::SocketAddr;
use std::sync::Mutex;
use tokio::net::UdpSocket;

use super::rupp::RuppState;

pub struct RuppUdp {
    sock: UdpSocket,
    rupp: Mutex<RuppState>,
}

impl RuppUdp {
    pub async fn bind(local: &str, rupp: RuppState) -> io::Result<Self> {
        let sock = UdpSocket::bind(local).await?;
        Ok(Self {
            sock,
            rupp: Mutex::new(rupp),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.sock.local_addr()
    }

    pub async fn send_to(&self, payload: &[u8], dest: SocketAddr) -> io::Result<usize> {
        let pkt = {
            let r = self.rupp.lock().unwrap();
            r.wrap(payload)
        };
        self.sock.send_to(&pkt, dest).await
    }

    pub async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let mut raw = vec![0u8; buf.len().saturating_add(64).max(2048)];
        let (n, from) = self.sock.recv_from(&mut raw).await?;
        let mut r = self.rupp.lock().unwrap();
        let inner = r
            .unwrap_inplace(&raw[..n])
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        if inner.len() > buf.len() {
            return Err(io::Error::new(io::ErrorKind::OutOfMemory, "buf too small for inner"));
        }
        buf[..inner.len()].copy_from_slice(inner);
        Ok((inner.len(), from))
    }

    pub fn rupp_version(&self) -> u8 {
        self.rupp.lock().unwrap().version
    }
}
