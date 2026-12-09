use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::time::Duration;

use crate::transport::packet::{Packet, MAX_PACKET_SIZE};

const RECEIVE_TIMEOUT: Duration = Duration::from_millis(100);
const RECEIVE_BUFFER_SIZE: usize = MAX_PACKET_SIZE + 1;

#[derive(Debug, Clone, Copy, Default)]
pub struct NetworkStats {
    pub sent_packets: u64,
    pub sent_bytes: u64,
    pub received_packets: u64,
    pub received_bytes: u64,
}

pub struct UdpTransport {
    socket: UdpSocket,
    stats: NetworkStats,
}

impl UdpTransport {
    pub fn bind(address: &str) -> io::Result<Self> {
        let socket = UdpSocket::bind(address)?;
        socket.set_read_timeout(Some(RECEIVE_TIMEOUT))?;
        Ok(Self {
            socket,
            stats: NetworkStats::default(),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn send_to(&mut self, destination: SocketAddr, payload: &[u8]) -> io::Result<usize> {
        if payload.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packet is empty",
            ));
        }
        if payload.len() > MAX_PACKET_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packet exceeds maximum size",
            ));
        }

        let sent = self.socket.send_to(payload, destination)?;
        self.stats.sent_packets += 1;
        self.stats.sent_bytes += sent as u64;
        Ok(sent)
    }

    // Receives straight into caller-owned storage. The extra byte lets the caller
    // identify payloads that exceed MAX_PACKET_SIZE rather than accepting truncation.
    pub fn receive_into(&mut self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        if buffer.len() < RECEIVE_BUFFER_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "receive buffer must be at least MAX_PACKET_SIZE + 1 bytes",
            ));
        }

        let (received, source) = self.socket.recv_from(buffer)?;
        self.stats.received_packets += 1;
        self.stats.received_bytes += received as u64;
        Ok((received, source))
    }

    // Compatibility helper for tests and simple callers that need an owned Packet.
    // The main runtime uses receive_into() and does not allocate a payload Vec.
    pub fn receive(&mut self) -> io::Result<Packet> {
        let mut buffer = [0u8; RECEIVE_BUFFER_SIZE];
        let (received, source) = self.receive_into(&mut buffer)?;
        if received == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "packet is empty",
            ));
        }
        if received > MAX_PACKET_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "packet exceeds maximum size",
            ));
        }

        Packet::new(source, buffer[..received].to_vec()).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid packet: {error:?}"),
            )
        })
    }

    pub fn stats(&self) -> NetworkStats {
        self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sends_and_receives_local_datagram() {
        let mut receiver = UdpTransport::bind("127.0.0.1:0").unwrap();
        let destination = receiver.local_addr().unwrap();
        let mut sender = UdpTransport::bind("127.0.0.1:0").unwrap();

        sender.send_to(destination, b"udp-test").unwrap();
        let packet = receiver.receive().unwrap();

        assert_eq!(packet.payload, b"udp-test");
        assert_eq!(receiver.stats().received_packets, 1);
        assert_eq!(sender.stats().sent_packets, 1);
    }

    #[test]
    fn receive_into_uses_caller_buffer() {
        let mut receiver = UdpTransport::bind("127.0.0.1:0").unwrap();
        let destination = receiver.local_addr().unwrap();
        let mut sender = UdpTransport::bind("127.0.0.1:0").unwrap();
        let mut buffer = [0u8; RECEIVE_BUFFER_SIZE];

        sender.send_to(destination, b"direct-buffer").unwrap();
        let (len, _) = receiver.receive_into(&mut buffer).unwrap();
        assert_eq!(&buffer[..len], b"direct-buffer");
    }
}
