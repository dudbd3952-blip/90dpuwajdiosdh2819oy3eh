use std::net::SocketAddr;

pub const MAX_PACKET_SIZE: usize = 1400;

#[derive(Debug, Clone)]
pub struct Packet {
    pub source: SocketAddr,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketError {
    Empty,
    TooLarge,
}

impl Packet {
    pub fn new(source: SocketAddr, payload: Vec<u8>) -> Result<Self, PacketError> {
        if payload.is_empty() {
            return Err(PacketError::Empty);
        }

        if payload.len() > MAX_PACKET_SIZE {
            return Err(PacketError::TooLarge);
        }

        Ok(Self { source, payload })
    }

    pub fn size(&self) -> usize {
        self.payload.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_packet() {
        let address = "127.0.0.1:9000".parse().unwrap();

        let packet = Packet::new(address, vec![1, 2, 3]).unwrap();

        assert_eq!(packet.size(), 3);
    }

    #[test]
    fn rejects_empty_packet() {
        let address = "127.0.0.1:9000".parse().unwrap();

        assert_eq!(
            Packet::new(address, vec![]).unwrap_err(),
            PacketError::Empty
        );
    }

    #[test]
    fn rejects_oversized_packet() {
        let address = "127.0.0.1:9000".parse().unwrap();

        let payload = vec![0; MAX_PACKET_SIZE + 1];

        assert_eq!(
            Packet::new(address, payload).unwrap_err(),
            PacketError::TooLarge
        );
    }
}
