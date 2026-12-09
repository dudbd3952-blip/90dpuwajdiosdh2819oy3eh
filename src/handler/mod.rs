pub const MAGIC: [u8; 4] = *b"ROVE";
pub const PROTOCOL_VERSION: u8 = 1;
pub const HEADER_SIZE: usize = 8;
pub const MAX_PAYLOAD_SIZE: usize = crate::transport::packet::MAX_PACKET_SIZE - HEADER_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MessageType {
    Data = 1,
    Ping = 2,
    Pong = 3,
    Connect = 4,
    ConnectAck = 5,
    Disconnect = 6,
    DisconnectAck = 7,
}

impl TryFrom<u8> for MessageType {
    type Error = PacketError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Data),
            2 => Ok(Self::Ping),
            3 => Ok(Self::Pong),
            4 => Ok(Self::Connect),
            5 => Ok(Self::ConnectAck),
            6 => Ok(Self::Disconnect),
            7 => Ok(Self::DisconnectAck),
            _ => Err(PacketError::UnknownMessageType(value)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketError {
    TooShort,
    InvalidMagic,
    UnsupportedVersion(u8),
    UnknownMessageType(u8),
    InvalidPayloadLength,
    PayloadTooLarge,
    OutputBufferTooSmall,
}

#[derive(Debug, Clone, Copy)]
pub struct PacketView<'a> {
    pub message_type: MessageType,
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, Copy, Default)]
pub struct HandlerStats {
    pub accepted: u64,
    pub rejected: u64,
    pub payload_bytes_processed: u64,
    pub data_messages: u64,
    pub ping_messages: u64,
    pub pong_messages: u64,
    pub pong_responses_sent: u64,
    pub connect_messages: u64,
    pub connect_ack_messages: u64,
    pub disconnect_messages: u64,
    pub disconnect_ack_messages: u64,
}

#[derive(Default)]
pub struct PacketHandler {
    stats: HandlerStats,
}

impl PacketHandler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn process<'a>(&mut self, bytes: &'a [u8]) -> Result<PacketView<'a>, PacketError> {
        match Self::parse(bytes) {
            Ok(packet) => {
                self.stats.accepted += 1;
                self.stats.payload_bytes_processed += packet.payload.len() as u64;
                Ok(packet)
            }
            Err(error) => {
                self.stats.rejected += 1;
                Err(error)
            }
        }
    }

    pub fn record_data(&mut self) {
        self.stats.data_messages += 1;
    }
    pub fn record_ping(&mut self) {
        self.stats.ping_messages += 1;
    }
    pub fn record_pong(&mut self) {
        self.stats.pong_messages += 1;
    }
    pub fn record_pong_response_sent(&mut self) {
        self.stats.pong_responses_sent += 1;
    }
    pub fn record_connect(&mut self) {
        self.stats.connect_messages += 1;
    }
    pub fn record_connect_ack(&mut self) {
        self.stats.connect_ack_messages += 1;
    }
    pub fn record_disconnect(&mut self) {
        self.stats.disconnect_messages += 1;
    }
    pub fn record_disconnect_ack(&mut self) {
        self.stats.disconnect_ack_messages += 1;
    }

    pub fn stats(&self) -> HandlerStats {
        self.stats
    }

    pub fn parse(bytes: &[u8]) -> Result<PacketView<'_>, PacketError> {
        if bytes.len() < HEADER_SIZE {
            return Err(PacketError::TooShort);
        }

        if bytes.len() > crate::transport::packet::MAX_PACKET_SIZE {
            return Err(PacketError::PayloadTooLarge);
        }

        if bytes[..4] != MAGIC {
            return Err(PacketError::InvalidMagic);
        }

        if bytes[4] != PROTOCOL_VERSION {
            return Err(PacketError::UnsupportedVersion(bytes[4]));
        }

        let message_type = MessageType::try_from(bytes[5])?;
        let declared_length = u16::from_be_bytes([bytes[6], bytes[7]]) as usize;
        let actual_length = bytes.len() - HEADER_SIZE;

        if declared_length > MAX_PAYLOAD_SIZE {
            return Err(PacketError::PayloadTooLarge);
        }

        if declared_length != actual_length {
            return Err(PacketError::InvalidPayloadLength);
        }

        Ok(PacketView {
            message_type,
            payload: &bytes[HEADER_SIZE..],
        })
    }
}

pub fn encode_packet(
    message_type: MessageType,
    payload: &[u8],
    output: &mut [u8],
) -> Result<usize, PacketError> {
    if payload.len() > MAX_PAYLOAD_SIZE {
        return Err(PacketError::PayloadTooLarge);
    }

    let packet_length = HEADER_SIZE + payload.len();

    if output.len() < packet_length {
        return Err(PacketError::OutputBufferTooSmall);
    }

    output[..4].copy_from_slice(&MAGIC);
    output[4] = PROTOCOL_VERSION;
    output[5] = message_type as u8;
    output[6..8].copy_from_slice(&(payload.len() as u16).to_be_bytes());
    output[HEADER_SIZE..packet_length].copy_from_slice(payload);

    Ok(packet_length)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_packet(message_type: u8, payload: &[u8]) -> Vec<u8> {
        let mut packet = vec![0; HEADER_SIZE + payload.len()];
        packet[..4].copy_from_slice(&MAGIC);
        packet[4] = PROTOCOL_VERSION;
        packet[5] = message_type;
        packet[6..8].copy_from_slice(&(payload.len() as u16).to_be_bytes());
        packet[HEADER_SIZE..].copy_from_slice(payload);
        packet
    }

    #[test]
    fn accepts_valid_data_packet_without_copying_payload() {
        let packet = make_packet(MessageType::Data as u8, b"hello");
        let view = PacketHandler::parse(&packet).unwrap();

        assert_eq!(view.message_type, MessageType::Data);
        assert_eq!(view.payload, b"hello");
        assert_eq!(view.payload.as_ptr(), packet[HEADER_SIZE..].as_ptr());
    }

    #[test]
    fn accepts_empty_control_payload() {
        let packet = make_packet(MessageType::Ping as u8, b"");
        let view = PacketHandler::parse(&packet).unwrap();

        assert_eq!(view.message_type, MessageType::Ping);
        assert!(view.payload.is_empty());
    }

    #[test]
    fn rejects_short_header() {
        assert_eq!(
            PacketHandler::parse(b"ROVE").unwrap_err(),
            PacketError::TooShort
        );
    }

    #[test]
    fn rejects_invalid_magic() {
        let mut packet = make_packet(1, b"x");
        packet[0] = b'X';
        assert_eq!(
            PacketHandler::parse(&packet).unwrap_err(),
            PacketError::InvalidMagic
        );
    }

    #[test]
    fn rejects_unsupported_version() {
        let mut packet = make_packet(1, b"x");
        packet[4] = 2;
        assert_eq!(
            PacketHandler::parse(&packet).unwrap_err(),
            PacketError::UnsupportedVersion(2)
        );
    }

    #[test]
    fn rejects_unknown_message_type() {
        let packet = make_packet(99, b"x");
        assert_eq!(
            PacketHandler::parse(&packet).unwrap_err(),
            PacketError::UnknownMessageType(99)
        );
    }

    #[test]
    fn rejects_incorrect_declared_length() {
        let mut packet = make_packet(1, b"hello");
        packet[7] = 4;
        assert_eq!(
            PacketHandler::parse(&packet).unwrap_err(),
            PacketError::InvalidPayloadLength
        );
    }

    #[test]
    fn rejects_payload_larger_than_protocol_limit() {
        let packet = make_packet(1, &vec![0; MAX_PAYLOAD_SIZE + 1]);
        assert_eq!(
            PacketHandler::parse(&packet).unwrap_err(),
            PacketError::PayloadTooLarge
        );
    }

    #[test]
    fn handler_counts_accepted_and_rejected_packets() {
        let mut handler = PacketHandler::new();
        let valid = make_packet(1, b"hello");

        assert!(handler.process(&valid).is_ok());
        assert_eq!(handler.process(b"bad").unwrap_err(), PacketError::TooShort);

        let stats = handler.stats();
        assert_eq!(stats.accepted, 1);
        assert_eq!(stats.rejected, 1);
        assert_eq!(stats.payload_bytes_processed, 5);
    }

    #[test]
    fn all_control_message_types_round_trip() {
        let types = [
            MessageType::Connect,
            MessageType::ConnectAck,
            MessageType::Disconnect,
            MessageType::DisconnectAck,
            MessageType::Pong,
        ];

        let mut output = [0u8; crate::transport::packet::MAX_PACKET_SIZE];

        for message_type in types {
            let length = encode_packet(message_type, b"control", &mut output).unwrap();
            let parsed = PacketHandler::parse(&output[..length]).unwrap();
            assert_eq!(parsed.message_type, message_type);
            assert_eq!(parsed.payload, b"control");
        }
    }

    #[test]
    fn encodes_empty_pong_packet() {
        let mut output = [0u8; HEADER_SIZE];
        let length = encode_packet(MessageType::Pong, b"", &mut output).unwrap();

        assert_eq!(length, HEADER_SIZE);
        assert_eq!(
            PacketHandler::parse(&output[..length])
                .unwrap()
                .message_type,
            MessageType::Pong
        );
    }

    #[test]
    fn rejects_output_buffer_that_is_too_small() {
        let mut output = [0u8; HEADER_SIZE];
        assert_eq!(
            encode_packet(MessageType::Pong, b"x", &mut output),
            Err(PacketError::OutputBufferTooSmall)
        );
    }
}
