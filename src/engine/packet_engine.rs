use std::collections::VecDeque;
use std::net::SocketAddr;

use crate::transport::packet::MAX_PACKET_SIZE;

// One extra byte is reserved so UDP can detect a datagram larger than the
// accepted payload limit instead of silently treating a truncated datagram as valid.
pub const BUFFER_SIZE: usize = MAX_PACKET_SIZE + 1;
pub const DEFAULT_CAPACITY: usize = 1024;

pub struct PacketBuffer {
    data: Box<[u8; BUFFER_SIZE]>,
    len: usize,
}

impl PacketBuffer {
    fn new() -> Self {
        Self {
            data: Box::new([0; BUFFER_SIZE]),
            len: 0,
        }
    }

    pub fn write(&mut self, input: &[u8]) -> Result<(), &'static str> {
        if input.is_empty() {
            return Err("packet is empty");
        }
        if input.len() > MAX_PACKET_SIZE {
            return Err("packet exceeds maximum size");
        }

        self.data[..input.len()].copy_from_slice(input);
        self.len = input.len();
        Ok(())
    }

    // The receive path writes directly into this storage; no temporary Vec is made.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.data[..]
    }

    pub fn set_len(&mut self, len: usize) -> Result<(), &'static str> {
        if len == 0 {
            return Err("packet is empty");
        }
        if len > MAX_PACKET_SIZE {
            return Err("packet exceeds maximum size");
        }
        self.len = len;
        Ok(())
    }

    pub fn payload(&self) -> &[u8] {
        &self.data[..self.len]
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn reset(&mut self) {
        // Clearing the used range avoids retaining old packet contents in a recycled buffer.
        self.data[..self.len].fill(0);
        self.len = 0;
    }
}

struct QueuedPacket {
    source: SocketAddr,
    buffer: PacketBuffer,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct EngineStats {
    pub accepted: u64,
    pub processed: u64,
    pub dropped: u64,
    pub reused_buffers: u64,
    pub allocated_buffers: u64,
    pub queued_bytes: usize,
}

pub struct PacketEngine {
    queue: VecDeque<QueuedPacket>,
    free_buffers: Vec<PacketBuffer>,
    capacity: usize,
    allocated_buffers: usize,
    stats: EngineStats,
}

impl PacketEngine {
    pub fn new(capacity: usize) -> Self {
        Self {
            queue: VecDeque::with_capacity(capacity),
            free_buffers: Vec::with_capacity(capacity),
            capacity,
            allocated_buffers: 0,
            stats: EngineStats::default(),
        }
    }

    // The number of buffers in circulation is bounded by `capacity`, including
    // buffers currently being received, queued, or processed.
    pub fn acquire_buffer(&mut self) -> Option<PacketBuffer> {
        if let Some(buffer) = self.free_buffers.pop() {
            self.stats.reused_buffers += 1;
            return Some(buffer);
        }

        if self.allocated_buffers >= self.capacity {
            return None;
        }

        self.allocated_buffers += 1;
        self.stats.allocated_buffers = self.allocated_buffers as u64;
        Some(PacketBuffer::new())
    }

    pub fn submit_buffer(
        &mut self,
        source: SocketAddr,
        buffer: PacketBuffer,
    ) -> Result<(), &'static str> {
        let len = buffer.len();
        let error = if len == 0 {
            Some("packet is empty")
        } else if len > MAX_PACKET_SIZE {
            Some("packet exceeds maximum size")
        } else if self.queue.len() >= self.capacity {
            Some("packet queue is full")
        } else {
            None
        };

        if let Some(message) = error {
            self.stats.dropped += 1;
            self.recycle_buffer(buffer);
            return Err(message);
        }

        self.stats.queued_bytes += len;
        self.stats.accepted += 1;
        self.queue.push_back(QueuedPacket { source, buffer });
        Ok(())
    }

    // The callback borrows packet bytes directly from the pooled buffer.
    // After the callback returns, the buffer is reset and returned to the pool.
    pub fn process_one<F>(&mut self, processor: F) -> bool
    where
        F: FnOnce(SocketAddr, &[u8]),
    {
        let Some(packet) = self.queue.pop_front() else {
            return false;
        };

        self.stats.queued_bytes = self.stats.queued_bytes.saturating_sub(packet.buffer.len());
        processor(packet.source, packet.buffer.payload());
        self.stats.processed += 1;
        self.recycle_buffer(packet.buffer);
        true
    }

    pub fn recycle_buffer(&mut self, mut buffer: PacketBuffer) {
        buffer.reset();
        self.free_buffers.push(buffer);
    }

    pub fn queue_len(&self) -> usize {
        self.queue.len()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn queued_bytes(&self) -> usize {
        self.stats.queued_bytes
    }

    pub fn stats(&self) -> EngineStats {
        self.stats
    }

    // This is the payload-buffer allocation only, not total process RAM.
    pub fn buffer_storage_bytes(&self) -> usize {
        self.allocated_buffers * BUFFER_SIZE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_source() -> SocketAddr {
        "127.0.0.1:12345".parse().unwrap()
    }

    #[test]
    fn packet_is_submitted_and_processed() {
        let mut engine = PacketEngine::new(4);
        let mut buffer = engine.acquire_buffer().unwrap();
        buffer.write(b"hello").unwrap();
        engine.submit_buffer(test_source(), buffer).unwrap();

        let mut seen = false;
        assert!(engine.process_one(|source, payload| {
            assert_eq!(source, test_source());
            assert_eq!(payload, b"hello");
            seen = true;
        }));
        assert!(seen);
        assert_eq!(engine.stats().processed, 1);
        assert_eq!(engine.queued_bytes(), 0);
    }

    #[test]
    fn queue_rejects_overflow() {
        let mut engine = PacketEngine::new(1);
        let mut first = engine.acquire_buffer().unwrap();
        first.write(b"one").unwrap();
        engine.submit_buffer(test_source(), first).unwrap();

        assert!(engine.acquire_buffer().is_none());
        assert_eq!(engine.queue_len(), 1);
        assert_eq!(engine.stats().dropped, 0);
    }

    #[test]
    fn buffer_is_reused_after_processing() {
        let mut engine = PacketEngine::new(1);
        let mut first = engine.acquire_buffer().unwrap();
        first.write(b"recycle").unwrap();
        engine.submit_buffer(test_source(), first).unwrap();
        assert!(engine.process_one(|_, payload| assert_eq!(payload, b"recycle")));

        let buffer = engine.acquire_buffer().unwrap();
        assert!(buffer.is_empty());
        assert_eq!(engine.stats().reused_buffers, 1);
        engine.recycle_buffer(buffer);
    }

    #[test]
    fn storage_is_bounded_by_capacity() {
        let mut engine = PacketEngine::new(2);
        let first = engine.acquire_buffer().unwrap();
        let second = engine.acquire_buffer().unwrap();
        assert!(engine.acquire_buffer().is_none());
        engine.recycle_buffer(first);
        engine.recycle_buffer(second);
        assert_eq!(engine.buffer_storage_bytes(), 2 * BUFFER_SIZE);
    }

    #[test]
    fn empty_payload_is_rejected() {
        let mut engine = PacketEngine::new(1);
        let buffer = engine.acquire_buffer().unwrap();
        assert_eq!(
            engine.submit_buffer(test_source(), buffer),
            Err("packet is empty")
        );
        assert_eq!(engine.stats().dropped, 1);
    }
}
