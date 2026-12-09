use std::io;
use std::net::SocketAddr;

use crate::engine::packet_engine::{EngineStats, PacketEngine};
use crate::transport::packet::MAX_PACKET_SIZE;
use crate::transport::udp::UdpTransport;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiveOutcome {
    Queued { bytes: usize },
    TimedOut,
    QueueAtCapacity,
    EmptyDatagram,
    OversizedDatagram { received_bytes: usize },
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RuntimeStats {
    pub receive_calls: u64,
    pub datagrams_received: u64,
    pub bytes_received: u64,
    pub datagrams_queued: u64,
    pub queued_payload_bytes_total: u64,
    pub receive_timeouts: u64,
    pub queue_at_capacity: u64,
    pub empty_datagrams: u64,
    pub oversized_datagrams: u64,
    pub receive_errors: u64,
    pub receive_buffers_allocated: u64,
    pub receive_buffers_reused: u64,
    pub buffers_recycled_after_timeout: u64,
    pub buffers_recycled_after_invalid_datagram: u64,
    pub buffers_recycled_after_error: u64,
    pub send_calls: u64,
    pub datagrams_sent: u64,
    pub bytes_sent: u64,
    pub send_errors: u64,
}

pub struct NetworkRuntime {
    engine: PacketEngine,
    transport: Option<UdpTransport>,
    stats: RuntimeStats,
}

impl NetworkRuntime {
    pub fn new(queue_capacity: usize) -> Self {
        Self {
            engine: PacketEngine::new(queue_capacity),
            transport: None,
            stats: RuntimeStats::default(),
        }
    }

    pub fn bind(address: &str, queue_capacity: usize) -> io::Result<Self> {
        let transport = UdpTransport::bind(address)?;
        Ok(Self {
            engine: PacketEngine::new(queue_capacity),
            transport: Some(transport),
            stats: RuntimeStats::default(),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.transport
            .as_ref()
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "UDP transport is not bound")
            })?
            .local_addr()
    }

    pub fn receive_once(&mut self) -> io::Result<ReceiveOutcome> {
        self.stats.receive_calls += 1;

        if self.transport.is_none() {
            self.stats.receive_errors += 1;
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "UDP transport is not bound",
            ));
        }

        let reused_before = self.engine.stats().reused_buffers;
        let allocated_before = self.engine.stats().allocated_buffers;

        let Some(mut buffer) = self.engine.acquire_buffer() else {
            self.stats.queue_at_capacity += 1;
            return Ok(ReceiveOutcome::QueueAtCapacity);
        };

        let engine_stats = self.engine.stats();
        if engine_stats.reused_buffers > reused_before {
            self.stats.receive_buffers_reused += 1;
        }
        if engine_stats.allocated_buffers > allocated_before {
            self.stats.receive_buffers_allocated += 1;
        }

        let received = self
            .transport
            .as_mut()
            .expect("transport checked above")
            .receive_into(buffer.as_mut_slice());

        match received {
            Ok((0, _source)) => {
                self.stats.datagrams_received += 1;
                self.stats.empty_datagrams += 1;
                self.engine.recycle_buffer(buffer);
                self.stats.buffers_recycled_after_invalid_datagram += 1;
                Ok(ReceiveOutcome::EmptyDatagram)
            }
            Ok((received_bytes, _source)) if received_bytes > MAX_PACKET_SIZE => {
                self.stats.datagrams_received += 1;
                self.stats.bytes_received += received_bytes as u64;
                self.stats.oversized_datagrams += 1;
                self.engine.recycle_buffer(buffer);
                self.stats.buffers_recycled_after_invalid_datagram += 1;
                Ok(ReceiveOutcome::OversizedDatagram { received_bytes })
            }
            Ok((received_bytes, source)) => {
                self.stats.datagrams_received += 1;
                self.stats.bytes_received += received_bytes as u64;
                buffer
                    .set_len(received_bytes)
                    .expect("receive length was checked against MAX_PACKET_SIZE");
                self.engine
                    .submit_buffer(source, buffer)
                    .expect("received packet must fit the engine queue after buffer acquisition");
                self.stats.datagrams_queued += 1;
                self.stats.queued_payload_bytes_total += received_bytes as u64;
                Ok(ReceiveOutcome::Queued {
                    bytes: received_bytes,
                })
            }
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                self.stats.receive_timeouts += 1;
                self.engine.recycle_buffer(buffer);
                self.stats.buffers_recycled_after_timeout += 1;
                Ok(ReceiveOutcome::TimedOut)
            }
            Err(error) => {
                self.stats.receive_errors += 1;
                self.engine.recycle_buffer(buffer);
                self.stats.buffers_recycled_after_error += 1;
                Err(error)
            }
        }
    }

    pub fn process_one<F>(&mut self, processor: F) -> bool
    where
        F: FnOnce(SocketAddr, &[u8]),
    {
        self.engine.process_one(processor)
    }

    pub fn send_to(&mut self, destination: SocketAddr, payload: &[u8]) -> io::Result<usize> {
        self.stats.send_calls += 1;

        let result = match self.transport.as_mut() {
            Some(transport) => transport.send_to(destination, payload),
            None => Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "UDP transport is not bound",
            )),
        };

        match result {
            Ok(bytes) => {
                self.stats.datagrams_sent += 1;
                self.stats.bytes_sent += bytes as u64;
                Ok(bytes)
            }
            Err(error) => {
                self.stats.send_errors += 1;
                Err(error)
            }
        }
    }

    pub fn queue_len(&self) -> usize {
        self.engine.queue_len()
    }

    pub fn queue_capacity(&self) -> usize {
        self.engine.capacity()
    }

    pub fn queued_bytes(&self) -> usize {
        self.engine.queued_bytes()
    }

    pub fn buffer_storage_bytes(&self) -> usize {
        self.engine.buffer_storage_bytes()
    }

    pub fn engine_stats(&self) -> EngineStats {
        self.engine.stats()
    }

    pub fn shutdown(&mut self) {
        self.transport.take();
    }

    pub fn runtime_stats(&self) -> RuntimeStats {
        self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::packet_engine::BUFFER_SIZE;
    use crate::transport::udp::UdpTransport;

    #[test]
    fn udp_datagram_flows_through_engine_without_payload_vec() {
        let mut runtime = NetworkRuntime::bind("127.0.0.1:0", 4).unwrap();
        let destination = runtime.local_addr().unwrap();
        let mut sender = UdpTransport::bind("127.0.0.1:0").unwrap();

        sender.send_to(destination, b"stage-four").unwrap();
        assert_eq!(
            runtime.receive_once().unwrap(),
            ReceiveOutcome::Queued { bytes: 10 }
        );
        assert_eq!(runtime.queue_len(), 1);
        assert_eq!(runtime.queued_bytes(), 10);

        let mut packet_seen = false;
        assert!(runtime.process_one(|_source, payload| {
            assert_eq!(payload, b"stage-four");
            packet_seen = true;
        }));
        assert!(packet_seen);
        assert_eq!(runtime.queue_len(), 0);
        assert_eq!(runtime.engine_stats().processed, 1);

        let runtime_stats = runtime.runtime_stats();
        assert_eq!(runtime_stats.datagrams_received, 1);
        assert_eq!(runtime_stats.datagrams_queued, 1);
        assert_eq!(runtime_stats.bytes_received, 10);
        assert_eq!(runtime_stats.queued_payload_bytes_total, 10);
        assert_eq!(runtime_stats.receive_buffers_allocated, 1);
    }

    #[test]
    fn runtime_reports_capacity_without_allocating_more_buffers() {
        let mut runtime = NetworkRuntime::new(1);
        assert_eq!(runtime.queue_capacity(), 1);
        assert_eq!(runtime.buffer_storage_bytes(), 0);
        assert_eq!(
            runtime.receive_once().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        assert_eq!(runtime.runtime_stats().receive_errors, 1);
    }

    #[test]
    fn runtime_counts_timeout_and_reused_receive_buffer() {
        let mut runtime = NetworkRuntime::bind("127.0.0.1:0", 1).unwrap();

        assert_eq!(runtime.receive_once().unwrap(), ReceiveOutcome::TimedOut);
        assert_eq!(runtime.receive_once().unwrap(), ReceiveOutcome::TimedOut);

        let stats = runtime.runtime_stats();
        assert_eq!(stats.receive_calls, 2);
        assert_eq!(stats.receive_timeouts, 2);
        assert_eq!(stats.receive_buffers_allocated, 1);
        assert_eq!(stats.receive_buffers_reused, 1);
        assert_eq!(stats.buffers_recycled_after_timeout, 2);
        assert_eq!(runtime.buffer_storage_bytes(), BUFFER_SIZE);
    }

    #[test]
    fn shutdown_closes_udp_transport() {
        let mut runtime = NetworkRuntime::bind("127.0.0.1:0", 1).unwrap();

        assert!(runtime.local_addr().is_ok());

        runtime.shutdown();

        assert_eq!(
            runtime.local_addr().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );

        assert_eq!(
            runtime.receive_once().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );

        runtime.shutdown();
    }

    #[test]
    fn runtime_counts_successful_send() {
        let mut runtime = NetworkRuntime::bind("127.0.0.1:0", 1).unwrap();
        let mut receiver = UdpTransport::bind("127.0.0.1:0").unwrap();
        let destination = receiver.local_addr().unwrap();
        let payload = b"stage-nine-send";

        assert_eq!(
            runtime.send_to(destination, payload).unwrap(),
            payload.len()
        );
        let packet = receiver.receive().unwrap();
        assert_eq!(packet.payload, payload);

        let stats = runtime.runtime_stats();
        assert_eq!(stats.send_calls, 1);
        assert_eq!(stats.datagrams_sent, 1);
        assert_eq!(stats.bytes_sent, payload.len() as u64);
        assert_eq!(stats.send_errors, 0);
    }
}
