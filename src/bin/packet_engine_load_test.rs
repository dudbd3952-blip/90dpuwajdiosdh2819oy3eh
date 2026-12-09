// Stage 7: deterministic PacketEngine load + real UDP/NetworkRuntime load.
// The memory figure is pooled packet-buffer storage only, not total process RAM.

#[path = "../engine/mod.rs"]
mod engine;
#[path = "../runtime/mod.rs"]
mod runtime;
#[path = "../transport/mod.rs"]
mod transport;

use std::error::Error;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use engine::packet_engine::{PacketEngine, BUFFER_SIZE};
use runtime::{NetworkRuntime, ReceiveOutcome};
use transport::udp::UdpTransport;

const PAYLOAD_SIZE: usize = 128;
const ENGINE_BATCH_CAPACITY: usize = 256;
const UDP_QUEUE_CAPACITY: usize = 64;
const UDP_MAGIC: [u8; 4] = *b"RVE7";
const UDP_PAYLOAD_SIZE: usize = 16;

fn other_error(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::Other, message.into())
}

fn packets_per_second(count: usize, elapsed: Duration) -> f64 {
    if elapsed.as_secs_f64() == 0.0 {
        0.0
    } else {
        count as f64 / elapsed.as_secs_f64()
    }
}

fn report_capacity_memory() -> Result<(), Box<dyn Error>> {
    println!("========== PACKET BUFFER MEMORY ==========");
    println!("Capacity | Allocated buffers | Payload-buffer storage");
    for capacity in [1usize, 64, 256, 1024] {
        let mut engine = PacketEngine::new(capacity);
        let mut buffers = Vec::with_capacity(capacity);

        for _ in 0..capacity {
            let buffer = engine
                .acquire_buffer()
                .ok_or_else(|| other_error("engine ran out of buffers before reaching capacity"))?;
            buffers.push(buffer);
        }

        for buffer in buffers {
            engine.recycle_buffer(buffer);
        }

        let stats = engine.stats();
        let expected_bytes = capacity
            .checked_mul(BUFFER_SIZE)
            .ok_or_else(|| other_error("buffer memory calculation overflow"))?;

        if engine.buffer_storage_bytes() != expected_bytes {
            return Err(Box::new(other_error(
                "buffer storage did not match capacity",
            )));
        }

        println!(
            "{:>8} | {:>17} | {} bytes",
            capacity, stats.allocated_buffers, expected_bytes
        );
    }
    println!("Note: excludes queue metadata, allocator overhead, socket buffers and other process memory.");
    println!();
    Ok(())
}

fn run_engine_benchmark(count: usize, capacity: usize) -> Result<(), Box<dyn Error>> {
    if capacity == 0 {
        return Err(Box::new(other_error(
            "engine benchmark capacity must be non-zero",
        )));
    }

    let source: SocketAddr = "127.0.0.1:12345".parse()?;
    let payload = [0xA5u8; PAYLOAD_SIZE];
    let mut engine = PacketEngine::new(capacity);
    let mut processed = 0usize;
    let mut invalid = 0usize;
    let mut peak_queue_len = 0usize;
    let mut peak_queued_bytes = 0usize;

    let started = Instant::now();

    while processed < count {
        let batch_size = (count - processed).min(capacity);

        for _ in 0..batch_size {
            let mut buffer = engine.acquire_buffer().ok_or_else(|| {
                other_error("no PacketEngine buffer available while filling a batch")
            })?;

            buffer
                .write(&payload)
                .map_err(|message| other_error(format!("buffer write failed: {message}")))?;

            engine
                .submit_buffer(source, buffer)
                .map_err(|message| other_error(format!("packet submission failed: {message}")))?;
        }

        peak_queue_len = peak_queue_len.max(engine.queue_len());
        peak_queued_bytes = peak_queued_bytes.max(engine.queued_bytes());

        for _ in 0..batch_size {
            let did_process = engine.process_one(|packet_source, packet_payload| {
                if packet_source != source || packet_payload != payload.as_slice() {
                    invalid += 1;
                }
            });

            if !did_process {
                return Err(Box::new(other_error(
                    "PacketEngine queue became empty unexpectedly",
                )));
            }
            processed += 1;
        }
    }

    let elapsed = started.elapsed();
    let stats = engine.stats();

    if invalid != 0 || stats.processed != count as u64 || stats.accepted != count as u64 {
        return Err(Box::new(other_error(format!(
            "PacketEngine validation failed: invalid={invalid}, accepted={}, processed={}",
            stats.accepted, stats.processed
        ))));
    }

    println!("========== PACKET ENGINE LOAD ==========");
    println!("Packets processed: {}", stats.processed);
    println!("Payload size: {} bytes", PAYLOAD_SIZE);
    println!("Queue capacity: {} packets", capacity);
    println!("Peak queue length: {}", peak_queue_len);
    println!("Peak queued payload: {} bytes", peak_queued_bytes);
    println!("Allocated packet buffers: {}", stats.allocated_buffers);
    println!("Reused buffers: {}", stats.reused_buffers);
    println!(
        "Pooled payload-buffer storage: {} bytes",
        engine.buffer_storage_bytes()
    );
    println!("Elapsed: {:.3} ms", elapsed.as_secs_f64() * 1000.0);
    println!(
        "Processing rate: {:.0} packets/sec",
        packets_per_second(count, elapsed)
    );
    println!("Invalid packets: {}", invalid);
    println!("=========================================");
    println!();

    Ok(())
}

fn make_udp_payload(sequence: u64) -> [u8; UDP_PAYLOAD_SIZE] {
    let mut payload = [0u8; UDP_PAYLOAD_SIZE];
    payload[..4].copy_from_slice(&UDP_MAGIC);
    payload[4..12].copy_from_slice(&sequence.to_le_bytes());
    let check = sequence.rotate_left(17) ^ 0xA55A_1234_9876_FEDCu64;
    payload[12..16].copy_from_slice(&(check as u32).to_le_bytes());
    payload
}

fn run_udp_runtime_benchmark(count: usize) -> Result<(), Box<dyn Error>> {
    let mut runtime = NetworkRuntime::bind("127.0.0.1:0", UDP_QUEUE_CAPACITY)?;
    let destination = runtime.local_addr()?;
    let mut sender = UdpTransport::bind("127.0.0.1:0")?;

    let started = Instant::now();
    let mut timeouts = 0usize;

    for sequence in 0..count {
        let expected = make_udp_payload(sequence as u64);
        let sent = sender.send_to(destination, &expected)?;
        if sent != expected.len() {
            return Err(Box::new(other_error(
                "UDP sender reported a partial datagram",
            )));
        }

        match runtime.receive_once()? {
            ReceiveOutcome::Queued { bytes } if bytes == expected.len() => {}
            ReceiveOutcome::TimedOut => {
                timeouts += 1;
                return Err(Box::new(other_error(format!(
                    "UDP receive timed out at packet {sequence}; timeouts={timeouts}"
                ))));
            }
            ReceiveOutcome::Queued { bytes } => {
                return Err(Box::new(other_error(format!(
                    "unexpected UDP payload length at packet {sequence}: {bytes}"
                ))));
            }
            other => {
                return Err(Box::new(other_error(format!(
                    "unexpected NetworkRuntime receive result at packet {sequence}: {other:?}"
                ))));
            }
        }

        let mut valid = false;
        let processed = runtime.process_one(|source, payload| {
            valid = source.ip().is_loopback() && payload == expected.as_slice();
        });

        if !processed || !valid {
            return Err(Box::new(other_error(format!(
                "NetworkRuntime payload validation failed at sequence {sequence}"
            ))));
        }
    }

    let elapsed = started.elapsed();
    let stats = runtime.engine_stats();

    if stats.processed != count as u64 || stats.accepted != count as u64 {
        return Err(Box::new(other_error(format!(
            "runtime counters mismatch: accepted={}, processed={}, expected={count}",
            stats.accepted, stats.processed
        ))));
    }

    println!("========== UDP + NETWORK RUNTIME ==========");
    println!("Datagrams sent: {}", count);
    println!("Datagrams queued and processed: {}", stats.processed);
    println!("Payload size: {} bytes", UDP_PAYLOAD_SIZE);
    println!("Queue capacity: {} packets", runtime.queue_capacity());
    println!("Allocated packet buffers: {}", stats.allocated_buffers);
    println!("Reused buffers: {}", stats.reused_buffers);
    println!(
        "Pooled payload-buffer storage: {} bytes",
        runtime.buffer_storage_bytes()
    );
    println!("Elapsed: {:.3} ms", elapsed.as_secs_f64() * 1000.0);
    println!(
        "End-to-end loopback rate: {:.0} packets/sec",
        packets_per_second(count, elapsed)
    );
    println!("Receive timeouts: {}", timeouts);
    println!("Queue length at end: {}", runtime.queue_len());
    println!("Queued payload bytes at end: {}", runtime.queued_bytes());
    println!("===========================================");
    println!();

    Ok(())
}

fn run_queue_saturation_test() -> Result<(), Box<dyn Error>> {
    const CAPACITY: usize = 4;

    let mut runtime = NetworkRuntime::bind("127.0.0.1:0", CAPACITY)?;
    let destination = runtime.local_addr()?;
    let mut sender = UdpTransport::bind("127.0.0.1:0")?;

    for sequence in 0..(CAPACITY + 1) {
        let payload = make_udp_payload(sequence as u64);
        sender.send_to(destination, &payload)?;
    }

    for _ in 0..CAPACITY {
        match runtime.receive_once()? {
            ReceiveOutcome::Queued { bytes } if bytes == UDP_PAYLOAD_SIZE => {}
            other => {
                return Err(Box::new(other_error(format!(
                    "expected queued datagram while filling queue, got {other:?}"
                ))));
            }
        }
    }

    if runtime.queue_len() != CAPACITY {
        return Err(Box::new(other_error(
            "queue did not reach configured capacity",
        )));
    }

    match runtime.receive_once()? {
        ReceiveOutcome::QueueAtCapacity => {}
        other => {
            return Err(Box::new(other_error(format!(
                "expected QueueAtCapacity, got {other:?}"
            ))));
        }
    }

    if !runtime.process_one(|_, _| {}) {
        return Err(Box::new(other_error(
            "failed to process one packet to free a buffer",
        )));
    }

    match runtime.receive_once()? {
        ReceiveOutcome::Queued { bytes } if bytes == UDP_PAYLOAD_SIZE => {}
        other => {
            return Err(Box::new(other_error(format!(
                "expected final queued datagram after freeing a buffer, got {other:?}"
            ))));
        }
    }

    while runtime.process_one(|_, _| {}) {}

    let stats = runtime.engine_stats();
    if stats.accepted != (CAPACITY + 1) as u64
        || stats.processed != (CAPACITY + 1) as u64
        || runtime.queue_len() != 0
    {
        return Err(Box::new(other_error(
            "queue saturation counters did not match",
        )));
    }

    println!("========== QUEUE SATURATION ==========");
    println!("Configured capacity: {}", CAPACITY);
    println!("Queued before back-pressure: {}", CAPACITY);
    println!("Receive at full capacity: QueueAtCapacity");
    println!("After processing one packet: next datagram queued");
    println!("Accepted: {}", stats.accepted);
    println!("Processed: {}", stats.processed);
    println!("Dropped by engine: {}", stats.dropped);
    println!("Reused buffers: {}", stats.reused_buffers);
    println!("Final queue length: {}", runtime.queue_len());
    println!("Queue saturation test passed.");
    println!("======================================");
    println!();

    Ok(())
}

fn run() -> Result<(), Box<dyn Error>> {
    println!("Rove-RS Stage 7 — Packet Engine Load Test");
    println!("This test uses localhost only and does not contact external services.");
    println!();

    report_capacity_memory()?;

    run_engine_benchmark(10_000, ENGINE_BATCH_CAPACITY)?;
    run_engine_benchmark(100_000, ENGINE_BATCH_CAPACITY)?;

    run_queue_saturation_test()?;

    run_udp_runtime_benchmark(10_000)?;
    run_udp_runtime_benchmark(100_000)?;

    println!("Stage 7 PacketEngine and NetworkRuntime load tests passed.");
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("Stage 7 load test failed: {error}");
        std::process::exit(1);
    }
}
