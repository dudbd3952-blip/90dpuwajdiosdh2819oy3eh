// Stage 9: NetworkRuntime diagnostics, queue-capacity comparison and sustained load.
// All traffic is loopback-only. Memory numbers describe packet-buffer storage only.

#[path = "../engine/mod.rs"]
mod engine;
#[path = "../runtime/mod.rs"]
mod runtime;
#[path = "../transport/mod.rs"]
mod transport;

use std::error::Error;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use engine::packet_engine::{PacketEngine, BUFFER_SIZE};
use runtime::{NetworkRuntime, ReceiveOutcome};
use transport::udp::UdpTransport;

const PAYLOAD_SIZE: usize = 16;
const MAGIC: [u8; 4] = *b"RVE9";
const PROCESS_BATCH_SIZE: usize = 64;
const SUSTAINED_PACKET_COUNT: usize = 500_000;

#[derive(Default)]
struct SenderReport {
    attempts: usize,
    sent: usize,
    errors: usize,
    elapsed: Duration,
}

#[derive(Default)]
struct ValidationReport {
    processed: usize,
    unique: usize,
    duplicates: usize,
    invalid: usize,
}

fn other_error(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::Other, message.into())
}

fn checksum(sequence: u64) -> u32 {
    (sequence.rotate_left(17) ^ 0xA55A_1234_9876_FEDCu64) as u32
}

fn make_payload(sequence: u64) -> [u8; PAYLOAD_SIZE] {
    let mut payload = [0u8; PAYLOAD_SIZE];
    payload[..4].copy_from_slice(&MAGIC);
    payload[4..12].copy_from_slice(&sequence.to_le_bytes());
    payload[12..16].copy_from_slice(&checksum(sequence).to_le_bytes());
    payload
}

fn process_batch(
    runtime: &mut NetworkRuntime,
    limit: usize,
    max_sequence: usize,
    seen: &mut [u8],
    validation: &mut ValidationReport,
) {
    for _ in 0..limit {
        let processed = runtime.process_one(|source, payload| {
            validation.processed += 1;

            if !source.ip().is_loopback() || payload.len() != PAYLOAD_SIZE || payload[..4] != MAGIC
            {
                validation.invalid += 1;
                return;
            }

            let sequence = u64::from_le_bytes(payload[4..12].try_into().expect("length checked"));
            let received_checksum =
                u32::from_le_bytes(payload[12..16].try_into().expect("length checked"));

            if sequence >= max_sequence as u64 || received_checksum != checksum(sequence) {
                validation.invalid += 1;
                return;
            }

            let slot = &mut seen[sequence as usize];
            if *slot == 1 {
                validation.duplicates += 1;
            } else {
                *slot = 1;
                validation.unique += 1;
            }
        });

        if !processed {
            break;
        }
    }
}

fn run_capacity_test(
    packet_count: usize,
    capacity: usize,
    label: &str,
) -> Result<(), Box<dyn Error>> {
    let mut runtime = NetworkRuntime::bind("127.0.0.1:0", capacity)?;
    let destination = runtime.local_addr()?;
    let sender_done = Arc::new(AtomicBool::new(false));
    let sender_done_thread = Arc::clone(&sender_done);

    let sender_thread = thread::spawn(move || -> io::Result<SenderReport> {
        let mut sender = UdpTransport::bind("127.0.0.1:0")?;
        let mut report = SenderReport::default();
        let started = Instant::now();

        for sequence in 0..packet_count {
            report.attempts += 1;
            let payload = make_payload(sequence as u64);

            match sender.send_to(destination, &payload) {
                Ok(bytes) if bytes == payload.len() => report.sent += 1,
                Ok(_) => report.errors += 1,
                Err(_) => report.errors += 1,
            }
        }

        report.elapsed = started.elapsed();
        sender_done_thread.store(true, Ordering::Release);
        Ok(report)
    });

    let mut seen = vec![0u8; packet_count];
    let mut validation = ValidationReport::default();
    let mut peak_queue_len = 0usize;
    let mut peak_queued_bytes = 0usize;
    let started = Instant::now();

    loop {
        match runtime.receive_once()? {
            ReceiveOutcome::Queued { .. } => {
                peak_queue_len = peak_queue_len.max(runtime.queue_len());
                peak_queued_bytes = peak_queued_bytes.max(runtime.queued_bytes());

                if runtime.queue_len() >= capacity {
                    process_batch(
                        &mut runtime,
                        (capacity / 2).max(1),
                        packet_count,
                        &mut seen,
                        &mut validation,
                    );
                }
            }
            ReceiveOutcome::QueueAtCapacity => {
                peak_queue_len = peak_queue_len.max(runtime.queue_len());
                peak_queued_bytes = peak_queued_bytes.max(runtime.queued_bytes());

                process_batch(
                    &mut runtime,
                    (capacity / 2).max(1),
                    packet_count,
                    &mut seen,
                    &mut validation,
                );
            }
            ReceiveOutcome::TimedOut => {
                process_batch(
                    &mut runtime,
                    usize::MAX,
                    packet_count,
                    &mut seen,
                    &mut validation,
                );

                if sender_done.load(Ordering::Acquire) {
                    break;
                }
            }
            ReceiveOutcome::EmptyDatagram | ReceiveOutcome::OversizedDatagram { .. } => {}
        }
    }

    process_batch(
        &mut runtime,
        usize::MAX,
        packet_count,
        &mut seen,
        &mut validation,
    );

    let sender_report = sender_thread
        .join()
        .map_err(|_| other_error("sender thread panicked"))??;
    let elapsed = started.elapsed();

    let runtime_stats = runtime.runtime_stats();
    let engine_stats = runtime.engine_stats();
    let missing = sender_report.sent.saturating_sub(validation.unique);

    if validation.invalid != 0 || validation.duplicates != 0 {
        return Err(Box::new(other_error(
            "invalid or duplicate payloads detected",
        )));
    }
    if validation.processed != engine_stats.processed as usize {
        return Err(Box::new(other_error(
            "engine and validation processed counters differ",
        )));
    }
    if runtime.queue_len() != 0 || runtime.queued_bytes() != 0 {
        return Err(Box::new(other_error(
            "runtime queue was not empty at test completion",
        )));
    }

    println!("========== {} ==========", label);
    println!("Queue capacity: {}", capacity);
    println!(
        "Send attempts / successful: {} / {}",
        sender_report.attempts, sender_report.sent
    );
    println!("Received from OS: {}", runtime_stats.datagrams_received);
    println!(
        "Queued into PacketEngine: {}",
        runtime_stats.datagrams_queued
    );
    println!("Processed by PacketEngine: {}", engine_stats.processed);
    println!("Engine dropped: {}", engine_stats.dropped);
    println!("Not uniquely processed: {}", missing);
    println!(
        "Invalid / duplicate: {} / {}",
        validation.invalid, validation.duplicates
    );
    println!(
        "Rejected empty / oversized: {} / {}",
        runtime_stats.empty_datagrams, runtime_stats.oversized_datagrams
    );
    println!(
        "Receive calls / timeouts: {} / {}",
        runtime_stats.receive_calls, runtime_stats.receive_timeouts
    );
    println!(
        "QueueAtCapacity events: {}",
        runtime_stats.queue_at_capacity
    );
    println!("Peak queue length: {}", peak_queue_len);
    println!("Peak queued payload: {} bytes", peak_queued_bytes);
    println!(
        "Receive buffers allocated / reused: {} / {}",
        runtime_stats.receive_buffers_allocated, runtime_stats.receive_buffers_reused
    );
    println!(
        "Recycled after timeout / invalid / error: {} / {} / {}",
        runtime_stats.buffers_recycled_after_timeout,
        runtime_stats.buffers_recycled_after_invalid_datagram,
        runtime_stats.buffers_recycled_after_error
    );
    println!(
        "Pooled payload-buffer storage: {} bytes",
        runtime.buffer_storage_bytes()
    );
    println!(
        "Cumulative received bytes: {}",
        runtime_stats.bytes_received
    );
    println!(
        "Cumulative queued payload bytes: {}",
        runtime_stats.queued_payload_bytes_total
    );
    println!(
        "Sender duration: {:.3} ms",
        sender_report.elapsed.as_secs_f64() * 1000.0
    );
    println!(
        "End-to-end duration: {:.3} ms",
        elapsed.as_secs_f64() * 1000.0
    );
    if elapsed.as_secs_f64() > 0.0 {
        println!(
            "Unique processing rate: {:.0} packets/sec",
            validation.unique as f64 / elapsed.as_secs_f64()
        );
    }
    println!("=======================================");
    println!();

    Ok(())
}

fn report_memory_by_capacity() -> Result<(), Box<dyn Error>> {
    println!("========== PACKET BUFFER STORAGE ==========");
    println!("Capacity | Buffers allocated | Payload storage");

    for capacity in [1usize, 64, 256, 1024] {
        let mut engine = PacketEngine::new(capacity);
        let mut buffers = Vec::with_capacity(capacity);

        for _ in 0..capacity {
            buffers.push(
                engine
                    .acquire_buffer()
                    .ok_or_else(|| other_error("could not allocate expected packet buffer"))?,
            );
        }
        for buffer in buffers {
            engine.recycle_buffer(buffer);
        }

        let expected = capacity
            .checked_mul(BUFFER_SIZE)
            .ok_or_else(|| other_error("buffer memory calculation overflow"))?;
        if engine.buffer_storage_bytes() != expected {
            return Err(Box::new(other_error(
                "buffer storage does not match capacity",
            )));
        }

        println!(
            "{:>8} | {:>16} | {} bytes",
            capacity,
            engine.stats().allocated_buffers,
            expected
        );
    }

    println!("Excludes queue metadata, allocator overhead, OS socket buffers and process memory.");
    println!();
    Ok(())
}

fn run_runtime_api_smoke_test() -> Result<(), Box<dyn Error>> {
    let mut runtime = NetworkRuntime::bind("127.0.0.1:0", 2)?;
    let destination = runtime.local_addr()?;
    let mut sender = UdpTransport::bind("127.0.0.1:0")?;
    let payload = make_payload(42);

    sender.send_to(destination, &payload)?;

    match runtime.receive_once()? {
        ReceiveOutcome::Queued { bytes } if bytes == PAYLOAD_SIZE => {}
        other => {
            return Err(Box::new(other_error(format!(
                "unexpected receive outcome: {other:?}"
            ))))
        }
    }

    let mut matched = false;
    runtime.process_one(|_, received| matched = received == payload.as_slice());
    if !matched {
        return Err(Box::new(other_error("runtime smoke-test payload mismatch")));
    }

    let stats = runtime.runtime_stats();
    if stats.datagrams_received != 1
        || stats.datagrams_queued != 1
        || runtime.engine_stats().processed != 1
    {
        return Err(Box::new(other_error(
            "runtime diagnostics counters did not match smoke test",
        )));
    }

    println!("NetworkRuntime diagnostics API smoke test passed.");
    println!(
        "Received: {}, queued: {}, processed: {}",
        stats.datagrams_received,
        stats.datagrams_queued,
        runtime.engine_stats().processed
    );
    println!();
    Ok(())
}

fn run() -> Result<(), Box<dyn Error>> {
    println!("Rove-RS Stage 9 — NetworkRuntime Diagnostics");
    println!("Loopback-only diagnostics; no external services are contacted.");
    println!();

    run_runtime_api_smoke_test()?;
    report_memory_by_capacity()?;

    run_capacity_test(100_000, 64, "QUEUE CAPACITY 64 — 100,000 PACKETS")?;
    run_capacity_test(100_000, 256, "QUEUE CAPACITY 256 — 100,000 PACKETS")?;
    run_capacity_test(100_000, 1024, "QUEUE CAPACITY 1024 — 100,000 PACKETS")?;

    run_capacity_test(
        SUSTAINED_PACKET_COUNT,
        256,
        "SUSTAINED STREAM — 500,000 PACKETS, CAPACITY 256",
    )?;

    println!("Stage 9 diagnostics and load tests completed.");
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("Stage 9 diagnostics failed: {error}");
        std::process::exit(1);
    }
}
