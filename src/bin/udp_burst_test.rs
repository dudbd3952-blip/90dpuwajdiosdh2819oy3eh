// Stage 8: concurrent UDP burst test through the actual NetworkRuntime.
// Packet loss is measured, not treated as a test harness failure.
// Memory reporting is limited to PacketBuffer payload storage.

#[path = "../engine/mod.rs"]
mod engine;
#[path = "../runtime/mod.rs"]
mod runtime;
#[path = "../transport/mod.rs"]
mod transport;

use std::error::Error;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use engine::packet_engine::{PacketEngine, BUFFER_SIZE};
use runtime::{NetworkRuntime, ReceiveOutcome};
use transport::udp::UdpTransport;

const QUEUE_CAPACITY: usize = 256;
const PROCESS_BATCH_SIZE: usize = QUEUE_CAPACITY + 1;
const UDP_PAYLOAD_SIZE: usize = 16;
const UDP_MAGIC: [u8; 4] = *b"RVE8";

#[derive(Default)]
struct SenderStats {
    attempts: usize,
    sent: usize,
    send_errors: usize,
}

#[derive(Default)]
struct ValidationStats {
    processed: usize,
    unique: usize,
    duplicates: usize,
    invalid: usize,
}

#[derive(Default)]
struct ReceiverStats {
    queue_at_capacity: usize,
    timed_out: usize,
    empty_datagrams: usize,
    oversized_datagrams: usize,
    peak_queue_len: usize,
    peak_queued_bytes: usize,
    final_queue_len: usize,
    final_queued_bytes: usize,
    accepted: u64,
    processed: u64,
    dropped: u64,
    allocated_buffers: u64,
    reused_buffers: u64,
    buffer_storage_bytes: usize,
    validation: ValidationStats,
}

fn other_error(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::Other, message.into())
}

fn checksum(sequence: u64) -> u32 {
    (sequence.rotate_left(17) ^ 0xA55A_1234_9876_FEDCu64) as u32
}

fn make_payload(sequence: u64) -> [u8; UDP_PAYLOAD_SIZE] {
    let mut payload = [0u8; UDP_PAYLOAD_SIZE];
    payload[..4].copy_from_slice(&UDP_MAGIC);
    payload[4..12].copy_from_slice(&sequence.to_le_bytes());
    payload[12..16].copy_from_slice(&checksum(sequence).to_le_bytes());
    payload
}

fn validate_packet(
    source: SocketAddr,
    payload: &[u8],
    expected_count: usize,
    seen: &mut [u8],
    stats: &mut ValidationStats,
) {
    stats.processed += 1;

    if !source.ip().is_loopback() || payload.len() != UDP_PAYLOAD_SIZE || payload[..4] != UDP_MAGIC
    {
        stats.invalid += 1;
        return;
    }

    let sequence = u64::from_le_bytes(payload[4..12].try_into().expect("length checked"));
    let received_checksum = u32::from_le_bytes(payload[12..16].try_into().expect("length checked"));

    if sequence >= expected_count as u64 || received_checksum != checksum(sequence) {
        stats.invalid += 1;
        return;
    }

    let slot = &mut seen[sequence as usize];
    if *slot == 1 {
        stats.duplicates += 1;
    } else {
        *slot = 1;
        stats.unique += 1;
    }
}

fn process_up_to(
    runtime: &mut NetworkRuntime,
    limit: usize,
    expected_count: usize,
    seen: &mut [u8],
    validation: &mut ValidationStats,
) {
    for _ in 0..limit {
        let processed = runtime.process_one(|source, payload| {
            validate_packet(source, payload, expected_count, seen, validation);
        });

        if !processed {
            break;
        }
    }
}

fn run_receiver(
    mut runtime: NetworkRuntime,
    sender_done: Arc<AtomicBool>,
    expected_count: usize,
) -> io::Result<ReceiverStats> {
    let mut stats = ReceiverStats::default();
    let mut seen = vec![0u8; expected_count];

    loop {
        match runtime.receive_once()? {
            ReceiveOutcome::Queued { .. } => {
                stats.peak_queue_len = stats.peak_queue_len.max(runtime.queue_len());
                stats.peak_queued_bytes = stats.peak_queued_bytes.max(runtime.queued_bytes());

                if runtime.queue_len() >= PROCESS_BATCH_SIZE {
                    process_up_to(
                        &mut runtime,
                        PROCESS_BATCH_SIZE,
                        expected_count,
                        &mut seen,
                        &mut stats.validation,
                    );
                }
            }
            ReceiveOutcome::QueueAtCapacity => {
                stats.queue_at_capacity += 1;
                stats.peak_queue_len = stats.peak_queue_len.max(runtime.queue_len());
                stats.peak_queued_bytes = stats.peak_queued_bytes.max(runtime.queued_bytes());

                // Drain the full queued batch to release the bounded buffer pool.
                process_up_to(
                    &mut runtime,
                    PROCESS_BATCH_SIZE,
                    expected_count,
                    &mut seen,
                    &mut stats.validation,
                );
            }
            ReceiveOutcome::TimedOut => {
                stats.timed_out += 1;

                // Drain anything already queued before deciding the sender is finished.
                process_up_to(
                    &mut runtime,
                    usize::MAX,
                    expected_count,
                    &mut seen,
                    &mut stats.validation,
                );

                if sender_done.load(Ordering::Acquire) && runtime.queue_len() == 0 {
                    break;
                }
            }
            ReceiveOutcome::EmptyDatagram => {
                stats.empty_datagrams += 1;
            }
            ReceiveOutcome::OversizedDatagram { .. } => {
                stats.oversized_datagrams += 1;
            }
        }
    }

    // Ensure no queued packet is left behind after the receive loop.
    process_up_to(
        &mut runtime,
        usize::MAX,
        expected_count,
        &mut seen,
        &mut stats.validation,
    );

    let engine_stats = runtime.engine_stats();
    if engine_stats.processed != stats.validation.processed as u64 {
        return Err(other_error(
            "runtime and validation processed counters disagree",
        ));
    }

    stats.final_queue_len = runtime.queue_len();
    stats.final_queued_bytes = runtime.queued_bytes();
    stats.accepted = engine_stats.accepted;
    stats.processed = engine_stats.processed;
    stats.dropped = engine_stats.dropped;
    stats.allocated_buffers = engine_stats.allocated_buffers;
    stats.reused_buffers = engine_stats.reused_buffers;
    stats.buffer_storage_bytes = runtime.buffer_storage_bytes();

    Ok(stats)
}

fn run_burst_test(packet_count: usize) -> Result<(), Box<dyn Error>> {
    let runtime = NetworkRuntime::bind("127.0.0.1:0", QUEUE_CAPACITY)?;
    let destination = runtime.local_addr()?;
    let sender_done = Arc::new(AtomicBool::new(false));
    let receiver_done = Arc::clone(&sender_done);

    let receiver_thread = thread::spawn(move || run_receiver(runtime, receiver_done, packet_count));

    // Sender and receiver now run concurrently on separate threads.
    let mut sender = UdpTransport::bind("127.0.0.1:0")?;
    let send_started = Instant::now();
    let mut sender_stats = SenderStats::default();

    for sequence in 0..packet_count {
        sender_stats.attempts += 1;
        let payload = make_payload(sequence as u64);

        match sender.send_to(destination, &payload) {
            Ok(bytes) if bytes == payload.len() => sender_stats.sent += 1,
            Ok(_) => sender_stats.send_errors += 1,
            Err(_) => sender_stats.send_errors += 1,
        }
    }

    let send_elapsed = send_started.elapsed();
    sender_done.store(true, Ordering::Release);

    let receive_stats = receiver_thread
        .join()
        .map_err(|_| other_error("UDP receiver thread panicked"))??;

    let total_elapsed = send_started.elapsed();
    let missing_unique = sender_stats
        .sent
        .saturating_sub(receive_stats.validation.unique);

    println!(
        "========== UDP BURST: {} DATAGRAMS ==========",
        packet_count
    );
    println!("Destination: {}", destination);
    println!("Payload size: {} bytes", UDP_PAYLOAD_SIZE);
    println!("Send attempts: {}", sender_stats.attempts);
    println!("Sent successfully: {}", sender_stats.sent);
    println!("Send errors: {}", sender_stats.send_errors);
    println!(
        "Unique valid datagrams received: {}",
        receive_stats.validation.unique
    );
    println!(
        "Processed datagrams (including duplicates/invalid): {}",
        receive_stats.validation.processed
    );
    println!("Not uniquely received: {}", missing_unique);
    println!(
        "Duplicate datagrams: {}",
        receive_stats.validation.duplicates
    );
    println!("Invalid datagrams: {}", receive_stats.validation.invalid);
    println!("Queue capacity: {}", QUEUE_CAPACITY);
    println!("Peak queue length: {}", receive_stats.peak_queue_len);
    println!(
        "Peak queued payload: {} bytes",
        receive_stats.peak_queued_bytes
    );
    println!(
        "QueueAtCapacity events: {}",
        receive_stats.queue_at_capacity
    );
    println!("Engine accepted: {}", receive_stats.accepted);
    println!("Engine processed: {}", receive_stats.processed);
    println!("Engine dropped: {}", receive_stats.dropped);
    println!(
        "Allocated packet buffers: {}",
        receive_stats.allocated_buffers
    );
    println!("Reused packet buffers: {}", receive_stats.reused_buffers);
    println!(
        "Pooled payload-buffer storage: {} bytes",
        receive_stats.buffer_storage_bytes
    );
    println!("Final queue length: {}", receive_stats.final_queue_len);
    println!(
        "Final queued payload bytes: {}",
        receive_stats.final_queued_bytes
    );
    println!("Receive idle timeouts: {}", receive_stats.timed_out);
    println!("Empty datagrams: {}", receive_stats.empty_datagrams);
    println!("Oversized datagrams: {}", receive_stats.oversized_datagrams);
    println!(
        "Sender duration: {:.3} ms",
        send_elapsed.as_secs_f64() * 1000.0
    );
    println!(
        "End-to-end duration: {:.3} ms",
        total_elapsed.as_secs_f64() * 1000.0
    );

    if total_elapsed.as_secs_f64() > 0.0 {
        println!(
            "Unique receive rate: {:.0} datagrams/sec",
            receive_stats.validation.unique as f64 / total_elapsed.as_secs_f64()
        );
        println!(
            "Sender rate: {:.0} datagrams/sec",
            sender_stats.sent as f64 / send_elapsed.as_secs_f64().max(0.000_001)
        );
    }

    println!("==============================================");
    println!();

    if receive_stats.validation.invalid != 0
        || receive_stats.empty_datagrams != 0
        || receive_stats.oversized_datagrams != 0
    {
        return Err(Box::new(other_error(
            "burst test received malformed, empty, or oversized datagrams",
        )));
    }

    if missing_unique == 0 && sender_stats.send_errors == 0 {
        println!("Result: all successfully sent datagrams were uniquely received.");
    } else {
        println!("Result: burst completed; UDP loss/back-pressure was measured.");
    }

    Ok(())
}

fn report_buffer_memory() -> Result<(), Box<dyn Error>> {
    println!("========== PACKET BUFFER MEMORY ==========");
    println!("Capacity | Payload-buffer storage");

    for capacity in [1usize, 64, 256, 1024] {
        let mut engine = PacketEngine::new(capacity);
        let mut buffers = Vec::with_capacity(capacity);

        for _ in 0..capacity {
            buffers.push(
                engine
                    .acquire_buffer()
                    .ok_or_else(|| other_error("failed to allocate expected packet buffer"))?,
            );
        }

        for buffer in buffers {
            engine.recycle_buffer(buffer);
        }

        let expected = capacity
            .checked_mul(BUFFER_SIZE)
            .ok_or_else(|| other_error("buffer storage calculation overflow"))?;

        if engine.buffer_storage_bytes() != expected {
            return Err(Box::new(other_error(
                "buffer storage does not match capacity",
            )));
        }

        println!("{:>8} | {} bytes", capacity, expected);
    }

    println!("Excludes queue metadata, allocator overhead, socket buffers and process runtime.");
    println!();
    Ok(())
}

fn run() -> Result<(), Box<dyn Error>> {
    println!("Rove-RS Stage 8 — Concurrent UDP Burst Test");
    println!("Localhost only; no external services are contacted.");
    println!();

    report_buffer_memory()?;
    run_burst_test(100_000)?;
    run_burst_test(500_000)?;

    println!("Stage 8 UDP burst tests completed.");
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("Stage 8 burst test failed: {error}");
        std::process::exit(1);
    }
}
