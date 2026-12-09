#[path = "../engine/mod.rs"]
mod engine;
#[path = "../runtime/mod.rs"]
mod runtime;
#[path = "../transport/mod.rs"]
mod transport;

use std::env;
use std::error::Error;
use std::io;

use engine::packet_engine::DEFAULT_CAPACITY;
use runtime::{NetworkRuntime, ReceiveOutcome};
use transport::udp::UdpTransport;

const SELF_TEST_PAYLOAD: &[u8] = b"rove-rs-stage5-self-test";

fn main() {
    if let Err(error) = run() {
        eprintln!("Network probe failed: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = env::args().skip(1).collect();

    match args.as_slice() {
        [flag] if flag == "--self-test" => run_self_test(),
        [flag, address] if flag == "--listen" => run_listener(address),
        [flag] if flag == "--help" || flag == "-h" => {
            print_help();
            Ok(())
        }
        [] => {
            print_help();
            Ok(())
        }
        _ => {
            print_help();
            Err(Box::new(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid arguments",
            )))
        }
    }
}

fn run_self_test() -> Result<(), Box<dyn Error>> {
    let mut runtime = NetworkRuntime::bind("127.0.0.1:0", 8)?;
    let destination = runtime.local_addr()?;
    let mut sender = UdpTransport::bind("127.0.0.1:0")?;

    sender.send_to(destination, SELF_TEST_PAYLOAD)?;

    match runtime.receive_once()? {
        ReceiveOutcome::Queued { bytes } => {
            println!("UDP receive: queued {bytes} bytes");
        }
        outcome => {
            return Err(Box::new(io::Error::new(
                io::ErrorKind::Other,
                format!("unexpected receive outcome: {outcome:?}"),
            )));
        }
    }

    let mut payload_verified = false;
    let processed = runtime.process_one(|source, payload| {
        println!("Packet source: {source}");
        println!("Packet payload length: {} bytes", payload.len());
        payload_verified = payload == SELF_TEST_PAYLOAD;
    });

    if !processed || !payload_verified {
        return Err(Box::new(io::Error::new(
            io::ErrorKind::InvalidData,
            "received payload did not match the self-test payload",
        )));
    }

    let stats = runtime.engine_stats();
    println!("Processed packets: {}", stats.processed);
    println!("Reused buffers: {}", stats.reused_buffers);
    println!(
        "Allocated payload buffer storage: {} bytes",
        runtime.buffer_storage_bytes()
    );
    println!("Stage 5 UDP runtime self-test passed.");
    Ok(())
}

fn run_listener(address: &str) -> Result<(), Box<dyn Error>> {
    let mut runtime = NetworkRuntime::bind(address, DEFAULT_CAPACITY)?;
    println!("UDP listener active at {}", runtime.local_addr()?);
    println!("Queue capacity: {} packets", runtime.queue_capacity());
    println!("Press Ctrl+C to stop.");

    loop {
        match runtime.receive_once()? {
            ReceiveOutcome::Queued { bytes } => {
                runtime.process_one(|source, payload| {
                    println!(
                        "Received {bytes} bytes from {source}; payload length: {}",
                        payload.len()
                    );
                });
            }
            ReceiveOutcome::TimedOut => {}
            ReceiveOutcome::QueueAtCapacity => {
                eprintln!("Packet queue is at capacity; incoming packet was not read.");
            }
            ReceiveOutcome::EmptyDatagram => {
                eprintln!("Ignored an empty UDP datagram.");
            }
            ReceiveOutcome::OversizedDatagram { received_bytes } => {
                eprintln!("Ignored oversized UDP datagram ({received_bytes} bytes).");
            }
        }
    }
}

fn print_help() {
    println!("Rove-RS Network Probe");
    println!("Usage:");
    println!("  network_probe.exe --self-test");
    println!("  network_probe.exe --listen <ip:port>");
    println!("  network_probe.exe --help");
    println!();
    println!("--self-test sends a local UDP datagram through NetworkRuntime.");
    println!("--listen explicitly binds the requested UDP address.");
}
