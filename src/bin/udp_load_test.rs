// Stage 6: bounded-memory UDP loopback load test.
// This intentionally benchmarks the standard-library UDP receive path.
// It does not claim to benchmark PacketEngine until its exact runtime API is wired in.

use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const PACKET_COUNT: usize = 10_000;
const PAYLOAD_SIZE: usize = 128;
const RECEIVE_BUFFER_SIZE: usize = 1401;

fn main() -> io::Result<()> {
    let receiver = UdpSocket::bind("127.0.0.1:0")?;
    receiver.set_read_timeout(Some(Duration::from_secs(3)))?;
    let receiver_addr: SocketAddr = receiver.local_addr()?;

    let sender = UdpSocket::bind("127.0.0.1:0")?;
    let payload = [0x5Au8; PAYLOAD_SIZE];

    let (ready_tx, ready_rx) = mpsc::channel();
    let receiver_thread = thread::spawn(move || -> io::Result<(usize, usize, u128)> {
        let mut buffer = [0u8; RECEIVE_BUFFER_SIZE];
        ready_tx
            .send(())
            .expect("main thread dropped readiness channel");

        let started = Instant::now();
        let mut received = 0usize;
        let mut invalid = 0usize;

        while received < PACKET_COUNT {
            match receiver.recv_from(&mut buffer) {
                Ok((length, _source)) => {
                    if length != PAYLOAD_SIZE || buffer[..length] != [0x5Au8; PAYLOAD_SIZE] {
                        invalid += 1;
                    }
                    received += 1;
                }
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock
                        || error.kind() == io::ErrorKind::TimedOut =>
                {
                    break;
                }
                Err(error) => return Err(error),
            }
        }

        Ok((received, invalid, started.elapsed().as_micros()))
    });

    ready_rx.recv().expect("receiver failed to start");
    let send_started = Instant::now();
    let mut sent = 0usize;

    for _ in 0..PACKET_COUNT {
        match sender.send_to(&payload, receiver_addr) {
            Ok(PAYLOAD_SIZE) => sent += 1,
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
        }
    }
    let send_elapsed = send_started.elapsed();

    let (received, invalid, receive_micros) = receiver_thread
        .join()
        .map_err(|_| io::Error::new(io::ErrorKind::Other, "receiver thread panicked"))??;

    let lost = sent.saturating_sub(received);
    let buffer_storage = RECEIVE_BUFFER_SIZE;

    println!("========== UDP LOAD TEST ==========");
    println!("Destination: {}", receiver_addr);
    println!("Payload size: {} bytes", PAYLOAD_SIZE);
    println!("Send attempts: {}", PACKET_COUNT);
    println!("Sent successfully: {}", sent);
    println!("Received: {}", received);
    println!("Lost before receive: {}", lost);
    println!("Invalid payloads: {}", invalid);
    println!(
        "Send duration: {:.3} ms",
        send_elapsed.as_secs_f64() * 1000.0
    );
    println!("Receive duration: {:.3} ms", receive_micros as f64 / 1000.0);
    println!("Reusable receive-buffer storage: {} bytes", buffer_storage);
    println!("===================================");

    if invalid != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "payload validation failed",
        ));
    }

    if received == PACKET_COUNT {
        println!("UDP load test passed: all datagrams received.");
    } else {
        println!(
            "UDP load test completed with packet loss; this is a measurement, not a test failure."
        );
    }

    Ok(())
}
