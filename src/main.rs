mod config;
mod diagnostics;
mod engine;
mod handler;
pub mod http;
mod network;
mod roblox;
pub mod runtime;
mod transport;

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

const SESSION_TIMEOUT: Duration = Duration::from_secs(30);

use config::Config;
use diagnostics::Diagnostics;
use engine::packet_engine::{PacketEngine, BUFFER_SIZE};
use handler::{encode_packet, MessageType, PacketHandler};
use network::NetworkStatus;
use runtime::{NetworkRuntime, ReceiveOutcome};
use transport::packet::MAX_PACKET_SIZE;

fn process_queued_packet(
    runtime: &mut NetworkRuntime,
    handler: &mut PacketHandler,
    network: &mut NetworkStatus,
) -> bool {
    let mut response = [0u8; MAX_PACKET_SIZE];
    let mut response_len = 0usize;
    let mut response_type = None;
    let mut response_destination = None;
    let mut disconnect_after_send = false;

    let processed = runtime.process_one(|source, payload| {
        if let Ok(packet) = handler.process(payload) {
            match packet.message_type {
                MessageType::Data => {
                    if network.refresh_activity(source) {
                        handler.record_data();
                    }
                }
                MessageType::Ping => {
                    if network.is_connected_peer(source) {
                        network.refresh_activity(source);
                    }

                    handler.record_ping();
                    response_type = Some(MessageType::Pong);
                    response_destination = Some(source);
                    response_len = encode_packet(MessageType::Pong, packet.payload, &mut response)
                        .unwrap_or(0);
                }
                MessageType::Pong => {
                    if network.is_connected_peer(source) {
                        network.refresh_activity(source);
                    }
                    handler.record_pong();
                }
                MessageType::Connect => {
                    handler.record_connect();

                    let accepted = if network.is_connected_peer(source) {
                        network.refresh_activity(source);
                        true
                    } else if network.state() == crate::network::NetworkState::Disconnected {
                        network.begin_connect(source).is_ok()
                            && network.mark_connected(source).is_ok()
                    } else {
                        false
                    };

                    if accepted {
                        response_type = Some(MessageType::ConnectAck);
                        response_destination = Some(source);
                        response_len =
                            encode_packet(MessageType::ConnectAck, packet.payload, &mut response)
                                .unwrap_or(0);
                    }
                }
                MessageType::ConnectAck => {
                    handler.record_connect_ack();
                    let _ = network.mark_connected(source);
                }
                MessageType::Disconnect => {
                    handler.record_disconnect();

                    if network.begin_disconnect(source).is_ok() {
                        response_type = Some(MessageType::DisconnectAck);
                        response_destination = Some(source);
                        response_len = encode_packet(
                            MessageType::DisconnectAck,
                            packet.payload,
                            &mut response,
                        )
                        .unwrap_or(0);
                        disconnect_after_send = true;
                    }
                }
                MessageType::DisconnectAck => {
                    handler.record_disconnect_ack();
                    let _ = network.finish_disconnect(source);
                }
            }
        }
    });

    if response_len > 0 {
        if let (Some(destination), Some(message_type)) = (response_destination, response_type) {
            if runtime
                .send_to(destination, &response[..response_len])
                .is_ok()
            {
                match message_type {
                    MessageType::Pong => handler.record_pong_response_sent(),
                    MessageType::DisconnectAck if disconnect_after_send => {
                        let _ = network.finish_disconnect(destination);
                    }
                    _ => {}
                }
            }
        }
    }

    processed
}

fn run_http_get(url: &str) -> Result<(), String> {
    println!("HTTP GET: {url}");

    let client = http::HttpClient::new()
        .map_err(|error| format!("Could not create HTTP client: {error}"))?;

    let runtime = tokio::runtime::Runtime::new()
        .map_err(|error| format!("Could not create async runtime: {error}"))?;

    let result = runtime.block_on(client.get_json::<serde_json::Value>(url));

    match result {
        Ok(json) => {
            let formatted = serde_json::to_string_pretty(&json)
                .map_err(|error| format!("Could not format JSON: {error}"))?;

            println!("HTTP request successful.");
            println!("Response JSON:");
            println!("{formatted}");
            Ok(())
        }
        Err(error) => Err(format!("HTTP request failed: {error}")),
    }
}


fn run_roblox_probe(cookie: &str, place_id: u64) -> Result<(), String> {
    println!("Roblox UDMUX probe: placeId={place_id}");
    let runtime = tokio::runtime::Runtime::new()
        .map_err(|e| format!("tokio runtime: {e}"))?;
    runtime.block_on(roblox::probe::probe_udmux(cookie, place_id))
}
fn run_roblox_join(cookie: &str, place_id: u64) -> Result<(), String> {
    println!("Roblox join: placeId={place_id}");

    let runtime = tokio::runtime::Runtime::new()
        .map_err(|e| format!("tokio runtime: {e}"))?;

    let result = runtime.block_on(roblox::join::obtain_join_script(cookie, place_id));

    match result {
        Ok((auth_ticket, info)) => {
            println!("authentication-ticket obtained (len={})", auth_ticket.len());
            println!("=== joinScript ===");
            if let Some(addr) = &info.udmux_address {
                println!("Udmux: {addr}:{}", info.udmux_port.unwrap_or(0));
            }
            if let Some(addr) = &info.machine_address {
                println!("RCC MachineAddress: {addr}");
            }
            if let Some(port) = info.net_stack_port {
                println!("NetStackPort: {port}");
            }
            if let Some(tok) = &info.net_stack_token_value {
                let preview = &tok[..tok.len().min(16)];
                println!("NetStackTokenValue: {preview}...");
            }
            if let Some(caps) = &info.net_stack_config {
                println!("NetStackConfig/caps: {caps}");
            }
            if let Some(t) = &info.token_value {
                let preview = &t[..t.len().min(16)];
                println!("TokenValue: {preview}...");
            }
            if let Some(ct) = &info.client_ticket {
                let preview = &ct[..ct.len().min(24)];
                println!("ClientTicket: {preview}...");
            }
            if let Some(sid) = &info.session_id {
                println!("SessionId: {sid}");
            }
            if let Some(jid) = &info.job_id {
                println!("JobId: {jid}");
            }
            if let Some(uid) = info.user_id {
                println!("UserId: {uid}");
            }
            if let Some(name) = &info.user_name {
                println!("UserName: {name}");
            }
            if let Some(ver) = &info.rcc_version {
                println!("RccVersion: {ver}");
            }
            crate::roblox::crypto_decode::dump_join_crypto(&info);
            if let Some(obj) = info.raw.as_object() {
                let keys: Vec<_> = obj.keys().collect();
                println!("(raw joinScript keys: {keys:?})");
            }
            Ok(())
        }
        Err(e) => Err(format!("join failed: {e}")),
    }
}

fn print_help() {
    println!("Rove-RS v{}", env!("CARGO_PKG_VERSION"));
    println!("Usage: rove-rs.exe [OPTIONS]");
    println!();
    println!("Options:");
    println!("  --diagnostics                 Print runtime diagnostics");
    println!("  --debug                       Enable debug log level");
    println!("  --queue-capacity <N>          Set packet queue capacity (1-1024)");
    println!("  --queue-capacity=<N>          Equivalent queue capacity syntax");
    println!("  --bind <IP:PORT>              Bind UDP listener");
    println!("  --bind=<IP:PORT>              Equivalent bind syntax");
    println!("  --http-get <URL>              Fetch JSON from an HTTP endpoint");
    println!("  --http-get=<URL>              Equivalent HTTP GET syntax");
    println!("  --run-for-seconds <N>         Stop after N seconds");
    println!("  --run-for-seconds=<N>         Equivalent duration syntax");
    println!("  --cookie <ROBLOSECURITY>      .ROBLOSECURITY cookie value");
    println!("  --place-id <ID>               PlaceId to join");
    println!("  --help, -h                    Show this help");
    println!();
    println!("Default queue capacity: 64 packets");
    println!("Without --bind, the program prints status and exits.");
    println!("With --bind and no duration, it runs until Ctrl+C.");
}

fn print_diagnostics(runtime: &NetworkRuntime, handler: &PacketHandler) {
    let stats = runtime.runtime_stats();
    let engine = runtime.engine_stats();

    println!();
    println!("=== Runtime statistics ===");
    println!("Receive calls: {}", stats.receive_calls);
    println!("Datagrams received: {}", stats.datagrams_received);
    println!("Bytes received: {}", stats.bytes_received);
    println!("Datagrams queued: {}", stats.datagrams_queued);
    println!("Receive timeouts: {}", stats.receive_timeouts);
    println!("Queue-at-capacity events: {}", stats.queue_at_capacity);
    println!("Empty datagrams: {}", stats.empty_datagrams);
    println!("Oversized datagrams: {}", stats.oversized_datagrams);
    println!("Receive errors: {}", stats.receive_errors);
    println!(
        "Allocated receive buffers: {}",
        stats.receive_buffers_allocated
    );
    println!("Reused receive buffers: {}", stats.receive_buffers_reused);
    println!("Packets processed: {}", engine.processed);
    println!("Packets dropped: {}", engine.dropped);
    let handler_stats = handler.stats();
    println!("Valid protocol packets: {}", handler_stats.accepted);
    println!("Rejected protocol packets: {}", handler_stats.rejected);
    println!("Data messages: {}", handler_stats.data_messages);
    println!("Ping messages: {}", handler_stats.ping_messages);
    println!("Pong messages received: {}", handler_stats.pong_messages);
    println!("Pong responses sent: {}", handler_stats.pong_responses_sent);
    println!("Connect messages: {}", handler_stats.connect_messages);
    println!(
        "Connect acknowledgements: {}",
        handler_stats.connect_ack_messages
    );
    println!("Disconnect messages: {}", handler_stats.disconnect_messages);
    println!(
        "Disconnect acknowledgements: {}",
        handler_stats.disconnect_ack_messages
    );
    println!("UDP datagrams sent: {}", stats.datagrams_sent);
    println!("UDP bytes sent: {}", stats.bytes_sent);
    println!("UDP send errors: {}", stats.send_errors);
    println!(
        "Processed payload bytes: {}",
        handler_stats.payload_bytes_processed
    );
    println!("Current queue length: {}", runtime.queue_len());
    println!("Current queued payload bytes: {}", runtime.queued_bytes());
    println!(
        "Payload buffer storage: {} bytes",
        runtime.buffer_storage_bytes()
    );
}

fn run_udp(
    config: &Config,
    diagnostics: &Diagnostics,
    network: &mut NetworkStatus,
    shutdown: &AtomicBool,
) -> Result<(), String> {
    let address = config
        .bind_address
        .as_deref()
        .ok_or_else(|| "Missing UDP bind address".to_string())?;

    let mut runtime = NetworkRuntime::bind(address, config.queue_capacity)
        .map_err(|error| format!("Could not bind UDP socket at {address}: {error}"))?;

    let local_address = runtime
        .local_addr()
        .map_err(|error| format!("Could not read local UDP address: {error}"))?;

    println!("UDP listener active at {local_address}");
    println!("Queue capacity: {}", runtime.queue_capacity());
    println!("Maximum packet payload: {MAX_PACKET_SIZE} bytes");
    println!(
        "Protocol: ROVE v1, header: 8 bytes, max payload: {} bytes",
        handler::MAX_PAYLOAD_SIZE
    );
    println!("Press Ctrl+C to stop.");

    if let Some(seconds) = config.run_for_seconds {
        println!("Scheduled runtime: {seconds} seconds");
    }

    let mut handler = PacketHandler::new();
    let deadline = config
        .run_for_seconds
        .map(|seconds| Instant::now() + Duration::from_secs(seconds));

    while !shutdown.load(Ordering::SeqCst) {
        if network.expire_if_inactive(SESSION_TIMEOUT) && config.log_level == "debug" {
            eprintln!("UDP session expired after 30 seconds of inactivity.");
        }

        if deadline.is_some_and(|end| Instant::now() >= end) {
            break;
        }

        while process_queued_packet(&mut runtime, &mut handler, network) {}

        if deadline.is_some_and(|end| Instant::now() >= end) {
            break;
        }

        match runtime.receive_once() {
            Ok(ReceiveOutcome::Queued { .. }) => {}
            Ok(ReceiveOutcome::TimedOut) => {}
            Ok(ReceiveOutcome::QueueAtCapacity) => {
                while process_queued_packet(&mut runtime, &mut handler, network) {}
            }
            Ok(ReceiveOutcome::EmptyDatagram) => {}
            Ok(ReceiveOutcome::OversizedDatagram { received_bytes }) => {
                if config.log_level == "debug" {
                    eprintln!("Ignored oversized UDP datagram: {received_bytes} bytes");
                }
            }
            Err(error) => {
                return Err(format!("UDP receive failed: {error}"));
            }
        }
    }

    while process_queued_packet(&mut runtime, &mut handler, network) {}

    if let Some(peer) = network.peer() {
        let _ = network.begin_disconnect(peer);
        let _ = network.finish_disconnect(peer);
    }

    runtime.shutdown();

    if shutdown.load(Ordering::SeqCst) {
        println!("Shutdown requested by Ctrl+C.");
    }

    println!("UDP runtime stopped.");
    println!("Final network state: {:?}", network.state());
    println!(
        "Session timeout disconnects: {}",
        network.session_timeouts()
    );
    if config.diagnostics {
        diagnostics.report();
        print_diagnostics(&runtime, &handler);
    }

    Ok(())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();

    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_help();
        return;
    }

    let config = match Config::from_args(&args) {
        Ok(config) => config,
        Err(error) => {
            eprintln!("Configuration error: {error}");
            eprintln!("Use --help to see supported options.");
            std::process::exit(2);
        }
    };

    let diagnostics = Diagnostics::new();
    let mut network = NetworkStatus::new();
    let engine = PacketEngine::new(config.queue_capacity);

    let maximum_buffer_storage = config.queue_capacity * BUFFER_SIZE;

    println!("Rove-RS v{}", env!("CARGO_PKG_VERSION"));
    println!("Log level: {}", config.log_level);
    println!("Network state: {:?}", network.state());
    println!("Packet Engine: initialized");
    println!("Packet queue capacity: {}", config.queue_capacity);
    println!("Maximum packet payload: {} bytes", MAX_PACKET_SIZE);
    println!("Packet buffer size: {} bytes", BUFFER_SIZE);
    println!(
        "Allocated packet buffer storage: {} bytes",
        engine.buffer_storage_bytes()
    );
    println!(
        "Maximum packet buffer storage: {} bytes",
        maximum_buffer_storage
    );

    if let Some(url) = config.http_get_url.as_deref() {
        if let Err(error) = run_http_get(url) {
            eprintln!("{error}");
            std::process::exit(1);
        }
    }

    let probe = std::env::args().any(|a| a == "--probe");
    if let (Some(cookie), Some(place_id)) = (config.roblox_cookie.as_deref(), config.place_id) {
        let result = if probe {
            run_roblox_probe(cookie, place_id)
        } else {
            run_roblox_join(cookie, place_id)
        };
        if let Err(error) = result {
            eprintln!("{error}");
            std::process::exit(1);
        }
    } else if config.roblox_cookie.is_some() || config.place_id.is_some() {
        eprintln!("Both --cookie and --place-id are required for Roblox join.");
        std::process::exit(2);
    }

    if config.bind_address.is_some() {
        let shutdown = Arc::new(AtomicBool::new(false));
        let signal_shutdown = Arc::clone(&shutdown);

        if let Err(error) = ctrlc::set_handler(move || {
            signal_shutdown.store(true, Ordering::SeqCst);
        }) {
            eprintln!("Could not install Ctrl+C handler: {error}");
            std::process::exit(1);
        }

        if let Err(error) = run_udp(&config, &diagnostics, &mut network, shutdown.as_ref()) {
            eprintln!("{error}");
            std::process::exit(1);
        }
    } else if config.diagnostics {
        diagnostics.report();
        let stats = engine.stats();
        println!("Queue length: {}", engine.queue_len());
        println!("Queued payload bytes: {}", engine.queued_bytes());
        println!("Accepted packets: {}", stats.accepted);
        println!("Processed packets: {}", stats.processed);
        println!("Dropped packets: {}", stats.dropped);
    }

    if config.bind_address.is_none() {
        println!("Shutdown complete.");
    }
}



