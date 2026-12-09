use std::net::SocketAddr;
use std::time::Duration;

use crate::roblox::crypto_decode::{dump_join_crypto, parse_net_stack_config, rupp_from_join};
use crate::roblox::join::obtain_join_script;
use crate::transport::proto_rupp::ProtoSession;
use crate::transport::quic_rbx::QuicError;

pub async fn probe_udmux(cookie: &str, place_id: u64) -> Result<(), String> {
    let (_ticket, info) = obtain_join_script(cookie, place_id)
        .await
        .map_err(|e| e.to_string())?;
    dump_join_crypto(&info);

    let udmux_ip = info.udmux_address.as_deref().ok_or("no Udmux")?;
    let udmux_port = info.udmux_port.ok_or("no Udmux port")?;
    let rcc_ip = info.machine_address.as_deref().ok_or("no MachineAddress")?;
    let rcc_port = info.net_stack_port.ok_or("no NetStackPort")?;
    let token = info.net_stack_token_value.as_deref().ok_or("no token")?;

    let rupp = rupp_from_join(token, rcc_ip, rcc_port).map_err(|e| e.to_string())?;
    let dest: SocketAddr = format!("{udmux_ip}:{udmux_port}")
        .parse()
        .map_err(|e: std::net::AddrParseError| e.to_string())?;

    let session = ProtoSession::bind("0.0.0.0:0", rupp, dest)
        .await
        .map_err(|e: QuicError| e.to_string())?;

    match session.run_handshake(udmux_ip, Duration::from_secs(8)).await {
        Ok(()) => eprintln!("[proto] handshake OK"),
        Err(e) => eprintln!("[proto] handshake: {e}"),
    }
    Ok(())
}
