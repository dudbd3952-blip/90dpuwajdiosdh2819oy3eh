//! X25519 ephemeral keypair for ClientPublicKeyData (RakNetEarlyPublicKey v5 / QUIC).
use rand::rngs::OsRng;
use x25519_dalek::{PublicKey, StaticSecret};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde_json::{json, Value};

/// Generate one-shot X25519 pair and build the JSON blob Roblox expects.
/// Returns (client_public_key_data JSON, secret for later handshake).
pub fn generate_client_public_key_data() -> (Value, StaticSecret) {
    let secret = StaticSecret::random_from_rng(OsRng);
    let public = PublicKey::from(&secret);
    let pub_b64 = B64.encode(public.as_bytes());

    // Format observed in real clients (RakNetEarlyPublicKey v5 shape).
    // If your live joinScript expects a different layout we adjust after first real cookie run.
    let data = json!({
        "RakNetEarlyPublicKey": {
            "Version": 5,
            "PublicKey": pub_b64
        }
    });

    (data, secret)
}
