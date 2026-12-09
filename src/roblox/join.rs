//! Roblox web-join flow (MD Bước 1).
//! CSRF → authentication-ticket → join-game poll → joinScript.

use crate::http::{HttpClient, HttpError};
use super::crypto::generate_client_public_key_data;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use tokio::time::sleep;

const AUTH_TICKET_URL: &str = "https://auth.roblox.com/v1/authentication-ticket/";
const JOIN_GAME_URL: &str = "https://gamejoin.roblox.com/v1/join-game";
const POLL_INTERVAL: Duration = Duration::from_millis(1500);
const MAX_POLLS: u32 = 40;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JoinGameRequest {
    pub place_id: u64,
    pub is_teleport: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_public_key_data: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JoinGameResponse {
    pub status: i32,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub job_id: Option<String>,
    #[serde(default)]
    pub join_script: Option<Value>,
    #[serde(default)]
    pub join_script_url: Option<String>,
    #[serde(default)]
    pub authentication_ticket: Option<String>,
    #[serde(default)]
    pub queue_position: Option<i32>,
}

/// Important fields extracted from joinScript JSON.
#[derive(Debug, Clone, Default)]
pub struct JoinScriptInfo {
    pub udmux_address: Option<String>,
    pub udmux_port: Option<u16>,
    pub machine_address: Option<String>,
    pub net_stack_port: Option<u16>,
    pub net_stack_token_value: Option<String>,
    pub net_stack_config: Option<String>, // caps hex
    pub token_value: Option<String>,
    pub client_ticket: Option<String>,
    pub session_id: Option<String>,
    pub job_id: Option<String>,
    pub user_id: Option<u64>,
    pub user_name: Option<String>,
    pub rcc_version: Option<String>,
    pub raw: Value,
}

impl JoinScriptInfo {
    pub fn from_value(v: &Value) -> Self {
        let mut info = Self {
            raw: v.clone(),
            ..Default::default()
        };

        // UdmuxEndpoints[0]
        if let Some(arr) = v.get("UdmuxEndpoints").and_then(|x| x.as_array()) {
            if let Some(first) = arr.first() {
                info.udmux_address = first
                    .get("Address")
                    .and_then(|x| x.as_str())
                    .map(str::to_string);
                info.udmux_port = first
                    .get("Port")
                    .and_then(|x| x.as_u64())
                    .map(|p| p as u16);
            }
        }

        info.machine_address = v
            .get("MachineAddress")
            .and_then(|x| x.as_str())
            .map(str::to_string);
        info.net_stack_port = v
            .get("NetStackPort")
            .and_then(|x| x.as_u64())
            .map(|p| p as u16);
        info.net_stack_token_value = v
            .get("NetStackTokenValue")
            .and_then(|x| x.as_str())
            .map(str::to_string);
        info.net_stack_config = v
            .get("NetStackConfig")
            .and_then(|x| x.as_str())
            .map(str::to_string)
            .or_else(|| {
                v.get("NetStackConfig")
                    .and_then(|x| x.get("caps"))
                    .and_then(|x| x.as_str())
                    .map(str::to_string)
            });
        info.token_value = v
            .get("TokenValue")
            .and_then(|x| x.as_str())
            .map(str::to_string);
        info.client_ticket = v
            .get("ClientTicket")
            .and_then(|x| x.as_str())
            .map(str::to_string);
        info.session_id = v
            .get("SessionId")
            .and_then(|x| x.as_str())
            .map(str::to_string);
        info.job_id = v
            .get("GameId")
            .or_else(|| v.get("JobId"))
            .and_then(|x| x.as_str())
            .map(str::to_string);
        info.user_id = v.get("UserId").and_then(|x| x.as_u64());
        info.user_name = v
            .get("UserName")
            .and_then(|x| x.as_str())
            .map(str::to_string);
        info.rcc_version = v
            .get("RccVersion")
            .and_then(|x| x.as_str())
            .map(str::to_string);

        info
    }
}

#[derive(Debug)]
pub enum JoinError {
    Http(HttpError),
    Status { code: i32, message: String },
    Timeout,
    MissingJoinScript,
}

impl std::fmt::Display for JoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Http(e) => write!(f, "{e}"),
            Self::Status { code, message } => write!(f, "join status {code}: {message}"),
            Self::Timeout => write!(f, "join-game poll timed out"),
            Self::MissingJoinScript => write!(f, "joinScript missing in response"),
        }
    }
}

impl From<HttpError> for JoinError {
    fn from(e: HttpError) -> Self {
        Self::Http(e)
    }
}

/// Full Bước 1 entry point.
pub async fn obtain_join_script(
    cookie: &str,
    place_id: u64,
) -> Result<(String, JoinScriptInfo), JoinError> {
    let mut client = HttpClient::new()?;
    client.set_cookie(format!(".ROBLOSECURITY={cookie}"));

    // 1 + 2: CSRF + authentication ticket
    let auth_ticket = client.fetch_authentication_ticket().await?;

    // 3: poll join-game
    let body = JoinGameRequest {
        place_id,
        is_teleport: false,
        client_public_key_data: Some(generate_client_public_key_data().0),
    };
    let body_bytes = serde_json::to_vec(&body).map_err(HttpError::from)?;

    for _ in 0..MAX_POLLS {
        let resp = client
            .post_raw(
                JOIN_GAME_URL,
                &[
                    ("Referer", "https://www.roblox.com/"),
                    ("RBX-Authentication-Ticket", &auth_ticket),
                ],
                Some(&body_bytes),
            )
            .await?;

        // join-game can return 200 with status field, or non-200
        if !resp.status.is_success() && resp.status.as_u16() != 403 {
            // still try parse
        }

        let parsed: JoinGameResponse = resp.json().unwrap_or(JoinGameResponse {
            status: -1,
            message: Some(resp.text()),
            job_id: None,
            join_script: None,
            join_script_url: None,
            authentication_ticket: None,
            queue_position: None,
        });

        match parsed.status {
            // 0 waiting, 1 loading, 2 joining (some docs), success codes vary
            0 | 1 | 2 => {
                if let Some(js) = parsed.join_script {
                    let info = JoinScriptInfo::from_value(&js);
                    return Ok((auth_ticket, info));
                }
                // keep polling
            }
            // success with joinScript present
            _ if parsed.join_script.is_some() => {
                let js = parsed.join_script.unwrap();
                let info = JoinScriptInfo::from_value(&js);
                return Ok((auth_ticket, info));
            }
            code => {
                return Err(JoinError::Status {
                    code,
                    message: parsed.message.unwrap_or_default(),
                });
            }
        }

        sleep(POLL_INTERVAL).await;
    }

    Err(JoinError::Timeout)
}

