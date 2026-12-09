use reqwest::{
    header::{HeaderMap, HeaderName, HeaderValue, COOKIE, REFERER, USER_AGENT},
    Client, Method, StatusCode,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{collections::HashMap, error::Error, fmt, time::Duration};

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 1024 * 1024;
pub const ROBLOX_USER_AGENT: &str = "Roblox/WinInet";

#[derive(Debug)]
pub enum HttpError {
    Request(reqwest::Error),
    HttpStatus { status: StatusCode, body: String },
    Json(serde_json::Error),
    ResponseTooLarge { limit: usize },
    Header(String),
    MissingHeader(String),
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Request(e) => write!(f, "HTTP request failed: {e}"),
            Self::HttpStatus { status, body } => write!(f, "HTTP status {status}: {body}"),
            Self::Json(e) => write!(f, "JSON decoding failed: {e}"),
            Self::ResponseTooLarge { limit } => {
                write!(f, "HTTP response exceeds the {limit}-byte limit")
            }
            Self::Header(msg) => write!(f, "Header error: {msg}"),
            Self::MissingHeader(name) => write!(f, "Missing response header: {name}"),
        }
    }
}

impl Error for HttpError {}
impl From<reqwest::Error> for HttpError {
    fn from(e: reqwest::Error) -> Self {
        Self::Request(e)
    }
}
impl From<serde_json::Error> for HttpError {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e)
    }
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: StatusCode,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        let lower = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&lower))
            .map(|(_, v)| v.as_str())
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub fn json<T: DeserializeOwned>(&self) -> Result<T, HttpError> {
        Ok(serde_json::from_slice(&self.body)?)
    }
}

#[derive(Clone)]
pub struct HttpClient {
    client: Client,
    max_response_bytes: usize,
    cookie: Option<String>,
    csrf_token: Option<String>,
}

impl HttpClient {
    pub fn new() -> Result<Self, HttpError> {
        Self::with_timeout_and_limit(DEFAULT_TIMEOUT, DEFAULT_MAX_RESPONSE_BYTES)
    }

    pub fn with_timeout(timeout: Duration) -> Result<Self, HttpError> {
        Self::with_timeout_and_limit(timeout, DEFAULT_MAX_RESPONSE_BYTES)
    }

    pub fn with_timeout_and_limit(
        timeout: Duration,
        max_response_bytes: usize,
    ) -> Result<Self, HttpError> {
        if max_response_bytes == 0 {
            return Err(HttpError::ResponseTooLarge { limit: 0 });
        }

        let client = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;

        Ok(Self {
            client,
            max_response_bytes,
            cookie: None,
            csrf_token: None,
        })
    }

    pub fn set_cookie(&mut self, cookie: impl Into<String>) {
        self.cookie = Some(cookie.into());
    }

    pub fn set_csrf(&mut self, token: impl Into<String>) {
        self.csrf_token = Some(token.into());
    }

    pub fn csrf(&self) -> Option<&str> {
        self.csrf_token.as_deref()
    }

    pub fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    fn build_headers(&self, extra: &[(&str, &str)]) -> Result<HeaderMap, HttpError> {
        let mut headers = HeaderMap::new();

        headers.insert(
            USER_AGENT,
            HeaderValue::from_static(ROBLOX_USER_AGENT),
        );

        if let Some(cookie) = &self.cookie {
            headers.insert(
                COOKIE,
                HeaderValue::from_str(cookie).map_err(|e| HttpError::Header(e.to_string()))?,
            );
        }

        if let Some(csrf) = &self.csrf_token {
            headers.insert(
                HeaderName::from_static("x-csrf-token"),
                HeaderValue::from_str(csrf).map_err(|e| HttpError::Header(e.to_string()))?,
            );
        }

        for (k, v) in extra {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| HttpError::Header(e.to_string()))?;
            let value =
                HeaderValue::from_str(v).map_err(|e| HttpError::Header(e.to_string()))?;
            headers.insert(name, value);
        }

        Ok(headers)
    }

    async fn execute(
        &self,
        method: Method,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Result<HttpResponse, HttpError> {
        let headers = self.build_headers(extra_headers)?;

        let mut builder = self.client.request(method, url).headers(headers);

        if let Some(bytes) = body {
            builder = builder
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(bytes.to_vec());
        }

        let response = builder.send().await?;
        self.capture(response).await
    }

    async fn capture(&self, mut response: reqwest::Response) -> Result<HttpResponse, HttpError> {
        let status = response.status();

        let mut headers = HashMap::new();
        for (k, v) in response.headers().iter() {
            if let Ok(val) = v.to_str() {
                headers.insert(k.as_str().to_string(), val.to_string());
            }
        }

        if let Some(length) = response.content_length() {
            if length > self.max_response_bytes as u64 {
                return Err(HttpError::ResponseTooLarge {
                    limit: self.max_response_bytes,
                });
            }
        }

        let mut body = Vec::with_capacity(
            response
                .content_length()
                .unwrap_or(0)
                .min(self.max_response_bytes as u64) as usize,
        );

        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > self.max_response_bytes.saturating_sub(body.len()) {
                return Err(HttpError::ResponseTooLarge {
                    limit: self.max_response_bytes,
                });
            }
            body.extend_from_slice(&chunk);
        }

        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }

    // --- public API ---

    pub async fn get_raw(
        &self,
        url: &str,
        extra_headers: &[(&str, &str)],
    ) -> Result<HttpResponse, HttpError> {
        self.execute(Method::GET, url, extra_headers, None).await
    }

    pub async fn post_raw(
        &self,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: Option<&[u8]>,
    ) -> Result<HttpResponse, HttpError> {
        self.execute(Method::POST, url, extra_headers, body).await
    }

    pub async fn get_json<T: DeserializeOwned>(&self, url: &str) -> Result<T, HttpError> {
        let resp = self.get_raw(url, &[]).await?;
        if !resp.status.is_success() {
            return Err(HttpError::HttpStatus {
                status: resp.status,
                body: resp.text(),
            });
        }
        resp.json()
    }

    pub async fn post_json<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        url: &str,
        body: &B,
    ) -> Result<T, HttpError> {
        let bytes = serde_json::to_vec(body)?;
        let resp = self.post_raw(url, &[], Some(&bytes)).await?;
        if !resp.status.is_success() {
            return Err(HttpError::HttpStatus {
                status: resp.status,
                body: resp.text(),
            });
        }
        resp.json()
    }

    /// Roblox auth-ticket flow (step 1 of MD).
    /// 1) POST empty → 403 + x-csrf-token
    /// 2) POST again with CSRF + RBXAuthenticationNegotiation → rbx-authentication-ticket
    pub async fn fetch_authentication_ticket(&mut self) -> Result<String, HttpError> {
        const URL: &str = "https://auth.roblox.com/v1/authentication-ticket/";

        // first call: expect 403, harvest CSRF
        let first = self
            .post_raw(
                URL,
                &[
                    ("Referer", "https://www.roblox.com/"),
                    ("Origin", "https://www.roblox.com"),
                    ("Content-Type", "application/json"),
                ],
                Some(b""),
            )
            .await?;

        eprintln!(
            "[auth] first status={} headers={:?}",
            first.status,
            first.headers.keys().collect::<Vec<_>>()
        );
        if let Some(csrf) = first.header("x-csrf-token") {
            eprintln!("[auth] csrf len={}", csrf.len());
            self.set_csrf(csrf.to_string());
        } else {
            eprintln!("[auth] no x-csrf-token, body={}", first.text());
            return Err(HttpError::MissingHeader("x-csrf-token".into()));
        }

        // second call with CSRF
        let second = self
            .post_raw(
                URL,
                &[
                    ("Referer", "https://www.roblox.com/"),
                    ("Origin", "https://www.roblox.com"),
                    ("RBXAuthenticationNegotiation", "1"),
                    ("Content-Type", "application/json"),
                ],
                Some(b""),
            )
            .await?;

        eprintln!(
            "[auth] second status={} headers={:?}",
            second.status,
            second.headers.keys().collect::<Vec<_>>()
        );
        if let Some(t) = second.header("rbx-authentication-ticket") {
            eprintln!("[auth] ticket len={}", t.len());
            return Ok(t.to_string());
        }
        // fallback: case variants
        for (k, v) in &second.headers {
            if k.eq_ignore_ascii_case("rbx-authentication-ticket") {
                eprintln!("[auth] ticket via fallback key={} len={}", k, v.len());
                return Ok(v.clone());
            }
        }
        eprintln!("[auth] second body={}", second.text());
        Err(HttpError::MissingHeader("rbx-authentication-ticket".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_client() {
        let c = HttpClient::new().unwrap();
        assert_eq!(c.max_response_bytes(), DEFAULT_MAX_RESPONSE_BYTES);
        assert!(c.csrf().is_none());
    }

    #[test]
    fn cookie_and_csrf_setters() {
        let mut c = HttpClient::new().unwrap();
        c.set_cookie(".ROBLOSECURITY=test");
        c.set_csrf("abc");
        assert_eq!(c.csrf(), Some("abc"));
    }
}

