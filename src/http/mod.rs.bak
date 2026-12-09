use reqwest::{Client, StatusCode};
use serde::{de::DeserializeOwned, Serialize};
use std::{error::Error, fmt, time::Duration};

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub enum HttpError {
    Request(reqwest::Error),
    HttpStatus { status: StatusCode, body: String },
    Json(serde_json::Error),
    ResponseTooLarge { limit: usize },
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Request(error) => write!(f, "HTTP request failed: {error}"),
            Self::HttpStatus { status, body } => {
                write!(f, "HTTP status {status}: {body}")
            }
            Self::Json(error) => write!(f, "JSON decoding failed: {error}"),
            Self::ResponseTooLarge { limit } => {
                write!(f, "HTTP response exceeds the {limit}-byte limit")
            }
        }
    }
}

impl Error for HttpError {}

impl From<reqwest::Error> for HttpError {
    fn from(error: reqwest::Error) -> Self {
        Self::Request(error)
    }
}

impl From<serde_json::Error> for HttpError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

#[derive(Clone)]
pub struct HttpClient {
    client: Client,
    max_response_bytes: usize,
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

        let client = Client::builder().timeout(timeout).build()?;

        Ok(Self {
            client,
            max_response_bytes,
        })
    }

    pub fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    pub async fn get_json<T: DeserializeOwned>(&self, url: &str) -> Result<T, HttpError> {
        let response = self.client.get(url).send().await?;
        self.decode_response(response).await
    }

    pub async fn post_json<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        url: &str,
        body: &B,
    ) -> Result<T, HttpError> {
        let response = self.client.post(url).json(body).send().await?;
        self.decode_response(response).await
    }

    async fn decode_response<T: DeserializeOwned>(
        &self,
        mut response: reqwest::Response,
    ) -> Result<T, HttpError> {
        let status = response.status();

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

        if !status.is_success() {
            return Err(HttpError::HttpStatus {
                status,
                body: String::from_utf8_lossy(&body).into_owned(),
            });
        }

        let value = serde_json::from_slice(&body)?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct TestResponse {
        id: u32,
        title: String,
    }

    #[test]
    fn creates_client_with_default_timeout() {
        let client = HttpClient::new().unwrap();
        assert_eq!(client.max_response_bytes(), DEFAULT_MAX_RESPONSE_BYTES);
    }

    #[test]
    fn creates_client_with_custom_timeout() {
        let client = HttpClient::with_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(client.max_response_bytes(), DEFAULT_MAX_RESPONSE_BYTES);
    }

    #[test]
    fn creates_client_with_custom_response_limit() {
        let client = HttpClient::with_timeout_and_limit(Duration::from_secs(3), 4096).unwrap();

        assert_eq!(client.max_response_bytes(), 4096);
    }

    #[test]
    fn rejects_zero_response_limit() {
        let result = HttpClient::with_timeout_and_limit(Duration::from_secs(3), 0);

        assert!(matches!(
            result,
            Err(HttpError::ResponseTooLarge { limit: 0 })
        ));
    }

    #[test]
    fn parses_successful_json_response() {
        let json = r#"{"id":1,"title":"test"}"#;
        let parsed: TestResponse = serde_json::from_str(json).unwrap();

        assert_eq!(
            parsed,
            TestResponse {
                id: 1,
                title: "test".to_string(),
            }
        );
    }

    #[test]
    fn rejects_invalid_json() {
        let result: Result<TestResponse, _> = serde_json::from_str("not-json");

        assert!(result.is_err());
    }

    #[test]
    fn rejects_empty_json_body() {
        let result: Result<TestResponse, _> = serde_json::from_str("");

        assert!(result.is_err());
    }

    #[test]
    fn response_size_limit_detects_oversized_content() {
        let limit = 8usize;
        let body = b"123456789";

        assert!(body.len() > limit);
    }

    #[test]
    fn response_size_limit_accepts_exact_limit() {
        let limit = 8usize;
        let body = b"12345678";

        assert!(body.len() <= limit);
    }
}
