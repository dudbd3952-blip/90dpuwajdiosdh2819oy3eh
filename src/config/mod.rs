pub const DEFAULT_QUEUE_CAPACITY: usize = 64;
pub const MAX_QUEUE_CAPACITY: usize = 1024;

#[derive(Debug, Clone)]
pub struct Config {
    pub diagnostics: bool,
    pub log_level: String,
    pub queue_capacity: usize,
    pub bind_address: Option<String>,
    pub run_for_seconds: Option<u64>,
    pub http_get_url: Option<String>,
    // Roblox join
    pub roblox_cookie: Option<String>,
    pub place_id: Option<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            diagnostics: false,
            log_level: "info".to_string(),
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
            bind_address: None,
            run_for_seconds: None,
            http_get_url: None,
            roblox_cookie: None,
            place_id: None,
        }
    }
}

impl Config {
    pub fn from_args(args: &[String]) -> Result<Self, String> {
        let mut config = Self::default();
        let mut index = 0;

        while index < args.len() {
            let arg = args[index].as_str();

            match arg {
                "--diagnostics" => config.diagnostics = true,
                "--debug" => config.log_level = "debug".to_string(),

                "--queue-capacity" => {
                    index += 1;
                    let value = args
                        .get(index)
                        .ok_or_else(|| "--queue-capacity requires a value".to_string())?;
                    config.queue_capacity = Self::parse_queue_capacity(value)?;
                }

                "--bind" => {
                    index += 1;
                    let value = args
                        .get(index)
                        .ok_or_else(|| "--bind requires an address".to_string())?;
                    if value.trim().is_empty() {
                        return Err("--bind address cannot be empty".to_string());
                    }
                    config.bind_address = Some(value.clone());
                }

                "--http-get" => {
                    index += 1;
                    let value = args
                        .get(index)
                        .ok_or_else(|| "--http-get requires a URL".to_string())?;
                    if value.trim().is_empty() {
                        return Err("--http-get URL cannot be empty".to_string());
                    }
                    config.http_get_url = Some(value.clone());
                }

                "--run-for-seconds" => {
                    index += 1;
                    let value = args
                        .get(index)
                        .ok_or_else(|| "--run-for-seconds requires a value".to_string())?;
                    config.run_for_seconds = Some(Self::parse_run_duration(value)?);
                }

                "--cookie" => {
                    index += 1;
                    let value = args
                        .get(index)
                        .ok_or_else(|| "--cookie requires a value".to_string())?;
                    if value.trim().is_empty() {
                        return Err("--cookie cannot be empty".to_string());
                    }
                    config.roblox_cookie = Some(value.clone());
                }

                "--place-id" => {
                    index += 1;
                    let value = args
                        .get(index)
                        .ok_or_else(|| "--place-id requires a value".to_string())?;
                    config.place_id = Some(Self::parse_place_id(value)?);
                }

                "--help" | "-h" => {}
                "--probe" => {}

                value if value.starts_with("--queue-capacity=") => {
                    let value = &value["--queue-capacity=".len()..];
                    config.queue_capacity = Self::parse_queue_capacity(value)?;
                }
                value if value.starts_with("--bind=") => {
                    let value = &value["--bind=".len()..];
                    if value.trim().is_empty() {
                        return Err("--bind address cannot be empty".to_string());
                    }
                    config.bind_address = Some(value.to_string());
                }
                value if value.starts_with("--http-get=") => {
                    let value = &value["--http-get=".len()..];
                    if value.trim().is_empty() {
                        return Err("--http-get URL cannot be empty".to_string());
                    }
                    config.http_get_url = Some(value.to_string());
                }
                value if value.starts_with("--run-for-seconds=") => {
                    let value = &value["--run-for-seconds=".len()..];
                    config.run_for_seconds = Some(Self::parse_run_duration(value)?);
                }
                value if value.starts_with("--cookie=") => {
                    let value = &value["--cookie=".len()..];
                    if value.trim().is_empty() {
                        return Err("--cookie cannot be empty".to_string());
                    }
                    config.roblox_cookie = Some(value.to_string());
                }
                value if value.starts_with("--place-id=") => {
                    let value = &value["--place-id=".len()..];
                    config.place_id = Some(Self::parse_place_id(value)?);
                }

                unknown => return Err(format!("Unknown argument: {unknown}")),
            }

            index += 1;
        }

        Ok(config)
    }

    fn parse_queue_capacity(value: &str) -> Result<usize, String> {
        let capacity = value
            .parse::<usize>()
            .map_err(|_| format!("Invalid queue capacity: {value}"))?;
        if !(1..=MAX_QUEUE_CAPACITY).contains(&capacity) {
            return Err(format!(
                "Queue capacity must be between 1 and {}",
                MAX_QUEUE_CAPACITY
            ));
        }
        Ok(capacity)
    }

    fn parse_run_duration(value: &str) -> Result<u64, String> {
        let seconds = value
            .parse::<u64>()
            .map_err(|_| format!("Invalid run duration: {value}"))?;
        if seconds == 0 {
            return Err("Run duration must be at least 1 second".to_string());
        }
        Ok(seconds)
    }

    fn parse_place_id(value: &str) -> Result<u64, String> {
        value
            .parse::<u64>()
            .map_err(|_| format!("Invalid place-id: {value}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        let c = Config::default();
        assert!(c.roblox_cookie.is_none());
        assert!(c.place_id.is_none());
    }

    #[test]
    fn cookie_and_place_parsed() {
        let args = vec![
            "--cookie".to_string(),
            "_|WARNING:-DO-NOT-SHARE-THIS.--test".to_string(),
            "--place-id".to_string(),
            "1818".to_string(),
        ];
        let c = Config::from_args(&args).unwrap();
        assert!(c.roblox_cookie.as_ref().unwrap().contains("WARNING"));
        assert_eq!(c.place_id, Some(1818));
    }

    #[test]
    fn cookie_equals_syntax() {
        let args = vec!["--cookie=abc".to_string(), "--place-id=42".to_string()];
        let c = Config::from_args(&args).unwrap();
        assert_eq!(c.roblox_cookie.as_deref(), Some("abc"));
        assert_eq!(c.place_id, Some(42));
    }
}

