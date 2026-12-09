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

                "--help" | "-h" => {}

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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        let config = Config::default();
        assert!(!config.diagnostics);
        assert_eq!(config.log_level, "info");
        assert_eq!(config.queue_capacity, 64);
        assert_eq!(config.bind_address, None);
        assert_eq!(config.run_for_seconds, None);
        assert_eq!(config.http_get_url, None);
    }

    #[test]
    fn diagnostics_flag_is_parsed() {
        let args = vec!["--diagnostics".to_string()];
        assert!(Config::from_args(&args).unwrap().diagnostics);
    }

    #[test]
    fn debug_flag_is_parsed() {
        let args = vec!["--debug".to_string()];
        assert_eq!(Config::from_args(&args).unwrap().log_level, "debug");
    }

    #[test]
    fn queue_capacity_is_parsed() {
        let args = vec!["--queue-capacity".to_string(), "128".to_string()];
        assert_eq!(Config::from_args(&args).unwrap().queue_capacity, 128);
    }

    #[test]
    fn queue_capacity_equals_syntax_is_parsed() {
        let args = vec!["--queue-capacity=32".to_string()];
        assert_eq!(Config::from_args(&args).unwrap().queue_capacity, 32);
    }

    #[test]
    fn minimum_capacity_is_allowed() {
        let args = vec!["--queue-capacity=1".to_string()];
        assert_eq!(Config::from_args(&args).unwrap().queue_capacity, 1);
    }

    #[test]
    fn maximum_capacity_is_allowed() {
        let args = vec![format!("--queue-capacity={MAX_QUEUE_CAPACITY}")];
        assert_eq!(
            Config::from_args(&args).unwrap().queue_capacity,
            MAX_QUEUE_CAPACITY
        );
    }

    #[test]
    fn zero_capacity_is_rejected() {
        let args = vec!["--queue-capacity=0".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn excessive_capacity_is_rejected() {
        let args = vec![format!("--queue-capacity={}", MAX_QUEUE_CAPACITY + 1)];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn invalid_capacity_is_rejected() {
        let args = vec!["--queue-capacity=abc".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn missing_capacity_is_rejected() {
        let args = vec!["--queue-capacity".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn bind_address_is_parsed() {
        let args = vec!["--bind".to_string(), "127.0.0.1:9000".to_string()];
        assert_eq!(
            Config::from_args(&args).unwrap().bind_address.as_deref(),
            Some("127.0.0.1:9000")
        );
    }

    #[test]
    fn bind_equals_syntax_is_parsed() {
        let args = vec!["--bind=127.0.0.1:9001".to_string()];
        assert_eq!(
            Config::from_args(&args).unwrap().bind_address.as_deref(),
            Some("127.0.0.1:9001")
        );
    }

    #[test]
    fn missing_bind_address_is_rejected() {
        let args = vec!["--bind".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn run_duration_is_parsed() {
        let args = vec!["--run-for-seconds".to_string(), "15".to_string()];
        assert_eq!(Config::from_args(&args).unwrap().run_for_seconds, Some(15));
    }

    #[test]
    fn run_duration_equals_syntax_is_parsed() {
        let args = vec!["--run-for-seconds=7".to_string()];
        assert_eq!(Config::from_args(&args).unwrap().run_for_seconds, Some(7));
    }

    #[test]
    fn zero_run_duration_is_rejected() {
        let args = vec!["--run-for-seconds=0".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn invalid_run_duration_is_rejected() {
        let args = vec!["--run-for-seconds=abc".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn missing_run_duration_is_rejected() {
        let args = vec!["--run-for-seconds".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn http_get_url_is_parsed() {
        let args = vec![
            "--http-get".to_string(),
            "https://example.com/data".to_string(),
        ];

        assert_eq!(
            Config::from_args(&args).unwrap().http_get_url.as_deref(),
            Some("https://example.com/data")
        );
    }

    #[test]
    fn http_get_equals_syntax_is_parsed() {
        let args = vec!["--http-get=https://example.com/data".to_string()];

        assert_eq!(
            Config::from_args(&args).unwrap().http_get_url.as_deref(),
            Some("https://example.com/data")
        );
    }

    #[test]
    fn missing_http_get_url_is_rejected() {
        let args = vec!["--http-get".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn empty_http_get_url_is_rejected() {
        let args = vec!["--http-get=".to_string()];
        assert!(Config::from_args(&args).is_err());
    }

    #[test]
    fn unknown_argument_is_rejected() {
        let args = vec!["--unknown".to_string()];
        assert!(Config::from_args(&args).is_err());
    }
}
