use std::time::{Duration, Instant};

pub struct Diagnostics {
    started_at: Instant,
}

impl Diagnostics {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
        }
    }

    pub fn uptime(&self) -> Duration {
        self.started_at.elapsed()
    }

    pub fn report(&self) {
        println!("========== ROVE DIAGNOSTICS ==========");
        println!("Uptime: {:.2?}", self.uptime());
        println!("Platform: {}", std::env::consts::OS);
        println!("Architecture: {}", std::env::consts::ARCH);
        println!("======================================");
    }
}

impl Default for Diagnostics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostics_uptime_is_available() {
        let diagnostics = Diagnostics::new();

        std::thread::sleep(Duration::from_millis(5));

        assert!(diagnostics.uptime() >= Duration::from_millis(5));
    }
}
