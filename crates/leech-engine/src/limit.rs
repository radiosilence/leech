//! A rate limit shared by every connection of a torrent.

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A token bucket that may go into debt: each transfer of `n` bytes takes
/// `n` tokens and, when that leaves the bucket short, waits until the rate
/// has paid the shortfall back. Concurrent callers queue up behind each
/// other's debt, so the total stays at the rate.
#[derive(Debug)]
pub struct RateLimit {
    rate: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl RateLimit {
    /// At most `bytes_per_sec` on average, with bursts of a tenth of a
    /// second's worth (at least 64 KiB, so one block always fits).
    pub fn new(bytes_per_sec: u64) -> RateLimit {
        let rate = bytes_per_sec.max(1) as f64;
        let burst = (rate / 10.0).max(64.0 * 1024.0);
        RateLimit {
            rate,
            burst,
            state: Mutex::new((burst, Instant::now())),
        }
    }

    pub fn rate(&self) -> u64 {
        self.rate as u64
    }

    /// How long to wait before moving `n` bytes.
    fn take_now(&self, n: u64, now: Instant) -> Duration {
        let mut s = self.state.lock().unwrap();
        let (tokens, last) = *s;
        let tokens =
            (tokens + now.saturating_duration_since(last).as_secs_f64() * self.rate).min(self.burst) - n as f64;
        *s = (tokens, now);
        if tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(-tokens / self.rate)
        }
    }

    pub async fn take(&self, n: u64) {
        let wait = self.take_now(n, Instant::now());
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debt_is_paid_at_the_rate() {
        let l = RateLimit::new(1_000_000);
        let t = Instant::now();
        assert_eq!(l.take_now(100_000, t), Duration::ZERO);
        // A second's worth beyond the burst waits about a second.
        let w = l.take_now(1_000_000, t);
        assert!((w.as_secs_f64() - 1.0).abs() < 0.01, "{w:?}");
        // And the next caller waits behind it.
        let w = l.take_now(500_000, t);
        assert!((w.as_secs_f64() - 1.5).abs() < 0.01, "{w:?}");
        // Idle time refills, but only up to the burst.
        let later = t + Duration::from_secs(10);
        assert_eq!(l.take_now(100_000, later), Duration::ZERO);
    }
}
