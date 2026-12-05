//! A rate limit shared by every connection of a torrent.

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A token bucket. Blocks read off a connection are counted as they
/// arrive ([`RateLimit::reserve`]), which may leave the bucket in debt for
/// the reader to wait out; blocks to send wait until the bucket holds them
/// ([`RateLimit::take`]), so queued uploads never stack up debt that every
/// later transfer would have to wait behind.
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

    fn refill(&self, s: &mut (f64, Instant), now: Instant) {
        let (tokens, last) = *s;
        *s = (
            (tokens + now.saturating_duration_since(last).as_secs_f64() * self.rate).min(self.burst),
            now,
        );
    }

    /// Counts `n` bytes against the limit at once, and says how long to
    /// wait before moving more.
    pub fn reserve(&self, n: u64) -> Duration {
        self.reserve_at(n, Instant::now())
    }

    fn reserve_at(&self, n: u64, now: Instant) -> Duration {
        let mut s = self.state.lock().unwrap();
        self.refill(&mut s, now);
        s.0 -= n as f64;
        if s.0 >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(-s.0 / self.rate)
        }
    }

    /// Takes `n` bytes if the bucket holds them, or says how long until it
    /// might.
    fn try_take(&self, n: u64, now: Instant) -> Option<Duration> {
        let mut s = self.state.lock().unwrap();
        self.refill(&mut s, now);
        let need = (n as f64).min(self.burst);
        if s.0 >= need {
            s.0 -= n as f64;
            None
        } else {
            Some(Duration::from_secs_f64((need - s.0) / self.rate).max(Duration::from_millis(1)))
        }
    }

    /// Waits until `n` bytes may be moved, then counts them.
    pub async fn take(&self, n: u64) {
        while let Some(wait) = self.try_take(n, Instant::now()) {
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
        assert_eq!(l.reserve_at(100_000, t), Duration::ZERO);
        // A second's worth beyond the burst waits about a second.
        let w = l.reserve_at(1_000_000, t);
        assert!((w.as_secs_f64() - 1.0).abs() < 0.01, "{w:?}");
        // And the next caller waits behind it.
        let w = l.reserve_at(500_000, t);
        assert!((w.as_secs_f64() - 1.5).abs() < 0.01, "{w:?}");
        // Idle time refills, but only up to the burst.
        let later = t + Duration::from_secs(10);
        assert_eq!(l.reserve_at(100_000, later), Duration::ZERO);
    }

    #[test]
    fn takers_do_not_stack_debt() {
        let l = RateLimit::new(20_000);
        let t = Instant::now();
        // The burst holds four 16 KiB blocks; the fifth waits for one
        // block's worth, however many others are also waiting.
        for _ in 0..4 {
            assert_eq!(l.try_take(16384, t), None);
        }
        for _ in 0..60 {
            let w = l.try_take(16384, t).unwrap();
            assert!(w.as_secs_f64() < 1.0, "{w:?}");
        }
        let later = t + Duration::from_secs(1);
        assert_eq!(l.try_take(16384, later), None);
    }
}
