//! How much one connection keeps in flight, sized from what it measures.
//!
//! A pipeline moving `rate` bytes a second through a delay of `latency` holds
//! `rate × latency` bytes at once; keeping less in flight caps the rate below
//! what the path carries. Both the receiver's queue of requests and the
//! sender's disk reads are sized this way, with the latency each side sees:
//! the receiver's from a request to its block, the sender's from a request
//! taken up to its block being read.
//!
//! The rate is the most delivered in any interval of about one latency over
//! the last second, so a window that is too small to fill the path still
//! measures what it does deliver, and a multiple of that is asked for next:
//! the window grows each round trip until the rate stops growing, as in
//! TCP's slow start, and shrinks within a second when the rate falls.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Times the bytes in flight per measured rate × latency. The latency is the
/// shortest seen, of a request with empty queues; a busy path also holds
/// data in the sender's socket buffer and in queues along the way, which
/// the shortest latency does not see. A twofold margin was found to settle
/// short of the link with such buffers in the path; fourfold also leaves
/// room for the rate to grow into.
const GAIN: f64 = 4.0;
/// How far back the highest rate is remembered.
const RATE_MEMORY: Duration = Duration::from_secs(1);
/// Shortest interval a rate sample covers, so a burst of blocks arriving
/// together does not read as a huge rate.
const MIN_INTERVAL: Duration = Duration::from_millis(10);

pub(crate) struct Window {
    /// The shortest latency seen. Later samples include time queued behind
    /// earlier requests, which grows with the window itself, so only the
    /// minimum measures the path.
    latency: Option<Duration>,
    /// Highest rate samples, newest last: (when, bytes per second).
    rates: VecDeque<(Instant, f64)>,
    interval_start: Instant,
    interval_bytes: u64,
}

impl Window {
    pub(crate) fn new(now: Instant) -> Window {
        Window {
            latency: None,
            rates: VecDeque::new(),
            interval_start: now,
            interval_bytes: 0,
        }
    }

    /// Records one latency sample.
    pub(crate) fn latency(&mut self, sample: Duration) {
        if self.latency.is_none_or(|l| sample < l) {
            self.latency = Some(sample);
        }
    }

    /// Records `bytes` delivered at `now`.
    pub(crate) fn delivered(&mut self, now: Instant, bytes: u64) {
        self.interval_bytes += bytes;
        let elapsed = now.duration_since(self.interval_start);
        if elapsed < self.latency.unwrap_or_default().max(MIN_INTERVAL) {
            return;
        }
        let rate = self.interval_bytes as f64 / elapsed.as_secs_f64();
        self.interval_start = now;
        self.interval_bytes = 0;
        // A sample below a newer one can never be the maximum again.
        while self.rates.back().is_some_and(|&(_, r)| r <= rate) {
            self.rates.pop_back();
        }
        self.rates.push_back((now, rate));
        while self
            .rates
            .front()
            .is_some_and(|&(t, _)| now.duration_since(t) > RATE_MEMORY)
        {
            self.rates.pop_front();
        }
    }

    /// The highest delivery rate of the last second, in bytes per second.
    pub(crate) fn rate(&self) -> f64 {
        self.rates.front().map_or(0.0, |&(_, r)| r)
    }

    /// Bytes to keep in flight: `GAIN` times the measured rate × latency,
    /// plus `floor`, and at most `cap`. Before anything is measured, `floor`.
    pub(crate) fn target(&self, now: Instant, floor: u64, cap: u64) -> u64 {
        let fresh = self
            .rates
            .back()
            .is_some_and(|&(t, _)| now.duration_since(t) <= RATE_MEMORY);
        let bdp = match (self.latency, fresh) {
            (Some(l), true) => self.rate() * l.as_secs_f64(),
            _ => 0.0,
        };
        ((GAIN * bdp) as u64).saturating_add(floor).min(cap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn grows_each_round_until_the_path_is_full_and_shrinks_after() {
        let floor = 256 * 1024;
        let cap = 64 << 20;
        let t0 = Instant::now();
        let mut w = Window::new(t0);
        w.latency(20 * MS);
        assert_eq!(w.target(t0, floor, cap), floor);

        // A path of 100 MB/s and 20 ms: 2 MB in flight fills it. Each round
        // delivers what the window allowed, capped by the path.
        let path = 100e6 * 0.020;
        let mut window = w.target(t0, floor, cap) as f64;
        let mut t = t0;
        for _ in 0..10 {
            t += 20 * MS;
            w.delivered(t, window.min(path) as u64);
            window = w.target(t, floor, cap) as f64;
        }
        assert!(window >= 2.0 * path, "window {window} for a {path} byte path");
        assert!(
            window <= GAIN * path + floor as f64,
            "window {window} for a {path} byte path"
        );

        // The rate drops to a tenth; within a second the window follows.
        for _ in 0..60 {
            t += 20 * MS;
            w.delivered(t, (path / 10.0) as u64);
        }
        let small = w.target(t, floor, cap) as f64;
        assert!(small < GAIN * path / 5.0, "window {small} after the rate fell");
    }

    #[test]
    fn only_the_shortest_latency_counts() {
        let mut w = Window::new(Instant::now());
        w.latency(30 * MS);
        w.latency(10 * MS);
        w.latency(50 * MS);
        assert_eq!(w.latency, Some(10 * MS));
    }

    #[test]
    fn idle_connection_falls_back_to_the_floor() {
        let t0 = Instant::now();
        let mut w = Window::new(t0);
        w.latency(10 * MS);
        w.delivered(t0 + 20 * MS, 10 << 20);
        assert!(w.target(t0 + 20 * MS, 1000, u64::MAX) > 1000);
        assert_eq!(w.target(t0 + 5 * RATE_MEMORY, 1000, u64::MAX), 1000);
    }
}
