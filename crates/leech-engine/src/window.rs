//! How many requests one connection keeps outstanding, sized from what it
//! measures.
//!
//! A pipeline moving `rate` bytes a second over a round trip of `latency`
//! holds `rate × latency` bytes at once; keeping less requested caps the rate
//! below what the path carries. The rate is the most delivered in any
//! interval of a couple of round trips over the last second, so a window too
//! small to fill the path still measures what it does deliver, and a multiple
//! of that is asked for next: the window grows each round trip until the
//! rate stops growing, as in TCP's slow start, and shrinks within a second
//! when the rate falls.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Times the bytes in flight per measured rate × round trip. The round trip
/// is the shortest seen, of a request with empty queues; a busy path also
/// holds data in the sender's socket buffer and in queues along the way,
/// which the shortest round trip does not see. With a twofold margin, such
/// buffers keep the path short of full; fourfold covers them and leaves room
/// for the rate to grow into.
const GAIN: f64 = 4.0;
/// How far back the highest rate is remembered.
const RATE_MEMORY: Duration = Duration::from_secs(1);
/// Round trips a rate sample covers at least, so a burst of blocks that
/// queued behind a pause does not read as a huge rate.
const SAMPLE_ROUND_TRIPS: u32 = 2;
/// Shortest interval a rate sample covers.
const MIN_INTERVAL: Duration = Duration::from_millis(10);

pub(crate) struct Window {
    /// The shortest round trip seen. Later samples include time queued
    /// behind earlier requests, which grows with the window itself, so only
    /// the shortest measures the path. It is never raised again: a path that
    /// becomes slower leaves it too small, which shrinks the window, and the
    /// caller keeps a floor of its own for that.
    latency: Option<Duration>,
    /// Highest rate samples, newest last: (when, bytes per second).
    rates: VecDeque<(Instant, f64)>,
    /// Start of the current rate sample: the first request, then the end of
    /// the previous sample.
    interval_start: Option<Instant>,
    interval_bytes: u64,
}

impl Window {
    pub(crate) fn new() -> Window {
        Window {
            latency: None,
            rates: VecDeque::new(),
            interval_start: None,
            interval_bytes: 0,
        }
    }

    /// Records that requests were sent at `now`. `idle` says none were
    /// outstanding, so the time since the last delivery is not part of any
    /// rate sample.
    pub(crate) fn requested(&mut self, now: Instant, idle: bool) {
        if idle {
            self.interval_start = Some(now);
            self.interval_bytes = 0;
        } else {
            self.interval_start.get_or_insert(now);
        }
    }

    /// Records one request's round trip.
    pub(crate) fn latency(&mut self, sample: Duration) {
        if self.latency.is_none_or(|l| sample < l) {
            self.latency = Some(sample);
        }
    }

    /// Records `bytes` delivered at `now`.
    pub(crate) fn delivered(&mut self, now: Instant, bytes: u64) {
        let start = *self.interval_start.get_or_insert(now);
        self.interval_bytes += bytes;
        let elapsed = now.duration_since(start);
        if elapsed < (self.latency.unwrap_or_default() * SAMPLE_ROUND_TRIPS).max(MIN_INTERVAL) {
            return;
        }
        let rate = self.interval_bytes as f64 / elapsed.as_secs_f64();
        self.interval_start = Some(now);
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
    pub(crate) fn rate(&self, now: Instant) -> f64 {
        self.rates
            .iter()
            .find(|&&(t, _)| now.duration_since(t) <= RATE_MEMORY)
            .map_or(0.0, |&(_, r)| r)
    }

    /// Bytes to keep requested: `GAIN` times the measured rate × round trip,
    /// plus `floor`, and at most `cap`. Before anything is measured, `floor`.
    pub(crate) fn target(&self, now: Instant, floor: u64, cap: u64) -> u64 {
        let bdp = self.latency.map_or(0.0, |l| self.rate(now) * l.as_secs_f64());
        ((GAIN * bdp) as u64).saturating_add(floor).min(cap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);
    const FLOOR: u64 = 256 * 1024;
    const CAP: u64 = 64 << 20;

    /// Runs `rounds` round trips of `rtt` over a path of `rate` bytes a
    /// second, each delivering what the window allowed, and returns the
    /// window after them.
    fn run(w: &mut Window, t: &mut Instant, rounds: usize, rtt: Duration, rate: f64) -> f64 {
        let path = rate * rtt.as_secs_f64();
        let mut window = w.target(*t, FLOOR, CAP) as f64;
        for _ in 0..rounds {
            w.requested(*t, false);
            *t += rtt;
            w.latency(rtt);
            w.delivered(*t, window.min(path) as u64);
            window = w.target(*t, FLOOR, CAP) as f64;
        }
        window
    }

    #[test]
    fn grows_each_round_until_the_path_is_full_and_shrinks_after() {
        let mut t = Instant::now();
        let mut w = Window::new();
        assert_eq!(w.target(t, FLOOR, CAP), FLOOR);

        // A path of 100 MB/s and 20 ms holds 2 MB; the window covers it
        // within a handful of round trips.
        let path = 100e6 * 0.020;
        let window = run(&mut w, &mut t, 8, 20 * MS, 100e6);
        assert!(window >= 2.0 * path, "window {window} for a {path} byte path");
        assert!(
            window <= GAIN * path + FLOOR as f64,
            "window {window} for a {path} byte path"
        );

        // The rate drops to a tenth; within a second the window follows.
        let small = run(&mut w, &mut t, 60, 20 * MS, 10e6);
        assert!(small < GAIN * path / 5.0, "window {small} after the rate fell");
    }

    #[test]
    fn requests_queued_behind_the_window_do_not_count_as_the_path() {
        let mut w = Window::new();
        w.latency(10 * MS);
        w.latency(30 * MS);
        assert_eq!(w.latency, Some(10 * MS));
        w.latency(8 * MS);
        assert_eq!(w.latency, Some(8 * MS));
    }

    #[test]
    fn the_first_sample_starts_at_the_first_request() {
        // A connection idle for a while before it asks for anything does
        // not count the idle time against its first rate sample.
        let t0 = Instant::now();
        let mut w = Window::new();
        let asked = t0 + Duration::from_secs(5);
        w.requested(asked, true);
        w.latency(10 * MS);
        w.delivered(asked + 20 * MS, 1_000_000);
        assert!(
            (w.rate(asked + 20 * MS) - 50e6).abs() < 1e3,
            "{}",
            w.rate(asked + 20 * MS)
        );
    }

    #[test]
    fn an_idle_gap_is_not_part_of_a_sample() {
        let t0 = Instant::now();
        let mut w = Window::new();
        w.requested(t0, true);
        w.latency(10 * MS);
        w.delivered(t0 + 10 * MS, 100_000);
        // Nothing outstanding for a second; then a fresh burst.
        let later = t0 + Duration::from_secs(1);
        w.requested(later, true);
        w.delivered(later + 20 * MS, 1_000_000);
        assert!(
            (w.rate(later + 20 * MS) - 50e6).abs() < 1e3,
            "{}",
            w.rate(later + 20 * MS)
        );
    }

    #[test]
    fn old_rates_are_forgotten() {
        let t0 = Instant::now();
        let mut w = Window::new();
        w.requested(t0, true);
        w.latency(10 * MS);
        w.delivered(t0 + 20 * MS, 10 << 20);
        assert!(w.target(t0 + 20 * MS, 1000, u64::MAX) > 1000);
        assert_eq!(w.rate(t0 + 3 * RATE_MEMORY), 0.0);
        assert_eq!(w.target(t0 + 3 * RATE_MEMORY, 1000, u64::MAX), 1000);
    }
}
