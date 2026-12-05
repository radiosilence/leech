//! How much one connection keeps in flight, sized from what it measures.
//!
//! A pipeline moving `rate` bytes a second through a delay of `latency` holds
//! `rate × latency` bytes at once; keeping less in flight caps the rate below
//! what the path carries. Both the receiver's queue of requests and the
//! sender's disk reads are sized this way, with the latency each side sees:
//! the receiver's from a request to its block, the sender's from a request
//! taken up to its block being read.
//!
//! The rate is the most delivered in any interval of a couple of latencies
//! over the last second, so a window that is too small to fill the path
//! still measures what it does deliver, and a multiple of that is asked for
//! next: the window grows each round trip until the rate stops growing, as
//! in TCP's slow start, and shrinks within a second when the rate falls.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Times the bytes in flight per measured rate × latency. The receiver's
/// latency is the shortest seen, of a request with empty queues; a busy path
/// also holds data in the sender's socket buffer and in queues along the
/// way, which the shortest latency does not see. A twofold margin was found
/// to settle short of the link with such buffers in the path; fourfold also
/// leaves room for the rate to grow into.
const GAIN: f64 = 4.0;
/// How far back the highest rate is remembered.
const RATE_MEMORY: Duration = Duration::from_secs(1);
/// Latencies a rate sample covers at least, so a burst of blocks that
/// queued behind a pause does not read as a huge rate.
const SAMPLE_LATENCIES: u32 = 2;
/// Shortest interval a rate sample covers.
const MIN_INTERVAL: Duration = Duration::from_millis(10);
/// How long the shortest latency stands without being seen again before it
/// is measured afresh.
const LATENCY_MEMORY: Duration = Duration::from_secs(5);
/// Weight of each new sample in a typical latency.
const SMOOTHING: f64 = 0.125;

/// Which latency a window is sized by.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Latency {
    /// The shortest seen, re-measured every few seconds. For latencies that
    /// include time queued behind the window's own earlier requests, which
    /// grows with the window: only the shortest measures the path, and any
    /// average would grow the window without end.
    Shortest,
    /// A smoothed average, as TCP's SRTT. For latencies that do not grow
    /// with the window, such as a disk read.
    Typical,
}

pub(crate) struct Window {
    kind: Latency,
    latency: Option<Duration>,
    /// When the shortest latency was last seen.
    latency_seen: Instant,
    /// Highest rate samples, newest last: (when, bytes per second).
    rates: VecDeque<(Instant, f64)>,
    interval_start: Instant,
    interval_bytes: u64,
}

impl Window {
    pub(crate) fn new(kind: Latency, now: Instant) -> Window {
        Window {
            kind,
            latency: None,
            latency_seen: now,
            rates: VecDeque::new(),
            interval_start: now,
            interval_bytes: 0,
        }
    }

    /// Whether the shortest latency has gone unseen long enough that it may
    /// no longer hold: the path may have become slower. Until a request sent
    /// meanwhile with little ahead of it comes back, the window is held at
    /// its floor so that such requests exist and are not queued behind a
    /// full window, and the first one's latency replaces the old.
    pub(crate) fn probing(&self, now: Instant) -> bool {
        self.kind == Latency::Shortest
            && self.latency.is_some()
            && now.duration_since(self.latency_seen) > LATENCY_MEMORY
    }

    /// Records one latency sample. `clean` says the request was sent while
    /// probing with little ahead of it, so the sample measures the path.
    pub(crate) fn latency(&mut self, now: Instant, sample: Duration, clean: bool) {
        let Some(current) = self.latency else {
            self.latency = Some(sample);
            self.latency_seen = now;
            return;
        };
        match self.kind {
            Latency::Typical => {
                let s = current.as_secs_f64() + (sample.as_secs_f64() - current.as_secs_f64()) * SMOOTHING;
                self.latency = Some(Duration::from_secs_f64(s));
            }
            Latency::Shortest => {
                if sample <= current || (clean && self.probing(now)) {
                    self.latency = Some(sample);
                    self.latency_seen = now;
                } else if sample.as_secs_f64() <= current.as_secs_f64() * 1.1 {
                    // Seen again, near enough: the path has not slowed.
                    self.latency_seen = now;
                }
            }
        }
    }

    /// Records `bytes` delivered at `now`.
    pub(crate) fn delivered(&mut self, now: Instant, bytes: u64) {
        self.interval_bytes += bytes;
        let elapsed = now.duration_since(self.interval_start);
        if elapsed < (self.latency.unwrap_or_default() * SAMPLE_LATENCIES).max(MIN_INTERVAL) {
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
    pub(crate) fn rate(&self, now: Instant) -> f64 {
        self.rates
            .iter()
            .find(|&&(t, _)| now.duration_since(t) <= RATE_MEMORY)
            .map_or(0.0, |&(_, r)| r)
    }

    /// Bytes to keep in flight: `GAIN` times the measured rate × latency,
    /// plus `floor`, and at most `cap`. Before anything is measured, and
    /// while probing, `floor`.
    pub(crate) fn target(&self, now: Instant, floor: u64, cap: u64) -> u64 {
        let bdp = match self.latency {
            Some(l) if !self.probing(now) => self.rate(now) * l.as_secs_f64(),
            _ => 0.0,
        };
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
            let clean = w.probing(*t);
            *t += rtt;
            w.latency(*t, rtt, clean);
            w.delivered(*t, window.min(path) as u64);
            window = w.target(*t, FLOOR, CAP) as f64;
        }
        window
    }

    #[test]
    fn grows_each_round_until_the_path_is_full_and_shrinks_after() {
        let mut t = Instant::now();
        let mut w = Window::new(Latency::Shortest, t);
        assert_eq!(w.target(t, FLOOR, CAP), FLOOR);

        // A path of 100 MB/s and 20 ms holds 2 MB.
        let path = 100e6 * 0.020;
        let window = run(&mut w, &mut t, 12, 20 * MS, 100e6);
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
    fn a_slower_path_is_measured_again() {
        let mut t = Instant::now();
        let mut w = Window::new(Latency::Shortest, t);
        // 2 ms, then the path falls back to one of 60 ms at the same rate.
        run(&mut w, &mut t, 500, 2 * MS, 100e6);
        assert_eq!(w.latency, Some(2 * MS));
        let path = 100e6 * 0.060;
        let window = run(&mut w, &mut t, 200, 60 * MS, 100e6);
        assert_eq!(w.latency, Some(60 * MS));
        assert!(window >= 2.0 * path, "window {window} for a {path} byte path");
    }

    #[test]
    fn requests_queued_behind_the_window_do_not_count_as_the_path() {
        let t0 = Instant::now();
        let mut w = Window::new(Latency::Shortest, t0);
        w.latency(t0, 10 * MS, false);
        w.latency(t0 + MS, 30 * MS, false);
        assert_eq!(w.latency, Some(10 * MS));
        // Long after, a sample from a full window still does not replace it;
        // the window probes instead.
        let later = t0 + 2 * LATENCY_MEMORY;
        w.latency(later, 30 * MS, false);
        assert_eq!(w.latency, Some(10 * MS));
        assert!(w.probing(later));
        assert_eq!(w.target(later, FLOOR, CAP), FLOOR);
        w.latency(later, 12 * MS, true);
        assert_eq!(w.latency, Some(12 * MS));
        assert!(!w.probing(later));
    }

    #[test]
    fn a_typical_latency_is_not_pinned_by_one_fast_sample() {
        let t = Instant::now();
        let mut w = Window::new(Latency::Typical, t);
        w.latency(t, 5 * MS, false);
        w.latency(t, Duration::from_micros(10), false);
        for _ in 0..4 {
            w.latency(t, 5 * MS, false);
        }
        assert!(w.latency.unwrap() > 3 * MS, "{:?}", w.latency);
        assert!(!w.probing(t + 10 * LATENCY_MEMORY));
    }

    #[test]
    fn old_rates_are_forgotten() {
        let t0 = Instant::now();
        let mut w = Window::new(Latency::Shortest, t0);
        w.latency(t0, 10 * MS, false);
        w.delivered(t0 + 20 * MS, 10 << 20);
        assert!(w.target(t0 + 20 * MS, 1000, u64::MAX) > 1000);
        assert_eq!(w.rate(t0 + 3 * RATE_MEMORY), 0.0);
        assert_eq!(w.target(t0 + 3 * RATE_MEMORY, 1000, u64::MAX), 1000);
    }
}
