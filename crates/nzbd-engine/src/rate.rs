//! Global download-rate control and speed metering (ARCHITECTURE.md §8.5).
//!
//! The limiter is a token bucket with debt: connection tasks `debit(n)`
//! *after* each socket read; going negative delays the next read for
//! exactly the overdraft. This replaces NZBGet's cooperative
//! `Sleep(10ms)`-loop throttling — changing the limit takes effect on the
//! next read, and fairness falls out of per-task sleeping.
//!
//! Uses `tokio::time::Instant` throughout so tests can pause time.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use tokio::time::{Duration, Instant};

/// Burst allowance: how far ahead of the steady rate a refill may run.
const BURST_SECS: f64 = 0.25;
const MIN_BURST: f64 = 64.0 * 1024.0;

pub struct RateLimiter {
    /// bytes/sec; 0 = unlimited.
    rate: AtomicU64,
    bucket: Mutex<Bucket>,
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

impl RateLimiter {
    pub fn new(rate_bps: Option<u64>) -> RateLimiter {
        RateLimiter {
            rate: AtomicU64::new(rate_bps.unwrap_or(0)),
            bucket: Mutex::new(Bucket {
                tokens: 0.0,
                last: Instant::now(),
            }),
        }
    }

    pub fn set(&self, rate_bps: Option<u64>) {
        self.rate.store(rate_bps.unwrap_or(0), Ordering::Relaxed);
        let mut b = self.bucket.lock().unwrap();
        b.tokens = 0.0; // clean slate: new limit applies immediately
        b.last = Instant::now();
    }

    pub fn get(&self) -> Option<u64> {
        match self.rate.load(Ordering::Relaxed) {
            0 => None,
            r => Some(r),
        }
    }

    /// Charge `n` bytes just read; sleeps off any overdraft. Never blocks
    /// when unlimited.
    pub async fn debit(&self, n: usize) {
        let rate = self.rate.load(Ordering::Relaxed);
        if rate == 0 {
            return;
        }
        let rate_f = rate as f64;
        let wait = {
            let mut b = self.bucket.lock().unwrap();
            let now = Instant::now();
            let burst = (rate_f * BURST_SECS).max(MIN_BURST);
            b.tokens = (b.tokens + now.duration_since(b.last).as_secs_f64() * rate_f).min(burst);
            b.last = now;
            b.tokens -= n as f64;
            if b.tokens < 0.0 {
                Duration::from_secs_f64(-b.tokens / rate_f)
            } else {
                Duration::ZERO
            }
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

// ---------------------------------------------------------------------------
// Speed meter: ONE wire measurement, attributed twice, normalized by time
// ---------------------------------------------------------------------------
//
// Field report 2026-07-26: the header tile said 24.8 MiB/s while the row
// and the provider chip said 9.9 — all three claimed to be the same
// measurement. Two causes, both fixed here:
//
//   * The header used a 30 × 1 s ring average while rows/chips used a 5 s
//     EMA — two windows over the same counters routinely disagree around
//     bursts. There is now exactly one derivation: per-entity EMAs, and
//     the header is their sum.
//   * Every consumer assumed the owner tick ran at exactly 1 Hz and read
//     each drain as "one second of bytes". The tick loop does journal
//     fsync and snapshot saves; on a slow state volume a 2.5 s-late tick
//     counted 2.5 s of bytes as one second — every rate inflated by the
//     stall factor. Drains now carry their measured wall time and rates
//     are bytes ÷ that, so a delayed tick cannot lie.

/// One take of the attributed wire counters, stamped with the wall time
/// they accumulated over.
pub struct Drained {
    /// Measured seconds since the previous drain (never 0).
    pub secs: f64,
    /// Wire bytes per job over that window.
    pub per_job: std::collections::HashMap<u32, u64>,
    /// The same bytes, sliced per news server.
    pub per_server: std::collections::HashMap<u32, u64>,
}

pub struct SpeedMeter {
    total: AtomicU64,
    /// When the counters were last drained (tokio clock: test-pausable).
    last_drain: Mutex<Instant>,
    /// Wire bytes per job since the last drain. Fed at the one read site
    /// alongside the per-server slice, so the two attributions can never
    /// drift apart — they are literally the same bytes counted twice.
    per_job: Mutex<std::collections::HashMap<u32, u64>>,
    /// The same wire bytes, sliced per SERVER instead of per job.
    per_server: Mutex<std::collections::HashMap<u32, u64>>,
}

impl Default for SpeedMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl SpeedMeter {
    pub fn new() -> SpeedMeter {
        SpeedMeter {
            total: AtomicU64::new(0),
            last_drain: Mutex::new(Instant::now()),
            per_job: Mutex::new(std::collections::HashMap::new()),
            per_server: Mutex::new(std::collections::HashMap::new()),
        }
    }

    pub fn add(&self, n: u64) {
        self.total.fetch_add(n, Ordering::Relaxed);
    }

    /// [`SpeedMeter::add`] plus per-job and per-server attribution. The
    /// connection task knows both, so both are recorded at the one read
    /// site — there is no way for the numbers to drift apart.
    pub fn add_for(&self, job: u32, server: u32, n: u64) {
        self.add(n);
        *self.per_job.lock().unwrap().entry(job).or_insert(0) += n;
        *self.per_server.lock().unwrap().entry(server).or_insert(0) += n;
    }

    /// Take and reset the attributed counters, stamped with the wall time
    /// they cover. Called by the owner tick — nominally 1 Hz, but the
    /// stamp, not the nominal cadence, is what rates divide by.
    pub fn drain(&self) -> Drained {
        let per_job = std::mem::take(&mut *self.per_job.lock().unwrap());
        let per_server = std::mem::take(&mut *self.per_server.lock().unwrap());
        let mut last = self.last_drain.lock().unwrap();
        let now = Instant::now();
        let secs = now.duration_since(*last).as_secs_f64().max(1e-3);
        *last = now;
        Drained {
            secs,
            per_job,
            per_server,
        }
    }

    pub fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }
}

/// How much wire history a displayed rate averages over.
pub const WIRE_WINDOW_SECS: f64 = 5.0;

/// Per-entity wire rates (B/s) over a short sliding window of time-stamped
/// drains: bytes moved in the window ÷ the wall time the window covers.
///
/// This replaced a per-tick EMA (alpha 1/5). An EMA never reaches zero: when
/// a download ended, its rate decayed geometrically for a minute or more,
/// showing traffic that was not happening (field report 2026-12-06: "the
/// counter trickles down to zero … even though no data is being
/// downloaded"). A window is exact instead — an entity that moved no bytes
/// in the last [`WIRE_WINDOW_SECS`] has no rate at all, and one that moved
/// bytes shows their true average. Drains carry their measured duration, so
/// a late owner tick still cannot inflate a rate.
pub struct WireWindow {
    span: f64,
    drains: std::collections::VecDeque<Drained>,
}

impl Default for WireWindow {
    fn default() -> Self {
        Self::new(WIRE_WINDOW_SECS)
    }
}

impl WireWindow {
    pub fn new(span_secs: f64) -> WireWindow {
        WireWindow {
            span: span_secs.max(1e-3),
            drains: std::collections::VecDeque::new(),
        }
    }

    /// Add the newest drain and forget drains older than the window. The
    /// newest drain is always kept, so one long (late) tick still yields
    /// its own exact rate.
    pub fn push(&mut self, drained: Drained) {
        self.drains.push_back(drained);
        let mut covered: f64 = self.drains.iter().map(|d| d.secs).sum();
        while self.drains.len() > 1 {
            let oldest = self.drains.front().map_or(0.0, |d| d.secs);
            if covered - oldest < self.span {
                break;
            }
            covered -= oldest;
            self.drains.pop_front();
        }
    }

    fn rates(
        &self,
        pick: impl Fn(&Drained) -> &std::collections::HashMap<u32, u64>,
    ) -> std::collections::HashMap<u32, u64> {
        let secs = self.drains.iter().map(|d| d.secs).sum::<f64>().max(1e-3);
        let mut bytes = std::collections::HashMap::<u32, u64>::new();
        for d in &self.drains {
            for (id, n) in pick(d) {
                *bytes.entry(*id).or_insert(0) += n;
            }
        }
        bytes
            .into_iter()
            .filter(|(_, n)| *n > 0)
            .map(|(id, n)| (id, (n as f64 / secs) as u64))
            .collect()
    }

    /// B/s per job over the window. Jobs that moved nothing are absent.
    pub fn per_job(&self) -> std::collections::HashMap<u32, u64> {
        self.rates(|d| &d.per_job)
    }

    /// B/s per news server over the window — the same bytes as
    /// [`WireWindow::per_job`], sliced by provider.
    pub fn per_server(&self) -> std::collections::HashMap<u32, u64> {
        self.rates(|d| &d.per_server)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configured_rate_is_observable_and_zero_means_unlimited() {
        let limiter = RateLimiter::new(None);
        assert_eq!(limiter.get(), None);
        limiter.set(Some(12_345));
        assert_eq!(limiter.get(), Some(12_345));
        limiter.set(Some(0));
        assert_eq!(limiter.get(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn limiter_paces_to_the_configured_rate() {
        let lim = RateLimiter::new(Some(1000)); // 1000 B/s
        let start = Instant::now();
        for _ in 0..4 {
            lim.debit(1000).await;
        }
        let elapsed = start.elapsed().as_secs_f64();
        assert!(
            (3.5..=4.6).contains(&elapsed),
            "4×1000B at 1000B/s should take ~4 s, took {elapsed:.2}s"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unlimited_never_waits() {
        let lim = RateLimiter::new(None);
        let start = Instant::now();
        for _ in 0..100 {
            lim.debit(1 << 20).await;
        }
        assert!(start.elapsed() < Duration::from_millis(1));
    }

    #[tokio::test(start_paused = true)]
    async fn rate_change_applies_immediately() {
        let lim = RateLimiter::new(Some(10)); // crawl
        lim.debit(10_000).await; // builds debt, sleeps it off virtually
        lim.set(None);
        let start = Instant::now();
        lim.debit(1 << 20).await;
        assert!(start.elapsed() < Duration::from_millis(1));
    }

    #[tokio::test(start_paused = true)]
    async fn drain_stamps_measured_time_so_a_late_tick_cannot_inflate() {
        let m = SpeedMeter::new();
        tokio::time::advance(Duration::from_secs(1)).await;
        m.add_for(1, 0, 1000);
        let d = m.drain();
        assert!((d.secs - 1.0).abs() < 0.05, "punctual drain: ~1 s");
        assert_eq!(d.per_job[&1], 1000);

        // The stalled-owner case: 2.5 s pass before the next drain and
        // 2500 bytes land. Normalized, that is still 1000 B/s — the old
        // code read it as 2500 B/s (the header showing 24.8 MiB/s while
        // the wire moved at 9.9).
        tokio::time::advance(Duration::from_millis(2500)).await;
        m.add_for(1, 0, 2500);
        let d = m.drain();
        assert!((d.secs - 2.5).abs() < 0.05, "late drain: ~2.5 s");
        let bps = d.per_job[&1] as f64 / d.secs;
        assert!(
            (bps - 1000.0).abs() < 5.0,
            "normalized rate stays true: {bps}"
        );
    }

    #[test]
    fn attribution_partitions_the_same_bytes() {
        let m = SpeedMeter::new();
        m.add_for(1, 10, 700);
        m.add_for(1, 11, 300);
        m.add_for(2, 10, 500);
        let d = m.drain();
        let jobs: u64 = d.per_job.values().sum();
        let servers: u64 = d.per_server.values().sum();
        assert_eq!(jobs, 1500, "per-job slices cover every byte");
        assert_eq!(servers, 1500, "per-server slices cover the same bytes");
        assert_eq!(m.total(), 1500, "session total agrees");
        assert_eq!(d.per_server[&10], 1200);
        assert_eq!(d.per_server[&11], 300);
    }

    fn drain(secs: f64, job: &[(u32, u64)], server: &[(u32, u64)]) -> Drained {
        Drained {
            secs,
            per_job: job.iter().copied().collect(),
            per_server: server.iter().copied().collect(),
        }
    }

    #[test]
    fn window_rate_is_exact_at_any_cadence() {
        // 1000 B/s as punctual 1 s drains…
        let mut punctual = WireWindow::default();
        for _ in 0..10 {
            punctual.push(drain(1.0, &[(1, 1000)], &[(7, 1000)]));
        }
        // …and as delayed 2.5 s drains.
        let mut late = WireWindow::default();
        for _ in 0..10 {
            late.push(drain(2.5, &[(1, 2500)], &[(7, 2500)]));
        }
        assert_eq!(punctual.per_job()[&1], 1000);
        assert_eq!(late.per_job()[&1], 1000);
        assert_eq!(punctual.per_server()[&7], 1000);
        // The very first drain already reports the true rate (the EMA
        // started at a fifth of it and climbed).
        let mut first = WireWindow::default();
        first.push(drain(1.0, &[(1, 1000)], &[]));
        assert_eq!(first.per_job()[&1], 1000);
    }

    #[test]
    fn rate_is_zero_once_the_window_passes_without_traffic() {
        let mut w = WireWindow::default();
        for _ in 0..30 {
            w.push(drain(1.0, &[(1, 50_000_000)], &[(7, 50_000_000)]));
        }
        // Traffic stops. Within the window the average falls…
        for _ in 0..4 {
            w.push(drain(1.0, &[], &[]));
        }
        assert!(w.per_job()[&1] < 50_000_000);
        // …and once a full window has passed with no bytes there is no
        // rate at all — not a geometric tail that takes a minute to fade.
        w.push(drain(1.0, &[], &[]));
        assert!(w.per_job().is_empty(), "{:?}", w.per_job());
        assert!(w.per_server().is_empty(), "{:?}", w.per_server());
    }

    #[test]
    fn job_and_server_slices_sum_to_the_same_rate() {
        let mut w = WireWindow::default();
        w.push(drain(1.0, &[(1, 600), (2, 400)], &[(7, 700), (8, 300)]));
        w.push(drain(1.0, &[(1, 1000)], &[(7, 1000)]));
        let jobs: u64 = w.per_job().values().sum();
        let servers: u64 = w.per_server().values().sum();
        assert_eq!(jobs, servers);
        assert_eq!(jobs, 1000);
    }
}
