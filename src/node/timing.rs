//! Raft timing: etcd's `--heartbeat-interval` and `--election-timeout`.
//!
//! As in etcd, one Raft tick is one heartbeat interval, and the election timeout is a whole
//! number of ticks. The timers that depend on an election, such as the lease extension of a new
//! leader and the writer handoff, derive from these values.

use std::time::Duration;

use anyhow::{ensure, Result};
use tokio::time::{Instant, Interval, MissedTickBehavior};

/// etcd's default `--heartbeat-interval`, in milliseconds.
pub const DEFAULT_HEARTBEAT_MS: u64 = 100;
/// etcd's default `--election-timeout`, in milliseconds.
pub const DEFAULT_ELECTION_MS: u64 = 1000;
/// etcd's upper bound of `--election-timeout`, in milliseconds.
const MAX_ELECTION_MS: u64 = 50_000;

/// Validated Raft timing of one member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftTiming {
    heartbeat_ms: u64,
    election_ms: u64,
}

impl Default for RaftTiming {
    fn default() -> Self {
        Self {
            heartbeat_ms: DEFAULT_HEARTBEAT_MS,
            election_ms: DEFAULT_ELECTION_MS,
        }
    }
}

impl RaftTiming {
    /// Check the values as etcd does: both positive, the election timeout at least five
    /// heartbeats and at most 50 s.
    pub fn new(heartbeat_ms: u64, election_ms: u64) -> Result<Self> {
        ensure!(
            heartbeat_ms > 0,
            "--heartbeat-interval must be >0 (set to {heartbeat_ms}ms)"
        );
        ensure!(
            election_ms > 0,
            "--election-timeout must be >0 (set to {election_ms}ms)"
        );
        ensure!(
            heartbeat_ms.saturating_mul(5) <= election_ms,
            "--election-timeout[{election_ms}ms] should be at least as 5 times as \
             --heartbeat-interval[{heartbeat_ms}ms]"
        );
        ensure!(
            election_ms <= MAX_ELECTION_MS,
            "--election-timeout[{election_ms}ms] is too long, and should be set less than \
             {MAX_ELECTION_MS}ms"
        );
        Ok(Self {
            heartbeat_ms,
            election_ms,
        })
    }

    /// The Raft tick, which is one heartbeat interval.
    pub fn tick(&self) -> Duration {
        Duration::from_millis(self.heartbeat_ms)
    }

    /// The timer that ticks Raft, as the `time.Ticker` of etcd's `raftNode`
    /// (server/etcdserver/raft.go). The first tick comes after a random part of one tick.
    ///
    /// Raft draws each randomized election timeout as a whole number of ticks, from
    /// `[election, 2 * election)`. Two followers whose ticks come at the same instant thus time
    /// out at the same instant when they draw the same value. Both campaign in one term and split
    /// the vote, and the next try comes one more timeout later. Members whose run loops start
    /// together would tick together for their whole life. The random start prevents this.
    pub(super) fn ticker(&self) -> Interval {
        let tick = self.tick();
        let offset = Duration::from_nanos(rand::random_range(0..tick.as_nanos() as u64));
        ticker(Instant::now() + offset, tick)
    }

    /// The election timeout in ticks, rounded down as etcd's `ElectionTicks`. At least five.
    pub fn election_ticks(&self) -> usize {
        (self.election_ms / self.heartbeat_ms) as usize
    }

    /// The shortest lease TTL that a grant receives, in seconds: etcd's `minTTL`, which is 1.5
    /// election ticks rounded down, times the heartbeat, rounded up to seconds. A shorter lease
    /// could expire during the election that follows a leader failure, before its client can
    /// reach the new leader. It is never below two seconds, the floor that apply keeps for log
    /// entries written before this setting; etcd grants one second when its minimum is one.
    pub fn min_lease_ttl(&self) -> i64 {
        let ms = (3 * self.election_ticks() as u64 / 2) * self.heartbeat_ms;
        (ms.div_ceil(1000) as i64).max(2)
    }
}

/// A timer with ticks at `start + k * period`. A tick that the run loop takes late does not move
/// the later ticks, and the ticks that it misses meanwhile are dropped, as with Go's
/// `time.Ticker`. So the phase of the random start stays. `MissedTickBehavior::Delay` would
/// restart the period at each late tick, and members that stall together would then tick
/// together. `Burst` would give the missed ticks at once, and these could end an election timer
/// or the check-quorum of a leader early.
fn ticker(start: Instant, period: Duration) -> Interval {
    let mut ticks = tokio::time::interval_at(start, period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_timing_matches_the_fixed_values() {
        let timing = RaftTiming::default();
        assert_eq!(timing, RaftTiming::new(100, 1000).unwrap());
        assert_eq!(timing.tick(), Duration::from_millis(100));
        assert_eq!(timing.election_ticks(), 10);
        assert_eq!(timing.min_lease_ttl(), 2);
    }

    #[test]
    fn derived_values_follow_the_flags() {
        let timing = RaftTiming::new(500, 5000).unwrap();
        assert_eq!(timing.tick(), Duration::from_millis(500));
        assert_eq!(timing.election_ticks(), 10);
        // 15 ticks of 500 ms.
        assert_eq!(timing.min_lease_ttl(), 8);

        // etcd rounds the election ticks down.
        let timing = RaftTiming::new(30, 1000).unwrap();
        assert_eq!(timing.election_ticks(), 33);
        // 49 ticks of 30 ms = 1.47 s.
        assert_eq!(timing.min_lease_ttl(), 2);

        // etcd would grant one second here; apply keeps two.
        assert_eq!(RaftTiming::new(50, 500).unwrap().min_lease_ttl(), 2);

        // The half tick is dropped before the rounding: 7 ticks of 1 s.
        assert_eq!(RaftTiming::new(1000, 5000).unwrap().min_lease_ttl(), 7);

        let timing = RaftTiming::new(100, 2500).unwrap();
        assert_eq!(timing.election_ticks(), 25);
        assert_eq!(timing.min_lease_ttl(), 4);

        let timing = RaftTiming::new(10_000, 50_000).unwrap();
        assert_eq!(timing.election_ticks(), 5);
        assert_eq!(timing.min_lease_ttl(), 70);
    }

    #[test]
    fn invalid_timing_is_rejected_as_etcd_does() {
        for (heartbeat, election, message) in [
            (0, 1000, "--heartbeat-interval must be >0"),
            (100, 0, "--election-timeout must be >0"),
            (100, 499, "at least as 5 times"),
            (u64::MAX, 1000, "at least as 5 times"),
            (100, 50_001, "is too long"),
        ] {
            let error = RaftTiming::new(heartbeat, election)
                .unwrap_err()
                .to_string();
            assert!(error.contains(message), "{heartbeat}/{election}: {error}");
        }
        RaftTiming::new(100, 500).unwrap();
        RaftTiming::new(100, 50_000).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn ticks_keep_their_phase_after_a_late_tick() {
        let period = Duration::from_millis(500);
        let start = Instant::now() + Duration::from_millis(170);
        let mut ticks = ticker(start, period);
        assert_eq!(ticks.tick().await, start);
        assert_eq!(Instant::now(), start);
        assert_eq!(ticks.tick().await, start + period);

        // The loop is busy for 200 ms over the third tick, as when it handles a heartbeat.
        tokio::time::advance(period + Duration::from_millis(200)).await;
        assert_eq!(ticks.tick().await, start + 2 * period);
        assert_eq!(
            Instant::now(),
            start + 2 * period + Duration::from_millis(200)
        );
        // The next tick comes on the grid, 300 ms after the late one, not 500 ms.
        assert_eq!(ticks.tick().await, start + 3 * period);
        assert_eq!(Instant::now(), start + 3 * period);

        // A stall of 2.2 periods misses two ticks. The loop gets one late tick, and the next one
        // comes on the grid again, so Raft sees no burst of ticks.
        tokio::time::advance(Duration::from_millis(2 * 500 + 200)).await;
        let late = Instant::now();
        assert_eq!(late, start + 5 * period + Duration::from_millis(200));
        assert_eq!(ticks.tick().await, start + 4 * period);
        assert_eq!(Instant::now(), late);
        assert_eq!(ticks.tick().await, start + 6 * period);
        assert_eq!(Instant::now(), start + 6 * period);
        assert_eq!(ticks.tick().await, start + 7 * period);
    }

    #[tokio::test(start_paused = true)]
    async fn first_tick_comes_within_one_tick() {
        let timing = RaftTiming::new(500, 3000).unwrap();
        let mut starts = std::collections::BTreeSet::new();
        for _ in 0..32 {
            let created = Instant::now();
            let mut ticks = timing.ticker();
            assert_eq!(ticks.missed_tick_behavior(), MissedTickBehavior::Skip);
            let first = ticks.tick().await;
            assert!(first - created < timing.tick(), "{:?}", first - created);
            assert_eq!(ticks.tick().await, first + timing.tick());
            starts.insert(first - created);
        }
        // 32 draws from 500 ms of nanoseconds are all different, unless the start is fixed.
        assert!(starts.len() > 1);
    }
}
