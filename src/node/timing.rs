//! Raft timing: etcd's `--heartbeat-interval` and `--election-timeout`.
//!
//! As in etcd, one Raft tick is one heartbeat interval, and the election timeout is a whole
//! number of ticks. The timers that depend on an election, such as the lease extension of a new
//! leader and the writer handoff, derive from these values.

use std::time::Duration;

use anyhow::{ensure, Result};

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
}
