//! ReadIndex requests that other members forward to the leader.
//!
//! raft-rs starts one heartbeat round for each forwarded `MsgReadIndex`. Each member keeps one
//! batch in flight, so with `n` members the leader sends about `n * n` heartbeats per round of
//! reads. The leader instead holds a forwarded request until it starts its next own round,
//! which proves the leadership for every request that the round carries. The request arrived
//! before that round started, and the round's index is the commit index when the round started,
//! so the reply gives the requester the same guarantee as raft-rs's own round.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Forwarded requests that may wait on the leader. More fall back to raft-rs's own round.
pub(crate) const MAX_PEER_READS: usize = 1024;

/// A forwarded request waits at most this long. The requester sends it again.
const PEER_READ_TTL: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq)]
pub(in crate::node) struct PeerRead {
    pub from: u64,
    /// The requester's context, returned unchanged.
    pub context: Vec<u8>,
    /// The leader's term when the request arrived.
    pub term: u64,
    received: Instant,
}

/// The forwarded requests of one leader term.
#[derive(Default)]
pub(in crate::node) struct PeerReads {
    /// Requests that wait for the next round.
    waiting: Vec<PeerRead>,
    /// Requests that ride on a round, by the round's context id.
    riding: BTreeMap<u64, (Vec<PeerRead>, u8)>,
}

impl PeerReads {
    pub(in crate::node) fn len(&self) -> usize {
        self.waiting.len()
            + self
                .riding
                .values()
                .map(|(reads, _)| reads.len())
                .sum::<usize>()
    }

    /// Hold a forwarded request of `term`. Return false when the table is full; the caller then
    /// lets raft-rs answer it. A repeated request of the same requester and context is held once.
    pub(in crate::node) fn add(&mut self, from: u64, context: Vec<u8>, term: u64) -> bool {
        let same = |read: &PeerRead| read.from == from && read.context == context;
        if self.waiting.iter().any(same)
            || self
                .riding
                .values()
                .any(|(reads, _)| reads.iter().any(same))
        {
            return true;
        }
        if self.len() >= MAX_PEER_READS {
            return false;
        }
        self.waiting.push(PeerRead {
            from,
            context,
            term,
            received: Instant::now(),
        });
        true
    }

    /// True if some requests wait for a round.
    pub(in crate::node) fn has_waiting(&self) -> bool {
        !self.waiting.is_empty()
    }

    /// True if a round of forwarded requests waits for its proof.
    pub(in crate::node) fn in_flight(&self) -> bool {
        !self.riding.is_empty()
    }

    /// The waiting requests ride on the round `round`, which starts after they arrived.
    pub(in crate::node) fn board(&mut self, round: u64) {
        if self.waiting.is_empty() {
            return;
        }
        let reads = std::mem::take(&mut self.waiting);
        self.riding
            .entry(round)
            .or_insert((Vec::new(), 2))
            .0
            .extend(reads);
    }

    /// The round `round` proved the leadership in `term`. Return its requests of that term.
    pub(in crate::node) fn confirm(&mut self, round: u64, term: u64) -> Vec<PeerRead> {
        let Some((reads, _)) = self.riding.remove(&round) else {
            return Vec::new();
        };
        reads.into_iter().filter(|read| read.term == term).collect()
    }

    /// Count one tick for each round, and return the rounds without a proof after two ticks. The
    /// leader asks the quorum again with the same context: raft-rs drops a round before the leader
    /// commits in its term and keeps one pending round per context. A round keeps its requests
    /// until its proof, a term change, or their expiry, so a slow quorum still answers them.
    pub(in crate::node) fn tick(&mut self) -> Vec<u64> {
        let mut retry = Vec::new();
        for (round, (_, ticks)) in &mut self.riding {
            *ticks -= 1;
            if *ticks == 0 {
                retry.push(*round);
                *ticks = 2;
            }
        }
        retry
    }

    /// Drop the requests of another term, the requests that are too old, and all of them when
    /// this member does not lead. A requester whose request is dropped sends it again.
    pub(in crate::node) fn expire(&mut self, term: u64, leads: bool) {
        if !leads {
            *self = Self::default();
            return;
        }
        let now = Instant::now();
        let keep = |read: &PeerRead| {
            read.term == term && now.duration_since(read.received) <= PEER_READ_TTL
        };
        self.waiting.retain(keep);
        for (reads, _) in self.riding.values_mut() {
            reads.retain(keep);
        }
        self.riding.retain(|_, (reads, _)| !reads.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_round_carries_only_the_requests_that_arrived_before_it() {
        let mut reads = PeerReads::default();
        assert!(reads.add(2, b"a".to_vec(), 5));
        assert!(reads.add(3, b"b".to_vec(), 5));
        assert!(reads.add(2, b"a".to_vec(), 5), "a repeat is held once");
        assert_eq!(reads.len(), 2);
        reads.board(10);
        assert!(reads.add(4, b"c".to_vec(), 5));
        let first = reads.confirm(10, 5);
        assert_eq!(first.iter().map(|r| r.from).collect::<Vec<_>>(), vec![2, 3]);
        assert!(reads.has_waiting(), "a later request needs a later round");
        assert!(reads.confirm(10, 5).is_empty(), "a round confirms once");
        reads.board(11);
        assert_eq!(
            reads.confirm(11, 6),
            vec![],
            "a proof of another term answers nothing"
        );
    }

    #[test]
    fn a_slow_round_is_asked_again_and_its_late_proof_answers() {
        let mut reads = PeerReads::default();
        reads.add(2, b"a".to_vec(), 5);
        reads.board(10);
        assert!(reads.tick().is_empty());
        assert_eq!(reads.tick(), vec![10], "the leader asks the quorum again");
        assert!(reads.in_flight() && !reads.has_waiting());
        assert!(reads.tick().is_empty());
        // The proof comes three ticks after the round started.
        let answered = reads.confirm(10, 5);
        assert_eq!(answered.iter().map(|r| r.from).collect::<Vec<_>>(), vec![2]);
        reads.add(3, b"b".to_vec(), 5);
        reads.board(11);
        reads.expire(6, true);
        assert_eq!(reads.len(), 0);
        reads.add(2, b"a".to_vec(), 6);
        reads.expire(6, false);
        assert_eq!(reads.len(), 0);
    }

    #[test]
    fn a_full_table_refuses_a_new_request() {
        let mut reads = PeerReads::default();
        for i in 0..MAX_PEER_READS {
            assert!(reads.add(2, i.to_be_bytes().to_vec(), 1));
        }
        assert!(!reads.add(3, b"x".to_vec(), 1));
    }
}
