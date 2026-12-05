//! The committed-entry tail that a member serves to observers. See "Observers" in
//! `docs/architecture.md`.
//!
//! An observer is not in the Raft configuration, so the leader sends it nothing. It pulls the
//! committed entries from a member instead, over the peer route `TAIL_ROUTE`. Each member that
//! allows observers (`--max-observers` above zero) keeps the entries it submits to apply in a
//! bounded ring. Those entries are committed, so the ring of any member serves the same entries
//! at the same indexes as the leader's log. An observer starts from an announced checkpoint and
//! asks for the entries above its row. When they have left the ring, the route answers `Gone`
//! and the observer waits for a newer checkpoint.
//!
//! The ring takes the committed entries of each Raft Ready, where apply learns the committed
//! index, not from raft-engine, so serving a tail never reads the log on disk.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use raft::eraftpb::Entry;
use tokio::sync::watch;

/// The peer route of the tail.
pub(crate) const TAIL_ROUTE: &str = "/raft/tail";
/// The most entry bytes in one tail reply.
pub(crate) const REPLY_BYTES: usize = 4 << 20;
/// The default size of the ring.
pub const DEFAULT_RING_BYTES: usize = 64 << 20;

/// The reply to a tail request.
#[derive(Debug, PartialEq)]
pub(crate) enum Tail {
    /// Committed entries from the requested index on, in order, and the term of the entry just
    /// before the first one (the Raft prefix check of the receiver). Empty when the member has
    /// no entry at that index yet.
    Entries { prev_term: u64, entries: Vec<Entry> },
    /// The member cannot serve the requested index: it is at or below the floor. `first` is the
    /// lowest index it can serve.
    Gone { first: u64 },
}

/// A run of consecutive committed entries above `floor`. The member cannot serve an index at or
/// below the floor: it dropped it to stay in budget, or never had it (it started or installed a
/// snapshot there).
#[derive(Default)]
struct Ring {
    floor: u64,
    /// The term of the entry at `floor`.
    floor_term: u64,
    entries: VecDeque<Entry>,
    /// The charge of `entries`, as the log cache charges an entry (`cache::charge`).
    bytes: usize,
}

impl Ring {
    /// The lowest index that a reply can start at. The first entry above a floor of unknown
    /// term (after a gap) has no term to send for the receiver's prefix check.
    fn first_servable(&self) -> u64 {
        if self.floor > 0 && self.floor_term == 0 {
            self.floor + 2
        } else {
            self.floor + 1
        }
    }

    fn last(&self) -> u64 {
        self.entries.back().map_or(self.floor, |entry| entry.index)
    }

    /// Serve nothing at or below `index`, whose term is `term`.
    fn raise_floor(&mut self, index: u64, term: u64) {
        while self
            .entries
            .front()
            .is_some_and(|entry| entry.index <= index)
        {
            let entry = self.entries.pop_front().unwrap();
            self.bytes -= super::cache::charge(&entry);
        }
        if self
            .entries
            .front()
            .is_some_and(|entry| entry.index != index + 1)
        {
            self.entries.clear();
            self.bytes = 0;
        }
        if index > self.floor {
            self.floor = index;
            self.floor_term = term;
        }
    }
}

/// The ring of one member, shared between the node, which appends, and the peer route, which
/// reads.
pub(crate) struct TailSource {
    ring: Mutex<Ring>,
    budget: usize,
    /// The highest index that a request can be answered about: the last entry, or the floor. A
    /// waiting request wakes on a change.
    last: watch::Sender<u64>,
    /// The leader and the term that this member knows, sent with each reply, so an observer
    /// knows where to forward writes and ReadIndex requests. Zero when unknown.
    leader: AtomicU64,
    term: AtomicU64,
    /// The observers, the Raft members, and the removed observers of this member's applied
    /// membership. Only observers get entries or a record.
    observers: Mutex<[std::collections::BTreeSet<u64>; 3]>,
}

impl TailSource {
    /// A ring that holds no entry yet and serves nothing at or below `floor`, the index that the
    /// member recovered to, whose term is `floor_term`.
    pub(crate) fn new(budget: usize, floor: u64, floor_term: u64) -> Self {
        Self {
            ring: Mutex::new(Ring {
                floor,
                floor_term,
                ..Ring::default()
            }),
            budget,
            last: watch::channel(floor).0,
            leader: AtomicU64::new(0),
            term: AtomicU64::new(0),
            observers: Mutex::default(),
        }
    }

    /// Record the observers, the Raft members, and the removed observers of the applied
    /// membership.
    pub(crate) fn set_membership(&self, members: &crate::cluster::Store) {
        *self.observers.lock().unwrap() = [
            members.observers.keys().copied().collect(),
            members.members.keys().copied().collect(),
            members.removed_observers.clone(),
        ];
    }

    /// Whether `id` is an observer of the applied membership.
    pub(crate) fn serves(&self, id: u64) -> bool {
        self.observers.lock().unwrap()[0].contains(&id)
    }

    /// Whether `id` is in the Raft configuration of the applied membership.
    pub(crate) fn is_member(&self, id: u64) -> bool {
        self.observers.lock().unwrap()[1].contains(&id)
    }

    /// Whether `id` is a removed observer of the applied membership.
    pub(crate) fn removed(&self, id: u64) -> bool {
        self.observers.lock().unwrap()[2].contains(&id)
    }

    /// Record the leader and the term that this member knows.
    pub(crate) fn set_leader(&self, leader: u64, term: u64) {
        self.leader.store(leader, Ordering::Relaxed);
        self.term.store(term, Ordering::Relaxed);
    }

    /// The leader and the term that this member knows.
    pub(crate) fn leader(&self) -> (u64, u64) {
        (
            self.leader.load(Ordering::Relaxed),
            self.term.load(Ordering::Relaxed),
        )
    }

    /// The member installed a snapshot at `index` with `term`: it never has the entries at or
    /// below it, so requests for them get `Gone`, and the ring goes on above it.
    pub(crate) fn snapshot(&self, index: u64, term: u64) {
        let mut ring = self.ring.lock().unwrap();
        ring.raise_floor(index, term);
        let last = ring.last();
        drop(ring);
        self.last.send_replace(last);
    }

    /// Add committed entries in index order. An entry at or below the last index is already in
    /// the ring (apply can read a range again). A gap starts the ring again at the entry, with
    /// the floor below it. Then the oldest entries leave until the charge fits the budget.
    pub(crate) fn append(&self, entries: &[Entry]) {
        if entries.is_empty() {
            return;
        }
        let mut ring = self.ring.lock().unwrap();
        for entry in entries {
            let last = ring.last();
            if entry.index <= last {
                continue;
            }
            if entry.index != last + 1 {
                // The term below a gap is unknown; such an entry has no prefix to serve with.
                ring.raise_floor(entry.index - 1, 0);
            }
            ring.bytes += super::cache::charge(entry);
            ring.entries.push_back(entry.clone());
            while ring.bytes > self.budget && ring.entries.len() > 1 {
                let oldest = ring.entries.front().unwrap();
                let (index, term) = (oldest.index, oldest.term);
                ring.raise_floor(index, term);
            }
        }
        let last = ring.last();
        drop(ring);
        self.last.send_replace(last);
    }

    /// The entries from `from` on, at most `max_bytes` of charge but at least one when there is
    /// one, with the term of the entry before them.
    pub(crate) fn read(&self, from: u64, max_bytes: usize) -> Tail {
        let ring = self.ring.lock().unwrap();
        let first = ring.first_servable();
        if from < first {
            return Tail::Gone { first };
        }
        if from > ring.last() {
            return Tail::Entries {
                prev_term: 0,
                entries: vec![],
            };
        }
        let start = (from - ring.floor - 1) as usize;
        let prev_term = match start {
            0 => ring.floor_term,
            n => ring.entries[n - 1].term,
        };
        let mut bytes = 0;
        let mut entries = vec![];
        for entry in ring.entries.range(start..) {
            bytes += super::cache::charge(entry);
            if !entries.is_empty() && bytes > max_bytes {
                break;
            }
            entries.push(entry.clone());
        }
        Tail::Entries { prev_term, entries }
    }

    /// Wait until the member can answer about `index`, or `timeout` passes.
    pub(crate) async fn wait(&self, index: u64, timeout: std::time::Duration) {
        let mut last = self.last.subscribe();
        let _ = tokio::time::timeout(timeout, last.wait_for(|last| *last >= index)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(indexes: std::ops::RangeInclusive<u64>, term: u64, size: usize) -> Vec<Entry> {
        indexes
            .map(|index| Entry {
                index,
                term,
                data: vec![7; size],
                ..Default::default()
            })
            .collect()
    }

    /// The indexes and the previous term of a reply with entries.
    fn served(tail: Tail) -> (u64, Vec<u64>) {
        match tail {
            Tail::Entries { prev_term, entries } => {
                (prev_term, entries.iter().map(|entry| entry.index).collect())
            }
            gone => panic!("{gone:?}"),
        }
    }

    #[test]
    fn the_ring_serves_committed_entries_in_order() {
        let source = TailSource::new(1 << 20, 4, 1);
        assert_eq!(served(source.read(5, 1 << 20)), (0, vec![]));
        source.append(&entries(5..=9, 1, 10));
        // A repeated range is ignored.
        source.append(&entries(7..=10, 1, 10));
        assert_eq!(
            served(source.read(5, 1 << 20)),
            (1, vec![5, 6, 7, 8, 9, 10])
        );
        assert_eq!(served(source.read(8, 1 << 20)), (1, vec![8, 9, 10]));
        assert_eq!(served(source.read(11, 1 << 20)), (0, vec![]));
        // The recovered index and below are never served.
        assert_eq!(source.read(4, 1 << 20), Tail::Gone { first: 5 });
        // At least one entry, then up to the byte limit.
        assert_eq!(served(source.read(5, 1)).1, [5]);
        assert_eq!(*source.last.borrow(), 10);
    }

    /// The reply names the term of the entry before its first one, also across a term change
    /// and after the entry before it left the ring.
    #[test]
    fn a_reply_carries_the_term_before_it() {
        let source = TailSource::new(1 << 20, 0, 0);
        source.append(&entries(1..=5, 1, 10));
        source.append(&entries(6..=8, 2, 10));
        assert_eq!(served(source.read(6, 1 << 20)), (1, vec![6, 7, 8]));
        assert_eq!(served(source.read(7, 1 << 20)).0, 2);
        // A tight budget drops 1..=5: the floor keeps the term of 5.
        let source = TailSource::new(3 * cache_charge(10), 0, 0);
        source.append(&entries(1..=5, 1, 10));
        source.append(&entries(6..=8, 2, 10));
        assert_eq!(source.read(5, 1 << 20), Tail::Gone { first: 6 });
        assert_eq!(served(source.read(6, 1 << 20)), (1, vec![6, 7, 8]));
    }

    /// The charge of one entry with `size` data bytes at an index near 10,000 (the varint size
    /// of the index counts).
    fn cache_charge(size: usize) -> usize {
        super::super::cache::charge(&entries(9_999..=9_999, 1, size)[0])
    }

    /// The budget counts what an entry costs in memory, as the log cache charges it, so many
    /// small entries keep far fewer than their wire bytes would allow.
    #[test]
    fn the_budget_charges_each_entry_like_the_log_cache() {
        let budget = 100 * cache_charge(8);
        let source = TailSource::new(budget, 0, 0);
        source.append(&entries(1..=10_000, 1, 8));
        let Tail::Gone { first } = source.read(1, usize::MAX) else {
            panic!("the oldest entries stayed");
        };
        let (_, kept) = served(source.read(first, usize::MAX));
        assert_eq!(kept.len(), 100);
        assert_eq!(kept.last(), Some(&10_000));
        // A reply is limited by the same charge.
        assert_eq!(served(source.read(first, 10 * cache_charge(8))).1.len(), 10);
    }

    /// A snapshot past the ring leaves no hole: the entries at or below it are gone, and a
    /// request that waited for them wakes and learns it.
    #[tokio::test]
    async fn a_snapshot_past_the_ring_answers_gone() {
        let source = std::sync::Arc::new(TailSource::new(1 << 20, 0, 0));
        source.append(&entries(1..=40, 1, 10));
        let waiter = {
            let source = source.clone();
            tokio::spawn(async move {
                source.wait(41, std::time::Duration::from_secs(10)).await;
                source.read(41, 1 << 20)
            })
        };
        tokio::task::yield_now().await;
        source.snapshot(100, 3);
        assert_eq!(waiter.await.unwrap(), Tail::Gone { first: 101 });
        source.append(&entries(101..=102, 3, 10));
        assert_eq!(served(source.read(101, 1 << 20)), (3, vec![101, 102]));
    }

    /// A gap without a snapshot (not expected) starts the ring again; the first entry above it
    /// has no known previous term, so the ring serves from the one after.
    #[test]
    fn a_gap_starts_the_ring_again() {
        let source = TailSource::new(1 << 20, 0, 0);
        source.append(&entries(1..=3, 1, 10));
        source.append(&entries(10..=11, 1, 10));
        assert_eq!(source.read(3, 1 << 20), Tail::Gone { first: 11 });
        assert_eq!(served(source.read(11, 1 << 20)), (1, vec![11]));
    }

    #[tokio::test]
    async fn a_waiting_request_wakes_on_new_entries() {
        let source = std::sync::Arc::new(TailSource::new(1 << 20, 0, 0));
        source.append(&entries(1..=2, 1, 10));
        let waiter = {
            let source = source.clone();
            tokio::spawn(async move {
                source.wait(3, std::time::Duration::from_secs(10)).await;
                served(source.read(3, 1 << 20)).1
            })
        };
        tokio::task::yield_now().await;
        source.append(&entries(3..=3, 1, 10));
        assert_eq!(waiter.await.unwrap(), [3]);
    }
}
