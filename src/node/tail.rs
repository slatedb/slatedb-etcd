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

use prost::Message as _;
use raft::eraftpb::Entry;
use tokio::sync::watch;

/// The peer route of the tail.
pub(crate) const TAIL_ROUTE: &str = "/raft/tail";
/// The most entry bytes in one tail reply.
pub(crate) const REPLY_BYTES: usize = 4 << 20;
/// The default size of the ring.
pub(crate) const DEFAULT_RING_BYTES: usize = 64 << 20;

/// The reply to a tail request.
#[derive(Debug, PartialEq)]
pub(crate) enum Tail {
    /// Committed entries from the requested index on, in order. Empty when the ring holds none
    /// yet at that index.
    Entries(Vec<Entry>),
    /// The ring no longer holds the requested index. `first` is its oldest index.
    Gone { first: u64 },
}

/// A bounded run of consecutive committed entries.
#[derive(Default)]
struct Ring {
    entries: VecDeque<Entry>,
    bytes: usize,
}

impl Ring {
    fn first(&self) -> Option<u64> {
        self.entries.front().map(|entry| entry.index)
    }

    fn last(&self) -> Option<u64> {
        self.entries.back().map(|entry| entry.index)
    }
}

/// The ring of one member, shared between the node, which appends, and the peer route, which
/// reads.
pub(crate) struct TailSource {
    ring: Mutex<Ring>,
    budget: usize,
    /// The last index in the ring. A waiting request wakes on a change.
    last: watch::Sender<u64>,
    /// The leader and the term that this member knows, sent with each reply, so an observer
    /// knows where to forward writes and ReadIndex requests. Zero when unknown.
    leader: AtomicU64,
    term: AtomicU64,
}

impl TailSource {
    pub(crate) fn new(budget: usize) -> Self {
        Self {
            ring: Mutex::default(),
            budget,
            last: watch::channel(0).0,
            leader: AtomicU64::new(0),
            term: AtomicU64::new(0),
        }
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

    /// Add committed entries in index order. An entry at or below the last index is already in
    /// the ring (apply can read a range again). A gap, as after a snapshot install, starts the
    /// ring again at the entry.
    pub(crate) fn append(&self, entries: &[Entry]) {
        if entries.is_empty() {
            return;
        }
        let mut ring = self.ring.lock().unwrap();
        for entry in entries {
            match ring.last() {
                Some(last) if entry.index <= last => continue,
                Some(last) if entry.index != last + 1 => {
                    ring.entries.clear();
                    ring.bytes = 0;
                }
                _ => {}
            }
            ring.bytes += entry.encoded_len();
            ring.entries.push_back(entry.clone());
        }
        while ring.bytes > self.budget && ring.entries.len() > 1 {
            let entry = ring.entries.pop_front().unwrap();
            ring.bytes -= entry.encoded_len();
        }
        let last = ring.last().unwrap_or(0);
        drop(ring);
        self.last.send_replace(last);
    }

    /// The entries from `from` on, at most `max_bytes` of them but at least one when there is
    /// one.
    pub(crate) fn read(&self, from: u64, max_bytes: usize) -> Tail {
        let ring = self.ring.lock().unwrap();
        let (Some(first), Some(last)) = (ring.first(), ring.last()) else {
            return Tail::Entries(vec![]);
        };
        if from < first {
            return Tail::Gone { first };
        }
        if from > last {
            return Tail::Entries(vec![]);
        }
        let mut bytes = 0;
        let mut entries = vec![];
        for entry in ring.entries.range((from - first) as usize..) {
            bytes += entry.encoded_len();
            if !entries.is_empty() && bytes > max_bytes {
                break;
            }
            entries.push(entry.clone());
        }
        Tail::Entries(entries)
    }

    /// Wait until the ring holds `index`, or `timeout` passes.
    pub(crate) async fn wait(&self, index: u64, timeout: std::time::Duration) {
        let mut last = self.last.subscribe();
        let _ = tokio::time::timeout(timeout, last.wait_for(|last| *last >= index)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(indexes: std::ops::RangeInclusive<u64>, size: usize) -> Vec<Entry> {
        indexes
            .map(|index| Entry {
                index,
                term: 1,
                data: vec![7; size],
                ..Default::default()
            })
            .collect()
    }

    fn indexes(tail: Tail) -> Vec<u64> {
        match tail {
            Tail::Entries(entries) => entries.iter().map(|entry| entry.index).collect(),
            gone => panic!("{gone:?}"),
        }
    }

    #[test]
    fn the_ring_serves_committed_entries_in_order() {
        let source = TailSource::new(1 << 20);
        assert_eq!(source.read(1, 1 << 20), Tail::Entries(vec![]));
        source.append(&entries(5..=9, 10));
        // A repeated range is ignored.
        source.append(&entries(7..=10, 10));
        assert_eq!(indexes(source.read(5, 1 << 20)), [5, 6, 7, 8, 9, 10]);
        assert_eq!(indexes(source.read(8, 1 << 20)), [8, 9, 10]);
        assert_eq!(indexes(source.read(11, 1 << 20)), Vec::<u64>::new());
        assert_eq!(source.read(4, 1 << 20), Tail::Gone { first: 5 });
        // At least one entry, then up to the byte limit.
        assert_eq!(indexes(source.read(5, 1)), [5]);
        assert_eq!(*source.last.borrow(), 10);
    }

    #[test]
    fn the_ring_drops_its_oldest_entries_over_its_budget() {
        let source = TailSource::new(1000);
        source.append(&entries(1..=30, 100));
        let Tail::Gone { first } = source.read(1, 1 << 20) else {
            panic!("the oldest entries stayed");
        };
        assert!(first > 1);
        let kept = indexes(source.read(first, 1 << 20));
        assert_eq!(kept.last(), Some(&30));
        assert!(kept.len() < 30);
    }

    /// A gap, as after a snapshot install, starts the ring again.
    #[test]
    fn a_gap_starts_the_ring_again() {
        let source = TailSource::new(1 << 20);
        source.append(&entries(1..=3, 10));
        source.append(&entries(10..=11, 10));
        assert_eq!(source.read(1, 1 << 20), Tail::Gone { first: 10 });
        assert_eq!(indexes(source.read(10, 1 << 20)), [10, 11]);
    }

    #[tokio::test]
    async fn a_waiting_request_wakes_on_new_entries() {
        let source = std::sync::Arc::new(TailSource::new(1 << 20));
        source.append(&entries(1..=2, 10));
        let waiter = {
            let source = source.clone();
            tokio::spawn(async move {
                source.wait(3, std::time::Duration::from_secs(10)).await;
                indexes(source.read(3, 1 << 20))
            })
        };
        tokio::task::yield_now().await;
        source.append(&entries(3..=3, 10));
        assert_eq!(waiter.await.unwrap(), [3]);
    }
}
