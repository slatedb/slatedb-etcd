//! Compare the byte budget with the batches that the slowest active reader still needs.

use super::*;
use crate::random::Random;
use std::sync::Arc;
use tokio::sync::broadcast::{self, error::TryRecvError};

const SLOTS: usize = 8;
const LIMIT: usize = 256;

struct Reader {
    next: usize,
    rx: broadcast::Receiver<Arc<Batch>>,
}

impl Reader {
    fn read(&mut self, sizes: &[usize], at: &str) {
        let first = sizes.len().saturating_sub(SLOTS);
        if self.next < first {
            let missed = first - self.next;
            assert_eq!(
                self.rx.try_recv().unwrap_err(),
                TryRecvError::Lagged(missed as u64),
                "{at}"
            );
            self.next = first;
        }
        if self.next == sizes.len() {
            assert_eq!(self.rx.try_recv().unwrap_err(), TryRecvError::Empty, "{at}");
            return;
        }
        let batch = self.rx.try_recv().unwrap_or_else(|e| panic!("{at}: {e}"));
        assert_eq!(batch.previous, self.next as i64, "{at}");
        assert_eq!(batch.revision, self.next as i64 + 1, "{at}");
        assert_eq!(batch.bytes(), sizes[self.next], "{at}");
        assert_eq!(batch.journals().is_some(), sizes[self.next] != 0, "{at}");
        self.next += 1;
    }
}

#[test]
fn the_slowest_reader_sets_the_byte_budget() {
    for seed in 0..64 {
        let mut rng = Random(seed);
        let mut feed = FeedBytes::new(SLOTS, LIMIT);
        let (tx, _) = broadcast::channel(SLOTS);
        let mut readers = Vec::<Reader>::new();
        let mut sizes = Vec::new();
        for step in 0..512 {
            let at = format!("seed {seed} step {step}");
            match rng.next(10) {
                0 if readers.len() < 4 => readers.push(Reader {
                    next: sizes.len(),
                    rx: tx.subscribe(),
                }),
                1 if !readers.is_empty() => {
                    readers.swap_remove(rng.next(readers.len() as u64) as usize);
                }
                2..=4 if !readers.is_empty() => {
                    let i = rng.next(readers.len() as u64) as usize;
                    readers[i].read(&sizes, &at);
                }
                _ => {
                    // Leave one slot for the new batch. Recount the retained bytes from
                    // reader positions, without asking the channel or the feed for its size.
                    let n = sizes.len();
                    let slowest = readers.iter().map(|r| r.next).min().unwrap_or(n);
                    let first = slowest.max((n + 1).saturating_sub(SLOTS));
                    let held: usize = sizes[first..].iter().sum();
                    let bytes = *rng.pick(&[0, 32, 48, 64, 128, LIMIT, LIMIT + 1]);
                    let mut capture = Capture::default();
                    if bytes == 0 {
                        capture.invalidate();
                    } else {
                        // History keys count against the limit along with the payload.
                        let key = mvcc::history_key(b"k", n as i64 + 1);
                        let row = vec![0; bytes - key.len()];
                        capture.record(&key.into(), Some(&row.into()));
                    }
                    let batch = capture.take(n as i64, n as i64 + 1).unwrap();
                    assert_eq!(batch.bytes(), bytes, "{at}");
                    // Check each send before a stalled reader can lose it to eviction.
                    let probe = (!readers.is_empty()).then(|| Reader {
                        next: n,
                        rx: tx.subscribe(),
                    });
                    feed.send(&tx, Arc::new(batch));
                    if let Some(mut probe) = probe {
                        sizes.push(if held + bytes <= LIMIT { bytes } else { 0 });
                        probe.read(&sizes, &at);
                    } else {
                        assert!(tx.is_empty(), "{at}");
                    }
                }
            }
        }
        for mut reader in readers {
            while reader.next < sizes.len() {
                reader.read(&sizes, &format!("seed {seed} final drain"));
            }
        }
    }
}
