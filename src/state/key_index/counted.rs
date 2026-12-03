//! A sorted key set that counts the keys of an interval in O(log n).
//!
//! The keys sit in sorted blocks of at most `MAX` keys, in key order across blocks. A Fenwick tree
//! over the block lengths gives the number of keys before a block in O(log blocks). The rank of a
//! key is that prefix plus a binary search in its block, so `count` costs two ranks. An insertion
//! or a removal moves at most `MAX` pointers in one block and updates the tree. A block split or
//! merge rebuilds the tree in O(blocks). Splits and merges are rare: a split leaves two half-full
//! blocks, and a merge needs a block below `MIN` keys. So the rebuild cost is amortized over many
//! changes, although a merge followed by an insert can split the merged block again.
//!
//! A key costs one 16-byte slot (the shared `Arc`), against about 40 bytes plus node overhead per
//! key in a `BTreeMap<Arc<[u8]>, _>`. Most blocks are 25 to 100 percent full. A block whose
//! neighbours are too full to merge with can hold fewer keys.

use std::ops::Bound;
use std::sync::Arc;

/// Most keys in one block. A split leaves two blocks of `MAX / 2`.
const MAX: usize = 512;
/// A block below this size merges with a neighbour when they fit in one block.
const MIN: usize = MAX / 4;
/// Keys in each block that `from_sorted` builds. The free quarter takes the first creations after
/// a startup load without a split.
const LOAD: usize = MAX * 3 / 4;

#[derive(Default)]
pub(super) struct CountedKeys {
    /// Non-empty sorted blocks. Every key of a block is below every key of the next block.
    blocks: Vec<Vec<Arc<[u8]>>>,
    /// Fenwick tree over the block lengths, 1-based: `tree[i]` sums the blocks `i - (i & -i)..i`.
    tree: Vec<usize>,
    len: usize,
}

impl CountedKeys {
    /// Build from strictly ascending keys.
    pub(super) fn from_sorted(keys: Vec<Arc<[u8]>>) -> Self {
        debug_assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        let len = keys.len();
        let mut blocks = Vec::with_capacity(len.div_ceil(LOAD));
        let mut keys = keys.into_iter().peekable();
        while keys.peek().is_some() {
            blocks.push(keys.by_ref().take(LOAD).collect());
        }
        let mut set = Self {
            blocks,
            tree: vec![],
            len,
        };
        set.rebuild();
        set
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    #[cfg(test)]
    pub(super) fn contains(&self, key: &[u8]) -> bool {
        let block = self.block_of(key);
        self.blocks
            .get(block)
            .is_some_and(|keys| keys.binary_search_by(|k| k.as_ref().cmp(key)).is_ok())
    }

    /// Add `key`. Returns false when it is already present.
    pub(super) fn insert(&mut self, key: Arc<[u8]>) -> bool {
        if self.blocks.is_empty() {
            self.blocks.push(vec![key]);
            self.len = 1;
            self.rebuild();
            return true;
        }
        // A key above every key goes to the last block.
        let block = self.block_of(&key).min(self.blocks.len() - 1);
        let keys = &mut self.blocks[block];
        let Err(at) = keys.binary_search_by(|k| k.as_ref().cmp(&key)) else {
            return false;
        };
        self.len += 1;
        if keys.len() < MAX {
            if keys.len() == keys.capacity() {
                // Grow at most to `MAX` slots.
                keys.reserve_exact(keys.len().clamp(1, MAX - keys.len()));
            }
            keys.insert(at, key);
            self.add(block, 1);
            return true;
        }
        // Split a full block before the insertion, so no block grows past `MAX` slots.
        let mut upper = keys.split_off(MAX / 2);
        if at > MAX / 2 {
            upper.insert(at - MAX / 2, key);
        } else {
            keys.insert(at, key);
        }
        self.blocks.insert(block + 1, upper);
        self.rebuild();
        true
    }

    /// Remove `key`. Returns false when it is absent.
    pub(super) fn remove(&mut self, key: &[u8]) -> bool {
        let block = self.block_of(key);
        let Some(keys) = self.blocks.get_mut(block) else {
            return false;
        };
        let Ok(at) = keys.binary_search_by(|k| k.as_ref().cmp(key)) else {
            return false;
        };
        keys.remove(at);
        self.len -= 1;
        let size = keys.len();
        if size >= MIN {
            self.sub(block, 1);
            return true;
        }
        if size == 0 {
            self.blocks.remove(block);
        } else if block + 1 < self.blocks.len() && size + self.blocks[block + 1].len() <= MAX {
            let next = self.blocks.remove(block + 1);
            self.blocks[block].reserve_exact(next.len());
            self.blocks[block].extend(next);
        } else if block > 0 && size + self.blocks[block - 1].len() <= MAX {
            let keys = self.blocks.remove(block);
            self.blocks[block - 1].reserve_exact(keys.len());
            self.blocks[block - 1].extend(keys);
        } else {
            self.sub(block, 1);
            return true;
        }
        self.rebuild();
        true
    }

    /// Count the keys in `[begin, upper)`.
    pub(super) fn count(&self, begin: &[u8], upper: Bound<&[u8]>) -> usize {
        let end = match upper {
            Bound::Unbounded => self.len,
            Bound::Excluded(end) => self.rank(end),
            Bound::Included(_) => unreachable!("counts use exclusive upper bounds"),
        };
        end.saturating_sub(self.rank(begin))
    }

    #[cfg(test)]
    /// Visit the keys in order.
    pub(super) fn iter(&self) -> impl Iterator<Item = &Arc<[u8]>> {
        self.blocks.iter().flatten()
    }

    /// The number of keys below `key`.
    fn rank(&self, key: &[u8]) -> usize {
        let block = self.block_of(key);
        let within = self
            .blocks
            .get(block)
            .map_or(0, |keys| keys.partition_point(|k| k.as_ref() < key));
        self.prefix(block) + within
    }

    /// The first block whose last key is at or above `key`, or the block count.
    fn block_of(&self, key: &[u8]) -> usize {
        self.blocks
            .partition_point(|keys| keys.last().expect("blocks are not empty").as_ref() < key)
    }

    /// The number of keys in the blocks before `block`.
    fn prefix(&self, block: usize) -> usize {
        let mut i = block;
        let mut sum = 0;
        while i > 0 {
            sum += self.tree[i];
            i &= i - 1;
        }
        sum
    }

    fn add(&mut self, block: usize, n: usize) {
        let mut i = block + 1;
        while i < self.tree.len() {
            self.tree[i] += n;
            i += i & i.wrapping_neg();
        }
    }

    fn sub(&mut self, block: usize, n: usize) {
        let mut i = block + 1;
        while i < self.tree.len() {
            self.tree[i] -= n;
            i += i & i.wrapping_neg();
        }
    }

    /// Build the tree from the block lengths in O(blocks).
    fn rebuild(&mut self) {
        self.tree.clear();
        self.tree.push(0);
        self.tree.extend(self.blocks.iter().map(Vec::len));
        for i in 1..self.tree.len() {
            let parent = i + (i & i.wrapping_neg());
            if parent < self.tree.len() {
                self.tree[parent] += self.tree[i];
            }
        }
    }

    #[cfg(test)]
    fn check(&self) {
        let keys: Vec<_> = self.iter().collect();
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(keys.len(), self.len);
        assert!(self
            .blocks
            .iter()
            .all(|b| !b.is_empty() && b.capacity() <= MAX));
        for block in 0..=self.blocks.len() {
            let before: usize = self.blocks[..block].iter().map(Vec::len).sum();
            assert_eq!(self.prefix(block), before);
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// SplitMix64, so a failure reproduces from its seed.
    pub(in crate::state::key_index) struct Rng(pub u64);

    impl Rng {
        pub fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        pub fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// Keys of one to three bytes from a small alphabet, so intervals hit keys, prefixes of
    /// keys, and the empty key.
    pub(in crate::state::key_index) fn key(rng: &mut Rng, alphabet: u64) -> Vec<u8> {
        let len = 1 + rng.below(3) as usize;
        (0..len).map(|_| b'a' + rng.below(alphabet) as u8).collect()
    }

    fn naive(set: &BTreeSet<Vec<u8>>, begin: &[u8], upper: Bound<&[u8]>) -> usize {
        if let Bound::Excluded(end) = upper {
            if begin >= end {
                return 0;
            }
        }
        set.range::<[u8], _>((Bound::Included(begin), upper))
            .count()
    }

    #[test]
    fn counts_match_a_naive_set_under_random_changes() {
        for seed in 0..40 {
            let mut rng = Rng(seed);
            // Small alphabets make dense sets with many duplicates and removals of present keys.
            let alphabet = 3 + rng.below(24);
            let mut set = if seed % 2 == 0 {
                CountedKeys::default()
            } else {
                let start: BTreeSet<Vec<u8>> = (0..rng.below(3000))
                    .map(|_| key(&mut rng, alphabet))
                    .collect();
                CountedKeys::from_sorted(start.iter().map(|k| k.as_slice().into()).collect())
            };
            let mut naive_set: BTreeSet<Vec<u8>> = set.iter().map(|k| k.to_vec()).collect();
            for step in 0..6000 {
                let k = key(&mut rng, alphabet);
                // Phases of growth and shrinkage split and merge blocks.
                let grow = (step / 1500) % 2 == 0;
                if rng.below(10) < if grow { 7 } else { 3 } {
                    assert_eq!(
                        set.insert(k.as_slice().into()),
                        naive_set.insert(k),
                        "seed {seed}"
                    );
                } else {
                    assert_eq!(set.remove(&k), naive_set.remove(&k), "seed {seed}");
                }
                if step % 50 == 0 {
                    set.check();
                }
                let begin = key(&mut rng, alphabet);
                let end = key(&mut rng, alphabet);
                for upper in [Bound::Excluded(end.as_slice()), Bound::Unbounded] {
                    assert_eq!(
                        set.count(&begin, upper),
                        naive(&naive_set, &begin, upper),
                        "seed {seed} step {step}"
                    );
                }
                assert_eq!(set.count(b"", Bound::Unbounded), naive_set.len());
                let probe = key(&mut rng, alphabet);
                assert_eq!(set.contains(&probe), naive_set.contains(&probe));
            }
            set.check();
            assert!(set.iter().map(|k| k.to_vec()).eq(naive_set.iter().cloned()));
        }
    }

    #[test]
    fn blocks_split_and_merge_at_their_limits() {
        let keys = |range: std::ops::Range<u32>| -> Vec<Arc<[u8]>> {
            range.map(|i| i.to_be_bytes().as_slice().into()).collect()
        };
        let (load, max, min) = (LOAD as u32, MAX as u32, MIN as u32);
        assert_eq!((load, max, min), (384, 512, 128));
        let mut set = CountedKeys::from_sorted(keys(0..load * 3));
        assert_eq!(set.blocks.len(), 3);
        assert!(set.blocks.iter().all(|block| block.len() == 384));
        // The last block takes `MAX - LOAD` ascending inserts without a split.
        let end = load * 3 + max - load;
        for key in keys(load * 3..end) {
            assert!(set.insert(key));
        }
        assert_eq!(set.blocks.len(), 3);
        // One more insert splits it.
        assert!(set.insert(keys(end..end + 1).pop().unwrap()));
        assert_eq!(set.blocks.len(), 4);
        set.check();
        // Removing most of the middle block merges it with a neighbour.
        for key in keys(load..load * 2 - min + 1) {
            assert!(set.remove(&key));
        }
        set.check();
        assert_eq!(set.blocks.len(), 3);
        // Removing everything leaves no blocks.
        for key in keys(0..end + 1) {
            set.remove(&key);
        }
        set.check();
        assert!(set.blocks.is_empty());
        assert_eq!(set.count(b"", Bound::Unbounded), 0);
        assert!(set.insert(keys(5..6).pop().unwrap()));
        assert_eq!(set.count(b"", Bound::Unbounded), 1);
    }
}
