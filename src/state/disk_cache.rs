//! The SST cache with files behind its memory.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{ensure, Context, Result};
use async_trait::async_trait;
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, HybridCacheProperties, Location, PsyncIoEngineConfig,
};
use slatedb::db_cache::{CacheFetch, CacheKind, CacheLoader, CachedEntry, CachedKey, DbCache};

/// A cache that writes each new entry to its files at once.
///
/// Foyer numbers an entry when it joins the write queue, and two threads can join in the other
/// order. At the next start foyer reads a file only up to the first number that is lower than the
/// one before it, and forgets the rest. So one lock covers the number and the queue here, and
/// only `insert` writes:
/// - The policy is to write on insertion, so an eviction from the memory writes nothing.
/// - Foyer's `get_or_fetch` then writes each entry it returns again, hits too, unless the entry is
///   for the memory only. All entries here are, and `insert` queues them for the files itself.
pub(super) struct DiskCache {
    cache: HybridCache<CachedKey, CachedEntry>,
    /// Held while an entry joins the write queue.
    order: Mutex<()>,
}

impl DiskCache {
    /// Open a cache with `memory` bytes in memory and `disk` bytes in `dir`.
    pub(super) async fn open(memory: u64, dir: std::path::PathBuf, disk: u64) -> Result<Self> {
        const PAGE: u64 = 4096;
        /// An entry has to fit in one block, and an SST index can have some MiB.
        const MIN_BLOCK: u64 = 16 * 1024 * 1024;
        // The cache evicts the disk by blocks. Each is a file that stays open, and the Raft log
        // and the sockets share the descriptor limit: so there are 64 of them, or fewer.
        let block = (disk / 64).max(MIN_BLOCK.min(disk / 8)) / PAGE * PAGE;
        ensure!(block > 0, "the disk cache budget is too small");
        let (block, disk) = (usize::try_from(block)?, usize::try_from(disk)?);
        let open = || format!("open the disk cache {}", dir.display());
        let device = FsDeviceBuilder::new(&dir)
            .with_capacity(disk / block * block)
            .build()
            .with_context(open)?;
        let cache = HybridCacheBuilder::new()
            .with_name("sst-cache")
            .with_policy(HybridCachePolicy::WriteOnInsertion)
            .memory(usize::try_from(memory)?)
            .with_weighter(|_, entry: &CachedEntry| entry.size())
            .storage()
            .with_io_engine_config(PsyncIoEngineConfig::new())
            .with_engine_config(BlockEngineConfig::new(device).with_block_size(block))
            .build()
            .await
            .with_context(open)?;
        Ok(Self {
            cache,
            order: Mutex::new(()),
        })
    }
}

fn in_memory() -> HybridCacheProperties {
    HybridCacheProperties::default().with_location(Location::InMem)
}

fn failed(error: foyer::Error) -> slatedb::Error {
    slatedb::Error::unavailable("foyer error".into()).with_source(Box::new(error))
}

#[async_trait]
impl DbCache for DiskCache {
    async fn get(
        &self,
        _kind: CacheKind,
        key: &CachedKey,
    ) -> Result<Option<CachedEntry>, slatedb::Error> {
        let entry = self.cache.get(key).await.map_err(failed)?;
        Ok(entry.map(|entry| entry.value().clone()))
    }

    /// The files get the entry unless they have it: SlateDB inserts each filter that it read from
    /// them again, decoded.
    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        let _order = self.order.lock().unwrap();
        let files = self.cache.storage();
        let has = files.may_contains(&key);
        let entry = self.cache.insert_with_properties(key, value, in_memory());
        if !has {
            files.enqueue(entry.piece(), false);
        }
    }

    async fn remove(&self, key: &CachedKey) {
        let _order = self.order.lock().unwrap();
        self.cache.remove(key);
    }

    fn entry_count(&self) -> u64 {
        0 // foyer has no count
    }

    async fn close(&self) -> Result<(), slatedb::Error> {
        self.cache.close().await.map_err(failed)
    }

    /// Concurrent fetches of one entry share one load, and the one that loads the entry inserts it.
    /// `get` comes first because it never writes.
    async fn fetch(
        &self,
        kind: CacheKind,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, slatedb::Error> {
        if let Some(entry) = self.get(kind, &key).await? {
            return Ok(CacheFetch::hit(entry));
        }
        let loaded = Arc::new(AtomicBool::new(false));
        let load = || {
            let loaded = loaded.clone();
            async move {
                loaded.store(true, Ordering::Relaxed);
                loader().await.map(|entry| (entry, in_memory()))
            }
        };
        let entry = self.cache.get_or_fetch(&key, load).await.map_err(failed)?;
        let entry = entry.value().clone();
        if !loaded.load(Ordering::Relaxed) {
            return Ok(CacheFetch::hit(entry));
        }
        self.insert(key, entry.clone()).await;
        Ok(CacheFetch::miss(entry))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::faults::{FaultStore, FAIL_SST_GET};
    use crate::state::StateCache;
    use slatedb::object_store::memory::InMemory;

    /// What many threads loaded at once is in the files after a restart, all of it. The reads
    /// after the restart write nothing, so they push nothing out of the small files either.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_restart_keeps_what_concurrent_reads_loaded() {
        const KEYS: usize = 800;
        const TASKS: usize = 8;
        let key = |key: usize| format!("{key:04}");
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let dir = tempfile::tempdir().unwrap();
        for start in 0..3 {
            let budget = StateCache {
                block_bytes: 1,
                meta_bytes: 1,
                disk_bytes: 64 << 20,
            };
            let cache = budget.build_in(Some(dir.path())).await.unwrap();
            let settings = slatedb::config::Settings {
                wal_enabled: false,
                ..Default::default()
            };
            let policy = slatedb::BlockCachePolicy::default().with_flush_targets(&[]);
            let db = slatedb::Db::builder("state", faults.clone())
                .with_settings(settings)
                .with_db_cache(cache.clone(), 0)
                .with_block_cache_policy(policy)
                .build()
                .await
                .unwrap();
            // An open looks for a WAL in the store, so the GETs fail only after it.
            faults.set(if start == 2 { FAIL_SST_GET } else { 0 });
            let mut missed = 0;
            if start == 0 {
                let mut batch = slatedb::WriteBatch::new();
                (0..KEYS).for_each(|n| batch.put(key(n), vec![b'v'; 8 << 10]));
                db.write(batch).await.unwrap();
            } else {
                let reads = (0..TASKS).map(|task| {
                    let db = db.clone();
                    tokio::spawn(async move {
                        let mut missed = 0;
                        for n in (task..KEYS).step_by(TASKS) {
                            missed += usize::from(db.get(key(n)).await.is_err());
                        }
                        missed
                    })
                });
                let reads = futures::future::try_join_all(reads).await.unwrap();
                missed = reads.into_iter().sum();
            }
            faults.set(0);
            db.close().await.unwrap();
            cache.close().await.unwrap();
            assert_eq!(missed, 0, "start {start}");
        }
    }
}
