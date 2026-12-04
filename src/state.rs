use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::WriteBatch;
use anyhow::{ensure, Context, Result};
use raft::eraftpb::Snapshot;
use serde::{Deserialize, Serialize};
use slatedb::config::Settings;
use slatedb::db_cache::moka::{MokaCache, MokaCacheOptions};
use slatedb::db_cache::{DbCache, SplitCache};

use crate::mvcc::{self, Outcome};
use crate::proto::etcdserverpb::{CompactionRequest, CompactionResponse, RequestOp};
use crate::{Command, Operation, Reply};

mod auth;
pub(crate) mod backup;
mod checkpoint;
pub(crate) mod cluster;
pub(crate) mod compaction;
#[cfg(test)]
pub(crate) mod compaction_tests;
pub(crate) mod current;
mod diagnostic;
pub(crate) mod key_index;
mod kv;
mod lease;
pub(crate) mod overlay;
pub(crate) mod put_batch;
pub(crate) mod quota;
mod read;
pub(crate) mod shared;
mod snapshot;
mod source;
pub(crate) mod transfer;
pub(crate) mod view;
pub(crate) use quota::Usage;
pub(crate) use read::ReadView;
pub use shared::ViewRetention;
pub use source::{Row, StateRead, StateScan};
use view::StateView;
#[cfg(test)]
mod history_tests;
#[cfg(test)]
mod key_index_tests;
#[cfg(test)]
mod lease_index_tests;
pub(crate) mod maintenance;
#[cfg(test)]
mod quota_tests;
#[cfg(test)]
mod range_tests;

pub(crate) const APPLIED: &[u8] = b"meta/applied";
/// The apply position with its Raft term: `(index, term)`, two big-endian `u64` values.
/// Every state batch writes it with `meta/applied`. Binaries before this row advance
/// `meta/applied` alone, so the term is valid only while its index equals `meta/applied`.
/// Logical images and native backups omit the row. See `read_applied_term`.
pub(crate) const APPLIED_TERM: &[u8] = b"meta/applied-term";
/// The logical size counter. Each state batch updates it with the apply marker.
const LOGICAL_SIZE: &[u8] = b"meta/logical-size";
const DATA: &[u8] = b"data/";

#[cfg(test)]
#[derive(Deserialize, Serialize)]
struct SnapshotData {
    version: u32,
    applied: u64,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
}

pub struct StateMachine {
    pub(crate) metrics: Arc<crate::metrics::StateMeters>,
    pub auth: Arc<crate::auth::Store>,
    pub members: Arc<crate::cluster::Store>,
    pub(crate) admin: Arc<slatedb::admin::Admin>,
    /// The quota that apply uses, from the cluster claim. Zero disables it. See `quota`.
    pub quota: u64,
    /// The effective flag value of this member. It only shows a difference from the claim.
    quota_flag: i64,
    logical_bytes: crate::state::Usage,
    pub(crate) current: current::CurrentRows,
    pub(crate) key_index: key_index::KeyIndex,
    pub(crate) write_batches: u64,
    pub alarms: Vec<crate::proto::etcdserverpb::AlarmMember>,
    pub applied: u64,
    /// The Raft term of the entry at `applied`. Zero means that the term is unknown: the database
    /// is empty or predates `meta/applied-term`.
    pub applied_term: u64,
    /// The Raft term of the entry that the next state batch marks as applied. The apply worker
    /// sets it before each entry or group, and snapshot install sets it from the snapshot.
    pub(crate) entry_term: u64,
    pub durable_applied: u64,
    pub revision: i64,
    pub compact_revision: i64,
    /// Physical removal that follows the logical boundary.
    pub(crate) compaction: Option<compaction::Progress>,
    /// The next physical compaction step, read in the background.
    pub(crate) compaction_plan: compaction::Planner,
    pub leases: Arc<std::collections::BTreeMap<i64, crate::lease::LeaseRecord>>,
    /// Journal rows of the current apply job for the in-memory Watch feed.
    pub(crate) watch_capture: Option<crate::watch::Capture>,
    /// The object namespace and current database path. Snapshot installs replace the database.
    pub(crate) location: Arc<transfer::Location>,
    /// The stored `etcd/members` row, if any. See `cluster::MembersRow`.
    pub(crate) members_row: Option<cluster::MembersRow>,
    /// The leader of the last `SeedMembers` entry whose row digest differed from this row.
    pub(crate) members_mismatch: Option<u64>,
    /// The term and index of the last `SeedMembers` entry that compared the row.
    pub(crate) members_checked: Option<(u64, u64)>,
    /// The state that apply reads: the overlay and base.
    reads: StateView,
    /// The overlay and base.
    pub(crate) shared: shared::Shared,
}

/// Weight budgets of the state cache. Both are separate from Raft log memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateCache {
    /// Budget for cached SST data blocks.
    pub block_bytes: u64,
    /// Budget for cached SST indexes, filters, and stats.
    pub meta_bytes: u64,
    /// Budget for SST parts on local disk, under `sst-cache` in the data directory or in
    /// `--state-disk-cache-dir`. Zero disables the disk
    /// cache, so every SST read that misses the memory cache goes to the object store.
    pub disk_bytes: u64,
}

impl Default for StateCache {
    fn default() -> Self {
        Self {
            block_bytes: 64 * 1024 * 1024,
            meta_bytes: 64 * 1024 * 1024,
            disk_bytes: 0,
        }
    }
}

/// The smallest automatic metadata budget: the fixed default before it scaled.
const META_CACHE_MIN: u64 = 64 * 1024 * 1024;
/// The largest automatic metadata budget.
const META_CACHE_MAX: u64 = 4 * 1024 * 1024 * 1024;

/// The default budget for SST indexes, filters, and stats: 1/16 of the memory that this process
/// may use, between 64 MiB and 4 GiB.
///
/// SST metadata is about 1.5-2% of SST data. A point read that misses the metadata cache reads
/// the whole index of its SST, about 1 MB for a 64 MiB SST, so a budget below the metadata makes
/// cold reads expensive. The cache fills as SSTs are written and read, and it keeps the metadata of
/// SSTs that compaction replaced until it evicts them, so it can reach the bound even when the live
/// data is small. With 16 GiB, the bound is 1 GiB, enough for about 50 GiB of SST data.
pub fn auto_meta_cache_bytes() -> u64 {
    meta_cache_bytes_for(memory_limit())
}

fn meta_cache_bytes_for(limit: Option<u64>) -> u64 {
    limit.map_or(META_CACHE_MIN, |limit| {
        (limit / 16).clamp(META_CACHE_MIN, META_CACHE_MAX)
    })
}

/// The memory this process may use: the smallest memory limit of its cgroup and the cgroups
/// above it, else the host memory. Linux only; elsewhere `None`.
fn memory_limit() -> Option<u64> {
    let read = |path: &std::path::Path| std::fs::read_to_string(path).ok();
    let host = read("/proc/meminfo".as_ref()).and_then(|info| {
        let line = info.lines().find(|line| line.starts_with("MemTotal:"))?;
        let kib = line.split_whitespace().nth(1)?.parse::<u64>().ok()?;
        Some(kib * 1024)
    });
    let cgroup = read("/proc/self/cgroup".as_ref()).and_then(|cgroup| {
        let mounts = read("/proc/self/mountinfo".as_ref())?;
        cgroup_memory_limit(&cgroup, &mounts, &read)
    });
    match (cgroup, host) {
        (Some(cgroup), Some(host)) => Some(cgroup.min(host)),
        (cgroup, host) => cgroup.or(host),
    }
}

/// The smallest finite memory limit on the path of this process's memory cgroup, from its own
/// cgroup up to the root of the mount. `cgroup` is `/proc/self/cgroup` and `mounts` is
/// `/proc/self/mountinfo`. A hybrid host mounts both versions and can keep the memory controller
/// on v1, so the smallest finite limit of both hierarchies counts.
fn cgroup_memory_limit(
    cgroup: &str,
    mounts: &str,
    read: &dyn Fn(&std::path::Path) -> Option<String>,
) -> Option<u64> {
    // `ID:CONTROLLERS:PATH`. v2 has ID 0 and no controllers; v1 lists `memory`.
    let path_of = |v2: bool| {
        cgroup.lines().find_map(|line| {
            let mut parts = line.splitn(3, ':');
            let (id, controllers, path) = (parts.next()?, parts.next()?, parts.next()?);
            let matches = if v2 {
                id == "0" && controllers.is_empty()
            } else {
                controllers.split(',').any(|c| c == "memory")
            };
            matches.then_some(path)
        })
    };
    // Mountinfo: `... ROOT MOUNT_POINT ... - FSTYPE SOURCE SUPER_OPTIONS`.
    let mount_of = |v2: bool| {
        mounts.lines().find_map(|line| {
            let (fields, rest) = line.split_once(" - ")?;
            let fields: Vec<_> = fields.split(' ').collect();
            let rest: Vec<_> = rest.split(' ').collect();
            let matches = if v2 {
                rest.first() == Some(&"cgroup2")
            } else {
                rest.first() == Some(&"cgroup")
                    && rest
                        .get(2)
                        .is_some_and(|o| o.split(',').any(|o| o == "memory"))
            };
            if !matches {
                return None;
            }
            Some((*fields.get(3)?, *fields.get(4)?))
        })
    };
    let mut smallest: Option<u64> = None;
    for (v2, file) in [(true, "memory.max"), (false, "memory.limit_in_bytes")] {
        let (Some(path), Some((root, point))) = (path_of(v2), mount_of(v2)) else {
            continue;
        };
        // The cgroup path is relative to the hierarchy root; the mount shows `root` of it.
        let relative = path
            .strip_prefix(root)
            .unwrap_or(path)
            .trim_start_matches('/');
        let point = std::path::Path::new(point);
        let mut dir = point.join(relative);
        let mut limit: Option<u64> = None;
        loop {
            // v2 writes `max` for no limit; v1 writes a value near u64::MAX.
            let value = read(&dir.join(file)).and_then(|v| v.trim().parse::<u64>().ok());
            if let Some(value) = value.filter(|v| *v < 1 << 60) {
                limit = Some(limit.map_or(value, |l| l.min(value)));
            }
            if dir == point || !dir.pop() || !dir.starts_with(point) {
                break;
            }
        }
        smallest = match (smallest, limit) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    smallest
}

impl StateCache {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.block_bytes > 0 && self.meta_bytes > 0,
            "state cache budgets must be positive"
        );
        Ok(())
    }

    /// Build the cache. SST metadata needs its own cache.
    ///
    /// Moka admits a new entry only when its frequency exceeds the summed frequency of the
    /// entries it would evict. An SST index is often several MiB and would displace hundreds
    /// of 4 KiB data blocks. In a shared cache that is full of blocks, indexes and filters are
    /// therefore always rejected, and every scan reads and verifies them again.
    pub(crate) fn build(self) -> Arc<dyn DbCache> {
        let moka = |max_capacity| {
            Some(Arc::new(MokaCache::new_with_opts(MokaCacheOptions {
                max_capacity,
                time_to_live: None,
                time_to_idle: None,
            })) as Arc<dyn DbCache>)
        };
        Arc::new(crate::metrics::reads::Counted(Arc::new(
            SplitCache::new()
                .with_block_cache(moka(self.block_bytes))
                .with_meta_cache(moka(self.meta_bytes))
                .build(),
        )))
    }
}

/// Read-ahead buffers per compaction input SST.
const COMPACTION_FETCH_TASKS: usize = 2;
/// Bytes of each compaction read-ahead buffer.
const COMPACTION_FETCH_BYTES: usize = 512 * 1024;

/// Subcompactions per compaction job. SlateDB defaults to 4.
///
/// Each subcompaction holds one SST writer, which buffers up to 90 MiB of SST data until the
/// paced store writes it, and the read-ahead of every input SST. With 4 jobs of 4
/// subcompactions this held about 185 MiB in put-v4096 on a server with 4 CPU threads.
const SUBCOMPACTIONS: usize = 2;

/// The SST entries that a memtable flush caches: indexes, filters, and current-row data blocks.
///
/// SlateDB inserts every data block of a flushed L0 SST by default. Each flush then filled the
/// block cache with history and Watch journal rows that latest reads do not touch. Puts use the
/// in-memory key index. Range reads at the latest revision read `etcd/current/` rows, so a flush
/// still caches those blocks. Other blocks are cached when a read loads them. A shared-mode base
/// loads the same entries for the L0 SSTs that the member did not flush. See `view::Base::warm`.
pub(crate) fn flush_targets() -> [slatedb::CacheTarget; 3] {
    use slatedb::CacheTarget;
    [
        CacheTarget::data(crate::mvcc::CURRENT..CURRENT_END),
        CacheTarget::Index,
        CacheTarget::Filters,
    ]
}

fn block_cache_policy() -> slatedb::BlockCachePolicy {
    slatedb::BlockCachePolicy::default().with_flush_targets(&flush_targets())
}

/// SlateDB settings for the state machine.
pub(crate) fn slatedb_settings() -> Settings {
    let mut settings = Settings {
        wal_enabled: false,
        flush_interval: None,
        object_store_max_retries: Some(3),
        manifest_poll_interval: Duration::from_millis(100),
        ..Settings::default()
    };
    // Frequent checkpoints need prompt L0 compaction and manifest refreshes.
    if let Some(compactor) = settings.compactor_options.as_mut() {
        compactor.poll_interval = Duration::from_millis(100);
        compactor.commit_compacted_interval = Duration::from_millis(100);
        if let Some(worker) = compactor.worker.as_mut() {
            worker.compactions_poll_interval = Duration::from_millis(100);
            worker.max_subcompactions = SUBCOMPACTIONS;
            // Each input SST of each subcompaction reads ahead `max_fetch_tasks` buffers
            // of `bytes_to_fetch`. The 4 x 2 MiB default held about 256 MiB with 8 L0
            // inputs and 4 subcompactions. Local objects need little read-ahead.
            worker.max_fetch_tasks = COMPACTION_FETCH_TASKS;
            worker.bytes_to_fetch = COMPACTION_FETCH_BYTES;
        }
    }
    settings
}

/// Read the stored logical size, or count it when the counter does not match the apply marker.
///
/// An entry that changes no state writes no batch, so it moves the apply marker past the
/// counter. The next open then counts again. A counter without the split by row kind is
/// counted again too.
async fn load_logical_size(db: &impl StateRead, applied: u64) -> Result<crate::state::Usage> {
    use prost::Message;
    let stored = match db.get(LOGICAL_SIZE).await? {
        Some(row) => {
            let counter =
                crate::proto::state::LogicalSize::decode(row).context("invalid size counter")?;
            stored_usage(&counter, applied)?
        }
        None => None,
    };
    let Some(size) = stored else {
        return maintenance::count_logical_usage(db).await;
    };
    if cfg!(debug_assertions) {
        let counted = maintenance::count_logical_usage(db).await?;
        ensure!(
            counted == size,
            "stored logical size {size:?} differs from the counted size {counted:?}"
        );
    }
    Ok(size)
}

/// The usage in `counter` if it belongs to `applied` and carries the split by row kind.
fn stored_usage(
    counter: &crate::proto::state::LogicalSize,
    applied: u64,
) -> Result<Option<crate::state::Usage>> {
    if counter.applied != applied {
        return Ok(None);
    }
    let (Some(current), Some(history), Some(journal), Some(other)) = (
        counter.current,
        counter.history,
        counter.journal,
        counter.other,
    ) else {
        return Ok(None);
    };
    let size = crate::state::Usage {
        current,
        history,
        journal,
        other,
    };
    ensure!(
        size.checked_total() == Some(counter.bytes),
        "logical size split {size:?} does not add up to {}",
        counter.bytes
    );
    Ok(Some(size))
}

/// Encode the logical size row for `size` after `applied`.
fn logical_size_row(applied: u64, size: crate::state::Usage) -> Vec<u8> {
    use prost::Message;
    crate::proto::state::LogicalSize {
        applied,
        bytes: size.total(),
        current: Some(size.current),
        history: Some(size.history),
        journal: Some(size.journal),
        other: Some(size.other),
    }
    .encode_to_vec()
}

/// The first key after every `etcd/current/` key.
const CURRENT_END: &[u8] = b"etcd/current0";

impl StateMachine {
    /// Build the derived state from `reads`, the applied state of a shared base.
    async fn load(
        admin: Arc<slatedb::admin::Admin>,
        location: Arc<transfer::Location>,
        reads: StateView,
        shared: shared::Shared,
    ) -> Result<Self> {
        let applied = decode_applied(reads.get(APPLIED).await?)?;
        let applied_term = read_applied_term(&reads, applied).await?;
        let revision = read_revision(&reads).await?;
        let compact_revision = read_compact_revision(&reads).await?;
        ensure!(
            compact_revision <= revision,
            "compaction exceeds current revision"
        );
        let compaction = compaction::load(&reads).await?;
        let leases = crate::lease::load(&reads).await?;
        let auth = match reads.get(crate::auth::KEY).await? {
            Some(data) => serde_json::from_slice(&data)?,
            None => crate::auth::Store::default(),
        };
        let alarms = match reads.get(crate::maintenance::ALARMS).await? {
            Some(data) => serde_json::from_slice(&data)?,
            None => vec![],
        };
        let (members, members_row) = cluster::load(&reads, applied).await?;
        // Each batch stores the counter row with the apply marker, so a base needs no full scan.
        let logical_bytes = load_logical_size(&reads, applied).await?;
        Ok(Self {
            members: Arc::new(members),
            admin,
            metrics: Arc::new(crate::metrics::StateMeters::new()?),
            quota: 0,
            quota_flag: 0,
            current: current::CurrentRows::default(),
            key_index: key_index::KeyIndex::load(&reads).await?,
            logical_bytes,
            write_batches: 0,
            alarms,
            auth: Arc::new(auth),
            applied,
            applied_term,
            entry_term: applied_term,
            durable_applied: applied,
            revision,
            compact_revision,
            compaction,
            compaction_plan: compaction::Planner::default(),
            leases: Arc::new(leases),
            watch_capture: None,
            location,
            members_row,
            members_mismatch: None,
            members_checked: None,
            reads,
            shared,
        })
    }

    /// The fields that `load` builds from the rows, in one text. Two states at one index must
    /// give the same text, whether they applied the entries or loaded a base. The membership is
    /// its row digest, because the in-memory set before the seed is member-local.
    #[cfg(test)]
    pub(crate) fn loaded_fields(&self) -> String {
        format!(
            "{} {} {} {} {:?} {} {} {:?} {:?} {:?} {}",
            self.applied,
            self.applied_term,
            self.revision,
            self.compact_revision,
            self.compaction,
            serde_json::to_string(self.leases.as_ref()).unwrap_or_default(),
            serde_json::to_string(self.auth.as_ref()).unwrap_or_default(),
            self.alarms,
            self.members_row.as_ref().map(|row| &row.digest),
            self.logical_bytes,
            self.key_index.len(),
        )
    }

    /// The applied state that apply and the apply owner read.
    pub(crate) fn applied_state(&self) -> &StateView {
        &self.reads
    }

    /// Open an empty in-memory state for the reference of the deterministic simulation.
    ///
    /// Apply writes each batch into one sorted map at once. The state has no SlateDB database,
    /// no materializer, and no checkpoint. Its shared state is empty, and apply does not use it.
    /// Apply uses the rules of shared
    /// state mode, because the members of a shared-mode simulation use them. The checkpoint
    /// namespace is in an unused in-memory object store, and no apply path reads it.
    #[cfg(test)]
    pub(crate) async fn open_memory() -> Result<Self> {
        let store = Arc::new(slatedb::object_store::memory::InMemory::new());
        let location = transfer::Location::new("state");
        let admin =
            Arc::new(slatedb::admin::Admin::builder(location.root(), store.clone()).build());
        let reads = StateView::Memory(view::MemoryView::default());
        // The overlay and base stay empty. Apply writes the rows into `reads`.
        let source = shared::offline_source(store, "", StateCache::default())?;
        let options = shared::tests::options();
        let shared = shared::Shared::new(
            Arc::new(view::Base::empty()),
            source,
            uuid::Uuid::nil(),
            options.pin_max,
            Arc::new(overlay::Holders::new(options.overlay_max_bytes)),
        );
        Self::load(admin, location, reads, shared).await
    }

    /// Open a state for a test on the in-memory store of `dir`. A later open of the same `dir`
    /// opens the same store, at its newest checkpoint.
    #[cfg(test)]
    pub(crate) async fn open_test(dir: &Path) -> Result<Self> {
        Self::open_test_store(crate::object::test_store(dir), "cluster").await
    }

    /// Open a state for a test at `root` in `store`, as the only voter of its cluster.
    #[cfg(test)]
    pub(crate) async fn open_test_store(
        store: Arc<dyn slatedb::object_store::ObjectStore>,
        root: &str,
    ) -> Result<Self> {
        let cache = StateCache::default();
        Self::open_shared(store, root, "test", cache, &shared::tests::options()).await
    }

    /// Write `batch` into a state from `open_memory`, outside apply. A test changes the rows
    /// with this.
    #[cfg(test)]
    pub(crate) fn write_memory(&mut self, batch: &WriteBatch) {
        let StateView::Memory(rows) = &mut self.reads else {
            panic!("the state is not in memory");
        };
        rows.write(batch);
    }

    /// Store `rows` as the state at the next index, outside apply. They reach no derived state,
    /// so a test stores corrupt rows with this.
    #[cfg(test)]
    pub(crate) fn write_raw<K: AsRef<[u8]>, V: AsRef<[u8]>>(&mut self, rows: &[(K, V)]) {
        let index = self.applied + 1;
        let mut batch = WriteBatch::new();
        for (key, value) in rows {
            batch.put(key.as_ref(), value.as_ref());
        }
        mark_applied(&mut batch, index, self.entry_term);
        self.shared.overlay.push(index, Arc::new(batch));
        self.applied = index;
    }

    /// Pin the applied state for a read that runs outside apply.
    pub(crate) fn pinned_state(&self) -> StateView {
        // A clone of the in-memory state of a test keeps its rows.
        #[cfg(test)]
        if let StateView::Memory(_) = &self.reads {
            return self.reads.clone();
        }
        self.shared.pinned()
    }

    /// Mark `index` applied in `batch`, with the term of its entry from `entry_term`.
    fn mark_applied(&self, batch: &mut WriteBatch, index: u64) {
        mark_applied(batch, index, self.entry_term);
    }

    async fn write_batch(&mut self, batch: WriteBatch, index: u64) -> Result<()> {
        let size = self
            .logical_size_after(&batch, None, self.logical_bytes)
            .await
            .map_err(crate::storage_fault::read_cause)?;
        let size = self.store_batch(batch, index, size).await?;
        self.logical_bytes = size;
        self.applied_term = self.entry_term;
        Ok(())
    }

    /// Store `batch` and return `size`.
    async fn store_batch(
        &mut self,
        mut batch: WriteBatch,
        index: u64,
        size: crate::state::Usage,
    ) -> Result<crate::state::Usage> {
        if batch
            .keys()
            .all(|key| key == APPLIED || key == APPLIED_TERM)
        {
            // An entry that changes no state writes no batch. Otherwise each announcement would
            // dirty the memtable, and its flush would cause the next announcement. The overlay
            // still records that the state at `index` is the state after its newest batch.
            self.shared.overlay.cover(index);
            return Ok(size);
        }
        self.put_logical_size(&mut batch, index, size);
        let batch = Arc::new(batch);
        match &mut self.reads {
            #[cfg(test)]
            StateView::Memory(rows) => rows.write(&batch),
            // Apply reads the overlay at once. The leader materializer writes the `Db` later.
            StateView::Shared(_) => self.shared.overlay.push(index, batch.clone()),
        }
        self.write_batches += 1;
        for (key, value) in batch.rows() {
            if let Some(capture) = &mut self.watch_capture {
                capture.record(key, value);
            }
            self.current.publish(key, value);
            self.key_index.publish(key, value)?;
        }
        self.key_index.commit(index);
        Ok(size)
    }

    /// Store the logical size `size` at `index` in `batch`.
    fn put_logical_size(&self, batch: &mut WriteBatch, index: u64, size: crate::state::Usage) {
        // The counter is outside `etcd/`, so it does not count itself.
        batch.put(LOGICAL_SIZE, logical_size_row(index, size));
    }

    /// Return the Watch events of the work since `previous`, if capture is enabled.
    pub(crate) fn take_watch_batch(&mut self, previous: i64) -> Option<crate::watch::Batch> {
        let revision = self.revision;
        self.watch_capture.as_mut()?.take(previous, revision)
    }

    pub(crate) async fn close(&self) -> Result<()> {
        // Raft keeps acknowledged writes durable. A member has no writer of its own here.
        Ok(())
    }
}

/// Store the apply position: the index and the Raft term of the last entry of a batch.
fn mark_applied(batch: &mut WriteBatch, index: u64, term: u64) {
    batch.put(APPLIED, index.to_be_bytes());
    batch.put(APPLIED_TERM, applied_term_row(index, term));
}

/// Encode the `meta/applied-term` row.
pub(crate) fn applied_term_row(index: u64, term: u64) -> [u8; 16] {
    let mut row = [0; 16];
    row[..8].copy_from_slice(&index.to_be_bytes());
    row[8..].copy_from_slice(&term.to_be_bytes());
    row
}

pub(crate) use crate::storage_fault::stored;

/// Decode the `meta/applied` row. A state without the row has applied nothing.
fn decode_applied(row: Option<bytes::Bytes>) -> Result<u64> {
    Ok(match row {
        Some(bytes) => {
            u64::from_be_bytes(bytes.as_ref().try_into().context("invalid apply marker")?)
        }
        None => 0,
    })
}

/// Read the term of the entry at `applied`. Zero means that the term is unknown: the row is
/// missing, or does not hold the applied index.
async fn read_applied_term(db: &impl StateRead, applied: u64) -> Result<u64> {
    let Some(row) = db.get(APPLIED_TERM).await? else {
        return Ok(0);
    };
    let row: [u8; 16] = row.as_ref().try_into().context("invalid applied term")?;
    let index = u64::from_be_bytes(row[..8].try_into()?);
    let term = u64::from_be_bytes(row[8..].try_into()?);
    Ok(if index == applied { term } else { 0 })
}

async fn read_revision(db: &impl StateRead) -> Result<i64> {
    Ok(match db.get(mvcc::REVISION).await? {
        Some(bytes) => i64::from_be_bytes(bytes.as_ref().try_into().context("invalid revision")?),
        None => 1,
    })
}

async fn read_compact_revision(db: &impl StateRead) -> Result<i64> {
    Ok(match db.get(mvcc::COMPACT_REVISION).await? {
        Some(bytes) => i64::from_be_bytes(
            bytes
                .as_ref()
                .try_into()
                .context("invalid compact revision")?,
        ),
        None => -1,
    })
}

/// Return true when a native snapshot or backup can hold `key`.
///
/// This binary never writes a derived meta row to an image or backup. Readers accept the derived
/// rows, and restore drops them.
fn snapshot_key(key: &[u8]) -> bool {
    key.starts_with(DATA) || key.starts_with(b"etcd/") || key == APPLIED || derived_key(key)
}

/// Return true for a meta row that each state derives again: the applied term, the logical
/// size counter, and the progress of a shared restore. Format 4 images and backups omit these
/// rows.
fn derived_key(key: &[u8]) -> bool {
    key == APPLIED_TERM || key == LOGICAL_SIZE || key == shared::PROGRESS
}

fn data_key(key: &str) -> Vec<u8> {
    [DATA, key.as_bytes()].concat()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod meta_cache_tests {
    use super::*;

    #[test]
    fn the_meta_cache_default_is_a_bounded_sixteenth_of_memory() {
        const GIB: u64 = 1024 * 1024 * 1024;
        assert_eq!(meta_cache_bytes_for(None), META_CACHE_MIN);
        assert_eq!(
            meta_cache_bytes_for(Some(512 * 1024 * 1024)),
            META_CACHE_MIN
        );
        assert_eq!(meta_cache_bytes_for(Some(16 * GIB)), GIB);
        assert_eq!(meta_cache_bytes_for(Some(32 * GIB)), 2 * GIB);
        assert_eq!(meta_cache_bytes_for(Some(256 * GIB)), META_CACHE_MAX);
        assert!(auto_meta_cache_bytes() >= META_CACHE_MIN);
    }

    fn files(
        files: &'static [(&'static str, &'static str)],
    ) -> impl Fn(&std::path::Path) -> Option<String> {
        move |path| {
            files
                .iter()
                .find(|(p, _)| std::path::Path::new(p) == path)
                .map(|(_, v)| v.to_string())
        }
    }

    const GIB: u64 = 1 << 30;

    #[test]
    fn a_v2_service_takes_the_smallest_limit_on_its_path() {
        let cgroup = "0::/system.slice/etcd.service\n";
        let mounts = "46 43 0:30 / /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw,nsdelegate\n";
        // The service has no limit of its own; its slice has 2 GiB.
        let read = files(&[
            (
                "/sys/fs/cgroup/system.slice/etcd.service/memory.max",
                "max\n",
            ),
            ("/sys/fs/cgroup/system.slice/memory.max", "2147483648\n"),
        ]);
        assert_eq!(cgroup_memory_limit(cgroup, mounts, &read), Some(2 * GIB));
        let read = files(&[
            (
                "/sys/fs/cgroup/system.slice/etcd.service/memory.max",
                "1073741824\n",
            ),
            ("/sys/fs/cgroup/system.slice/memory.max", "2147483648\n"),
        ]);
        assert_eq!(cgroup_memory_limit(cgroup, mounts, &read), Some(GIB));
        // No limit anywhere: the host memory decides.
        let read = files(&[(
            "/sys/fs/cgroup/system.slice/etcd.service/memory.max",
            "max\n",
        )]);
        assert_eq!(cgroup_memory_limit(cgroup, mounts, &read), None);
    }

    #[test]
    fn a_container_reads_the_limit_at_its_namespace_root() {
        // A cgroup namespace shows the container's own cgroup as `/`.
        let cgroup = "0::/\n";
        let mounts = "600 590 0:31 / /sys/fs/cgroup ro - cgroup2 cgroup2 rw\n";
        let read = files(&[("/sys/fs/cgroup/memory.max", "4294967296\n")]);
        assert_eq!(cgroup_memory_limit(cgroup, mounts, &read), Some(4 * GIB));
    }

    #[test]
    fn a_hybrid_host_reads_the_v1_memory_limit() {
        // Both versions are mounted, and the memory controller stays on v1.
        let cgroup = "9:memory:/system.slice/etcd.service\n\
                      0::/system.slice/etcd.service\n";
        let mounts = "29 25 0:26 / /sys/fs/cgroup/unified rw - cgroup2 cgroup2 rw\n\
                      30 25 0:27 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n";
        let read = files(&[(
            "/sys/fs/cgroup/memory/system.slice/etcd.service/memory.limit_in_bytes",
            "2147483648\n",
        )]);
        assert_eq!(cgroup_memory_limit(cgroup, mounts, &read), Some(2 * GIB));
    }

    #[test]
    fn a_v1_memory_hierarchy_takes_the_smallest_limit_on_its_path() {
        let cgroup = "12:cpu,cpuacct:/system.slice/etcd.service\n\
                      9:memory:/system.slice/etcd.service\n";
        let mounts = "30 25 0:27 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n\
                      31 25 0:28 / /sys/fs/cgroup/cpu,cpuacct rw - cgroup cgroup rw,cpu,cpuacct\n";
        let read = files(&[
            (
                "/sys/fs/cgroup/memory/system.slice/etcd.service/memory.limit_in_bytes",
                "9223372036854771712\n",
            ),
            (
                "/sys/fs/cgroup/memory/system.slice/memory.limit_in_bytes",
                "3221225472\n",
            ),
            (
                "/sys/fs/cgroup/memory/memory.limit_in_bytes",
                "9223372036854771712\n",
            ),
        ]);
        assert_eq!(cgroup_memory_limit(cgroup, mounts, &read), Some(3 * GIB));
    }
}
