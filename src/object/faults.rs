//! Inject faults at the ObjectStore boundary without changing SlateDB.

use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use slatedb::object_store::path::Path;
use slatedb::object_store::*;
use tokio::sync::Semaphore;

#[derive(Debug)]
pub(crate) struct FaultStore {
    inner: Arc<dyn ObjectStore>,
    mode: AtomicU8,
    pub entered: Semaphore,
    pub release: Semaphore,
    /// Wakes stalled puts after a mode change.
    resumed: tokio::sync::Notify,
    /// The delay of `DELAY_SST_GET` and `DELAY_SHARED`, in milliseconds.
    delay_ms: std::sync::atomic::AtomicU64,
    /// The paths of puts and copy targets, and of reads, for access tests.
    pub written: std::sync::Mutex<std::collections::BTreeSet<String>>,
    pub read: std::sync::Mutex<std::collections::BTreeSet<String>>,
    /// The put that `DETACH_STATE_PUT` kept.
    detached: std::sync::Mutex<Option<(Path, PutPayload, PutOptions)>>,
    /// True while the mode is `HOLD_WAL_PUT`.
    wal_held: Arc<tokio::sync::watch::Sender<bool>>,
    /// The puts that `HOLD_WAL_PUT` started and that have not landed yet.
    wal_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    /// Lists of the compacted SSTs and deletes in the shared database, as each starts: the
    /// requests of a garbage collector.
    pub collected: Arc<std::sync::atomic::AtomicUsize>,
    /// Reads, puts, and lists in the shared database, as each starts. An open writer polls its
    /// manifest, so its tasks add to it all the time.
    pub state_requests: Arc<std::sync::atomic::AtomicUsize>,
    /// The reads of SSTs so far.
    pub sst_gets: std::sync::atomic::AtomicUsize,
    /// True in `HOLD_COMPACTED_LIST`.
    list_held: Arc<tokio::sync::watch::Sender<bool>>,
}

pub(crate) const FAIL_PUT: u8 = 1;
pub(crate) const PAUSE_PUT: u8 = 2;
pub(crate) const LOSE_PUT_REPLY: u8 = 3;
pub(crate) const FAIL_GET: u8 = 4;
pub(crate) const FAIL_SST_GET: u8 = 5;
/// Hold every put until the mode changes, like a stalled object store.
pub(crate) const STALL_PUT: u8 = 6;
/// Hold every put of the shared database, but not the claims beside it.
pub(crate) const STALL_STATE_PUT: u8 = 8;
/// Delay every SST read, by 120 ms unless `set_delay` changes it, like a slow object store.
pub(crate) const DELAY_SST_GET: u8 = 9;
/// Report the next SST read as missing, like an SST that GC deleted.
pub(crate) const LOSE_SST_ONCE: u8 = 7;
/// Fail every put of the shared database, like a bucket that denies writes. Claims beside it
/// still succeed.
pub(crate) const FAIL_STATE_PUT: u8 = 11;
/// Return manifests of the shared database that do not decode, like a newer manifest format.
pub(crate) const CORRUPT_MANIFEST: u8 = 12;
/// Hold every read of the bootstrap marker and claim until the mode changes.
pub(crate) const STALL_BOOTSTRAP_READ: u8 = 13;
/// Hold every read of a manifest of the shared database until the mode changes.
pub(crate) const STALL_MANIFEST_READ: u8 = 14;
/// Hold the next read of a manifest of the shared database until `release`.
pub(crate) const PAUSE_MANIFEST_READ: u8 = 15;
/// Delay every read and put of the shared objects, by 120 ms unless `set_delay` changes it, like
/// the latency of S3.
pub(crate) const DELAY_SHARED: u8 = 16;
/// Report the next two SST reads as missing. A failed cache load in SlateDB falls back to one
/// direct read, so only this mode fails a read that goes through the block cache.
pub(crate) const LOSE_SST_TWICE: u8 = 10;
/// Fail every SST read with a retryable error, like a local file with a persistent I/O error.
pub(crate) const RETRYABLE_SST_GET: u8 = 17;
/// Report the next two SST reads as missing, like `LOSE_SST_TWICE`. Then fail every read, like
/// `FAIL_GET`.
pub(crate) const LOSE_SST_TWICE_THEN_FAIL: u8 = 18;
/// The second step of `LOSE_SST_TWICE_THEN_FAIL`.
const LOSE_SST_ONCE_THEN_FAIL: u8 = 19;
/// Report the next two SST reads as missing, like `LOSE_SST_TWICE`. Then `STATE_OUTAGE`.
pub(crate) const LOSE_SST_TWICE_THEN_OUTAGE: u8 = 34;
/// The second step of `LOSE_SST_TWICE_THEN_OUTAGE`.
const LOSE_SST_ONCE_THEN_OUTAGE: u8 = 35;
/// Fail every delete in the shared database, like a credential that can create but not delete
/// objects there.
pub(crate) const FAIL_STATE_DELETE: u8 = 20;
/// Store the next put in the shared database, then report a timeout, like a reply that the
/// network lost.
pub(crate) const LOSE_STATE_PUT_REPLY: u8 = 21;
/// Fail every put and every delete in the shared database, like a read-only credential.
pub(crate) const READ_ONLY_STATE: u8 = 22;
/// Report a timeout for the next put in the shared database, and keep the put. `land` writes it
/// later, like a request that reaches the store after its caller stopped waiting.
pub(crate) const DETACH_STATE_PUT: u8 = 23;
/// Delete each object in the shared database, then report a refusal, like a refused delete of
/// an object that another client removed.
pub(crate) const GONE_STATE_DELETE: u8 = 24;
/// Delete each object in the shared database, then report it as not found.
pub(crate) const NOT_FOUND_STATE_DELETE: u8 = 25;
/// Hold every SST read until the mode changes. Each held read adds an `entered` permit.
pub(crate) const HOLD_SST_GET: u8 = 26;
/// Fail every read, list, put, and multipart upload of the shared database with a retryable
/// error, like an S3 outage that returns 503. Claims beside it still succeed.
pub(crate) const STATE_OUTAGE: u8 = 27;
/// Hold every put of a WAL SST of the shared database until the mode changes, like a request
/// that is already on its way to the store: the put lands also when its caller stops waiting.
/// Each held put adds an `entered` permit. `wal_in_flight` counts the puts not landed yet.
pub(crate) const HOLD_WAL_PUT: u8 = 28;
/// Fail every read of a WAL SST of the shared database, as the WAL replay of an open reads
/// them, with an error that does not retry.
pub(crate) const FAIL_WAL_GET: u8 = 29;
/// Hold every read of a WAL SST of the shared database until the mode changes. Each held read
/// adds an `entered` permit.
pub(crate) const HOLD_WAL_GET: u8 = 30;
/// Pass the reads of WAL SSTs until the open puts its fence WAL SST, then `FAIL_WAL_GET`: the
/// open fences, then fails in its WAL replay.
pub(crate) const FAIL_WAL_GET_AFTER_FENCE: u8 = 31;
/// The same with `HOLD_WAL_GET`: the open fences, then waits in its WAL replay.
pub(crate) const HOLD_WAL_GET_AFTER_FENCE: u8 = 32;
/// Hold each list of the compacted SSTs until the mode changes, as a collector's pass that
/// runs. `collected` counts it when it starts.
pub(crate) const HOLD_COMPACTED_LIST: u8 = 33;
/// Fail every read of the mark of `object::retired`. Each one adds an `entered` permit.
pub(crate) const FAIL_RETIRED_GET: u8 = 36;

impl FaultStore {
    /// True for a list in the shared database during `STATE_OUTAGE`.
    fn outage(&self, prefix: Option<&Path>) -> bool {
        self.mode.load(Ordering::SeqCst) == STATE_OUTAGE
            && prefix.is_some_and(|prefix| format!("{prefix}/").contains("shared/state/"))
    }

    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            mode: AtomicU8::new(0),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            resumed: tokio::sync::Notify::new(),
            delay_ms: std::sync::atomic::AtomicU64::new(120),
            written: Default::default(),
            read: Default::default(),
            detached: Default::default(),
            wal_held: Arc::new(tokio::sync::watch::channel(false).0),
            wal_in_flight: Default::default(),
            collected: Default::default(),
            state_requests: Default::default(),
            sst_gets: Default::default(),
            list_held: Arc::new(tokio::sync::watch::channel(false).0),
        }
    }

    /// The puts of `HOLD_WAL_PUT` that have not landed yet.
    pub fn wal_in_flight(&self) -> usize {
        self.wal_in_flight.load(Ordering::SeqCst)
    }

    /// The requests of a garbage collector so far. See `collected`.
    pub fn collected(&self) -> usize {
        self.collected.load(Ordering::SeqCst)
    }

    fn count(&self, path: &Path) {
        let one = usize::from(state(path));
        self.state_requests.fetch_add(one, Ordering::SeqCst);
    }

    /// Write the put that `DETACH_STATE_PUT` kept.
    pub async fn land(&self) -> Result<PutResult> {
        let detached = self.detached.lock().unwrap().take();
        let (path, payload, options) = detached.expect("no detached put");
        self.inner.put_opts(&path, payload, options).await
    }

    pub fn set(&self, mode: u8) {
        self.mode.store(mode, Ordering::SeqCst);
        self.wal_held.send_replace(mode == HOLD_WAL_PUT);
        self.list_held.send_replace(mode == HOLD_COMPACTED_LIST);
        self.resumed.notify_waiters();
    }

    pub fn set_delay(&self, delay: std::time::Duration) {
        self.delay_ms
            .store(delay.as_millis() as u64, Ordering::SeqCst);
    }

    /// Wait for the delay of `DELAY_SHARED` on a shared object.
    async fn lag(&self, path: &Path) {
        if self.mode.load(Ordering::SeqCst) == DELAY_SHARED && path.as_ref().contains("shared/") {
            let delay = self.delay_ms.load(Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        }
    }

    /// Wait while the mode is `mode`.
    async fn hold(&self, mode: u8) {
        loop {
            let resumed = self.resumed.notified();
            if self.mode.load(Ordering::SeqCst) != mode {
                return;
            }
            resumed.await;
        }
    }

    async fn stall(&self, path: &Path) {
        loop {
            let resumed = self.resumed.notified();
            match self.mode.load(Ordering::SeqCst) {
                STALL_PUT => {}
                STALL_STATE_PUT if state(path) => {}
                _ => return,
            }
            resumed.await;
        }
    }
}

/// Return true for an object of the shared database.
fn state(path: &Path) -> bool {
    path.as_ref().contains("shared/state/")
}

/// Return true for a WAL SST of the shared database.
fn wal_sst(path: &Path) -> bool {
    path.as_ref().contains("shared/state/wal/") && path.as_ref().ends_with(".sst")
}

/// Return true for a list of the compacted SSTs of the shared database.
fn compacted(prefix: Option<&Path>) -> bool {
    prefix.is_some_and(|prefix| prefix.as_ref().contains("shared/state/compacted"))
}

/// A retryable error, as for a 503 reply of S3.
fn outage() -> Error {
    Error::Generic {
        store: "injected",
        source: std::io::Error::other("injected outage").into(),
    }
}

fn error() -> Error {
    Error::NotSupported {
        source: std::io::Error::new(std::io::ErrorKind::Unsupported, "injected failure").into(),
    }
}

impl fmt::Display for FaultStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.written.lock().unwrap().insert(path.to_string());
        self.count(path);
        if self.mode.load(Ordering::SeqCst) == HOLD_WAL_PUT
            && path.as_ref().contains("shared/state/wal/")
        {
            let (inner, path) = (self.inner.clone(), path.clone());
            let mut held = self.wal_held.subscribe();
            let in_flight = self.wal_in_flight.clone();
            in_flight.fetch_add(1, Ordering::SeqCst);
            self.entered.add_permits(1);
            // The put runs on its own task, so a caller that drops it does not cancel it.
            let put = tokio::spawn(async move {
                let _ = held.wait_for(|held| !*held).await;
                let result = inner.put_opts(&path, payload, options).await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                result
            });
            return put.await.expect("a held WAL put panicked");
        }
        self.stall(path).await;
        self.lag(path).await;
        if matches!(
            self.mode.load(Ordering::SeqCst),
            FAIL_STATE_PUT | READ_ONLY_STATE
        ) && state(path)
        {
            self.entered.add_permits(1);
            return Err(error());
        }
        if self.mode.load(Ordering::SeqCst) == STATE_OUTAGE && state(path) {
            return Err(outage());
        }
        let order = Ordering::SeqCst;
        if state(path)
            && self
                .mode
                .compare_exchange(DETACH_STATE_PUT, 0, order, order)
                .is_ok()
        {
            *self.detached.lock().unwrap() = Some((path.clone(), payload, options));
            return Err(Error::Generic {
                store: "injected",
                source: std::io::Error::new(std::io::ErrorKind::TimedOut, "detached put").into(),
            });
        }
        let order = Ordering::SeqCst;
        if state(path)
            && self
                .mode
                .compare_exchange(LOSE_STATE_PUT_REPLY, 0, order, order)
                .is_ok()
        {
            self.inner.put_opts(path, payload, options).await?;
            self.entered.add_permits(1);
            return Err(Error::Generic {
                store: "injected",
                source: std::io::Error::new(std::io::ErrorKind::TimedOut, "lost reply").into(),
            });
        }
        if wal_sst(path) {
            let order = Ordering::SeqCst;
            for (armed, then) in [
                (FAIL_WAL_GET_AFTER_FENCE, FAIL_WAL_GET),
                (HOLD_WAL_GET_AFTER_FENCE, HOLD_WAL_GET),
            ] {
                if self.mode.load(order) == armed {
                    let put = self.inner.put_opts(path, payload, options).await;
                    let _ = self.mode.compare_exchange(armed, then, order, order);
                    return put;
                }
            }
        }
        if path.as_ref().ends_with(".sst") {
            match self.mode.load(Ordering::SeqCst) {
                FAIL_PUT => {
                    self.entered.add_permits(1);
                    return Err(error());
                }
                PAUSE_PUT => {
                    self.mode.store(0, Ordering::SeqCst);
                    self.entered.add_permits(1);
                    self.release.acquire().await.unwrap().forget();
                }
                LOSE_PUT_REPLY => {
                    self.mode.store(0, Ordering::SeqCst);
                    self.inner.put_opts(path, payload, options).await?;
                    self.entered.add_permits(1);
                    return Err(Error::Generic {
                        store: "injected",
                        source: std::io::Error::new(std::io::ErrorKind::TimedOut, "lost reply")
                            .into(),
                    });
                }
                _ => {}
            }
        }
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.stall(path).await;
        if self.mode.load(Ordering::SeqCst) == STATE_OUTAGE && state(path) {
            return Err(outage());
        }
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        self.count(path);
        let sst = usize::from(path.as_ref().ends_with(".sst"));
        self.sst_gets.fetch_add(sst, Ordering::SeqCst);
        self.read.lock().unwrap().insert(path.to_string());
        self.lag(path).await;
        if wal_sst(path) {
            match self.mode.load(Ordering::SeqCst) {
                FAIL_WAL_GET => {
                    self.entered.add_permits(1);
                    return Err(error());
                }
                HOLD_WAL_GET => {
                    self.entered.add_permits(1);
                    self.hold(HOLD_WAL_GET).await;
                }
                _ => {}
            }
        }
        if self.mode.load(Ordering::SeqCst) == STATE_OUTAGE && state(path) {
            return Err(outage());
        }
        if self.mode.load(Ordering::SeqCst) == FAIL_RETIRED_GET
            && path.as_ref().ends_with("shared/retired.json")
        {
            self.entered.add_permits(1);
            return Err(outage());
        }
        if path.as_ref().contains("shared/bootstrap") {
            self.hold(STALL_BOOTSTRAP_READ).await;
        }
        if state(path) && path.as_ref().ends_with(".manifest") {
            self.hold(STALL_MANIFEST_READ).await;
            let pause = Ordering::SeqCst;
            if self
                .mode
                .compare_exchange(PAUSE_MANIFEST_READ, 0, pause, pause)
                .is_ok()
            {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
        }
        let mode = self.mode.load(Ordering::SeqCst);
        let losing = [
            LOSE_SST_ONCE,
            LOSE_SST_TWICE,
            LOSE_SST_TWICE_THEN_FAIL,
            LOSE_SST_ONCE_THEN_FAIL,
            LOSE_SST_TWICE_THEN_OUTAGE,
            LOSE_SST_ONCE_THEN_OUTAGE,
        ];
        if losing.contains(&mode) && path.as_ref().ends_with(".sst") {
            let next = match mode {
                LOSE_SST_TWICE => LOSE_SST_ONCE,
                LOSE_SST_TWICE_THEN_FAIL => LOSE_SST_ONCE_THEN_FAIL,
                LOSE_SST_ONCE_THEN_FAIL => FAIL_GET,
                LOSE_SST_TWICE_THEN_OUTAGE => LOSE_SST_ONCE_THEN_OUTAGE,
                LOSE_SST_ONCE_THEN_OUTAGE => STATE_OUTAGE,
                _ => 0,
            };
            self.mode.store(next, Ordering::SeqCst);
            self.entered.add_permits(1);
            return Err(Error::NotFound {
                path: path.to_string(),
                source: std::io::Error::new(std::io::ErrorKind::NotFound, "injected loss").into(),
            });
        }
        if mode == HOLD_SST_GET && path.as_ref().ends_with(".sst") {
            self.entered.add_permits(1);
            self.hold(HOLD_SST_GET).await;
        }
        if mode == DELAY_SST_GET && path.as_ref().ends_with(".sst") {
            let delay = self.delay_ms.load(Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        }
        if mode == RETRYABLE_SST_GET && path.as_ref().ends_with(".sst") {
            return Err(Error::Generic {
                store: "injected",
                source: std::io::Error::other("injected I/O error").into(),
            });
        }
        if mode == FAIL_GET || (mode == FAIL_SST_GET && path.as_ref().ends_with(".sst")) {
            self.entered.add_permits(1);
            return Err(error());
        }
        if mode == CORRUPT_MANIFEST && state(path) && path.as_ref().ends_with(".manifest") {
            let mut result = self.inner.get_opts(path, options).await?;
            let garbage = bytes::Bytes::from_static(b"not a manifest");
            result.range = 0..garbage.len() as u64;
            result.meta.size = garbage.len() as u64;
            result.payload =
                GetResultPayload::Stream(Box::pin(futures::stream::once(async { Ok(garbage) })));
            return Ok(result);
        }
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        use futures::StreamExt;
        let collected = self.collected.clone();
        let paths = paths
            .inspect(move |path| {
                if path.as_ref().is_ok_and(state) {
                    collected.fetch_add(1, Ordering::SeqCst);
                }
            })
            .boxed();
        let mode = self.mode.load(Ordering::SeqCst);
        let faulty = [
            FAIL_STATE_DELETE,
            READ_ONLY_STATE,
            GONE_STATE_DELETE,
            NOT_FOUND_STATE_DELETE,
        ];
        if !faulty.contains(&mode) {
            return self.inner.delete_stream(paths);
        }
        let inner = self.inner.clone();
        paths
            .then(move |path| {
                let inner = inner.clone();
                async move {
                    let path = path?;
                    if !state(&path) {
                        return inner.delete(&path).await.map(|()| path);
                    }
                    if mode == GONE_STATE_DELETE || mode == NOT_FOUND_STATE_DELETE {
                        inner.delete(&path).await?;
                    }
                    if mode == NOT_FOUND_STATE_DELETE {
                        return Err(Error::NotFound {
                            path: path.to_string(),
                            source: "injected".into(),
                        });
                    }
                    Err(error())
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        if let Some(prefix) = prefix {
            self.count(prefix);
        }
        if self.outage(prefix) {
            return Box::pin(futures::stream::once(async { Err(outage()) }));
        }
        if !compacted(prefix) {
            return self.inner.list(prefix);
        }
        // Count and hold the list when it starts, at the first poll, as a request would.
        use futures::StreamExt;
        let (inner, prefix) = (self.inner.clone(), prefix.cloned());
        let (collected, mut held) = (self.collected.clone(), self.list_held.subscribe());
        let started = async move {
            collected.fetch_add(1, Ordering::SeqCst);
            let _ = held.wait_for(|held| !*held).await;
            inner.list(prefix.as_ref())
        };
        futures::stream::once(started).flatten().boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        if self.outage(prefix) {
            return Err(outage());
        }
        if compacted(prefix) {
            self.collected.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.written.lock().unwrap().insert(to.to_string());
        self.read.lock().unwrap().insert(from.to_string());
        self.inner.copy_opts(from, to, options).await
    }
}
