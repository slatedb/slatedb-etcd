//! The garbage collector of the writer `Db`, owned beside the `Db`.
//!
//! SlateDB starts its embedded collector inside `DbBuilder::build`, before the build replays the
//! WAL. A build that fails or is dropped after that point leaves the collector running with no
//! `Db` to close. The writer therefore opens with the embedded collector off and starts this one
//! once the `Db` exists, with the same options.
//!
//! A stop is synchronous. From then on the collector's store starts no request and drops the
//! requests in flight. So no list or delete of the collector follows a close that stopped it, also
//! a close that was aborted or ran past its limit. These stop a collector: its own stop (the close
//! of the `WriterDb`, or its drop), the stop of its owner (`GcStop` of the writer), and the close
//! of the `Db` by SlateDB, also after a failure, as for the embedded collector.

use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use slatedb::config::GarbageCollectorOptions;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use slatedb::GarbageCollectorBuilder;
use slatedb_common::clock::SystemClock;
use slatedb_common::metrics::MetricsRecorder;

/// Retries of each store call of the collector. A pass that fails logs the error and runs again at
/// its next interval, so the collector needs few. With SlateDB's waits of 100 ms to 1 s between
/// tries, a call gives up within a few of its request timeouts.
pub(crate) const GC_STORE_RETRIES: u32 = 3;

/// A stop that takes effect when it returns. Clones share it.
#[derive(Clone, Debug)]
pub(crate) struct GcStop(Arc<tokio::sync::watch::Sender<bool>>);

impl Default for GcStop {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(false).0))
    }
}

impl GcStop {
    pub(crate) fn stop(&self) {
        self.0.send_replace(true);
    }

    pub(crate) fn is_stopped(&self) -> bool {
        *self.0.borrow()
    }

    async fn stopped(&self) {
        let mut stopped = self.0.subscribe();
        // `self` holds the sender, so the wait ends only with the stop.
        let _ = stopped.wait_for(|stopped| *stopped).await;
    }
}

/// The stop of one collector and the stop of its owner.
#[derive(Clone, Debug)]
struct Stops {
    own: GcStop,
    owner: GcStop,
}

impl Stops {
    fn is_stopped(&self) -> bool {
        self.own.is_stopped() || self.owner.is_stopped()
    }

    async fn stopped(&self) {
        tokio::select! {
            () = self.own.stopped() => {}
            () = self.owner.stopped() => {}
        }
    }
}

/// The options of the collector of a `Db` with `settings`, as the embedded collector would run
/// them, with `GC_STORE_RETRIES`. `None` when `settings` collect nothing.
pub(crate) fn options(settings: &slatedb::config::Settings) -> Option<GarbageCollectorOptions> {
    let mut options = settings
        .garbage_collector_options
        .clone()
        .filter(|options| !options.is_empty())?;
    options.metric_level = options.metric_level.or(Some(settings.metric_level));
    options.object_store_max_retries = Some(GC_STORE_RETRIES);
    Some(options)
}

/// A running collector. Its drop stops it.
pub(crate) struct Collector {
    stops: Stops,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Collector {
    /// Start the collector of the `Db` at `path` in `store`, with `status` from that `Db`. A stop
    /// of `owner` and the close of the `Db` stop it too.
    pub(crate) fn start(
        path: String,
        store: Arc<dyn ObjectStore>,
        options: GarbageCollectorOptions,
        clock: Option<Arc<dyn SystemClock>>,
        metrics: Arc<dyn MetricsRecorder>,
        owner: GcStop,
        mut status: tokio::sync::watch::Receiver<slatedb::DbStatus>,
    ) -> Self {
        let stops = Stops {
            own: GcStop::default(),
            owner,
        };
        let gated = Arc::new(Gated {
            inner: store,
            stops: stops.clone(),
        });
        let mut builder = GarbageCollectorBuilder::new(path, gated)
            .with_options(options)
            .with_metrics_recorder(metrics);
        if let Some(clock) = clock {
            builder = builder.with_system_clock(clock);
        }
        let gc = builder.build();
        let stopping = stops.clone();
        let task = tokio::spawn(async move {
            if stopping.is_stopped() {
                return;
            }
            // A stop, or the close of the `Db` by SlateDB, also after a failure: SlateDB stops its
            // embedded collector then too.
            let stopped = async {
                tokio::select! {
                    () = stopping.stopped() => {}
                    _ = status.wait_for(|status| status.close_reason.is_some()) => {
                        stopping.own.stop();
                    }
                }
            };
            // `run` starts the collector at its first poll, so a stop before then is not lost.
            tokio::select! {
                biased;
                ended = gc.run() => {
                    if let Err(error) = ended {
                        tracing::warn!(%error, "the shared writer's garbage collector ended");
                    }
                }
                () = stopped => {
                    if let Err(error) = gc.stop().await {
                        tracing::info!(%error, "the shared writer's garbage collector stopped");
                    }
                }
            }
        });
        Self {
            stops,
            task: Mutex::new(Some(task)),
        }
    }

    /// The stop of this collector alone.
    pub(crate) fn stop_handle(&self) -> GcStop {
        self.stops.own.clone()
    }

    /// Stop the collector. Its store starts no request from now on.
    pub(crate) fn stop(&self) {
        self.stops.own.stop();
    }

    /// Stop the collector and wait for its task.
    pub(crate) async fn close(&self) {
        self.stop();
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            if let Err(error) = task.await {
                tracing::warn!(%error, "the shared writer's garbage collector failed");
            }
        }
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        self.stop();
    }
}

fn stopped() -> Error {
    Error::NotSupported {
        source: "the garbage collector stopped".into(),
    }
}

/// The store of a collector. After a stop it starts no request and drops those in flight. The
/// error does not retry.
#[derive(Debug)]
struct Gated {
    inner: Arc<dyn ObjectStore>,
    stops: Stops,
}

impl fmt::Display for Gated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Gated({})", self.inner)
    }
}

impl Gated {
    async fn gate<T>(&self, call: impl Future<Output = Result<T>>) -> Result<T> {
        if self.stops.is_stopped() {
            return Err(stopped());
        }
        tokio::select! {
            biased;
            () = self.stops.stopped() => Err(stopped()),
            result = call => result,
        }
    }

    fn gate_stream<T: Send + 'static>(
        &self,
        inner: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        let state = Some((inner, self.stops.clone()));
        futures::stream::unfold(state, |state| async move {
            let (mut inner, stops) = state?;
            if stops.is_stopped() {
                return Some((Err(stopped()), None));
            }
            tokio::select! {
                biased;
                () = stops.stopped() => Some((Err(stopped()), None)),
                item = inner.next() => item.map(|item| (item, Some((inner, stops)))),
            }
        })
        .boxed()
    }
}

#[async_trait]
impl ObjectStore for Gated {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.gate(self.inner.put_opts(location, payload, opts))
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.gate(self.inner.put_multipart_opts(location, opts))
            .await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.gate(self.inner.get_opts(location, options)).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.gate(self.inner.get_ranges(location, ranges)).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let stops = self.stops.clone();
        let locations = locations
            .take_while(move |_| std::future::ready(!stops.is_stopped()))
            .boxed();
        self.gate_stream(self.inner.delete_stream(locations))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.gate_stream(self.inner.list(prefix))
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.gate_stream(self.inner.list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.gate(self.inner.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.gate(self.inner.copy_opts(from, to, options)).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.gate(self.inner.rename_opts(from, to, options)).await
    }
}

#[cfg(test)]
#[path = "collector_tests.rs"]
pub(crate) mod tests;
