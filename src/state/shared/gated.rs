//! A store that a stop cuts off, for SlateDB tasks that nothing else can stop.
//!
//! SlateDB starts tasks inside `DbBuilder::build`, before the build replays the WAL: the compactor
//! and the memtable flusher. A build that fails or is dropped after that point returns no `Db` to
//! close, and they run on. The writer therefore opens on a `Gated` store that stops with the open.
//! The next request of a task then fails, and SlateDB ends its tasks. The garbage collector runs on
//! a `Gated` store too. See `collector`.

use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
    UploadPart,
};

/// A stop that takes effect when it returns. Clones share it.
#[derive(Clone, Debug)]
pub(crate) struct Stop(Arc<tokio::sync::watch::Sender<bool>>);

impl Default for Stop {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(false).0))
    }
}

impl Stop {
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

/// The stop of one collector or one writer, and the stop of its owner.
#[derive(Clone, Debug, Default)]
pub(super) struct Stops {
    pub(super) own: Stop,
    pub(super) owner: Stop,
}

impl Stops {
    pub(super) fn is_stopped(&self) -> bool {
        self.own.is_stopped() || self.owner.is_stopped()
    }

    pub(super) async fn stopped(&self) {
        tokio::select! {
            () = self.own.stopped() => {}
            () = self.owner.stopped() => {}
        }
    }
}

/// Stops `Stop` when it is dropped, unless `keep` came first.
pub(super) struct StopOnDrop(Option<Stop>);

impl StopOnDrop {
    pub(super) fn new(stop: Stop) -> Self {
        Self(Some(stop))
    }

    pub(super) fn keep(mut self) {
        self.0 = None;
    }
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        if let Some(stop) = self.0.take() {
            stop.stop();
        }
    }
}

/// The store of a collector or of a writer `Db`. After a stop it starts no request and drops those
/// in flight. The error does not retry, so SlateDB's tasks that get it end.
#[derive(Debug)]
pub(super) struct Gated {
    inner: Arc<dyn ObjectStore>,
    gate: Gate,
}

/// The stops, and the text of the error after one.
#[derive(Clone, Debug)]
struct Gate {
    stops: Stops,
    why: &'static str,
}

impl Gate {
    fn error(&self) -> Error {
        Error::NotSupported {
            source: self.why.into(),
        }
    }

    async fn pass<T>(&self, call: impl Future<Output = Result<T>>) -> Result<T> {
        if self.stops.is_stopped() {
            return Err(self.error());
        }
        tokio::select! {
            biased;
            () = self.stops.stopped() => Err(self.error()),
            result = call => result,
        }
    }
}

impl fmt::Display for Gated {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Gated({})", self.inner)
    }
}

impl Gated {
    /// `why` is the text of the error after a stop.
    pub(super) fn new(inner: Arc<dyn ObjectStore>, stops: Stops, why: &'static str) -> Arc<Self> {
        let gate = Gate { stops, why };
        Arc::new(Self { inner, gate })
    }

    fn gate_stream<T: Send + 'static>(
        &self,
        inner: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        let state = Some((inner, self.gate.clone()));
        futures::stream::unfold(state, |state| async move {
            let (mut inner, gate) = state?;
            if gate.stops.is_stopped() {
                return Some((Err(gate.error()), None));
            }
            tokio::select! {
                biased;
                () = gate.stops.stopped() => Some((Err(gate.error()), None)),
                item = inner.next() => item.map(|item| (item, Some((inner, gate)))),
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
        self.gate
            .pass(self.inner.put_opts(location, payload, opts))
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, opts);
        Ok(Box::new(GatedUpload {
            inner: self.gate.pass(inner).await?,
            gate: self.gate.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.gate.pass(self.inner.get_opts(location, options)).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.gate
            .pass(self.inner.get_ranges(location, ranges))
            .await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let stops = self.gate.stops.clone();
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
        self.gate.pass(self.inner.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.gate
            .pass(self.inner.copy_opts(from, to, options))
            .await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.gate
            .pass(self.inner.rename_opts(from, to, options))
            .await
    }
}

/// A multipart upload of a `Gated` store. An abort passes also after a stop: it frees the parts.
#[derive(Debug)]
struct GatedUpload {
    inner: Box<dyn MultipartUpload>,
    gate: Gate,
}

#[async_trait]
impl MultipartUpload for GatedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if self.gate.stops.is_stopped() {
            return Box::pin(std::future::ready(Err(self.gate.error())));
        }
        let (part, gate) = (self.inner.put_part(data), self.gate.clone());
        Box::pin(async move { gate.pass(part).await })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.gate.pass(self.inner.complete()).await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
#[path = "gated_tests.rs"]
mod tests;
