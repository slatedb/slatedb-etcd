//! The leader's writer `Db`, without reads.
//!
//! SlateDB keeps the inputs of each compaction for scans, gets, snapshots, and transactions of
//! the writer `Db` that started before the compaction's manifest update, but only for the
//! compactor checkpoint lifetime (`state::COMPACTOR_CHECKPOINT_LIFETIME`). A read of the writer
//! `Db` that runs longer can fail with a missing SST. Members read through `view-` checkpoints
//! instead, which GC keeps while retention keeps them. This type exposes no read, so the short
//! lifetime stays safe when the code changes. Restore reads rows through its own `Db`, which
//! keeps SlateDB's default lifetime.
//!
//! The `Db` runs no embedded garbage collector. Its `Collector` runs beside it, and the close stops
//! the collector first. See `collector`. A `WriterDb` dropped without a close, as by an aborted
//! task, cuts its `Db` off from the store, which ends SlateDB's tasks. See `gated`.

use std::sync::Arc;

use slatedb::config::{CheckpointOptions, CheckpointScope, CloseOptions, WriteOptions};
use slatedb::{CheckpointCreateResult, Db, DbStatus, VersionedManifest, WriteBatch, WriteHandle};

use super::collector::Collector;
use super::gated::{Stop, StopOnDrop};

pub(crate) struct WriterDb {
    db: Arc<Db>,
    /// `None` for settings that collect nothing, and in tests that share the `Db`. Its drop
    /// stops it.
    collector: Option<Collector>,
    /// Its drop cuts the `Db` off from the store, for a `Db` that was not closed.
    _open: Option<StopOnDrop>,
}

impl WriterDb {
    pub(super) fn new(db: Db, open: StopOnDrop, collector: Option<Collector>) -> Self {
        Self {
            db: Arc::new(db),
            collector,
            _open: Some(open),
        }
    }

    /// Share a `Db` that a test also reads.
    #[cfg(test)]
    pub(crate) fn shared(db: Arc<Db>) -> Arc<Self> {
        Arc::new(Self {
            db,
            collector: None,
            _open: None,
        })
    }

    /// The stop of this writer's collector, for a close that may not finish.
    pub(crate) fn collector(&self) -> Option<Stop> {
        self.collector.as_ref().map(Collector::stop_handle)
    }

    pub(crate) async fn write_with_options(
        &self,
        batch: WriteBatch,
        options: &WriteOptions,
    ) -> Result<WriteHandle, slatedb::Error> {
        self.db.write_with_options(batch, options).await
    }

    pub(crate) async fn flush(&self) -> Result<(), slatedb::Error> {
        self.db.flush().await
    }

    /// Stop the collector, close the `Db`, and wait for the collector. The stop comes first, so a
    /// close that is aborted or never ends leaves no collector behind.
    pub(crate) async fn close_with_options(
        &self,
        options: CloseOptions,
    ) -> Result<(), slatedb::Error> {
        if let Some(collector) = &self.collector {
            collector.stop();
        }
        let closed = self.db.close_with_options(options).await;
        if let Some(collector) = &self.collector {
            collector.close().await;
        }
        closed
    }

    pub(crate) async fn create_checkpoint(
        &self,
        scope: CheckpointScope,
        options: &CheckpointOptions,
    ) -> Result<CheckpointCreateResult, slatedb::Error> {
        self.db.create_checkpoint(scope, options).await
    }

    /// The manifest in memory. It names SSTs but reads none.
    pub(crate) fn manifest(&self) -> VersionedManifest {
        self.db.manifest()
    }

    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<DbStatus> {
        self.db.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn status(&self) -> DbStatus {
        self.db.status()
    }
}
