//! The leader's writer `Db`, without reads.
//!
//! SlateDB keeps the inputs of each compaction for scans, gets, snapshots, and transactions of
//! the writer `Db` that started before the compaction's manifest update, but only for the
//! compactor checkpoint lifetime (`state::COMPACTOR_CHECKPOINT_LIFETIME`). A read of the writer
//! `Db` that runs longer can fail with a missing SST. Members read through `view-` checkpoints
//! instead, which GC keeps while retention keeps them. This type exposes no read, so the short
//! lifetime stays safe when the code changes. Restore opens its own `Db` and reads two rows at
//! its open (`restore::stored_rows`), far below the lifetime.

use std::sync::Arc;

use slatedb::config::{CheckpointOptions, CheckpointScope, CloseOptions, WriteOptions};
use slatedb::{CheckpointCreateResult, Db, DbStatus, VersionedManifest, WriteBatch, WriteHandle};

pub(crate) struct WriterDb(Arc<Db>);

impl WriterDb {
    pub(super) fn new(db: Db) -> Self {
        Self(Arc::new(db))
    }

    /// Share a `Db` that a test also reads.
    #[cfg(test)]
    pub(crate) fn shared(db: Arc<Db>) -> Arc<Self> {
        Arc::new(Self(db))
    }

    pub(crate) async fn write_with_options(
        &self,
        batch: WriteBatch,
        options: &WriteOptions,
    ) -> Result<WriteHandle, slatedb::Error> {
        self.0.write_with_options(batch, options).await
    }

    pub(crate) async fn flush(&self) -> Result<(), slatedb::Error> {
        self.0.flush().await
    }

    pub(crate) async fn close_with_options(
        &self,
        options: CloseOptions,
    ) -> Result<(), slatedb::Error> {
        self.0.close_with_options(options).await
    }

    pub(crate) async fn create_checkpoint(
        &self,
        scope: CheckpointScope,
        options: &CheckpointOptions,
    ) -> Result<CheckpointCreateResult, slatedb::Error> {
        self.0.create_checkpoint(scope, options).await
    }

    /// The manifest in memory. It names SSTs but reads none.
    pub(crate) fn manifest(&self) -> VersionedManifest {
        self.0.manifest()
    }

    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<DbStatus> {
        self.0.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn status(&self) -> DbStatus {
        self.0.status()
    }
}
