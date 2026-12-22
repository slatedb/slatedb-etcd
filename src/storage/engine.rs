use std::any::Any;
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
use raft_engine::{Config, Engine, LogBatch};

use super::filesystem::LogFileSystem;

/// The Raft log engine, with a failed sync as an error instead of a panic.
///
/// raft-engine panics when a sync of its files fails. The panic drops the engine, the drop syncs the
/// log file again, and on a disk that still fails this second panic aborts the process. No error
/// names the disk, and nothing of the member stops in order.
///
/// Here the failed call returns an error. No later call writes or syncs, not even the drop: after a
/// failed sync the kernel can drop the dirty pages and report the next sync as good, so only a new
/// process that reads the files again knows what they hold. An engine that failed therefore stays
/// open, with its directory lock, until the process exits.
pub(super) struct LogEngine {
    engine: ManuallyDrop<Engine<LogFileSystem>>,
    failed: AtomicBool,
}

impl LogEngine {
    pub(super) fn open(config: Config, files: Arc<LogFileSystem>) -> Result<Self> {
        Ok(Self {
            engine: ManuallyDrop::new(Engine::open_with_file_system(config, files)?),
            failed: AtomicBool::new(false),
        })
    }

    pub(super) fn write(&self, batch: &mut LogBatch, sync: bool) -> Result<usize> {
        self.guard("write", |engine| engine.write(batch, sync))
    }

    pub(super) fn sync(&self) -> Result<()> {
        self.guard("sync", |engine| engine.sync())
    }

    pub(super) fn purge_expired_files(&self) -> Result<Vec<u64>> {
        self.guard("purge", |engine| engine.purge_expired_files())
    }

    fn guard<T>(
        &self,
        what: &str,
        call: impl FnOnce(&Engine<LogFileSystem>) -> raft_engine::Result<T>,
    ) -> Result<T> {
        if self.failed.load(Ordering::Acquire) {
            bail!("the Raft log takes no {what} after a failure: restart the process");
        }
        match catch_unwind(AssertUnwindSafe(|| call(&self.engine))) {
            Ok(result) => Ok(result?),
            Err(panic) => {
                self.failed.store(true, Ordering::Release);
                Err(failure(what, &*panic))
            }
        }
    }
}

/// Reads do not sync, so they go to the engine directly.
impl Deref for LogEngine {
    type Target = Engine<LogFileSystem>;

    fn deref(&self) -> &Self::Target {
        &self.engine
    }
}

impl Drop for LogEngine {
    fn drop(&mut self) {
        if *self.failed.get_mut() {
            return;
        }
        // The engine's drop syncs its two log files, one after the other. If both failed, the
        // second panic would abort the process, so look first whether the disk still syncs.
        //
        // A failure here loses no acknowledged write: each one had its sync. Only a commit index
        // can be lost, and Raft finds it again.
        let closed = self.sync().and_then(|()| {
            // SAFETY: Nothing uses the engine after this.
            catch_unwind(AssertUnwindSafe(|| unsafe {
                ManuallyDrop::drop(&mut self.engine);
            }))
            .map_err(|panic| failure("close", &*panic))
        });
        if let Err(error) = closed {
            tracing::error!(%error, "failed to close the Raft log");
        }
    }
}

fn failure(what: &str, panic: &(dyn Any + Send)) -> anyhow::Error {
    let reason = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("unknown panic");
    anyhow!("the Raft log failed to {what}: {reason}")
}

#[cfg(test)]
mod tests {
    use super::super::filesystem::failing::FailSyncs;
    use super::super::RaftStorage;
    use raft::eraftpb::{Entry, HardState};

    fn entry(index: u64) -> Entry {
        Entry {
            index,
            term: 1,
            data: vec![7; 16],
            ..Default::default()
        }
    }

    fn hard_state(commit: u64) -> HardState {
        HardState {
            term: 1,
            vote: 1,
            commit,
        }
    }

    /// The first failed sync is an error with the disk's own message. From then on nothing is
    /// synced, also not by the drop, which would abort the process.
    #[test]
    fn a_failed_sync_is_an_error_and_ends_the_syncs() {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = RaftStorage::open(dir.path(), 1, "cluster", vec![1]).unwrap();
        storage
            .persist(&[entry(1)], Some(&hard_state(0)), None)
            .unwrap();

        let syncs = FailSyncs::begin();
        let error = storage.persist(&[entry(2)], None, None).unwrap_err();
        let message = format!("{error:#}");
        assert!(
            message.contains("the Raft log failed to write"),
            "{message}"
        );
        assert!(message.contains("Input/output error"), "{message}");
        assert_eq!(syncs.failed(), 1);

        assert!(storage.persist(&[entry(2)], None, None).is_err());
        assert!(storage.persist_commit(1).is_err());
        assert!(storage.purge().is_err());
        // What was written before is still readable.
        assert_eq!(storage.engine.last_index(super::super::GROUP), Some(1));
        drop(storage);
        assert_eq!(syncs.failed(), 1);
    }

    /// An ordinary close on a disk that fails logs the error. It loses no synced write.
    #[test]
    fn a_failed_sync_in_the_drop_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = RaftStorage::open(dir.path(), 1, "cluster", vec![1]).unwrap();
        storage
            .persist(&[entry(1)], Some(&hard_state(1)), None)
            .unwrap();
        let syncs = FailSyncs::begin();
        drop(storage);
        assert!(syncs.failed() > 0);
        drop(syncs);
        let copy = tempfile::tempdir().unwrap();
        for file in std::fs::read_dir(dir.path()).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), copy.path().join(file.file_name())).unwrap();
        }
        let storage = RaftStorage::open(copy.path(), 1, "cluster", vec![1]).unwrap();
        assert_eq!(storage.engine.last_index(super::super::GROUP), Some(1));
    }
}
