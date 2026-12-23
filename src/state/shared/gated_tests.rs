//! SlateDB's tasks of a writer end with its open, its `WriterDb`, or its owner, also without a close.

use std::sync::atomic::Ordering;
use std::time::Duration;

use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStoreExt;

use super::*;
use crate::object::faults::{FaultStore, FAIL_WAL_GET_AFTER_FENCE, HOLD_WAL_GET_AFTER_FENCE};
use crate::state::shared::{offline_source, Source, WriterDb};
use crate::state::StateCache;

/// Several poll intervals (100 ms) of the compactor.
const POLLS: Duration = Duration::from_millis(600);

/// The requests in the shared database over `POLLS`.
async fn requests(faults: &FaultStore) -> usize {
    let before = faults.state_requests.load(Ordering::SeqCst);
    tokio::time::sleep(POLLS).await;
    faults.state_requests.load(Ordering::SeqCst) - before
}

async fn open(source: &Source, owner: &Stop) -> anyhow::Result<WriterDb> {
    let clock = Arc::new(slatedb_common::clock::DefaultSystemClock::new());
    source.open_writer_on(clock, owner.clone()).await
}

/// The open of a writer straight on the store.
async fn ungated(source: &Source, faults: &Arc<FaultStore>) -> anyhow::Result<slatedb::Db> {
    let mut settings = crate::state::leader_writer_settings();
    settings.garbage_collector_options = None;
    let store: Arc<dyn ObjectStore> = faults.clone();
    let builder = slatedb::Db::builder(source.state(), store).with_settings(settings);
    Ok(builder.build().await?)
}

/// A first writer created the database, so the next open has a WAL to replay.
async fn created() -> (Arc<FaultStore>, Arc<Source>) {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let source = offline_source(faults.clone(), "root", StateCache::default()).unwrap();
    source.open_writer().await.unwrap().close().await.unwrap();
    assert_eq!(requests(&faults).await, 0, "the closed writer runs on");
    (faults, source)
}

/// Run `opening` until its replay reads the WAL, then drop it.
async fn drop_in_replay<T>(faults: &FaultStore, opening: impl Future<Output = T>) {
    while let Ok(entered) = faults.entered.try_acquire() {
        entered.forget();
    }
    faults.set(HOLD_WAL_GET_AFTER_FENCE);
    tokio::select! {
        _ = opening => panic!("the open did not read the WAL"),
        held = faults.entered.acquire() => held.unwrap().forget(),
    }
    faults.set(0);
}

/// SlateDB starts the compactor before the replay. An open that is dropped in the replay ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_dropped_in_its_replay_leaves_no_task() {
    let (faults, source) = created().await;
    drop_in_replay(&faults, open(&source, &Stop::default())).await;
    assert_eq!(requests(&faults).await, 0, "the dropped open runs on");
    drop_in_replay(&faults, source.open_writer()).await;
    assert_eq!(requests(&faults).await, 0, "the dropped restore runs on");
    // The next writer is not affected.
    let db = open(&source, &Stop::default()).await.unwrap();
    db.close_with_options(Default::default()).await.unwrap();
    // Without the gate the compactor runs on.
    drop_in_replay(&faults, ungated(&source, &faults)).await;
    assert_ne!(requests(&faults).await, 0, "SlateDB stops its tasks now");
}

/// The same for an open that fails in the replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_that_fails_in_its_replay_leaves_no_task() {
    let (faults, source) = created().await;
    faults.set(FAIL_WAL_GET_AFTER_FENCE);
    let failed = open(&source, &Stop::default()).await;
    assert!(failed.is_err(), "the open did not fail");
    faults.entered.try_acquire().expect("no replay").forget();
    assert_eq!(requests(&faults).await, 0, "the failed open runs on");
}

/// A writer that is dropped without a close, or whose owner stops, sends no more requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_without_a_close_leaves_no_task() {
    let (faults, source) = created().await;
    let db = open(&source, &Stop::default()).await.unwrap();
    assert_ne!(requests(&faults).await, 0, "the open writer polls");
    drop(db);
    assert_eq!(requests(&faults).await, 0, "the dropped writer runs on");
    let owner = Stop::default();
    let db = open(&source, &owner).await.unwrap();
    assert_ne!(requests(&faults).await, 0, "the open writer polls");
    owner.stop();
    assert_eq!(requests(&faults).await, 0, "the stopped writer runs on");
    drop(db);
}

/// The parts of a multipart upload pass the gate too.
#[tokio::test]
async fn a_stop_ends_a_multipart_upload() {
    let store = Arc::new(InMemory::new());
    let stops = Stops::default();
    let gated = Gated::new(store.clone(), stops.clone(), "stopped");
    let (whole, cut) = (Path::from("whole"), Path::from("cut"));
    let mut upload = gated.put_multipart(&whole).await.unwrap();
    upload.put_part("part".into()).await.unwrap();
    upload.complete().await.unwrap();
    assert!(store.head(&whole).await.is_ok());
    let mut upload = gated.put_multipart(&cut).await.unwrap();
    upload.put_part("part".into()).await.unwrap();
    let started = upload.put_part("part".into());
    stops.own.stop();
    assert!(started.await.is_err(), "a part in flight");
    assert!(upload.put_part("part".into()).await.is_err(), "a new part");
    assert!(upload.complete().await.is_err());
    upload.abort().await.unwrap();
    assert!(store.head(&cut).await.is_err());
}
