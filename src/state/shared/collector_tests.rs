//! A collector runs only beside an open writer `Db`. An open that fails or is dropped after
//! SlateDB's fence leaves none, and a close, a drop, or a stop of the owner stops it, also a close
//! that does not finish.

use std::time::Duration;

use slatedb::config::{CloseOptions, GarbageCollectorDirectoryOptions};
use slatedb::object_store::memory::InMemory;

use super::*;
use crate::object::faults::{
    FaultStore, FAIL_WAL_GET_AFTER_FENCE, HOLD_COMPACTED_LIST, HOLD_WAL_GET_AFTER_FENCE,
};
use crate::state::shared::{offline_source, Source, WriterDb};
use crate::state::StateCache;

/// The interval of each directory of `quick`.
pub(crate) const PASS: Duration = Duration::from_millis(50);

/// The collector options of the leader writer with an interval of `PASS` for each directory.
pub(crate) fn quick() -> GarbageCollectorOptions {
    let mut options = options(&crate::state::leader_writer_settings()).unwrap();
    let each = Some(GarbageCollectorDirectoryOptions {
        interval: Some(PASS),
        ..Default::default()
    });
    options.manifest_options = each;
    options.wal_options = each;
    options.compacted_options = each;
    options.compactions_options = each;
    options
}

/// Wait until a collector lists or deletes in the store of `faults`.
pub(crate) async fn collecting(faults: &FaultStore) {
    let before = faults.collected();
    let ran = async {
        while faults.collected() == before {
            tokio::time::sleep(PASS / 5).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), ran)
        .await
        .expect("no collector ran");
}

/// No collector lists or deletes in the store of `faults` over several of its intervals.
pub(crate) async fn quiet(faults: &FaultStore, after: &str) {
    let before = faults.collected();
    tokio::time::sleep(PASS * 10).await;
    assert_eq!(
        faults.collected(),
        before,
        "a collector listed or deleted after {after}"
    );
}

fn source(faults: &Arc<FaultStore>) -> Arc<Source> {
    let store: Arc<dyn ObjectStore> = faults.clone();
    let source = offline_source(store, "root", StateCache::default()).unwrap();
    *source.gc_options.lock().unwrap() = Some(quick());
    source
}

async fn open(source: &Source, owner: &GcStop) -> anyhow::Result<WriterDb> {
    let clock = Arc::new(slatedb_common::clock::DefaultSystemClock::new());
    source.open_writer_on(clock, owner.clone()).await
}

/// The open of the writer with SlateDB's embedded collector, as before `Collector`.
async fn embedded(
    source: &Source,
    faults: &Arc<FaultStore>,
) -> std::result::Result<slatedb::Db, slatedb::Error> {
    let mut settings = crate::state::leader_writer_settings();
    settings.garbage_collector_options = Some(quick());
    let store: Arc<dyn ObjectStore> = faults.clone();
    slatedb::Db::builder(source.state(), store)
        .with_settings(settings)
        .build()
        .await
}

const UNFLUSHED: CloseOptions = CloseOptions { flush_type: None };

/// A first writer creates the database and runs its collector until its close.
async fn created(faults: &Arc<FaultStore>) -> Arc<Source> {
    let source = source(faults);
    let db = open(&source, &GcStop::default()).await.unwrap();
    collecting(faults).await;
    db.close_with_options(UNFLUSHED).await.unwrap();
    quiet(faults, "the close").await;
    source
}

/// The open fences the writer, then fails in the replay of the WAL. SlateDB's embedded collector
/// starts before the replay and runs on without a `Db`. The writer's collector does not start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_that_fails_in_its_replay_starts_no_collector() {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let source = created(&faults).await;
    faults.set(FAIL_WAL_GET_AFTER_FENCE);
    let failed = open(&source, &GcStop::default()).await;
    assert!(failed.is_err(), "the open did not fail");
    assert!(
        faults.entered.try_acquire().is_ok(),
        "the open failed before its replay"
    );
    // Again, for the open below.
    while let Ok(failed) = faults.entered.try_acquire() {
        failed.forget();
    }
    faults.set(FAIL_WAL_GET_AFTER_FENCE);
    quiet(&faults, "a failed open").await;
    // The same open with the embedded collector, as the writer opened before.
    let embedded = embedded(&source, &faults).await;
    assert!(embedded.is_err(), "the embedded open did not fail");
    faults.entered.try_acquire().unwrap().forget();
    collecting(&faults).await;
}

/// An open dropped in its replay, after the fence, starts no collector.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_dropped_in_its_replay_starts_no_collector() {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let source = created(&faults).await;
    faults.set(HOLD_WAL_GET_AFTER_FENCE);
    let owner = GcStop::default();
    let mut opening = Box::pin(open(&source, &owner));
    tokio::select! {
        _ = &mut opening => panic!("the open did not read the WAL"),
        held = faults.entered.acquire() => held.unwrap().forget(),
    }
    drop(opening);
    faults.set(0);
    quiet(&faults, "a dropped open").await;
    // The same open with the embedded collector, as the writer opened before. The replay of
    // the first open can have held more than one read.
    while let Ok(held) = faults.entered.try_acquire() {
        held.forget();
    }
    faults.set(HOLD_WAL_GET_AFTER_FENCE);
    let mut opening = Box::pin(embedded(&source, &faults));
    tokio::select! {
        _ = &mut opening => panic!("the embedded open did not read the WAL"),
        held = faults.entered.acquire() => held.unwrap().forget(),
    }
    drop(opening);
    faults.set(0);
    collecting(&faults).await;
}

/// A close stops the collector before it closes the `Db`. A close that is dropped at once, as one
/// past its bound or an aborted one, leaves the collector stopped, also in a pass that does not
/// end. A later close then waits for the collector, which does not wait for that pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_close_that_does_not_finish_stops_the_collector() {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let source = created(&faults).await;
    let db = open(&source, &GcStop::default()).await.unwrap();
    faults.set(HOLD_COMPACTED_LIST);
    collecting(&faults).await;
    // The first poll of the close stops the collector.
    let _ = tokio::time::timeout(Duration::ZERO, db.close_with_options(UNFLUSHED)).await;
    faults.set(0);
    quiet(&faults, "a close that did not finish").await;
    // The first close already closed the `Db`, so this one may report it closed.
    let closed = tokio::time::timeout(Duration::from_secs(5), db.close_with_options(UNFLUSHED));
    let _ = closed.await.expect("the close waited for the held pass");
}

/// A drop of the writer, or a stop of its owner, stops the collector.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_or_a_stop_of_the_owner_stops_the_collector() {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let source = created(&faults).await;
    let db = open(&source, &GcStop::default()).await.unwrap();
    collecting(&faults).await;
    drop(db);
    quiet(&faults, "the drop").await;
    let owner = GcStop::default();
    let db = open(&source, &owner).await.unwrap();
    collecting(&faults).await;
    owner.stop();
    quiet(&faults, "the stop of the owner").await;
    // An owner that stopped before the open stops the new collector at once.
    let db = {
        drop(db);
        open(&source, &owner).await.unwrap()
    };
    quiet(&faults, "an open under a stopped owner").await;
    db.close_with_options(UNFLUSHED).await.unwrap();
}

/// A newer writer fences the writer. Its next flush fails, and SlateDB closes its `Db`. That stops
/// its collector, as it stops the embedded one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_db_that_slatedb_closes_stops_the_collector() {
    let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
    let source = created(&faults).await;
    let db = open(&source, &GcStop::default()).await.unwrap();
    collecting(&faults).await;
    // The newer writer's collector does not run.
    let stopped = GcStop::default();
    stopped.stop();
    let newer = open(&source, &stopped).await.unwrap();
    let mut batch = slatedb::WriteBatch::new();
    batch.put(b"key", b"value");
    let options = slatedb::config::WriteOptions::default();
    let _ = db.write_with_options(batch, &options).await;
    assert!(db.flush().await.is_err(), "the fenced writer flushed");
    let mut status = db.subscribe();
    let closed = status.wait_for(|status| status.close_reason.is_some());
    tokio::time::timeout(Duration::from_secs(10), closed)
        .await
        .expect("SlateDB did not close the fenced writer")
        .unwrap();
    quiet(&faults, "SlateDB closed the writer").await;
    newer.close_with_options(UNFLUSHED).await.unwrap();
}
