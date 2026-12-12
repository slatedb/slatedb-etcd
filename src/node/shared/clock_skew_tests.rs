//! A leader whose wall clock is far ahead of the other voters takes over a cluster with stored
//! SSTs, a running compaction, and a slow follower read. GC runs at the writer clock. Then a
//! voter with a correct clock leads again. No acknowledged write is lost, the read completes,
//! and writes and publications resume.

use super::super::tests::status;
use super::tests::{channel, health, keys, publishes, put, until, AheadBy, Cluster};
use super::*;
use crate::object::faults::HOLD_SST_GET;
use crate::proto::etcdserverpb::{
    kv_client::KvClient, maintenance_client::MaintenanceClient, MoveLeaderRequest,
};

/// The shared database of the cluster.
const STATE: &str = "root/shared/state";

fn wall_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn admin(cluster: &Cluster, clock: Option<AheadBy>) -> slatedb::admin::Admin {
    let builder = slatedb::admin::Admin::builder(STATE, cluster.store.clone());
    match clock {
        Some(clock) => builder.with_system_clock(Arc::new(clock)).build(),
        None => builder.build(),
    }
}

/// A clock at the stored writer time when that time is ahead of the machine clock. SlateDB GC
/// and the compactor of the writer read this time.
async fn writer_clock(cluster: &Cluster) -> AheadBy {
    let stored = clock::stored_floor(&admin(cluster, None)).await.unwrap();
    let ahead = stored.saturating_sub(wall_ms()).max(0) as u64;
    AheadBy(
        Duration::from_millis(ahead),
        slatedb_common::clock::DefaultSystemClock::new(),
    )
}

/// Run GC once at the writer clock, with no minimum age.
async fn collect(cluster: &Cluster) {
    let directory = slatedb::config::GarbageCollectorDirectoryOptions {
        interval: None,
        min_age: Duration::ZERO,
        dry_run: false,
    };
    let options = slatedb::config::GarbageCollectorOptions {
        manifest_options: Some(directory),
        compacted_options: Some(directory),
        compactions_options: Some(directory),
        ..Default::default()
    };
    let admin = admin(cluster, Some(writer_clock(cluster).await));
    admin.run_gc_once(options).await.unwrap();
}

/// Submit a compaction of every L0 SST at the writer clock. The writer runs it.
async fn compact(cluster: &Cluster) -> slatedb::compactor::Compaction {
    use slatedb::compactor::{CompactionSpec, SourceId};
    let admin = admin(cluster, Some(writer_clock(cluster).await));
    let manifest = admin.read_manifest(None).await.unwrap().unwrap();
    // Every L0 SST and sorted run, as a Defragment does. The writers compact only submitted
    // jobs, so the sources that setup waited for are still there.
    let mut sources: Vec<_> = manifest
        .l0()
        .iter()
        .map(|view| SourceId::SstView(view.id))
        .collect();
    sources.extend(
        manifest
            .compacted()
            .iter()
            .map(|run| SourceId::SortedRun(run.id)),
    );
    assert!(
        sources.len() >= 2,
        "too few sources to compact: {}",
        sources.len()
    );
    let destination = manifest
        .compacted()
        .iter()
        .map(|run| run.id)
        .min()
        .unwrap_or(0);
    admin
        .submit_compaction(CompactionSpec::new(sources, destination))
        .await
        .expect("the compaction was refused")
}

/// The stored status of compaction `job`.
async fn job_status(
    cluster: &Cluster,
    job: &slatedb::compactor::Compaction,
) -> Option<slatedb::compactor::CompactionStatus> {
    let job = admin(cluster, None)
        .read_compaction(job.id(), None)
        .await
        .unwrap();
    job.map(|job| job.status())
}

/// Wait until member `id` applied revision `revision`.
async fn revision_reaches(cluster: &Cluster, id: u64, revision: i64) {
    let mut kv = KvClient::new(channel(cluster.member(id)).await);
    until(
        "the revision of the last Put",
        Duration::from_secs(120),
        async || {
            let request = crate::proto::etcdserverpb::RangeRequest {
                key: b"k".to_vec(),
                serializable: true,
                ..Default::default()
            };
            let reply = kv.range(request).await.unwrap().into_inner();
            reply
                .header
                .is_some_and(|header| header.revision >= revision)
        },
    )
    .await;
}

/// The L0 SSTs and sorted runs of the shared state.
async fn sources(cluster: &Cluster) -> usize {
    let manifest = admin(cluster, None)
        .read_manifest(None)
        .await
        .unwrap()
        .unwrap();
    manifest.l0().len() + manifest.compacted().len()
}

/// Put `count` keys with `prefix` on the leader. Return the keys and the last revision.
///
/// The 16 KiB values span many SST blocks.
async fn put_keys(cluster: &Cluster, prefix: &str, count: usize) -> (Vec<String>, i64) {
    let leader = cluster.leader().await;
    let mut kv = KvClient::new(channel(cluster.member(leader)).await);
    let (mut written, mut revision) = (vec![], 0);
    for n in 0..count {
        let key = format!("k-{prefix}-{n:03}");
        let reply = kv
            .put(put(&key, &value_of(&key)))
            .await
            .unwrap()
            .into_inner();
        revision = reply.header.map_or(0, |header| header.revision);
        written.push(key);
    }
    (written, revision)
}

/// A 16 KiB value of `key` that does not compress, so the keys fill many SST blocks.
fn value_of(key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut value = String::with_capacity(16 * 1024);
    let mut digest = Sha256::digest(key.as_bytes());
    while value.len() < 16 * 1024 {
        value.push_str(&hex::encode(digest));
        digest = Sha256::digest(digest);
    }
    value.truncate(16 * 1024);
    value
}

/// Move the lead from `from` to `to`, and wait until `to` leads.
async fn move_leader(cluster: &Cluster, from: u64, to: u64) {
    MaintenanceClient::new(channel(cluster.member(from)).await)
        .move_leader(MoveLeaderRequest { target_id: to })
        .await
        .unwrap();
    until("the new leader", Duration::from_secs(60), async || {
        cluster.leading().await == Some(to)
    })
    .await;
}

/// Every member serves every key in `expected`: a linearizable read on `leader`, and a
/// serializable read on each member once its view catches up.
async fn all_keys_everywhere(cluster: &Cluster, leader: u64, expected: &[String]) {
    let keys_of = |pairs: Vec<(String, String)>| pairs.into_iter().map(|(key, _)| key).collect();
    let linear: Vec<String> = keys_of(keys(cluster.member(leader), false).await);
    assert_eq!(linear, expected, "a linearizable read on {leader}");
    for id in 1..=3 {
        until("a caught-up view", Duration::from_secs(120), async || {
            keys_of(keys(cluster.member(id), true).await) == expected
        })
        .await;
    }
}

/// The faults that must never happen in this test: a data error or a broken invariant.
fn no_data_fault(status: &Value) {
    let class = &health(status)["last_error_class"];
    assert!(class != "data" && class != "invariant", "{status}");
}

/// One skewed takeover. A compaction starts at the correct time and still runs when the fast
/// member leads. GC runs at the fast writer clock, so the compaction checkpoint has expired for
/// it. A follower read on slow SST reads spans the transfer and the GC. Then a voter with a
/// correct clock leads again.
async fn skewed_takeover(ahead_ms: i64) {
    let cluster = Cluster::start(|config| {
        config.state_cache.disk_bytes = 0;
        // The writers run only the compaction that the test submits. A compaction of their own
        // could merge the setup SSTs before the test reads the manifest.
        config.manual_compaction = true;
    })
    .await;
    let first = cluster.leader().await;
    let fast = (1..=3).find(|id| *id != first).unwrap();
    let healthy = (1..=3).find(|id| *id != first && *id != fast).unwrap();

    // At least two L0 SSTs or sorted runs at the correct time.
    let mut expected = vec![];
    let mut revision = 0;
    for (round, prefix) in ["a", "b", "b2", "b3"].into_iter().enumerate() {
        let (keys, last) = put_keys(&cluster, prefix, 10).await;
        expected.extend(keys);
        revision = last;
        until("a flush", Duration::from_secs(120), async || {
            sources(&cluster).await > round
        })
        .await;
        if sources(&cluster).await >= 2 {
            break;
        }
    }
    let setup: Vec<String> = expected.clone();

    // A follower warms current rows before it adopts a base. Read the setup revision
    // from history instead. Overwrite one key so the old value must come from the SST.
    let mut kv = KvClient::new(channel(cluster.member(first)).await);
    let changed = kv
        .put(put(&setup[0], "changed"))
        .await
        .unwrap()
        .into_inner();
    let latest = changed.header.unwrap().revision;
    assert!(latest > revision);
    written_and_covered(&cluster, first, latest, healthy).await;
    revision_reaches(&cluster, healthy, latest).await;

    // A compaction runs on the first writer and holds at its first SST read until after the
    // takeover and the first GC.
    let compactor = cluster.fault(first);
    drain(compactor);
    compactor.set(HOLD_SST_GET);
    let job = compact(&cluster).await;
    tokio::time::timeout(Duration::from_secs(120), compactor.entered.acquire())
        .await
        .expect("the compaction read no SST")
        .unwrap()
        .forget();
    until(
        "a running compaction",
        Duration::from_secs(120),
        async || {
            job_status(&cluster, &job).await == Some(slatedb::compactor::CompactionStatus::Running)
        },
    )
    .await;

    // A follower read holds at its first SST read until both transfers and GCs end.
    let read = held_read(&cluster, healthy, revision).await;

    // The fast member leads and writes while the compaction runs.
    assert_eq!(
        job_status(&cluster, &job).await,
        Some(slatedb::compactor::CompactionStatus::Running),
        "the compaction ended before the takeover"
    );
    cluster.skew(fast, ahead_ms);
    move_leader(&cluster, first, fast).await;
    // The new writer's compactor takes over the jobs of the old writer.
    let taken = job_status(&cluster, &job).await;
    let (later, _) = put_keys(&cluster, "c", 20).await;
    expected.extend(later);
    publishes(&cluster, fast).await;
    let ahead = writer_clock(&cluster).await.0;

    // An expiring checkpoint at the correct time, as a compaction or a reader writes. Its
    // lifetime is half the skew, so it is live in real time but expired at the fast clock.
    let lifetime = Duration::from_millis(ahead_ms as u64 / 2);
    let options = slatedb::config::CheckpointOptions {
        lifetime: Some(lifetime),
        ..Default::default()
    };
    let created = Instant::now();
    let pinned = admin(&cluster, None)
        .create_detached_checkpoint(&options)
        .await
        .unwrap()
        .id;

    // GC at the fast writer clock removes the checkpoint that is expired for that clock: the
    // GC of the fast writer itself, or the explicit run here. Both read the writer clock. The
    // checkpoint is still live in real time, so only the fast clock explains the removal.
    collect(&cluster).await;
    assert!(!listed(&cluster, pinned).await, "GC kept the checkpoint");
    assert!(
        created.elapsed() < lifetime,
        "the checkpoint expired in real time before GC ran"
    );
    assert!(!read.is_finished(), "the follower read ended before the GC");
    eprintln!(
        "skew {ahead_ms} ms: stored time {} ms ahead; job {taken:?} after the takeover; GC \
         removed checkpoint {pinned}",
        ahead.as_millis()
    );

    // The compaction of the old writer goes on. A correct voter leads again, and GC runs once
    // more at the writer clock.
    compactor.set(0);
    move_leader(&cluster, fast, healthy).await;
    collect(&cluster).await;
    assert!(
        !read.is_finished(),
        "the follower read ended before the second GC"
    );
    let faults = cluster.fault(healthy);
    faults.set(0);
    let kvs = tokio::time::timeout(Duration::from_secs(180), read)
        .await
        .expect("the follower read did not finish")
        .unwrap()
        .expect("the follower read failed");
    assert_eq!(
        rows(kvs),
        want(&setup),
        "the follower read returned other rows"
    );

    // Writes resume on the correct voter, and its base covers the new Put.
    let mut kv = KvClient::new(channel(cluster.member(healthy)).await);
    let reply = tokio::time::timeout(Duration::from_secs(60), kv.put(put("k-d-000", "v")))
        .await
        .expect("a Put on the correct voter timed out")
        .expect("a Put on the correct voter failed")
        .into_inner();
    expected.push("k-d-000".into());
    let revision = reply.header.map_or(0, |header| header.revision);
    written_and_covered(&cluster, healthy, revision, healthy).await;
    // The compaction that the takeover interrupted completes.
    until(
        "the compaction completes",
        Duration::from_secs(300),
        async || {
            job_status(&cluster, &job).await
                == Some(slatedb::compactor::CompactionStatus::Completed)
        },
    )
    .await;
    expected.sort();
    all_keys_everywhere(&cluster, healthy, &expected).await;
    // The held read saw the old value. The latest read must see the overwrite.
    for id in 1..=3 {
        let rows = keys(cluster.member(id), true).await;
        assert!(
            rows.iter().any(|(k, v)| k == &setup[0] && v == "changed"),
            "member {id}"
        );
    }
    for id in 1..=3 {
        no_data_fault(&status(cluster.member(id)).await);
    }
    cluster.shutdown().await;
}

/// Wait until the writer of `leader` wrote the batch of revision `revision`, and then until the
/// base of `member` covers that batch. A Put can reply before its local apply, and a checkpoint
/// certification can commit after it, so the wait follows the revision and the written batch.
async fn written_and_covered(cluster: &Cluster, leader: u64, revision: i64, member: u64) {
    revision_reaches(cluster, leader, revision).await;
    until(
        "the writer wrote the batch",
        Duration::from_secs(120),
        async || {
            let status = status(cluster.member(leader)).await;
            status["shared_state"]["writer"]["queued_batches"].as_u64() == Some(0)
        },
    )
    .await;
    let written = writer_written(cluster, leader).await;
    base_covers(cluster, member, written).await;
}

/// Drop the `entered` permits of `faults`.
fn drain(faults: &crate::object::faults::FaultStore) {
    while faults.entered.try_acquire().is_ok_and(|permit| {
        permit.forget();
        true
    }) {}
}

/// Hold the historical range at its first SST read until both garbage collections finish.
async fn held_read(
    cluster: &Cluster,
    member: u64,
    revision: i64,
) -> tokio::task::JoinHandle<Result<Vec<crate::proto::mvccpb::KeyValue>, tonic::Status>> {
    let faults = cluster.fault(member);
    drain(faults);
    faults.set(HOLD_SST_GET);
    let mut kv = KvClient::new(channel(cluster.member(member)).await);
    let mut read = tokio::spawn(async move {
        let request = crate::proto::etcdserverpb::RangeRequest {
            key: b"k".to_vec(),
            range_end: b"l".to_vec(),
            revision,
            serializable: true,
            ..Default::default()
        };
        kv.range(request).await.map(|reply| reply.into_inner().kvs)
    });
    tokio::select! {
        permit = faults.entered.acquire() => {
            permit.unwrap().forget();
            read
        }
        served = &mut read => {
            faults.set(0);
            served.unwrap().expect("the follower read failed");
            panic!("the historical read did not reach an SST");
        }
        _ = tokio::time::sleep(Duration::from_secs(120)) => {
            faults.set(0);
            panic!("the follower read neither ended nor reached an SST");
        }
    }
}

/// The keys and values of `kvs`.
fn rows(kvs: Vec<crate::proto::mvccpb::KeyValue>) -> Vec<(String, String)> {
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
    kvs.into_iter()
        .map(|kv| (text(kv.key), text(kv.value)))
        .collect()
}

/// The rows of `keys`, sorted.
fn want(keys: &[String]) -> Vec<(String, String)> {
    let mut rows: Vec<_> = keys
        .iter()
        .map(|key| (key.clone(), value_of(key)))
        .collect();
    rows.sort();
    rows
}

/// The sequence of the last batch that the writer of `id` wrote.
async fn writer_written(cluster: &Cluster, id: u64) -> u64 {
    status(cluster.member(id)).await["shared_state"]["writer"]["written"]
        .as_u64()
        .unwrap()
}

/// Wait until the base of member `id` covers Raft index `index`.
async fn base_covers(cluster: &Cluster, id: u64, index: u64) {
    until(
        "a base that covers the index",
        Duration::from_secs(180),
        async || {
            let status = status(cluster.member(id)).await;
            status["shared_state"]["base_applied_index"].as_u64() >= Some(index)
        },
    )
    .await;
}

/// Whether the shared state lists checkpoint `id`.
async fn listed(cluster: &Cluster, id: uuid::Uuid) -> bool {
    let checkpoints = admin(cluster, None).list_checkpoints(None).await.unwrap();
    checkpoints.iter().any(|checkpoint| checkpoint.id == id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_leader_one_hour_ahead_loses_no_data() {
    skewed_takeover(3_600_000).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_leader_two_minutes_ahead_loses_no_data() {
    skewed_takeover(120_000).await;
}
