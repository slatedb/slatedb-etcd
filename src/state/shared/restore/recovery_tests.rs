//! A restore that replaces a lost cluster. See `state::recovery`.

use super::tests::{contents, member, store, URL};
use super::*;
use crate::lease::LeaseCommand;
use crate::mvcc::{self, history_key};
use crate::proto::etcdserverpb::request_op::Request as Op;
use crate::proto::etcdserverpb::response_op::Response as Resp;
use crate::proto::etcdserverpb::{CompactionRequest, PutRequest, RangeRequest, RequestOp};
use crate::proto::mvccpb::KeyValue;
use crate::state::shared::tests::{delete, open_shared, put, rows};

const BUMP: i64 = 1_000_000;

fn rules() -> Recovery {
    Recovery {
        bump_revision: BUMP,
        drop_prefixes: vec![b"region/".to_vec()],
    }
}

fn recovering(path: &std::path::Path, recovery: Option<Recovery>, hooks: Hooks) -> Restore {
    let members = crate::cluster::Store::initial(&[(1, URL.to_owned())].into());
    let filter = Filter::new(not_restored, recovery.clone());
    let checked = backup::check(path, filter).unwrap();
    let mut restore = Restore::new(checked, 1, &members, recovery).unwrap();
    restore.hooks = Arc::new(hooks);
    restore
}

fn leased(key: &str, value: &str, lease: i64) -> RequestOp {
    RequestOp {
        request: Some(Op::RequestPut(PutRequest {
            key: key.into(),
            value: value.into(),
            lease,
            ..Default::default()
        })),
    }
}

async fn apply(state: &mut StateMachine, request: &RequestOp) {
    let outcome = state.apply_etcd(state.applied + 1, request).await;
    outcome.unwrap().result.unwrap();
}

/// Read every key at `revision`.
async fn read(state: &StateMachine, revision: i64) -> std::result::Result<Vec<KeyValue>, String> {
    let request = RequestOp {
        request: Some(Op::RequestRange(RangeRequest {
            key: vec![0],
            range_end: vec![0],
            revision,
            ..Default::default()
        })),
    };
    let outcome = state.read_etcd(&request).await.unwrap();
    match outcome.result.map_err(|error| error.message)?.response {
        Some(Resp::ResponseRange(range)) => Ok(range.kvs),
        other => panic!("no range response: {other:?}"),
    }
}

/// The source writes a backup to `path`. Return its live keys that a recovery keeps, its
/// revision, and the revision that deleted `deleted`. With `compacted`, a compaction applied, and none of its physical steps did.
async fn source(path: &std::path::Path, compacted: bool) -> (Vec<KeyValue>, i64, i64) {
    let mut state = open_shared(store()).await;
    let grant = LeaseCommand::Grant { id: 7, ttl: 60 };
    state.apply_lease(state.applied + 1, &grant).await.unwrap();
    for request in [
        put("config", "old"),
        // An owner key had an older version without a lease.
        put("owner", "nobody"),
        leased("owner", "tidb-1", 7),
        // A key gave its lease up, so it stays.
        leased("persisted", "temporary", 7),
        put("persisted", "kept"),
        put("deleted", "gone"),
        delete("deleted", ""),
        put("region/1", "bootstrap"),
        put("region/1", "split"),
        // Not under the dropped prefix.
        put("regions", "kept"),
    ] {
        apply(&mut state, &request).await;
    }
    if compacted {
        let request = CompactionRequest {
            revision: state.revision - 2,
            physical: false,
        };
        let outcome = state.apply_compaction(state.applied + 1, &request).await;
        outcome.unwrap().result.unwrap();
        assert!(state.compaction_pending());
    }
    apply(&mut state, &put("config", "new")).await;
    // Enough rows for several batches and flushes.
    for n in 0..60 {
        let value = format!("{n}-{}", "v".repeat(64));
        apply(&mut state, &put(&format!("table/{:02}", n % 30), &value)).await;
    }
    let mut stream = state.backup().await.unwrap();
    let mut image = vec![];
    while let Some(chunk) = stream.recv().await {
        image.extend(chunk.unwrap().blob);
    }
    std::fs::write(path, image).unwrap();
    let mut kept = read(&state, 0).await.unwrap();
    kept.retain(|kv| kv.lease == 0 && !kv.key.starts_with(b"region/"));
    let revision = state.revision;
    state.close().await.unwrap();
    (kept, revision, 8)
}

/// The recovered state holds the live keys with their revisions. Leases, keys with a lease, and
/// the dropped prefix are gone. The raised revision is the compaction boundary, so an older
/// revision is compacted, and the physical compaction leaves one version of each key.
#[tokio::test]
async fn a_recovery_keeps_the_live_keys_and_raises_the_revision() {
    for compacted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot");
        let (kept, revision, deleted) = source(&path, compacted).await;
        let names: Vec<_> = kept[..3].iter().map(|kv| kv.key.as_slice()).collect();
        assert_eq!(names, [&b"config"[..], b"persisted", b"regions"]);
        let store = store();
        let restore = recovering(&path, Some(rules()), Hooks::default());
        member(store.clone()).restore(&restore).await.unwrap();
        let mut state = open_shared(store).await;
        assert_eq!(state.revision, revision + BUMP);
        assert_eq!(state.compact_revision, revision + BUMP);
        assert!(state.leases.is_empty());
        assert!(rows(&state, crate::lease::PREFIX).await.is_empty());
        assert_eq!(read(&state, 0).await.unwrap(), kept);
        for lost in [revision, revision + 1, revision + BUMP - 1] {
            let error = read(&state, lost).await.unwrap_err();
            assert!(error.contains("compacted"), "{error}");
        }
        assert!(rows(&state, crate::watch::EVENTS).await.is_empty());
        // The restored cluster removes the old versions with its usual steps.
        let mut steps = 0;
        while state.compaction_pending() {
            state
                .apply_compaction_step(state.applied + 1)
                .await
                .unwrap();
            steps += 1;
            assert!(steps < 100, "the compaction does not end");
        }
        let history: Vec<_> = rows(&state, mvcc::HISTORY).await;
        let mut expected: Vec<_> = kept
            .iter()
            .map(|kv| history_key(&kv.key, kv.mod_revision))
            .collect();
        // A compaction keeps the last tombstone of a deleted key.
        expected.push(history_key(b"deleted", deleted));
        expected.sort();
        assert_eq!(
            history
                .iter()
                .map(|row| row.key.to_vec())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            rows(&state, crate::maintenance::HASH).await.len(),
            kept.len()
        );
        assert_eq!(read(&state, 0).await.unwrap(), kept);
        // A dropped key starts again as a new key.
        apply(&mut state, &put("owner", "tidb-2")).await;
        let now = read(&state, 0).await.unwrap();
        let owner = now.iter().find(|kv| kv.key == b"owner").unwrap();
        let next = revision + BUMP + 1;
        assert_eq!(
            (owner.create_revision, owner.mod_revision, owner.version),
            (next, next, 1)
        );
        assert_eq!(
            state.logical_usage(),
            maintenance::count_logical_usage(state.applied_state(), false)
                .await
                .unwrap()
        );
        state.close().await.unwrap();
    }
}

/// A recovery that stops continues with the same rules after its durable rows, and gives the
/// state of an uninterrupted one.
#[tokio::test]
async fn a_stopped_recovery_continues() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    source(&path, true).await;
    let whole = store();
    let restore = recovering(&path, Some(rules()), Hooks::default());
    member(whole.clone()).restore(&restore).await.unwrap();
    let expected = contents(whole).await;
    for stop in [
        Stop::BeforeFlush,
        Stop::AfterFlush(2),
        Stop::AfterCompletion,
    ] {
        let store = store();
        let hooks = Hooks {
            stop: std::sync::Mutex::new(Some(stop)),
            ..Default::default()
        };
        let first = recovering(&path, Some(rules()), hooks);
        member(store.clone()).restore(&first).await.unwrap_err();
        let second = recovering(&path, Some(rules()), Hooks::default());
        member(store.clone()).restore(&second).await.unwrap();
        assert_eq!(contents(store).await, expected, "{stop:?}");
    }
}

/// Members with different rules do not continue each other's restore.
#[tokio::test]
async fn a_restore_with_other_rules_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    source(&path, false).await;
    let other = Recovery {
        bump_revision: BUMP + 1,
        ..rules()
    };
    for (first, second) in [
        (Some(rules()), None),
        (None, Some(rules())),
        (Some(rules()), Some(other)),
    ] {
        let store = store();
        let hooks = Hooks {
            stop: std::sync::Mutex::new(Some(Stop::AfterFlush(1))),
            ..Default::default()
        };
        let restore = recovering(&path, first, hooks);
        member(store.clone()).restore(&restore).await.unwrap_err();
        let restore = recovering(&path, second, Hooks::default());
        let error = member(store).restore(&restore).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("new cluster prefix"),
            "{error:#}"
        );
    }
}

/// A bump past the largest revision fails before the restore claims the prefix.
#[test]
fn a_recovery_has_a_valid_bump() {
    let position = Filter::new(not_restored, Some(rules())).position().unwrap();
    let huge = Recovery {
        bump_revision: i64::MAX,
        ..rules()
    };
    assert!(recovery::rows(&huge, &position).is_err());
    assert!(recovery::rows(&rules(), &position).is_ok());
    assert!(rules().validate().is_ok());
    for bad in [
        Recovery {
            bump_revision: 0,
            ..rules()
        },
        Recovery {
            drop_prefixes: vec![vec![]],
            ..rules()
        },
    ] {
        assert!(bad.validate().is_err());
    }
}

/// A backup from the middle of a physical compaction, with two boundaries pending, recovers to one
/// version of each live key.
#[tokio::test]
async fn a_recovery_finishes_a_partial_compaction() {
    let dir = tempfile::tempdir().unwrap();
    for steps in [1usize, 2, 3, 4, 6] {
        let path = dir.path().join(format!("snapshot-{steps}"));
        let mut state = open_shared(store()).await;
        let grant = LeaseCommand::Grant { id: 7, ttl: 60 };
        state.apply_lease(state.applied + 1, &grant).await.unwrap();
        for n in 0..900 {
            apply(
                &mut state,
                &put(&format!("k/{:03}", n % 300), &format!("{n}")),
            )
            .await;
            if n % 3 == 0 {
                apply(&mut state, &leased(&format!("l/{:03}", n % 90), "x", 7)).await;
            }
            if n % 7 == 0 {
                apply(&mut state, &put(&format!("region/{:03}", n % 90), "r")).await;
            }
        }
        for back in [400, 10] {
            let request = CompactionRequest {
                revision: state.revision - back,
                physical: false,
            };
            state
                .apply_compaction(state.applied + 1, &request)
                .await
                .unwrap()
                .result
                .unwrap();
        }
        for _ in 0..steps {
            state
                .apply_compaction_step(state.applied + 1)
                .await
                .unwrap();
        }
        assert!(state.compaction_pending());
        let mut stream = state.backup().await.unwrap();
        let mut image = vec![];
        while let Some(chunk) = stream.recv().await {
            image.extend(chunk.unwrap().blob);
        }
        std::fs::write(&path, image).unwrap();
        let mut kept = read(&state, 0).await.unwrap();
        kept.retain(|kv| kv.lease == 0 && !kv.key.starts_with(b"region/"));
        state.close().await.unwrap();
        let store = store();
        let restore = recovering(&path, Some(rules()), Hooks::default());
        member(store.clone()).restore(&restore).await.unwrap();
        let mut state = open_shared(store).await;
        let mut n = 0;
        while state.compaction_pending() {
            state
                .apply_compaction_step(state.applied + 1)
                .await
                .unwrap();
            n += 1;
            assert!(n < 100);
        }
        assert_eq!(read(&state, 0).await.unwrap(), kept);
        let mut expected: Vec<_> = kept
            .iter()
            .map(|kv| history_key(&kv.key, kv.mod_revision))
            .collect();
        expected.sort();
        let history: Vec<_> = rows(&state, mvcc::HISTORY)
            .await
            .iter()
            .map(|r| r.key.to_vec())
            .collect();
        assert_eq!(history, expected, "steps {steps}");
        assert_eq!(
            rows(&state, crate::maintenance::HASH).await.len(),
            kept.len()
        );
        assert_eq!(
            state.logical_usage(),
            maintenance::count_logical_usage(state.applied_state(), false)
                .await
                .unwrap()
        );
        state.close().await.unwrap();
    }
}
