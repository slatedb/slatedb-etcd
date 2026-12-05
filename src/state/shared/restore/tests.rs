//! Shared-mode restore: the step table, the batches, the resume, and the one writer.

use super::*;
use crate::state::shared::tests::{checkpoint, open_shared, options, put, writer};
use slatedb::object_store::memory::InMemory;
use std::path::Path as FilePath;

const URL: &str = "http://127.0.0.1:2380";

fn input(rows: u64) -> Input {
    Input {
        digest: "aa".to_owned(),
        rows,
        members: "{}".to_owned(),
        alarm_member: 1,
        auth_tokens: DROP_TOKENS.to_owned(),
        transform: TRANSFORM,
        writer: 1,
    }
}

fn progress(ordinal: u64) -> Progress {
    Progress {
        ordinal,
        prefix: "bb".to_owned(),
        usage: [0; 4],
    }
}

/// The facts of the writer of the input after it opened its writer on an empty database.
fn owner() -> Facts {
    Facts {
        marker: None,
        claim: Some(BootstrapOp::Restore {
            snapshot: "aa".to_owned(),
        }),
        stored: true,
        input: Some(input(10)),
        checkpoint: None,
        rows: Some(Rows::Empty),
    }
}

/// Each observation gives one step, for a member that restores and for an ordinary start.
#[test]
fn next_maps_each_observation_to_one_step() {
    let ours = input(10);
    let other = Input {
        digest: "cc".to_owned(),
        ..input(10)
    };
    let id = uuid::Uuid::from_u128(7);
    let claim = |digest: &str| {
        Some(BootstrapOp::Restore {
            snapshot: digest.to_owned(),
        })
    };
    type Case = (&'static str, Facts, Option<Step>, Step);
    let cases: Vec<Case> = vec![
        (
            "marked facts of this snapshot",
            Facts::marked(Some("aa".into())),
            Some(Step::Done),
            Step::Done,
        ),
        (
            "marked facts of another snapshot",
            Facts::marked(Some("cc".into())),
            Some(Step::FreshPrefix),
            Step::Done,
        ),
        (
            "marked facts of an ordinary start",
            Facts::marked(None),
            Some(Step::FreshPrefix),
            Step::Done,
        ),
        (
            "marker beside an early checkpoint",
            Facts {
                marker: Some(Some("aa".into())),
                checkpoint: Some((id, 0)),
                rows: Some(Rows::Other),
                ..owner()
            },
            Some(Step::Done),
            Step::Done,
        ),
        (
            "marker of this snapshot",
            Facts {
                marker: Some(Some("aa".into())),
                ..owner()
            },
            Some(Step::Done),
            Step::Done,
        ),
        (
            "marker of an ordinary start",
            Facts {
                marker: Some(None),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Done,
        ),
        (
            "nothing stored",
            Facts {
                claim: None,
                stored: false,
                input: None,
                rows: None,
                ..owner()
            },
            Some(Step::Claim),
            Step::Claim,
        ),
        (
            "state without a claim",
            Facts {
                claim: None,
                input: None,
                rows: None,
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Claim,
        ),
        (
            "empty bootstrap claim",
            Facts {
                claim: Some(BootstrapOp::Empty),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Done,
        ),
        (
            "claim of another snapshot",
            Facts {
                claim: claim("cc"),
                input: Some(other.clone()),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Wait,
        ),
        (
            "claim without input",
            Facts {
                stored: false,
                input: None,
                rows: None,
                ..owner()
            },
            Some(Step::CreateInput),
            Step::Wait,
        ),
        (
            "rows before the input",
            Facts {
                input: None,
                rows: None,
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Wait,
        ),
        (
            "input of another row count",
            Facts {
                input: Some(input(11)),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Wait,
        ),
        (
            "input with another transform",
            Facts {
                input: Some(Input {
                    transform: TRANSFORM + 1,
                    ..input(10)
                }),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Wait,
        ),
        (
            "input with other members",
            Facts {
                input: Some(Input {
                    members: "[]".to_owned(),
                    alarm_member: 9,
                    ..input(10)
                }),
                ..owner()
            },
            Some(Step::Write(None)),
            Step::Wait,
        ),
        (
            "input of another writer",
            Facts {
                input: Some(Input {
                    writer: 2,
                    ..input(10)
                }),
                rows: None,
                ..owner()
            },
            Some(Step::Wait),
            Step::Wait,
        ),
        (
            "input of another writer with partial rows",
            Facts {
                input: Some(Input {
                    writer: 2,
                    ..input(10)
                }),
                rows: Some(Rows::Partial(progress(4))),
                ..owner()
            },
            Some(Step::Wait),
            Step::Wait,
        ),
        (
            "input of this writer before its open",
            Facts {
                rows: None,
                ..owner()
            },
            Some(Step::OpenWriter),
            Step::Wait,
        ),
        ("empty rows", owner(), Some(Step::Write(None)), Step::Wait),
        (
            "partial rows",
            Facts {
                rows: Some(Rows::Partial(progress(4))),
                ..owner()
            },
            Some(Step::Write(Some(progress(4)))),
            Step::Wait,
        ),
        (
            "every row without completion",
            Facts {
                rows: Some(Rows::Partial(progress(10))),
                ..owner()
            },
            Some(Step::Write(Some(progress(10)))),
            Step::Wait,
        ),
        (
            "progress past the rows",
            Facts {
                rows: Some(Rows::Partial(progress(11))),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Wait,
        ),
        (
            "completion",
            Facts {
                rows: Some(Rows::Complete(11)),
                ..owner()
            },
            Some(Step::Checkpoint),
            Step::Wait,
        ),
        (
            "apply marker of another index",
            Facts {
                rows: Some(Rows::Complete(1)),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Wait,
        ),
        (
            "unknown rows",
            Facts {
                rows: Some(Rows::Other),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::Wait,
        ),
        (
            "completed checkpoint of another writer",
            Facts {
                input: Some(Input {
                    writer: 2,
                    ..input(10)
                }),
                checkpoint: Some((id, 11)),
                ..owner()
            },
            Some(Step::Mark(id)),
            Step::Mark(id),
        ),
        (
            "checkpoint before completion",
            Facts {
                checkpoint: Some((id, 0)),
                ..owner()
            },
            Some(Step::FreshPrefix),
            Step::FreshPrefix,
        ),
    ];
    for (name, facts, restoring, ordinary) in cases {
        if let Some(step) = restoring {
            assert_eq!(next(&facts, Some(&ours)), step, "{name}, restoring");
        }
        assert_eq!(next(&facts, None), ordinary, "{name}, ordinary start");
    }
}

/// A restoring member with its own source of the shared store.
#[derive(Clone)]
struct Member {
    source: Arc<Source>,
    admin: Arc<slatedb::admin::Admin>,
}

fn member(store: Arc<dyn ObjectStore>) -> Member {
    let source = offline_source(store.clone(), "cluster", StateCache::default()).unwrap();
    let admin = slatedb::admin::Admin::builder(source.state().as_str(), store).build();
    Member {
        source,
        admin: Arc::new(admin),
    }
}

impl Member {
    async fn restore(&self, restore: &Restore) -> Result<()> {
        seed(&self.source, &self.admin, restore).await
    }

    fn spawn(&self, restore: &Restore) -> tokio::task::JoinHandle<Result<()>> {
        let (member, restore) = (self.clone(), restore.clone());
        tokio::spawn(async move { member.restore(&restore).await })
    }

    async fn marker(&self) -> Option<Option<String>> {
        let marker = get_json::<serde_json::Value>(&self.source, BOOTSTRAP).await;
        marker
            .unwrap()
            .map(|marker| marker["restore"].as_str().map(str::to_owned))
    }
}

fn store() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

fn checked(path: &FilePath, url: &str, hooks: Hooks) -> Restore {
    Restore::for_test(path, url, hooks)
}

/// A restore by `member` of a cluster with members 1, 2, and 3.
fn by(path: &FilePath, member: u64, hooks: Hooks) -> Restore {
    let peers = (1..=3)
        .map(|id| (id, format!("http://127.0.0.1:{}", 2379 + id)))
        .collect();
    let members = crate::cluster::Store::initial(&peers);
    let checked = backup::check(path, not_restored).unwrap();
    let mut restore = Restore::new(checked, member, &members).unwrap();
    restore.hooks = Arc::new(hooks);
    restore
}

/// The result of a restore of `path` by member 1 of `by`, without interruptions.
async fn single_by(path: &FilePath) -> (u64, String, Vec<(Vec<u8>, Vec<u8>)>) {
    let store = store();
    member(store.clone())
        .restore(&by(path, 1, Hooks::default()))
        .await
        .unwrap();
    contents(store).await
}

fn stopping(stop: Stop) -> Hooks {
    Hooks {
        stop: std::sync::Mutex::new(Some(stop)),
        ..Default::default()
    }
}

/// The auth row of the fixture. It holds a token of the source cluster.
fn auth_row() -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "enabled": false,
        "revision": 3,
        "users": {"root": {"password": "", "no_password": true, "roles": []}},
        "roles": {},
        "tokens": {"source-token": {"user": "root", "revision": 3, "expires": u64::MAX}},
    }))
    .unwrap()
}

/// Write a backup of a shared state with `keys` keys, two versions each, to `path`, and return
/// its rows. Add an auth row with a token, an alarm of another member, and a quota row.
async fn fixture(path: &FilePath, keys: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut state = open_shared(store()).await;
    for round in 0..2 {
        for n in 0..keys {
            let index = state.applied + 1;
            let value = format!("value-{round}-{n:03}-{}", "v".repeat(64));
            let request = put(&format!("key/{n:03}"), &value);
            let outcome = state.apply_etcd(index, &request).await;
            outcome.unwrap().result.unwrap();
        }
    }
    let mut stream = state.backup().await.unwrap();
    let mut image = vec![];
    while let Some(chunk) = stream.recv().await {
        image.extend(chunk.unwrap().blob);
    }
    state.close().await.unwrap();
    let data: SnapshotData = crate::codec::decode(&image[..image.len() - 32]).unwrap();
    let mut rows = data.rows;
    let alarms = vec![crate::proto::etcdserverpb::AlarmMember {
        member_id: 77,
        alarm: 1,
    }];
    rows.push((crate::auth::KEY.to_vec(), auth_row()));
    rows.push((
        crate::maintenance::ALARMS.to_vec(),
        serde_json::to_vec(&alarms).unwrap(),
    ));
    // The membership row stays last, as in every image.
    rows.sort_by(|a, b| {
        let members = |key: &[u8]| key == crate::cluster::KEY;
        (members(&a.0), &a.0).cmp(&(members(&b.0), &b.0))
    });
    backup::write_image(path, rows.clone());
    rows
}

/// The position of the first current row of a key.
fn first_key_row(rows: &[(Vec<u8>, Vec<u8>)]) -> usize {
    rows.iter()
        .position(|(key, _)| key.starts_with(crate::mvcc::CURRENT))
        .unwrap()
}

/// The restored index, the loaded fields, and every stored row of the restored state.
async fn contents(store: Arc<dyn ObjectStore>) -> (u64, String, Vec<(Vec<u8>, Vec<u8>)>) {
    contents_of(open_shared(store).await).await
}

/// The restored index, the loaded fields, and every stored row of `state`. It closes `state`.
async fn contents_of(state: StateMachine) -> (u64, String, Vec<(Vec<u8>, Vec<u8>)>) {
    let mut rows = vec![];
    let mut scan = state
        .applied_state()
        .scan_under(b"", &Default::default())
        .await
        .unwrap();
    while let Some(row) = scan.next().await.unwrap() {
        rows.push((row.key.to_vec(), row.value.to_vec()));
    }
    drop(scan);
    let fields = (state.applied, state.loaded_fields());
    state.close().await.unwrap();
    (fields.0, fields.1, rows)
}

/// The result of a restore of `path` by one member with flags `URL`, without interruptions.
async fn single(path: &FilePath) -> (u64, String, Vec<(Vec<u8>, Vec<u8>)>) {
    let store = store();
    let restore = checked(path, URL, Hooks::default());
    member(store.clone()).restore(&restore).await.unwrap();
    contents(store).await
}

/// A restore of many batches completes at the row count plus one, also with an MVCC revision
/// that differs. Every member that opens the state starts at that index, and it accepts a put.
/// The restore drops the quota row and the auth tokens, moves the alarms to the restored member,
/// and stores a logical size that a count of the rows confirms.
#[tokio::test]
async fn a_restore_of_many_batches_completes_at_its_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    let rows = fixture(&path, 40).await;
    let store = store();
    let restore = checked(&path, URL, Hooks::default());
    let copied: Vec<_> = rows.iter().filter(|(key, _)| !not_restored(key)).collect();
    let bytes: usize = copied
        .iter()
        .map(|(key, value)| key.len() + value.len())
        .sum();
    assert!(bytes > FLUSH_BYTES * 4, "{bytes}");
    let copied = copied.len() as u64;
    assert_eq!(restore.input.rows, copied);
    let member = member(store.clone());
    member.restore(&restore).await.unwrap();
    assert_eq!(
        member.marker().await,
        Some(Some(restore.input.digest.clone()))
    );
    let index = copied + 1;
    let (seq, checkpoint) = view_checkpoints(&member.admin)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(seq, index);
    assert_eq!(checkpoint.name, Some(view_name(index)));
    let base = member.source.open_base(checkpoint.id).await.unwrap();
    assert!(base.get(PROGRESS).await.unwrap().is_none());
    let counter = base.get(LOGICAL_SIZE).await.unwrap().unwrap();
    let counter = <crate::proto::state::LogicalSize as prost::Message>::decode(counter).unwrap();
    let stored = stored_usage(&counter, index).unwrap().unwrap();
    let auth: serde_json::Value =
        serde_json::from_slice(&base.get(crate::auth::KEY).await.unwrap().unwrap()).unwrap();
    assert_eq!(auth["tokens"], serde_json::json!({}));
    assert_eq!(auth["revision"], 4);
    let alarms: Vec<crate::proto::etcdserverpb::AlarmMember> =
        serde_json::from_slice(&base.get(crate::maintenance::ALARMS).await.unwrap().unwrap())
            .unwrap();
    assert_eq!(alarms[0].member_id, 1);
    drop(base);
    let mut states = vec![];
    for _ in 0..3 {
        states.push(open_shared(store.clone()).await);
    }
    for state in &states {
        assert_eq!((state.applied, state.applied_term), (index, TERM));
        assert_ne!(state.revision as u64, index);
        let counted = maintenance::count_logical_usage(state.applied_state()).await;
        assert_eq!(counted.unwrap(), stored);
    }
    let mut state = states.pop().unwrap();
    let revision = state.revision;
    let outcome = state
        .apply_etcd(index + 1, &put("key/after", "restore"))
        .await;
    outcome.unwrap().result.unwrap();
    assert_eq!(state.revision, revision + 1);
    for state in states.into_iter().chain([state]) {
        state.close().await.unwrap();
    }
}

/// A restore stops after two durable flushes. A restart of the member with other URL text
/// continues after the stored rows, and produces the state of an uninterrupted restore: the
/// membership row of the first attempt, no source token, the alarm owner, and no quota row.
#[tokio::test]
async fn a_restart_continues_after_the_durable_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 40).await;
    let store = store();
    let first = checked(&path, URL, stopping(Stop::AfterFlush(2)));
    let error = member(store.clone()).restore(&first).await.unwrap_err();
    assert!(format!("{error:#}").contains("injected stop"), "{error:#}");
    let second = checked(&path, "http://localhost:2380/", Hooks::default());
    assert_ne!(first.input.members, second.input.members);
    member(store.clone()).restore(&second).await.unwrap();
    let resumed = second.hooks.started_after.lock().unwrap().unwrap();
    assert!(resumed > 0 && resumed < second.input.rows, "{resumed}");
    assert_eq!(contents(store).await, single(&path).await);
}

/// A restore stops before its first flush, after its completion, or after its checkpoint. A
/// restart of the member completes it with the state of an uninterrupted restore. Only the stop
/// before the first flush writes rows again.
#[tokio::test]
async fn a_restore_completes_after_a_stop_at_each_stage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 10).await;
    let expected = single(&path).await;
    for (stop, rewrites) in [
        (Stop::BeforeFlush, Some(0)),
        (Stop::AfterCompletion, None),
        (Stop::AfterCheckpoint, None),
    ] {
        let store = store();
        let first = checked(&path, URL, stopping(stop));
        member(store.clone()).restore(&first).await.unwrap_err();
        let member = member(store.clone());
        assert_eq!(member.marker().await, None, "{stop:?}");
        let second = checked(&path, URL, Hooks::default());
        member.restore(&second).await.unwrap();
        assert_eq!(*second.hooks.started_after.lock().unwrap(), rewrites);
        assert_eq!(contents(store).await, expected, "{stop:?}");
    }
}

/// Stored rows without the completion batch never become a bootstrap. An ordinary start waits.
/// With a checkpoint of the partial rows at the restored index, it fails. Neither writes a
/// marker.
#[tokio::test]
async fn rows_without_their_completion_never_bootstrap() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 10).await;
    let restore = checked(&path, URL, stopping(Stop::AfterFlush(1)));
    let member = member(store());
    member.restore(&restore).await.unwrap_err();
    let waiting = resolve_bootstrap(&member.source, &member.admin, false);
    let waited = tokio::time::timeout(Duration::from_secs(1), waiting).await;
    assert!(waited.is_err(), "{waited:?}");
    assert_eq!(member.marker().await, None);
    let db = member.source.open_writer().await.unwrap();
    assert!(db.get(PROGRESS).await.unwrap().is_some());
    let options = slatedb::config::CheckpointOptions {
        name: Some(view_name(restore.input.index())),
        ..Default::default()
    };
    let checkpoint = db
        .create_checkpoint(slatedb::config::CheckpointScope::Durable, &options)
        .await
        .unwrap();
    db.close().await.unwrap();
    let error = resolve_bootstrap(&member.source, &member.admin, false)
        .await
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("not the restore"),
        "{error:#}"
    );
    let base = member.source.open_base(checkpoint.id).await.unwrap();
    assert!(mark_base(&member.source, &base).await.is_err());
    assert_eq!(member.marker().await, None);
}

/// A restore of another file fails into a partial restore and into a completed one.
#[tokio::test]
async fn a_restore_of_another_file_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 10).await;
    let other = dir.path().join("other");
    fixture(&other, 11).await;
    let store = store();
    let member = member(store.clone());
    let partial = checked(&path, URL, stopping(Stop::AfterFlush(1)));
    member.restore(&partial).await.unwrap_err();
    let error = member
        .restore(&checked(&other, URL, Hooks::default()))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("new cluster prefix"),
        "{error:#}"
    );
    member
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap();
    let error = member
        .restore(&checked(&other, URL, Hooks::default()))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("new cluster prefix"),
        "{error:#}"
    );
    // The same file restores again with success.
    member
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap();
}

/// The file changes after its check. The restore fails before its completion and writes no
/// marker.
#[tokio::test]
async fn a_file_that_changes_after_its_check_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    let mut rows = fixture(&path, 10).await;
    let restore = checked(&path, URL, Hooks::default());
    let changed = first_key_row(&rows);
    rows[changed].1.push(b'x');
    backup::write_image(&path, rows);
    let member = member(store());
    let error = member.restore(&restore).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("snapshot changed during restore"),
        "{error:#}"
    );
    assert_eq!(member.marker().await, None);
}

/// The file changes in an early row after its check, with the same last row. The restore makes
/// rows of the changed file durable and stops. A retry with the original file does not continue
/// after those rows: the prefix digest differs.
#[tokio::test]
async fn a_resume_rejects_rows_of_a_changed_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    let original = fixture(&path, 40).await;
    let first = checked(&path, URL, stopping(Stop::AfterFlush(3)));
    let mut changed = original.clone();
    let row = first_key_row(&changed);
    *changed[row].1.last_mut().unwrap() ^= 1;
    assert_eq!(original.last(), changed.last());
    backup::write_image(&path, changed);
    let store = store();
    member(store.clone()).restore(&first).await.unwrap_err();
    backup::write_image(&path, original);
    let retry = checked(&path, URL, Hooks::default());
    assert_eq!(retry.input.digest, first.input.digest);
    let member = member(store);
    let error = member.restore(&retry).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("new cluster prefix"),
        "{error:#}"
    );
    assert_eq!(member.marker().await, None);
}

/// Three members restore the same file at once. Only the writer of the input writes rows, and
/// all three return.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_members_restore_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 20).await;
    let store = store();
    let restores: Vec<_> = (1..=3).map(|id| by(&path, id, Hooks::default())).collect();
    let tasks: Vec<_> = restores
        .iter()
        .map(|restore| member(store.clone()).spawn(restore))
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    let input: Input = get_json(&member(store.clone()).source, INPUT)
        .await
        .unwrap()
        .unwrap();
    let writers: Vec<_> = restores
        .iter()
        .filter(|restore| restore.hooks.started_after.lock().unwrap().is_some())
        .map(|restore| restore.input.writer)
        .collect();
    assert_eq!(writers, [input.writer]);
    let (_, _, rows) = contents(store).await;
    // The input of any member gives the same membership row.
    assert_eq!(rows, single_by(&path).await.2);
}

/// Member 1 creates the input and stops after two durable flushes. Member 2 with the same file
/// waits and writes no row. A restart of member 1 continues after the stored rows and publishes.
/// Member 2 then returns, and the state is that of an uninterrupted restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_writer_of_the_input_writes_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 40).await;
    let store = store();
    let first = by(&path, 1, stopping(Stop::AfterFlush(2)));
    member(store.clone()).restore(&first).await.unwrap_err();
    let other = by(&path, 2, Hooks::default());
    let waiting = member(store.clone()).spawn(&other);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!waiting.is_finished());
    let restart = by(&path, 1, Hooks::default());
    member(store.clone()).restore(&restart).await.unwrap();
    waiting.await.unwrap().unwrap();
    assert!(other.hooks.started_after.lock().unwrap().is_none());
    let resumed = restart.hooks.started_after.lock().unwrap().unwrap();
    assert!(resumed > 0 && resumed < restart.input.rows, "{resumed}");
    assert_eq!(contents(store).await, single_by(&path).await);
}

/// A process of the writer pauses just before its writer opens. A restart of the member
/// publishes, and a writer stores a later row. The paused process then opens its writer, finds
/// the marker, and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_paused_before_its_open_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 10).await;
    let store = store();
    let (reached, resume) = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let paused = checked(
        &path,
        URL,
        Hooks {
            before_open: Some((reached.clone(), resume.clone())),
            ..Default::default()
        },
    );
    let old = member(store.clone()).spawn(&paused);
    reached.notified().await;
    let successor = member(store.clone());
    successor
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap();
    let index = paused.input.index();
    let db = successor.source.open_writer().await.unwrap();
    let mut batch = slatedb::WriteBatch::new();
    batch.put(b"etcd/after", b"restore");
    batch.put(APPLIED, (index + 1).to_be_bytes());
    db.write_with_options(batch, &slatedb::config::WriteOptions { seqnum: index + 1 })
        .await
        .unwrap();
    db.flush().await.unwrap();
    db.close().await.unwrap();
    resume.notify_one();
    old.await.unwrap().unwrap();
    assert!(paused.hooks.started_after.lock().unwrap().is_none());
    let db = successor.source.open_writer().await.unwrap();
    assert_eq!(db.manifest().last_l0_seq(), index + 1);
    assert_eq!(
        db.get(b"etcd/after").await.unwrap().as_deref(),
        Some(b"restore".as_slice())
    );
    db.close().await.unwrap();
    assert_eq!(
        successor.marker().await,
        Some(Some(paused.input.digest.clone()))
    );
}

/// An ordinary start begins while a restore runs. It waits, and it opens the restored state after
/// the marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordinary_start_waits_for_a_long_restore() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 20).await;
    let store = store();
    let slow = checked(
        &path,
        URL,
        Hooks {
            batch_delay: Duration::from_millis(100),
            ..Default::default()
        },
    );
    let restoring = member(store.clone()).spawn(&slow);
    while slow.hooks.started_after.lock().unwrap().is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let ordinary = open_shared(store.clone()).await;
    let marker = member(store.clone()).marker().await;
    assert_eq!(marker, Some(Some(slow.input.digest.clone())));
    restoring.await.unwrap().unwrap();
    assert_eq!(ordinary.applied, slow.input.index());
    ordinary.close().await.unwrap();
}

/// The largest row restores. A row one byte larger fails the check of the file.
#[tokio::test]
async fn a_restore_copies_the_largest_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    let key = b"etcd/large".to_vec();
    let value = vec![b'v'; backup::MAX_ROW_BYTES - 16 - key.len()];
    assert_eq!(
        backup::row_size(&key, &value).unwrap(),
        backup::MAX_ROW_BYTES as u64
    );
    backup::write_image(&path, vec![(key.clone(), value.clone())]);
    let store = store();
    member(store.clone())
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap();
    let state = open_shared(store).await;
    assert_eq!(state.applied, 2);
    let stored = state.applied_state().get(&key).await.unwrap().unwrap();
    assert_eq!(stored.len(), value.len());
    state.close().await.unwrap();
    let mut larger = value;
    larger.push(b'v');
    backup::write_image(&path, vec![(key, larger)]);
    let members = crate::cluster::Store::initial(&[(1, URL.to_owned())].into());
    let error = StateMachine::restore_shared(&path, 1, &members)
        .await
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("invalid native snapshot"),
        "{error:#}"
    );
}

/// A shared restore rejects an image whose rows are out of key order.
#[tokio::test]
async fn a_restore_rejects_unordered_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    backup::write_image(
        &path,
        vec![
            (b"etcd/b".to_vec(), b"1".to_vec()),
            (b"etcd/a".to_vec(), b"2".to_vec()),
        ],
    );
    let members = crate::cluster::Store::initial(&[(1, URL.to_owned())].into());
    let error = StateMachine::restore_shared(&path, 1, &members)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("unordered"), "{error:#}");
}

/// A restore into a shared state that an ordinary start created fails. The state has rows and no
/// bootstrap claim.
#[tokio::test]
async fn a_restore_into_an_ordinary_state_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 2).await;
    let store = store();
    let member = member(store);
    let db = member.source.open_writer().await.unwrap();
    db.put(b"etcd/other", b"value").await.unwrap();
    db.flush().await.unwrap();
    db.close().await.unwrap();
    let error = member
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("new cluster prefix"),
        "{error:#}"
    );
}

/// Member 2 reads no bootstrap claim. Member 1 then claims the restore and makes rows durable
/// before member 2 reads anything else. Member 2 does not take the rows for an unknown write: it
/// waits, and it returns after a restart of member 1 publishes the restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_between_the_reads_of_a_member_is_no_unknown_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 20).await;
    let store = store();
    let (reached, resume) = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let paused = Arc::new(FailingReads {
        inner: store.clone(),
        failing: Default::default(),
        pause: std::sync::Mutex::new(Some((
            BOOTSTRAP_OP.to_owned(),
            reached.clone(),
            resume.clone(),
        ))),
    });
    let second = by(&path, 2, Hooks::default());
    let waiting = member(paused).spawn(&second);
    reached.notified().await;
    let first = by(&path, 1, stopping(Stop::AfterFlush(1)));
    member(store.clone()).restore(&first).await.unwrap_err();
    let db = member(store.clone()).source.open_writer().await.unwrap();
    assert!(db.get(PROGRESS).await.unwrap().is_some());
    db.close().await.unwrap();
    resume.notify_one();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!waiting.is_finished(), "{:?}", waiting.await);
    let restart = by(&path, 1, Hooks::default());
    member(store.clone()).restore(&restart).await.unwrap();
    waiting.await.unwrap().unwrap();
    assert!(second.hooks.started_after.lock().unwrap().is_none());
    assert_eq!(contents(store).await, single_by(&path).await);
}

/// A pause after one read: the path part, then (reached, resume).
type Pause = (String, Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);

/// A store whose reads fail for each path that contains one of `failing`. The first read of a
/// path that contains the part of `pause` completes, and then waits for `resume`.
#[derive(Debug)]
struct FailingReads {
    inner: Arc<dyn ObjectStore>,
    failing: std::sync::Mutex<Vec<String>>,
    pause: std::sync::Mutex<Option<Pause>>,
}

impl std::fmt::Display for FailingReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailingReads({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for FailingReads {
    async fn put_opts(
        &self,
        path: &Path,
        payload: slatedb::object_store::PutPayload,
        options: slatedb::object_store::PutOptions,
    ) -> slatedb::object_store::Result<slatedb::object_store::PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: slatedb::object_store::PutMultipartOptions,
    ) -> slatedb::object_store::Result<Box<dyn slatedb::object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(
        &self,
        path: &Path,
        options: slatedb::object_store::GetOptions,
    ) -> slatedb::object_store::Result<slatedb::object_store::GetResult> {
        let failing = self.failing.lock().unwrap().clone();
        if failing.iter().any(|part| path.as_ref().contains(part)) {
            return Err(slatedb::object_store::Error::Generic {
                store: "failing",
                source: std::io::Error::other("an injected read failure").into(),
            });
        }
        let result = self.inner.get_opts(path, options).await;
        let pause = {
            let mut pause = self.pause.lock().unwrap();
            match &*pause {
                Some((part, _, _)) if path.as_ref().contains(part.as_str()) => pause.take(),
                _ => None,
            }
        };
        if let Some((_, reached, resume)) = pause {
            reached.notify_one();
            resume.notified().await;
        }
        result
    }

    fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, slatedb::object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'static, slatedb::object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<
        'static,
        slatedb::object_store::Result<slatedb::object_store::ObjectMeta>,
    > {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> slatedb::object_store::Result<slatedb::object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: slatedb::object_store::CopyOptions,
    ) -> slatedb::object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A restore completes, and a later checkpoint holds a put. Then reads of the restore input, or
/// of the restore checkpoint, fail. The marker decides the bootstrap, so an ordinary restart and
/// a retry of the same file both open the newer base.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bootstrapped_cluster_needs_no_restore_object() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 10).await;
    let store = store();
    let first = member(store.clone());
    first
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap();
    let (_, restored) = view_checkpoints(&first.admin).await.unwrap().pop().unwrap();
    let mut state = open_shared(store.clone()).await;
    let mut written = state.applied;
    let index = written + 1;
    let outcome = state.apply_etcd(index, &put("key/after", "restore")).await;
    outcome.unwrap().result.unwrap();
    let db = writer(&state).await;
    drop(checkpoint(&state, &db, &mut written).await);
    db.close().await.unwrap();
    state.close().await.unwrap();
    let manifest = format!("manifest/{:020}.manifest", restored.manifest_id);
    use futures::TryStreamExt;
    let listed = store.list(None).map_ok(|meta| meta.location.to_string());
    let listed: Vec<String> = listed.try_collect().await.unwrap();
    assert!(
        listed.iter().any(|path| path.ends_with(&manifest)),
        "{listed:?}"
    );
    for failing in [INPUT.to_owned(), manifest] {
        let faulty: Arc<dyn ObjectStore> = Arc::new(FailingReads {
            inner: store.clone(),
            failing: std::sync::Mutex::new(vec![failing.clone()]),
            pause: Default::default(),
        });
        // The injected failure reaches the restore objects. An open of the restore checkpoint
        // retries the failed read and does not return.
        let source = member(faulty.clone()).source;
        let input = get_json::<Input>(&source, INPUT).await;
        let open = open_present(&source, restored.id);
        let base = tokio::time::timeout(Duration::from_secs(3), open).await;
        assert!(input.is_err() || !matches!(base, Ok(Ok(_))), "{failing}");
        // A start that reads the restore objects fails, or retries the read without an end.
        let limit = Duration::from_secs(20);
        let state = tokio::time::timeout(limit, open_shared(faulty.clone())).await;
        let state = state.expect("the restart read a restore object");
        assert_eq!(state.applied, index, "{failing}");
        state.close().await.unwrap();
        let retry = checked(&path, URL, Hooks::default());
        let retrying = member(faulty.clone());
        let retried = retrying.restore(&retry);
        tokio::time::timeout(limit, retried).await.unwrap().unwrap();
        let options = shared::Options {
            restore: Some(retry),
            ..options()
        };
        let opening =
            StateMachine::open_shared(faulty, "cluster", "test", StateCache::default(), &options);
        let state = tokio::time::timeout(limit, opening).await.unwrap().unwrap();
        assert_eq!(state.applied, index, "{failing}");
        state.close().await.unwrap();
    }
}

/// Two processes of the writer member run at once. One pauses just before its writer opens, and
/// the other writes rows. The paused open then fences the other writer, which stops and does not
/// open again. The paused process continues after the durable rows and completes the restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fenced_restore_writer_stops() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 40).await;
    let store = store();
    let (reached, resume) = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let paused = checked(
        &path,
        URL,
        Hooks {
            before_open: Some((reached.clone(), resume.clone())),
            batch_delay: Duration::from_millis(30),
            ..Default::default()
        },
    );
    let paused_task = member(store.clone()).spawn(&paused);
    reached.notified().await;
    let fenced = checked(
        &path,
        URL,
        Hooks {
            batch_delay: Duration::from_millis(30),
            ..Default::default()
        },
    );
    let fencing = member(store.clone()).spawn(&fenced);
    while fenced.hooks.started_after.lock().unwrap().is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    resume.notify_one();
    let error = fencing.await.unwrap().unwrap_err();
    assert!(
        format!("{error:#}").contains("another process of this member"),
        "{error:#}"
    );
    paused_task.await.unwrap().unwrap();
    let resumed = paused.hooks.started_after.lock().unwrap().unwrap();
    assert!(
        resumed > 0,
        "the paused process continued after the durable rows"
    );
    assert_eq!(contents(store).await, single(&path).await);
}

/// A joining member with an empty log, opened on `store`.
async fn open_join(store: Arc<dyn ObjectStore>) -> Result<StateMachine> {
    let options = shared::Options {
        join: true,
        empty_log: true,
        ..options()
    };
    StateMachine::open_shared(store, "cluster", "test", StateCache::default(), &options).await
}

/// A restore stops after its first durable rows. A joining member with an empty log does not
/// open before the restore completes. It waits and claims nothing. With a restore that makes
/// progress, it opens after the completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_waits_for_a_pending_restore() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 20).await;
    let store = store();
    crate::object::cluster_claim::claim(store.as_ref(), "cluster", "test", 0, &[1])
        .await
        .unwrap();
    let stopped = member(store.clone());
    stopped
        .restore(&checked(&path, URL, stopping(Stop::AfterFlush(1))))
        .await
        .unwrap_err();
    let waited = tokio::time::timeout(Duration::from_secs(1), open_join(store.clone())).await;
    assert!(waited.is_err());
    assert_eq!(stopped.marker().await, None);
    let claim = bootstrap_op(&stopped.source).await.unwrap();
    assert!(
        matches!(claim, Some(BootstrapOp::Restore { .. })),
        "{claim:?}"
    );

    let store = self::store();
    crate::object::cluster_claim::claim(store.as_ref(), "cluster", "test", 0, &[1])
        .await
        .unwrap();
    let slow = checked(
        &path,
        URL,
        Hooks {
            batch_delay: Duration::from_millis(100),
            ..Default::default()
        },
    );
    let restoring = member(store.clone()).spawn(&slow);
    while slow.hooks.started_after.lock().unwrap().is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let joined = open_join(store.clone()).await.unwrap();
    let marker = member(store).marker().await;
    assert_eq!(marker, Some(Some(slow.input.digest.clone())));
    restoring.await.unwrap().unwrap();
    joined.close().await.unwrap();
}

/// The source lease has a generation above the restored index. The restore resets it, so a
/// renewal at an index equal to the source generation does not make an expiration that was
/// queued before the renewal match the lease.
#[tokio::test]
async fn a_restored_lease_survives_a_stale_expiration() {
    use crate::lease::LeaseCommand;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    let mut rows = fixture(&path, 2).await;
    let id = 7_i64;
    let key = [b"etcd/leases/".as_slice(), &id.to_be_bytes()].concat();
    rows.push((key.clone(), vec![]));
    rows.sort_by(|a, b| {
        let members = |key: &[u8]| key == crate::cluster::KEY;
        (members(&a.0), &a.0).cmp(&(members(&b.0), &b.0))
    });
    let index = rows.iter().filter(|(key, _)| !not_restored(key)).count() as u64 + 1;
    let source = index + 5;
    let record = crate::lease::LeaseRecord {
        ttl: 60,
        generation: source,
    };
    let row = rows.iter_mut().find(|(row, _)| *row == key).unwrap();
    row.1 = crate::codec::encode(&record).unwrap();
    backup::write_image(&path, rows);
    let store = store();
    member(store.clone())
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap();
    let mut state = open_shared(store).await;
    assert_eq!(state.applied, index);
    let queued = state.leases[&id].generation;
    assert_eq!(queued, crate::lease::RESTORED_GENERATION);
    for empty in index + 1..source {
        state.apply(empty, None).await.unwrap();
    }
    state
        .apply_lease(source, &LeaseCommand::KeepAlive { id })
        .await
        .unwrap();
    assert_eq!(state.leases[&id].generation, source);
    let expire = LeaseCommand::Expire {
        id,
        generation: queued,
    };
    state.apply_lease(source + 1, &expire).await.unwrap();
    assert!(state.leases.contains_key(&id), "the renewed lease expired");
    state.close().await.unwrap();
}

/// A process of the writer pauses before its writer opens, and a restart of the member publishes
/// the restore. The paused open then fails, and the restore input cannot be read. The marker
/// decides first, so the process starts from the published restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_open_after_the_publication_starts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 10).await;
    let store = store();
    let faulty = Arc::new(FailingReads {
        inner: store.clone(),
        failing: Default::default(),
        pause: Default::default(),
    });
    let (reached, resume) = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let paused = checked(
        &path,
        URL,
        Hooks {
            before_open: Some((reached.clone(), resume.clone())),
            ..Default::default()
        },
    );
    let starter = member(faulty.clone());
    let starting = starter.spawn(&paused);
    reached.notified().await;
    let publisher = member(store.clone());
    publisher
        .restore(&checked(&path, URL, Hooks::default()))
        .await
        .unwrap();
    *starter.source.fail_writer.lock().unwrap() = Some(anyhow::anyhow!("an injected open error"));
    faulty.failing.lock().unwrap().push(INPUT.to_owned());
    resume.notify_one();
    starting.await.unwrap().unwrap();
    assert!(paused.hooks.started_after.lock().unwrap().is_none());
    assert_eq!(
        publisher.marker().await,
        Some(Some(paused.input.digest.clone()))
    );
}

/// A member joins after the cluster claim and before any bootstrap decision. It claims nothing
/// and waits. Without a decision it fails after `JOIN_WAIT`. When an ordinary voter bootstraps
/// the cluster, it opens. When a voter claims a restore and writes rows, it opens only after the
/// marker exists, also after `JOIN_WAIT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_waits_for_the_bootstrap_decision() {
    let claimed = || async {
        let store = store();
        crate::object::cluster_claim::claim(store.as_ref(), "cluster", "test", 0, &[1])
            .await
            .unwrap();
        store
    };
    let store = claimed().await;
    let started = Instant::now();
    let error = open_join(store.clone()).await.err().unwrap();
    assert!(started.elapsed() >= JOIN_WAIT);
    assert!(
        format!("{error:#}").contains("no bootstrap yet"),
        "{error:#}"
    );
    let source = member(store).source;
    assert_eq!(bootstrap_op(&source).await.unwrap(), None);

    let store = claimed().await;
    let joining = tokio::spawn(open_join(store.clone()));
    tokio::time::sleep(JOIN_WAIT / 3).await;
    assert!(!joining.is_finished());
    let ordinary = open_shared(store.clone()).await;
    joining.await.unwrap().unwrap().close().await.unwrap();
    ordinary.close().await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    fixture(&path, 20).await;
    let store = claimed().await;
    let started = Instant::now();
    let joining = tokio::spawn(open_join(store.clone()));
    tokio::time::sleep(JOIN_WAIT / 3).await;
    assert!(!joining.is_finished());
    let slow = checked(
        &path,
        URL,
        Hooks {
            batch_delay: Duration::from_millis(100),
            ..Default::default()
        },
    );
    let restoring = member(store.clone()).spawn(&slow);
    let joined = joining.await.unwrap().unwrap();
    let marker = member(store).marker().await;
    assert_eq!(marker, Some(Some(slow.input.digest.clone())));
    assert!(started.elapsed() > JOIN_WAIT * 2);
    restoring.await.unwrap().unwrap();
    joined.close().await.unwrap();
}

/// Follow the guide to abandon a partial restore. Keep `shared/owner.json`, delete the other
/// `shared/` objects, and restore another image with the same member directory. The retry
/// restores the second image, and the member still refuses a different store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_restore_keeps_the_store_id_and_restores_another_image() {
    use futures::TryStreamExt;
    let files = tempfile::tempdir().unwrap();
    let (first, second) = (files.path().join("first"), files.path().join("second"));
    fixture(&first, 20).await;
    fixture(&second, 30).await;
    let s3 = crate::object::S3 {
        bucket: "test-bucket".into(),
        region: "us-east-1".into(),
        endpoint: Some("http://127.0.0.1:9000".into()),
        prefix: "tests".into(),
        allow_http: true,
    };
    let root = s3.cluster_prefix("test");
    let dirs = tempfile::tempdir().unwrap();
    let open = |store: Arc<dyn ObjectStore>, restore: Restore| {
        let (dir, s3) = (dirs.path().join("1"), s3.clone());
        async move {
            let options = shared::Options {
                empty_log: true,
                restore: Some(restore),
                ..options()
            };
            let config = crate::object::Config::TestS3(store, s3);
            StateMachine::open_bound(
                &config,
                &dir,
                None,
                "test",
                1,
                StateCache::default(),
                &options,
            )
            .await
        }
    };
    let store = store();
    let stopped = checked(&first, URL, stopping(Stop::AfterFlush(1)));
    let error = open(store.clone(), stopped).await.err().unwrap();
    // The error names the guide steps that keep the claim.
    let error = format!("{error:#}");
    assert!(error.contains("\"Abandon a partial restore\""), "{error}");
    assert!(error.contains("keep shared/owner.json"), "{error}");

    // The guide: delete every object under `shared/` except `shared/owner.json`.
    let kept = format!("{root}/shared/owner.json");
    let listed: Vec<_> = store
        .list(Some(&format!("{root}/shared").into()))
        .try_collect()
        .await
        .unwrap();
    for object in listed {
        let key = object.location.to_string();
        let relative = key.strip_prefix(&format!("{root}/")).unwrap();
        assert!(
            relative.starts_with("shared/state")
                || [BOOTSTRAP_OP, INPUT].contains(&relative)
                || key == kept,
            "the guide does not name {relative}"
        );
        if key != kept {
            store.delete(&object.location).await.unwrap();
        }
    }
    let state = open(store.clone(), checked(&second, URL, Hooks::default()))
        .await
        .unwrap();
    assert_eq!(contents_of(state).await, single(&second).await);

    // A different store at the same location is refused.
    let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    crate::object::cluster_claim::claim(other.as_ref(), &root, "test", 0, &[1])
        .await
        .unwrap();
    let retry = checked(&second, URL, Hooks::default());
    let error = open(other, retry).await.err().unwrap();
    assert!(format!("{error:#}").contains("replaced"), "{error:#}");
}

/// A restore makes a new cluster with the supplied membership: the observers of the source
/// cluster, live and removed, do not carry over.
#[tokio::test]
async fn a_restore_drops_the_observers_of_the_source() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    let mut rows = fixture(&path, 4).await;
    let observers = crate::cluster::ObserversRow {
        observers: [(
            9,
            crate::proto::etcdserverpb::Member {
                id: 9,
                peer_ur_ls: vec!["http://127.0.0.1:9".into()],
                is_learner: true,
                ..Default::default()
            },
        )]
        .into(),
        removed: [10].into(),
    };
    rows.push((
        crate::cluster::OBSERVERS_KEY.to_vec(),
        serde_json::to_vec(&observers).unwrap(),
    ));
    // The membership row stays last, as in every image.
    rows.sort_by(|a, b| {
        let members = |key: &[u8]| key == crate::cluster::KEY;
        (members(&a.0), &a.0).cmp(&(members(&b.0), &b.0))
    });
    backup::write_image(&path, rows);
    let (_, _, restored) = single(&path).await;
    assert!(
        !restored
            .iter()
            .any(|(key, _)| key == crate::cluster::OBSERVERS_KEY),
        "the observers row carried over"
    );
}
