//! Exports of a checkpoint from the object store.

use slatedb::object_store::memory::InMemory;
use slatedb::object_store::{ObjectStore, ObjectStoreExt};

use super::*;
use crate::state::shared::tests::{checkpoint, open_shared, put, writer};
use futures::TryStreamExt;

/// The paths and sizes of all objects.
async fn objects(store: &InMemory) -> Vec<(String, u64)> {
    let mut objects: Vec<_> = store
        .list(None)
        .map_ok(|object| (object.location.to_string(), object.size))
        .try_collect()
        .await
        .unwrap();
    objects.sort();
    objects
}

/// An export equals the backup of a member at the same index. It holds the newest checkpoint
/// and no later write, and it changes no object. A checkpoint that is gone gives the one before
/// it.
#[tokio::test]
async fn an_export_holds_the_newest_checkpoint() {
    let store = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let mut state = open_shared(store.clone()).await;
    let root = state.shared.source.state();
    let error = export_from(store.clone(), &root, &dir.path().join("none")).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("no checkpoint under"), "{error}");
    state.members = Arc::new(crate::cluster::Store::initial(
        &[(1, "127.0.0.1:1".to_owned())].into(),
    ));
    state.seed_for_test(1).await.unwrap();
    let db = writer(&state).await;
    let mut written = 0;
    let mut expected = vec![];
    for round in 0..2 {
        for n in 0..40 {
            let value = format!("{round}-{}", "v".repeat(8 * 1024));
            let request = put(&format!("table/{n:02}"), &value);
            state.apply_etcd(state.applied + 1, &request).await.unwrap();
        }
        let base = checkpoint(&state, &db, &mut written).await;
        let mut stream = state.backup().await.unwrap();
        let mut image = vec![];
        while let Some(chunk) = stream.recv().await {
            image.extend(chunk.unwrap().blob);
        }
        expected.push((
            base.checkpoint.unwrap(),
            state.applied,
            state.revision,
            image,
        ));
    }
    // This write reaches no checkpoint.
    let request = put("late", "lost");
    state.apply_etcd(state.applied + 1, &request).await.unwrap();
    db.close().await.unwrap();
    state.close().await.unwrap();

    let before = objects(&store).await;
    let path = dir.path().join("newest");
    let exported = export_from(store.clone(), &root, &path).await.unwrap();
    let (id, applied, revision, image) = &expected[1];
    assert_eq!(
        (exported.checkpoint, exported.applied, exported.revision),
        (*id, *applied, *revision)
    );
    assert_eq!(exported.bytes, image.len() as u64);
    assert!(exported.skipped.is_empty());
    assert!(std::fs::read(&path).unwrap() == *image);
    #[cfg(unix)]
    {
        let mode = std::fs::metadata(&path).unwrap();
        let mode = std::os::unix::fs::PermissionsExt::mode(&mode.permissions());
        assert_eq!(mode & 0o777, 0o600);
    }
    assert_eq!(objects(&store).await, before);
    // An existing file stays, and no partial file is left.
    let error = export_from(store.clone(), &root, &path).await.unwrap_err();
    assert!(error.to_string().contains("exists already"), "{error}");
    assert!(std::fs::read(&path).unwrap() == *image);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

    // The manifest of the newest checkpoint is gone.
    let admin = slatedb::admin::Admin::builder(root.as_str(), store.clone()).build();
    let views = shared::view_checkpoints(&admin).await.unwrap();
    let manifest = format!("{root}/manifest/{:020}.manifest", views[1].1.manifest_id);
    store.delete(&manifest.into()).await.unwrap();
    let path = dir.path().join("older");
    let exported = export_from(store.clone(), &root, &path).await.unwrap();
    assert_eq!(exported.checkpoint, expected[0].0);
    assert_eq!(exported.skipped, [expected[1].0]);
    assert!(std::fs::read(&path).unwrap() == expected[0].3);
}
