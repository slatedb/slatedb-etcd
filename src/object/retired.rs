//! The mark of a cluster that another one replaced: `shared/retired.json`.
//!
//! After a recovery, the disks or the hosts of the old members can come back. The old members can
//! then have a majority again and serve writes beside the new cluster. The mark stops that. Every
//! member reads it when it opens its state and then every `CHECK`, and remembers it until it
//! exits. A marked member never leads again: a leader steps down, and no marked member campaigns.
//! It still runs and answers Snapshot, so the operator can take the last backup after the mark.
//!
//! A failed read changes nothing, because a store outage must not stop a leader. So a leader that
//! cannot read the store serves on, and the operator must still stop the old members. See
//! `docs/administration.md#recover-a-lost-cluster`.

use std::time::Duration;

use anyhow::{ensure, Context, Result};
use slatedb::object_store::path::Path;
use slatedb::object_store::{Error, ObjectStore, ObjectStoreExt, PutMode};

use super::{cluster_claim, S3};

const RETIRED: &str = "shared/retired.json";

/// The time between two reads of a member. It is no flag: the operator who sets the mark waits
/// for it and does not know the flags of the old cluster.
const CHECK: Duration = Duration::from_secs(10);

/// The limit of one read. A read that hangs must not hide the mark for longer than the operator
/// waits.
const READ_LIMIT: Duration = Duration::from_secs(5);

fn path(root: &str) -> Path {
    if root.is_empty() {
        Path::from(RETIRED)
    } else {
        Path::from(format!("{root}/{RETIRED}"))
    }
}

/// Mark `cluster` in `store` as replaced for good. Return false when it already has the mark.
///
/// The cluster must exist, so a wrong bucket, prefix, or cluster ID fails.
pub async fn retire(store: &S3, cluster: &str) -> Result<bool> {
    let root = store.cluster_prefix(cluster);
    mark(store.store()?.as_ref(), &root, cluster).await
}

pub(crate) async fn mark(store: &dyn ObjectStore, root: &str, cluster: &str) -> Result<bool> {
    let claim = cluster_claim::claimed(store, root, cluster).await?;
    ensure!(
        claim.is_some(),
        "no cluster under {root}; check the bucket, the prefix, and the cluster ID"
    );
    let body = serde_json::to_vec(&serde_json::json!({"version": 1, "cluster": cluster}))?;
    match store
        .put_opts(&path(root), body.into(), PutMode::Create.into())
        .await
    {
        Ok(_) => Ok(true),
        Err(Error::AlreadyExists { .. }) => Ok(false),
        Err(error) => Err(error).context("cannot write the mark"),
    }
}

/// Return true when the cluster at `root` has the mark. The mark counts whatever its content is.
pub(crate) async fn marked(store: &dyn ObjectStore, root: &str) -> Result<bool> {
    match store.head(&path(root)).await {
        Ok(_) => Ok(true),
        Err(Error::NotFound { .. }) => Ok(false),
        Err(error) => Err(error).context("cannot check for the mark of a retired cluster"),
    }
}

/// Read the mark every `CHECK` and return once the cluster has it. A failed read runs again
/// after a second.
pub(crate) async fn found(store: &dyn ObjectStore, root: &str) {
    let mut wait = CHECK;
    loop {
        tokio::time::sleep(wait).await;
        wait = match tokio::time::timeout(READ_LIMIT, marked(store, root)).await {
            Ok(Ok(true)) => return,
            Ok(Ok(false)) => CHECK,
            Ok(Err(error)) => {
                tracing::debug!(error = format!("{error:#}"), "read the retired mark again");
                Duration::from_secs(1)
            }
            Err(_) => Duration::from_secs(1),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    #[tokio::test]
    async fn only_an_existing_cluster_gets_the_mark() {
        let store = InMemory::new();
        let error = mark(&store, "root", "one").await.unwrap_err();
        assert!(error.to_string().contains("no cluster under"), "{error}");
        cluster_claim::claim(&store, "root", "one", 0, &[1])
            .await
            .unwrap();
        assert!(mark(&store, "root", "two").await.is_err());
        assert!(!marked(&store, "root").await.unwrap());
        assert!(mark(&store, "root", "one").await.unwrap());
        assert!(!mark(&store, "root", "one").await.unwrap());
        assert!(marked(&store, "root").await.unwrap());
        assert!(!marked(&store, "other").await.unwrap());
    }
}
