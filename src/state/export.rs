//! Export the newest view checkpoint of a cluster from the object store as a native image.
//!
//! The export needs no member and no data directory, so it works after every member lost its
//! disk. It writes nothing to the object store. The image holds what the leader had published
//! at its last checkpoint. Later writes are in the Raft logs only, so a surviving member can have
//! more of them. See `docs/administration.md#recover-a-lost-cluster`.

use std::io::Write;

use slatedb::object_store::ObjectStore;
use slatedb_common::metrics::NoopMetricsRecorder;
use tokio::sync::mpsc;

use super::backup::{self, Rows, CHUNKS_AHEAD};
use super::shared::{self, STATE};
use super::view::{Base, SharedView};
use super::*;
use crate::object::S3;

#[cfg(test)]
mod tests;

/// The limit of the checkpoint listing. SlateDB retries the read of its manifest until the store
/// answers, so a wrong endpoint would hang the command.
const LIST_LIMIT: Duration = Duration::from_secs(60);

/// What an export wrote.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Exported {
    /// The checkpoint that the image holds, and its creation time.
    pub checkpoint: uuid::Uuid,
    pub created: String,
    /// The Raft index of the last write in the image.
    pub applied: u64,
    /// The MVCC revision of the image.
    pub revision: i64,
    /// The size of the file.
    pub bytes: u64,
    /// The newer checkpoints that the export could not use, because their objects are gone.
    pub skipped: Vec<uuid::Uuid>,
}

/// Write the newest checkpoint of `cluster` in `store` to the new file `output`.
///
/// The file is a native snapshot, as the Snapshot RPC streams it. It appears under its name only
/// after all its bytes are on disk. Only its owner can read it, and an existing file stays.
pub async fn export(store: &S3, cluster: &str, output: &Path) -> Result<Exported> {
    let root = format!("{}/{STATE}", store.cluster_prefix(cluster));
    export_from(store.store()?, &root, output).await
}

async fn export_from(store: Arc<dyn ObjectStore>, root: &str, output: &Path) -> Result<Exported> {
    ensure!(!output.exists(), "{} exists already", output.display());
    let admin = slatedb::admin::Admin::builder(root.to_owned(), store.clone()).build();
    let views = tokio::time::timeout(LIST_LIMIT, shared::view_checkpoints(&admin))
        .await
        .map_err(|_| anyhow::anyhow!("the store did not answer within {LIST_LIMIT:?}"))??;
    ensure!(
        !views.is_empty(),
        "no checkpoint under {root}; check the bucket, the prefix, and the cluster ID"
    );
    let mut skipped = vec![];
    for (_, view) in views.iter().rev() {
        let metrics = Arc::new(NoopMetricsRecorder);
        let base = match Base::open(store.clone(), root, view.id, None, metrics).await {
            Ok(base) => base,
            Err(error) if shared::gone(&error) => {
                tracing::warn!(%error, id = %view.id, "skip a view checkpoint that is gone");
                skipped.push(view.id);
                continue;
            }
            Err(error) => return Err(error),
        };
        // A checkpoint before the membership seed holds no write of a client, and neither does an
        // older one.
        let Some(members) = base.get(crate::cluster::KEY).await? else {
            break;
        };
        let applied = base.applied;
        let image = Rows {
            applied,
            members: members.to_vec(),
            omit: backup::omitted,
        };
        let state = SharedView::new(Arc::new(base), Arc::new([]), 0);
        let revision = read_revision(&state).await?;
        let bytes = save(&state, &image, output).await?;
        return Ok(Exported {
            checkpoint: view.id,
            created: view.create_time.to_rfc3339(),
            applied,
            revision,
            bytes,
            skipped,
        });
    }
    anyhow::bail!("no checkpoint under {root} can be exported; skipped {skipped:?}")
}

/// Write `image` beside `output`, sync it, and give it its name.
async fn save(state: &SharedView, image: &Rows, output: &Path) -> Result<u64> {
    let dir = match output.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let mut file = tempfile::Builder::new()
        .prefix(".export-")
        .tempfile_in(dir)
        .with_context(|| format!("cannot write in {}", dir.display()))?;
    let (tx, mut rx) = mpsc::channel::<backup::Chunk>(CHUNKS_AHEAD);
    let write = async {
        let mut bytes = 0;
        while let Some(chunk) = rx.recv().await {
            if let Err(error) = file.write_all(&chunk.blob) {
                // The copy ends when its receiver is gone.
                rx.close();
                while rx.recv().await.is_some() {}
                return Err(error);
            }
            bytes += chunk.blob.len() as u64;
        }
        Ok(bytes)
    };
    let copy = async move { image.copy(state, &tx, None).await };
    let (copied, written) = tokio::join!(copy, write);
    let bytes = written.with_context(|| format!("cannot write {}", output.display()))?;
    copied?;
    file.as_file().sync_all()?;
    file.persist_noclobber(output)
        .with_context(|| format!("cannot create {}", output.display()))?;
    std::fs::File::open(dir)?.sync_all()?;
    Ok(bytes)
}
