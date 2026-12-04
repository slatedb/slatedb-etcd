//! Write back the SST disk cache in small steps, so it does not stall the Raft log syncs.
//!
//! SlateDB's disk cache writes each part file without a sync. The kernel then writes the cache
//! back in large bursts, and a Raft log `fdatasync` on the same disk waits behind such a burst:
//! for the device queue, and on ext4 for the journal commit that orders the cache's new blocks.
//! After each store call that can write cache parts, the member queues the object's cache
//! directory. One thread writes the queued files back one at a time with `sync_file_range`, so
//! the cache's dirty data stays small and reaches the disk at a low queue depth.
//!
//! The cache content is unchanged, and nothing waits for this thread: a cache part is a copy of
//! the object store and needs no durability.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::stream::BoxStream;
use slatedb::object_store::path::Path;
use slatedb::object_store::*;

/// A directory written back this recently is not walked again. A read that refills one part
/// queues its directory again, and so does every write; this bounds the walks of hot objects.
const REVISIT: Duration = Duration::from_secs(1);

/// The background writer of cache directories.
struct Writeback {
    queued: Mutex<HashSet<PathBuf>>,
    tx: Mutex<mpsc::Sender<PathBuf>>,
}

impl Writeback {
    fn start() -> Arc<Self> {
        let (tx, rx) = mpsc::channel::<PathBuf>();
        let writeback = Arc::new(Self {
            queued: Mutex::default(),
            tx: Mutex::new(tx),
        });
        let weak = Arc::downgrade(&writeback);
        let spawned = std::thread::Builder::new()
            .name("sst-cache-writeback".into())
            .spawn(move || {
                let mut visited: HashMap<PathBuf, Instant> = HashMap::new();
                // The channel closes when the store and its writer are gone.
                while let Ok(dir) = rx.recv() {
                    if let Some(writeback) = weak.upgrade() {
                        writeback.queued.lock().unwrap().remove(&dir);
                    }
                    let now = Instant::now();
                    if visited.get(&dir).is_some_and(|at| now - *at < REVISIT) {
                        continue;
                    }
                    write_back(&dir);
                    visited.insert(dir, Instant::now());
                    if visited.len() > 4096 {
                        visited.retain(|_, at| now - *at < REVISIT);
                    }
                }
            });
        if let Err(error) = spawned {
            tracing::warn!(%error, "the SST disk cache is written back by the kernel only");
        }
        writeback
    }

    fn queue(&self, dir: PathBuf) {
        if self.queued.lock().unwrap().insert(dir.clone()) {
            let _ = self.tx.lock().unwrap().send(dir);
        }
    }
}

/// Write back the files of one cache directory, one at a time, and wait for each.
fn write_back(dir: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        // A temporary part is renamed when complete; the next visit takes it.
        if entry.file_name().to_string_lossy().contains("_tmp")
            || !entry.file_type().is_ok_and(|t| t.is_file())
        {
            continue;
        }
        if let Ok(file) = std::fs::File::open(entry.path()) {
            sync_range(&file);
        }
    }
}

#[cfg(target_os = "linux")]
fn sync_range(file: &std::fs::File) {
    use std::os::fd::AsRawFd;
    let flags = libc::SYNC_FILE_RANGE_WAIT_BEFORE
        | libc::SYNC_FILE_RANGE_WRITE
        | libc::SYNC_FILE_RANGE_WAIT_AFTER;
    // SAFETY: the descriptor belongs to `file` for the whole call. An error only means the
    // kernel writes the file back on its own.
    unsafe {
        libc::sync_file_range(file.as_raw_fd(), 0, 0, flags);
    }
}

#[cfg(not(target_os = "linux"))]
fn sync_range(_file: &std::fs::File) {}

/// The disk-cached store of a member, with the cache directories written back in small steps.
pub(crate) struct PacedCache {
    inner: Arc<dyn ObjectStore>,
    root: PathBuf,
    writeback: Arc<Writeback>,
}

impl PacedCache {
    /// Wrap `inner`, a disk cache that keeps the parts of each object under `root/<location>`.
    pub(crate) fn new(inner: Arc<dyn ObjectStore>, root: PathBuf) -> Self {
        Self {
            inner,
            root,
            writeback: Writeback::start(),
        }
    }

    fn written(&self, location: &Path) {
        self.writeback.queue(self.root.join(location.to_string()));
    }
}

impl fmt::Debug for PacedCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PacedCache({:?})", self.inner)
    }
}

impl fmt::Display for PacedCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PacedCache({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for PacedCache {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let result = self.inner.put_opts(location, payload, options).await;
        self.written(location);
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, options).await?;
        Ok(Box::new(PacedUpload {
            inner,
            dir: self.root.join(location.to_string()),
            writeback: self.writeback.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let result = self.inner.get_opts(location, options).await;
        // A read that missed the cache saved its parts.
        self.written(location);
        result
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// A multipart upload whose cached parts are queued for write-back as they land.
#[derive(Debug)]
struct PacedUpload {
    inner: Box<dyn MultipartUpload>,
    dir: PathBuf,
    writeback: Arc<Writeback>,
}

impl fmt::Debug for Writeback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Writeback")
    }
}

#[async_trait]
impl MultipartUpload for PacedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let part = self.inner.put_part(data);
        let (dir, writeback) = (self.dir.clone(), self.writeback.clone());
        Box::pin(async move {
            let result = part.await;
            writeback.queue(dir);
            result
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await;
        self.writeback.queue(self.dir.clone());
        result
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    /// The wrapper changes no result: puts, multipart uploads, and reads go through, and each
    /// queues the object's cache directory, which the writer then takes.
    #[tokio::test]
    async fn a_paced_cache_passes_calls_through_and_drains_its_queue() {
        let root = tempfile::tempdir().unwrap();
        let store = PacedCache::new(Arc::new(InMemory::new()), root.path().to_path_buf());
        let (one, two) = (Path::from("a/one.sst"), Path::from("a/two.sst"));
        // A cache part the writer can find.
        let dir = root.path().join(one.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("_part1mb-000000000"), b"cached").unwrap();
        std::fs::write(dir.join("_part1mb-000000001_tmpabc"), b"partial").unwrap();

        store
            .put(&one, PutPayload::from_static(b"one"))
            .await
            .unwrap();
        let mut upload = store.put_multipart(&two).await.unwrap();
        upload
            .put_part(PutPayload::from_static(b"tw"))
            .await
            .unwrap();
        upload
            .put_part(PutPayload::from_static(b"o"))
            .await
            .unwrap();
        upload.complete().await.unwrap();
        for (path, value) in [(&one, &b"one"[..]), (&two, &b"two"[..])] {
            let got = store.get(path).await.unwrap().bytes().await.unwrap();
            assert_eq!(&got[..], value);
        }
        let listed = store
            .list_with_delimiter(Some(&Path::from("a")))
            .await
            .unwrap();
        assert_eq!(listed.objects.len(), 2);

        // The writer takes every queued directory.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !store.writeback.queued.lock().unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "the write-back queue did not drain"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A missing directory, a temporary part, and a subdirectory do not stop the write-back.
    #[test]
    fn write_back_skips_what_it_cannot_write_back() {
        let root = tempfile::tempdir().unwrap();
        write_back(&root.path().join("missing"));
        std::fs::create_dir(root.path().join("sub")).unwrap();
        std::fs::write(root.path().join("_head"), b"head").unwrap();
        std::fs::write(root.path().join("_part1mb-000000000_tmpxyz"), b"tmp").unwrap();
        write_back(root.path());
    }
}
