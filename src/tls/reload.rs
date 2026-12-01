//! TLS configurations that reload when their certificate, key, or CA files change.
//!
//! Each new connection asks for the current configuration. At most once per [`CHECK_INTERVAL`]
//! that call starts a thread, which compares the files' metadata with the loaded version and
//! builds the configuration again after a change. Until it finishes, connections use the
//! previous configuration. A rebuilt configuration starts with an empty session cache, so a session
//! of the previous files cannot resume. A load that fails, such as a key that does not match its
//! certificate or a file that the process cannot read, keeps the previous configuration. It logs
//! an error once, and later checks retry it. Open connections keep the identity of their handshake.

use anyhow::Result;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// The shortest time between two checks of the files.
pub(super) const CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The metadata that identifies one version of a file.
type Stamp = Option<(SystemTime, u64, u64)>;

fn stamp(path: &Path) -> Stamp {
    let metadata = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&metadata);
    #[cfg(not(unix))]
    let inode = 0;
    Some((metadata.modified().ok()?, metadata.len(), inode))
}

type Load<T> = Box<dyn Fn() -> Result<T> + Send + Sync>;

/// A value built from `paths` that follows their changes.
pub struct Watched<T>(Arc<Inner<T>>);

struct Inner<T> {
    paths: Vec<PathBuf>,
    load: Load<T>,
    state: Mutex<State<T>>,
}

struct State<T> {
    checked: Instant,
    /// A thread checks the files now.
    checking: bool,
    /// The stamps of the loaded value.
    loaded: Vec<Stamp>,
    /// The stamps of the last failed load, which logged its error.
    failed: Option<Vec<Stamp>>,
    value: Arc<T>,
}

impl<T: Send + Sync + 'static> Watched<T> {
    pub(super) fn open(
        paths: Vec<PathBuf>,
        load: impl Fn() -> Result<T> + Send + Sync + 'static,
    ) -> Result<Self> {
        let loaded = paths.iter().map(|p| stamp(p)).collect();
        let value = Arc::new(load()?);
        Ok(Self(Arc::new(Inner {
            paths,
            load: Box::new(load),
            state: Mutex::new(State {
                checked: Instant::now(),
                checking: false,
                loaded,
                failed: None,
                value,
            }),
        })))
    }

    /// The value of the last good files. When a check is due, a thread checks the files and
    /// loads a change, so that slow file access cannot hold up the caller's runtime worker.
    pub fn current(&self) -> Arc<T> {
        let mut state = self.0.lock();
        if !state.checking && state.checked.elapsed() >= CHECK_INTERVAL {
            let inner = self.0.clone();
            let spawned = std::thread::Builder::new()
                .name("tls-reload".into())
                .spawn(move || inner.check());
            // Without a thread, the next due call tries again.
            state.checking = spawned.is_ok();
            state.checked = Instant::now();
        }
        state.value.clone()
    }
}

#[cfg(test)]
impl<T: Send + Sync + 'static> Watched<T> {
    /// Check the files now and wait for the check.
    pub(super) fn settle(&self) {
        self.0.lock().checked = Instant::now() - CHECK_INTERVAL;
        self.current();
        while self.0.lock().checking {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

impl<T> Inner<T> {
    fn lock(&self) -> std::sync::MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn check(&self) {
        let stamps: Vec<_> = self.paths.iter().map(|p| stamp(p)).collect();
        // Retry a failed load also with the same stamps: a change of the file mode or owner
        // does not change them.
        let due = {
            let state = self.lock();
            stamps != state.loaded || state.failed.is_some()
        };
        let loaded = due.then(|| (self.load)());
        let mut state = self.lock();
        state.checking = false;
        state.checked = Instant::now();
        match loaded {
            None => (),
            Some(Ok(value)) => {
                state.value = Arc::new(value);
                state.loaded = stamps;
                state.failed = None;
                tracing::info!(files = ?self.paths, "reloaded TLS files");
            }
            Some(Err(error)) => {
                if state.failed.as_ref() != Some(&stamps) {
                    tracing::error!(
                        files = ?self.paths,
                        error = format!("{error:#}"),
                        "cannot reload TLS files; keeping the previous version"
                    );
                }
                state.failed = Some(stamps);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn reloads_after_a_change_and_retries_a_failed_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        std::fs::write(&path, "1").unwrap();
        // A load fails while `broken` is set, as for a file that the process cannot read.
        let broken = Arc::new(AtomicBool::new(false));
        let watched = {
            let (path, broken) = (path.clone(), broken.clone());
            Watched::open(vec![path.clone()], move || {
                anyhow::ensure!(!broken.load(Ordering::SeqCst), "unreadable");
                Ok(std::fs::read_to_string(&path)?)
            })
            .unwrap()
        };
        assert_eq!(*watched.current(), "1");

        // A change is seen only after the check interval.
        std::fs::write(&path, "22").unwrap();
        assert_eq!(*watched.current(), "1");
        watched.settle();
        assert_eq!(*watched.current(), "22");

        // A failed load keeps the value. Fixing the cause without a change of the file reloads it.
        std::fs::write(&path, "333").unwrap();
        broken.store(true, Ordering::SeqCst);
        watched.settle();
        assert_eq!(*watched.current(), "22");
        watched.settle();
        assert_eq!(*watched.current(), "22");
        broken.store(false, Ordering::SeqCst);
        watched.settle();
        assert_eq!(*watched.current(), "333");
    }

    #[test]
    fn a_slow_load_does_not_hold_up_callers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        std::fs::write(&path, "1").unwrap();
        let watched = {
            let path = path.clone();
            Watched::open(vec![path.clone()], move || {
                let value = std::fs::read_to_string(&path)?;
                if value != "1" {
                    std::thread::sleep(Duration::from_millis(500));
                }
                Ok(value)
            })
            .unwrap()
        };
        std::fs::write(&path, "2").unwrap();
        watched.0.lock().checked = Instant::now() - CHECK_INTERVAL;
        let started = Instant::now();
        assert_eq!(*watched.current(), "1");
        assert_eq!(*watched.current(), "1");
        assert!(started.elapsed() < Duration::from_millis(250));
        watched.settle();
        assert_eq!(*watched.current(), "2");
    }
}
