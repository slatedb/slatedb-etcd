//! The garbage collector of the writer `Db`, owned beside the `Db`.
//!
//! SlateDB starts its embedded collector inside `DbBuilder::build`, before the build replays the
//! WAL. A build that fails or is dropped after that point leaves the collector running with no
//! `Db` to close. The writer therefore opens with the embedded collector off and starts this one
//! once the `Db` exists, with the same options.
//!
//! A stop is synchronous. From then on the collector's store starts no request and drops the
//! requests in flight. So no list or delete of the collector follows a close that stopped it, also
//! a close that was aborted or ran past its limit. These stop a collector: its own stop (the close
//! of the `WriterDb`, or its drop), the stop of its owner (`Writer::stop` of the member), and the close
//! of the `Db` by SlateDB, also after a failure, as for the embedded collector.

use std::sync::{Arc, Mutex};

use slatedb::config::GarbageCollectorOptions;
use slatedb::object_store::ObjectStore;
use slatedb::GarbageCollectorBuilder;
use slatedb_common::clock::SystemClock;
use slatedb_common::metrics::MetricsRecorder;

use super::gated::{Gated, Stop, Stops};

/// Retries of each store call of the collector. A pass that fails logs the error and runs again at
/// its next interval, so the collector needs few. With SlateDB's waits of 100 ms to 1 s between
/// tries, a call gives up within a few of its request timeouts.
pub(crate) const GC_STORE_RETRIES: u32 = 3;

/// The options of the collector of a `Db` with `settings`, as the embedded collector would run
/// them, with `GC_STORE_RETRIES`. `None` when `settings` collect nothing.
pub(crate) fn options(settings: &slatedb::config::Settings) -> Option<GarbageCollectorOptions> {
    let mut options = settings
        .garbage_collector_options
        .clone()
        .filter(|options| !options.is_empty())?;
    options.metric_level = options.metric_level.or(Some(settings.metric_level));
    options.object_store_max_retries = Some(GC_STORE_RETRIES);
    Some(options)
}

/// A running collector. Its drop stops it.
pub(crate) struct Collector {
    stops: Stops,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Collector {
    /// Start the collector of the `Db` at `path` in `store`, with `status` from that `Db`. A stop
    /// of `owner` and the close of the `Db` stop it too.
    pub(crate) fn start(
        path: String,
        store: Arc<dyn ObjectStore>,
        options: GarbageCollectorOptions,
        clock: Option<Arc<dyn SystemClock>>,
        metrics: Arc<dyn MetricsRecorder>,
        owner: Stop,
        mut status: tokio::sync::watch::Receiver<slatedb::DbStatus>,
    ) -> Self {
        let stops = Stops {
            own: Stop::default(),
            owner,
        };
        let gated = Gated::new(store, stops.clone(), "the garbage collector stopped");
        let mut builder = GarbageCollectorBuilder::new(path, gated)
            .with_options(options)
            .with_metrics_recorder(metrics);
        if let Some(clock) = clock {
            builder = builder.with_system_clock(clock);
        }
        let gc = builder.build();
        let stopping = stops.clone();
        let task = tokio::spawn(async move {
            if stopping.is_stopped() {
                return;
            }
            // A stop, or the close of the `Db` by SlateDB, also after a failure: SlateDB stops its
            // embedded collector then too.
            let stopped = async {
                tokio::select! {
                    () = stopping.stopped() => {}
                    _ = status.wait_for(|status| status.close_reason.is_some()) => {
                        stopping.own.stop();
                    }
                }
            };
            // `run` starts the collector at its first poll, so a stop before then is not lost.
            tokio::select! {
                biased;
                ended = gc.run() => {
                    if let Err(error) = ended {
                        tracing::warn!(%error, "the shared writer's garbage collector ended");
                    }
                }
                () = stopped => {
                    if let Err(error) = gc.stop().await {
                        tracing::info!(%error, "the shared writer's garbage collector stopped");
                    }
                }
            }
        });
        Self {
            stops,
            task: Mutex::new(Some(task)),
        }
    }

    /// The stop of this collector alone.
    pub(crate) fn stop_handle(&self) -> Stop {
        self.stops.own.clone()
    }

    /// Stop the collector. Its store starts no request from now on.
    pub(crate) fn stop(&self) {
        self.stops.own.stop();
    }

    /// Stop the collector and wait for its task.
    pub(crate) async fn close(&self) {
        self.stop();
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            if let Err(error) = task.await {
                tracing::warn!(%error, "the shared writer's garbage collector failed");
            }
        }
    }
}

impl Drop for Collector {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
#[path = "collector_tests.rs"]
pub(crate) mod tests;
