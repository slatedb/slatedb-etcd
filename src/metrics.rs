//! Prometheus metrics for one embedded or standalone member.

mod peer;
pub(crate) use peer::PeerTraffic;
pub(crate) mod reads;
mod rpc;
pub(crate) use rpc::{
    GrpcMethod, Observation as RpcObservation, ObservedBody, Observer as RpcObserver,
};
mod recorder;
pub use recorder::SlateDbMetrics;
mod sample;
#[cfg(test)]
pub(crate) use sample::FAMILIES as SNAPSHOT_FAMILIES;
mod state;
pub(crate) use state::{Active, StateMeters, WatchMeters, Writes};

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use prometheus::core::Collector;
use prometheus::{
    exponential_buckets, Encoder, Histogram, HistogramOpts, IntCounter, IntGauge, Opts, Registry,
    TextEncoder,
};
use tokio::sync::{mpsc, oneshot};

/// Select the etcd Prometheus collection level.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum MetricsLevel {
    #[default]
    Basic,
    /// Basic, and the `grpc_server_handling_seconds` histogram of every gRPC method on the
    /// client listener, host methods included. Like etcd's `--metrics extensive`, it adds
    /// nothing else.
    Extensive,
}

/// Register `metric` in `registry` and return it. The error names the metric, because a
/// registry that a host shares can already hold the name.
pub(crate) fn register<T: Collector + Clone + 'static>(
    registry: &Registry,
    metric: T,
) -> Result<T> {
    add(registry, Box::new(metric.clone()))?;
    Ok(metric)
}

fn add(registry: &Registry, collector: Box<dyn Collector>) -> Result<()> {
    let names = collector
        .desc()
        .iter()
        .map(|desc| desc.fq_name.clone())
        .collect::<Vec<_>>()
        .join(", ");
    registry
        .register(collector)
        .with_context(|| format!("cannot register the metric {names}"))
}

/// Register a new counter in `registry`.
pub(crate) fn counter(registry: &Registry, name: &str, help: &str) -> Result<IntCounter> {
    register(registry, IntCounter::new(name, help)?)
}

/// Register a new gauge in `registry`.
pub(crate) fn gauge(registry: &Registry, name: &str, help: &str) -> Result<IntGauge> {
    register(registry, IntGauge::new(name, help)?)
}

#[derive(Clone)]
pub(crate) struct Wal {
    pub fsync: Histogram,
    pub write: Histogram,
    pub bytes: IntGauge,
}

impl Wal {
    pub fn new() -> Result<Self> {
        let histogram = |name, help| {
            Histogram::with_opts(
                HistogramOpts::new(name, help).buckets(exponential_buckets(0.001, 2.0, 14)?),
            )
        };
        Ok(Self {
            fsync: histogram(
                "etcd_disk_wal_fsync_duration_seconds",
                "The latency distributions of fsync called by WAL.",
            )?,
            write: histogram(
                "etcd_disk_wal_write_duration_seconds",
                "The latency distributions of write called by WAL.",
            )?,
            bytes: IntGauge::new(
                "etcd_disk_wal_write_bytes_total",
                "Total number of bytes written in WAL.",
            )?,
        })
    }
}

/// The results of etcd's `/health` check.
#[derive(Clone)]
pub(crate) struct Health {
    success: IntCounter,
    failures: IntCounter,
}

impl Health {
    pub fn count(&self, healthy: bool) {
        match healthy {
            true => self.success.inc(),
            false => self.failures.inc(),
        }
    }
}

pub(crate) struct Member {
    registry: Registry,
    /// The owner of the snapshot family collectors of this member.
    owner: sample::Owner,
    admin: std::sync::RwLock<Arc<slatedb::admin::Admin>>,
    permits: Arc<tokio::sync::Semaphore>,
    scraping: IntGauge,
    scraped: IntCounter,
    unavailable: IntCounter,
    pub leader_changes: IntCounter,
    pub failed_proposals: IntCounter,
    pub failed_read_indexes: IntCounter,
    pub slow_read_indexes: IntCounter,
    pub expired_leases: IntCounter,
    pub promoted_learners: IntCounter,
    /// The results of `/health`.
    pub health: Health,
    pub renewed_leases: IntCounter,
    /// Leader-local lease renewals cancelled because they would finish more than one election
    /// timeout after their proof request.
    pub late_renewals: IntCounter,
    pub refused_peer_stores: IntCounter,
    /// 1 while apply holds on corrupt stored data.
    pub apply_held: IntGauge,
    /// Log entries above the entry that apply holds on.
    pub apply_held_entries: IntGauge,
}

/// Raft and applied state from one turn of the member's event loop.
pub struct Sample {
    pub(crate) id: u64,
    pub(crate) leader: u64,
    pub(crate) learner: bool,
    pub(crate) committed: u64,
    pub(crate) applied: u64,
    pub(crate) pending: usize,
    pub(crate) quota: i64,
    /// Logical bytes by row kind. The total is the quota usage.
    pub(crate) usage: crate::state::Usage,
    /// The quota usage that raises the early warning. `None` disables the warning.
    pub(crate) warning_bytes: Option<u64>,
    /// The flag of this member differs from `quota`.
    pub(crate) quota_mismatch: bool,
    /// The members row differed from the row of the leader at the last check.
    pub(crate) members_mismatch: bool,
    pub(crate) revision: i64,
    pub(crate) keys: usize,
    pub(crate) compact: i64,
    pub(crate) auth_revision: u64,
    pub(crate) peers: Vec<(u64, bool)>,
    pub(crate) traffic: Vec<(u64, Arc<PeerTraffic>)>,
}

impl Member {
    pub fn new(wal: Wal, admin: Arc<slatedb::admin::Admin>, registry: Registry) -> Result<Self> {
        register(&registry, wal.fsync)?;
        register(&registry, wal.write)?;
        register(&registry, wal.bytes)?;
        #[cfg(target_os = "linux")]
        add(
            &registry,
            Box::new(prometheus::process_collector::ProcessCollector::for_self()),
        )?;
        let owner = sample::Owner::new();
        for name in sample::FAMILIES {
            add(
                &registry,
                Box::new(sample::SnapshotFamily::new(name, owner)?),
            )?;
        }
        let scraping = gauge(
            &registry,
            "promhttp_metric_handler_requests_in_flight",
            "Current number of scrapes being served.",
        )?;
        let scrapes = register(
            &registry,
            prometheus::IntCounterVec::new(
                Opts::new(
                    "promhttp_metric_handler_requests_total",
                    "Total number of scrapes by HTTP status code.",
                ),
                &["code"],
            )?,
        )?;
        scrapes.with_label_values(&["500"]);
        Ok(Self {
            leader_changes: counter(
                &registry,
                "etcd_server_leader_changes_seen_total",
                "The number of leader changes seen.",
            )?,
            failed_proposals: counter(
                &registry,
                "etcd_server_proposals_failed_total",
                "The total number of failed proposals seen.",
            )?,
            failed_read_indexes: counter(
                &registry,
                "etcd_server_read_indexes_failed_total",
                "The total number of failed read indexes seen.",
            )?,
            slow_read_indexes: counter(
                &registry,
                "etcd_server_slow_read_indexes_total",
                "The total number of pending read indexes not in sync with leader's or timed out \
                 read index requests.",
            )?,
            expired_leases: counter(
                &registry,
                "etcd_debugging_server_lease_expired_total",
                "The total number of expired leases.",
            )?,
            promoted_learners: counter(
                &registry,
                "etcd_server_learner_promote_successes",
                "The total number of successful learner promotions while this member is leader.",
            )?,
            health: Health {
                success: counter(
                    &registry,
                    "etcd_server_health_success",
                    "The total number of successful health checks",
                )?,
                failures: counter(
                    &registry,
                    "etcd_server_health_failures",
                    "The total number of failed health checks",
                )?,
            },
            renewed_leases: counter(
                &registry,
                "etcd_debugging_lease_renewed_total",
                "The number of renewed leases seen by the leader.",
            )?,
            late_renewals: counter(
                &registry,
                "slatedb_etcd_lease_renewals_cancelled_total",
                "Lease renewals cancelled because they would finish more than one election \
                 timeout after their leadership proof request.",
            )?,
            refused_peer_stores: counter(
                &registry,
                "slatedb_etcd_peer_store_refusals_total",
                "Peer requests refused because they name another shared store or none.",
            )?,
            apply_held: gauge(
                &registry,
                "slatedb_etcd_apply_held",
                "1 while apply holds on an entry that met corrupt stored data.",
            )?,
            apply_held_entries: gauge(
                &registry,
                "slatedb_etcd_apply_held_entries",
                "Log entries above the entry that apply holds on.",
            )?,
            registry,
            owner,
            admin: std::sync::RwLock::new(admin),
            permits: Arc::new(tokio::sync::Semaphore::new(2)),
            scraping,
            scraped: scrapes.with_label_values(&["200"]),
            unavailable: scrapes.with_label_values(&["503"]),
        })
    }

    /// Read the manifest of the database that a snapshot install opened.
    pub fn rebind(&self, admin: Arc<slatedb::admin::Admin>) {
        *self.admin.write().unwrap() = admin;
    }

    fn admin(&self) -> Arc<slatedb::admin::Admin> {
        self.admin.read().unwrap().clone()
    }

    /// Register the per-RPC and watch meters of the client listener. The per-RPC meters also
    /// count the host methods `host`.
    pub(crate) fn rpc(
        &self,
        level: MetricsLevel,
        host: &[GrpcMethod],
    ) -> Result<(Arc<WatchMeters>, Arc<RpcObserver>)> {
        let watch = Arc::new(WatchMeters::new(&self.registry)?);
        let rpc = rpc::Observer::new(&self.registry, level, host)?;
        Ok((watch, Arc::new(rpc)))
    }

    /// Serve scrapes. A scrape sends a sample request on `events`. The owner of the member state
    /// makes the event type from the request and replies with a `Sample`.
    pub fn scrape_router<E>(self: &Arc<Self>, events: mpsc::Sender<E>) -> axum::Router
    where
        E: From<oneshot::Sender<Sample>> + Send + 'static,
    {
        axum::Router::new()
            .route("/metrics", axum::routing::get(scrape::<E>))
            .with_state((self.clone(), events))
    }
}

async fn scrape<E>(State((member, events)): State<(Arc<Member>, mpsc::Sender<E>)>) -> Response
where
    E: From<oneshot::Sender<Sample>> + Send + 'static,
{
    let _active = Active::new(&member.scraping);
    let collect_member = member.clone();
    let collect = async move {
        let member = collect_member;
        let permit = member.permits.clone().try_acquire_owned()?;
        let (tx, rx) = oneshot::channel();
        events
            .send(E::from(tx))
            .await
            .map_err(|_| anyhow::anyhow!("member stopped"))?;
        let sample = rx.await?;
        let physical = tokio::time::timeout(
            Duration::from_secs(1),
            crate::state::StateMachine::manifest_size(&member.admin()),
        )
        .await
        .ok()
        .and_then(Result::ok);
        tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            let _permit = permit;
            let mut snapshot = Vec::new();
            sample.collect(physical, &mut snapshot);
            let families = sample::gather_with(member.owner, snapshot, || member.registry.gather());
            let mut body = Vec::new();
            TextEncoder::new().encode(&families, &mut body)?;
            Ok(body)
        })
        .await?
    };
    match tokio::time::timeout(Duration::from_secs(5), collect).await {
        Ok(Ok(body)) => {
            member.scraped.inc();
            (
                [(
                    header::CONTENT_TYPE,
                    "text/plain; version=0.0.4; charset=utf-8",
                )],
                body,
            )
                .into_response()
        }
        _ => {
            member.unavailable.inc();
            (StatusCode::SERVICE_UNAVAILABLE, "metrics unavailable\n").into_response()
        }
    }
}
