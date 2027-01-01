//! Measurements from the state machine and pinned read views.

use anyhow::Result;
use prometheus::{
    exponential_buckets, Histogram, HistogramOpts, HistogramVec, IntCounter, IntGauge, Registry,
};

use super::{counter, gauge, register};

pub(crate) struct StateMeters {
    pub registry: Registry,
    pub puts: IntCounter,
    pub deletes: IntCounter,
    pub put_bytes: IntGauge,
    pub grants: IntCounter,
    pub revokes: IntCounter,
    pub ttl: Histogram,
    pub snapshot: Histogram,
    pub hash: Histogram,
    pub hash_rev: Histogram,
    pub range_ok: Histogram,
    pub range_error: Histogram,
}

impl StateMeters {
    pub fn new(registry: Registry) -> Result<Self> {
        let histogram = |name, help, start, count| -> Result<Histogram> {
            register(
                &registry,
                Histogram::with_opts(
                    HistogramOpts::new(name, help).buckets(exponential_buckets(start, 2.0, count)?),
                )?,
            )
        };
        let ranges = register(
            &registry,
            HistogramVec::new(
                HistogramOpts::new(
                    "etcd_server_range_duration_seconds",
                    "The latency distributions of txn.Range",
                )
                .buckets(exponential_buckets(0.0001, 2.0, 20)?),
                &["success"],
            )?,
        )?;
        // etcd exports these. A member has no flush or Defragment of its own, so they stay
        // at zero.
        histogram(
            "etcd_disk_backend_commit_duration_seconds",
            "The latency distributions of commit called by backend.",
            0.001,
            14,
        )?;
        histogram(
            "etcd_disk_backend_defrag_duration_seconds",
            "The latency distribution of backend defragmentation.",
            0.1,
            13,
        )?;
        gauge(
            &registry,
            "etcd_disk_defrag_inflight",
            "Whether or not defrag is active on the member. 1 means active, 0 means not.",
        )?;
        Ok(Self {
            puts: counter(
                &registry,
                "etcd_mvcc_put_total",
                "Total number of puts seen by this member.",
            )?,
            deletes: counter(
                &registry,
                "etcd_mvcc_delete_total",
                "Total number of deletes seen by this member.",
            )?,
            put_bytes: gauge(
                &registry,
                "etcd_debugging_mvcc_total_put_size_in_bytes",
                "The total size of put kv pairs seen by this member.",
            )?,
            grants: counter(
                &registry,
                "etcd_debugging_lease_granted_total",
                "The total number of granted leases.",
            )?,
            revokes: counter(
                &registry,
                "etcd_debugging_lease_revoked_total",
                "The total number of revoked leases.",
            )?,
            ttl: histogram(
                "etcd_debugging_lease_ttl_total",
                "Bucketed histogram of lease TTLs.",
                1.0,
                24,
            )?,
            snapshot: histogram(
                "etcd_disk_backend_snapshot_duration_seconds",
                "The latency distribution of backend snapshots.",
                0.01,
                17,
            )?,
            hash: histogram(
                "etcd_mvcc_hash_duration_seconds",
                "The latency distribution of storage hash operation.",
                0.01,
                15,
            )?,
            hash_rev: histogram(
                "etcd_mvcc_hash_rev_duration_seconds",
                "The latency distribution of storage hash by revision operation.",
                0.01,
                15,
            )?,
            range_ok: ranges.with_label_values(&["true"]),
            range_error: ranges.with_label_values(&["false"]),
            registry,
        })
    }
}

pub(crate) struct Active(IntGauge);

impl Active {
    pub fn new(gauge: &IntGauge) -> Self {
        gauge.inc();
        Self(gauge.clone())
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.0.dec();
    }
}

pub(crate) struct WatchMeters {
    pub watchers: IntGauge,
    pub streams: IntGauge,
    pub events: IntCounter,
}

impl WatchMeters {
    pub fn new(registry: &Registry) -> Result<Self> {
        Ok(Self {
            watchers: gauge(
                registry,
                "etcd_debugging_mvcc_watcher_total",
                "Total number of watchers.",
            )?,
            streams: gauge(
                registry,
                "etcd_debugging_mvcc_watch_stream_total",
                "Total number of watch streams.",
            )?,
            events: counter(
                registry,
                "etcd_debugging_mvcc_events_total",
                "Total number of events sent by this member.",
            )?,
        })
    }
}

#[derive(Default)]
pub(crate) struct Writes {
    puts: u64,
    bytes: usize,
    pub deletes: u64,
}

impl Writes {
    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        self.puts += 1;
        self.bytes += key.len() + value.len();
    }

    pub fn merge(&mut self, other: Self) {
        self.puts += other.puts;
        self.bytes += other.bytes;
        self.deletes += other.deletes;
    }

    pub fn publish(self, meters: &StateMeters) {
        if self.puts > 0 {
            meters.puts.inc_by(self.puts);
            meters.put_bytes.add(self.bytes as i64);
        }
        if self.deletes > 0 {
            meters.deletes.inc_by(self.deletes);
        }
    }
}
