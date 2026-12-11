//! Build metric families from one member snapshot.

use prometheus::proto::{Counter, Gauge, LabelPair, Metric, MetricFamily, MetricType};

use super::Sample;

/// The families of `Sample::collect`. A scrape builds them outside the registry, and one
/// [`SnapshotFamily`] collector for each name returns them from the registry. So they get the
/// prefix and the common labels of the registry, and a host that registers one gets an error.
pub(super) const FAMILIES: [&str; 27] = [
    "etcd_server_has_leader",
    "etcd_server_is_leader",
    "etcd_server_is_learner",
    "etcd_server_proposals_committed_total",
    "etcd_server_proposals_applied_total",
    "etcd_server_proposals_pending",
    "etcd_server_quota_backend_bytes",
    "slatedb_etcd_quota_flag_mismatch",
    "slatedb_etcd_members_mismatch",
    "etcd_mvcc_db_total_size_in_use_in_bytes",
    "etcd_debugging_mvcc_current_revision",
    "etcd_debugging_mvcc_compact_revision",
    "etcd_debugging_auth_revision",
    "slatedb_etcd_logical_size_bytes",
    "slatedb_etcd_quota_warning_bytes",
    "slatedb_etcd_quota_warning",
    "etcd_mvcc_db_total_size_in_bytes",
    "etcd_server_id",
    "etcd_cluster_version",
    "etcd_server_version",
    "etcd_network_known_peers",
    "etcd_network_active_peers",
    "etcd_network_peer_sent_bytes_total",
    "etcd_network_peer_received_bytes_total",
    "etcd_network_peer_sent_failures_total",
    "etcd_network_disconnected_peers_total",
    super::peer::RTT_NAME,
];

thread_local! {
    /// The snapshot families of the scrape that gathers on this thread.
    static SNAPSHOT: std::cell::RefCell<Vec<MetricFamily>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

/// Run `gather` on this thread while the [`SnapshotFamily`] collectors return `snapshot`.
/// Another gather, such as a gather of the host, sees no snapshot families.
pub(super) fn gather_with(
    snapshot: Vec<MetricFamily>,
    gather: impl FnOnce() -> Vec<MetricFamily>,
) -> Vec<MetricFamily> {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            SNAPSHOT.with_borrow_mut(Vec::clear);
        }
    }
    SNAPSHOT.set(snapshot);
    let _clear = Clear;
    gather()
}

/// A collector of one snapshot family. It returns the family from the snapshot of the scrape
/// that gathers on this thread, and nothing at other times.
pub(super) struct SnapshotFamily(prometheus::core::Desc);

impl SnapshotFamily {
    pub fn new(name: &str) -> prometheus::Result<Self> {
        prometheus::core::Desc::new(
            name.to_owned(),
            "A family of the member snapshot.".to_owned(),
            Vec::new(),
            Default::default(),
        )
        .map(Self)
    }
}

impl prometheus::core::Collector for SnapshotFamily {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        vec![&self.0]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        SNAPSHOT.with_borrow_mut(|families| {
            let index = families.iter().position(|f| f.name() == self.0.fq_name);
            index
                .map(|index| families.swap_remove(index))
                .into_iter()
                .collect()
        })
    }
}

fn labels<const N: usize>(pairs: [(&str, &str); N]) -> Vec<LabelPair> {
    pairs
        .into_iter()
        .map(|(name, value)| {
            let mut pair = LabelPair::default();
            pair.set_name(name.to_owned());
            pair.set_value(value.to_owned());
            pair
        })
        .collect()
}

pub(super) fn gauge<const N: usize>(value: i64, pairs: [(&str, &str); N]) -> Metric {
    let mut gauge = Gauge::default();
    gauge.set_value(value as f64);
    let mut metric = Metric::from_label(labels(pairs));
    metric.set_gauge(gauge);
    metric
}

pub(super) fn counter<const N: usize>(value: u64, pairs: [(&str, &str); N]) -> Metric {
    let mut counter = Counter::default();
    counter.set_value(value as f64);
    let mut metric = Metric::from_label(labels(pairs));
    metric.set_counter(counter);
    metric
}

pub(super) fn append(
    families: &mut Vec<MetricFamily>,
    name: &str,
    help: &str,
    kind: MetricType,
    samples: Vec<Metric>,
) {
    if samples.is_empty() {
        return;
    }
    let mut family = MetricFamily::default();
    family.set_name(name.to_owned());
    family.set_help(help.to_owned());
    family.set_field_type(kind);
    family.set_metric(samples);
    families.push(family);
}

impl Sample {
    pub(super) fn collect(&self, physical: Option<u64>, families: &mut Vec<MetricFamily>) {
        for (name, help, value) in [
            (
                "etcd_server_has_leader",
                "Member knows its leader.",
                i64::from(self.leader != 0),
            ),
            (
                "etcd_server_is_leader",
                "Member is the leader.",
                i64::from(self.leader == self.id),
            ),
            (
                "etcd_server_is_learner",
                "Member is a learner.",
                i64::from(self.learner),
            ),
            (
                "etcd_server_proposals_committed_total",
                "Committed Raft index.",
                self.committed as i64,
            ),
            (
                "etcd_server_proposals_applied_total",
                "Applied Raft index.",
                self.applied as i64,
            ),
            (
                "etcd_server_proposals_pending",
                "Outstanding local proposals.",
                self.pending as i64,
            ),
            (
                "etcd_server_quota_backend_bytes",
                "Backend quota in bytes.",
                self.quota,
            ),
            (
                "slatedb_etcd_quota_flag_mismatch",
                "The quota flag of this member differs from the cluster quota.",
                i64::from(self.quota_mismatch),
            ),
            (
                "slatedb_etcd_members_mismatch",
                "The members row of this member differed from the row of the leader.",
                i64::from(self.members_mismatch),
            ),
            (
                "etcd_mvcc_db_total_size_in_use_in_bytes",
                "Logical backend bytes in use.",
                self.usage.total() as i64,
            ),
            (
                "etcd_debugging_mvcc_current_revision",
                "Current MVCC revision.",
                self.revision,
            ),
            (
                "etcd_debugging_mvcc_compact_revision",
                "Last compacted MVCC revision.",
                self.compact,
            ),
            (
                "etcd_debugging_auth_revision",
                "Current authorization revision.",
                self.auth_revision as i64,
            ),
        ] {
            append(
                families,
                name,
                help,
                MetricType::GAUGE,
                vec![gauge(value, [])],
            );
        }
        let usage = self.usage;
        append(
            families,
            "slatedb_etcd_logical_size_bytes",
            "Logical bytes that count toward the quota, by row kind.",
            MetricType::GAUGE,
            [
                ("current", usage.current),
                ("history", usage.history),
                ("watch_journal", usage.journal),
                ("other", usage.other),
            ]
            .into_iter()
            .map(|(kind, bytes)| gauge(bytes as i64, [("kind", kind)]))
            .collect(),
        );
        if let Some(threshold) = self.warning_bytes {
            for (name, help, value) in [
                (
                    "slatedb_etcd_quota_warning_bytes",
                    "Quota usage that raises the early warning.",
                    threshold as i64,
                ),
                (
                    "slatedb_etcd_quota_warning",
                    "One when quota usage reaches the early-warning threshold.",
                    i64::from(usage.total() >= threshold),
                ),
            ] {
                append(
                    families,
                    name,
                    help,
                    MetricType::GAUGE,
                    vec![gauge(value, [])],
                );
            }
        }
        if let Some(size) = physical {
            append(
                families,
                "etcd_mvcc_db_total_size_in_bytes",
                "Backend size in bytes.",
                MetricType::GAUGE,
                vec![gauge(size.max(self.usage.total()) as i64, [])],
            );
        }
        let local = format!("{:x}", self.id);
        for (name, label, value) in [
            ("etcd_server_id", "server_id", local.as_str()),
            ("etcd_cluster_version", "cluster_version", "3.6"),
            (
                "etcd_server_version",
                "server_version",
                crate::ETCD_API_VERSION,
            ),
        ] {
            append(
                families,
                name,
                "Member identity or supported API version.",
                MetricType::GAUGE,
                vec![gauge(1, [(label, value)])],
            );
        }
        let mut known = Vec::with_capacity(self.peers.len());
        let mut active = Vec::with_capacity(self.peers.len());
        for (peer, connected) in &self.peers {
            let remote = format!("{peer:x}");
            let labels = [("Local", local.as_str()), ("Remote", remote.as_str())];
            known.push(gauge(1, labels));
            if *peer != self.id {
                active.push(gauge(i64::from(*connected), labels));
            }
        }
        for (name, metrics) in [
            ("etcd_network_known_peers", known),
            ("etcd_network_active_peers", active),
        ] {
            append(
                families,
                name,
                "Peer membership or transport activity.",
                MetricType::GAUGE,
                metrics,
            );
        }
        super::peer::collect(&local, &self.traffic, families);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use super::*;
    use crate::metrics::PeerTraffic;

    /// `FAMILIES` names every family of a snapshot that has all its optional parts.
    #[test]
    fn family_names_cover_the_snapshot() {
        let traffic = Arc::new(PeerTraffic::default());
        traffic.failed(1);
        traffic
            .disconnected
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        traffic.observe_rtt(2, std::time::Duration::from_millis(1));
        let sample = Sample {
            id: 1,
            leader: 1,
            learner: false,
            committed: 1,
            applied: 1,
            pending: 0,
            quota: 1,
            usage: Default::default(),
            warning_bytes: Some(1),
            quota_mismatch: false,
            members_mismatch: false,
            revision: 1,
            compact: 0,
            auth_revision: 0,
            peers: vec![(1, true), (2, true)],
            traffic: vec![(2, traffic)],
        };
        let mut families = Vec::new();
        sample.collect(Some(1), &mut families);
        let collected: BTreeSet<_> = families.iter().map(|f| f.name().to_owned()).collect();
        let names: BTreeSet<_> = FAMILIES.iter().map(|name| name.to_string()).collect();
        assert_eq!(collected, names);
    }
}
