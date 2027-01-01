//! Build metric families from one member snapshot.

use prometheus::proto::{Counter, Gauge, LabelPair, Metric, MetricFamily, MetricType};

use super::Sample;

/// The families of `Sample::collect`. A scrape builds them outside the registry, and one
/// [`SnapshotFamily`] collector for each name returns them from the registry. So they get the
/// prefix and the common labels of the registry, and a host that registers one gets an error.
pub(crate) const FAMILIES: [&str; 28] = [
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
    "etcd_debugging_mvcc_keys_total",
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

/// The member that owns a set of [`SnapshotFamily`] collectors. Each member gets its own, so a
/// collector returns only a snapshot of its member, also when two members share a thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Owner(u64);

impl Owner {
    pub fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        Self(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

thread_local! {
    /// The snapshots of the scrapes that gather on this thread, by member, the innermost last.
    /// A collector of a scrape can gather another registry, so the scrapes nest.
    static SNAPSHOTS: std::cell::RefCell<Vec<(Owner, Vec<MetricFamily>)>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

/// Run `gather` on this thread while the [`SnapshotFamily`] collectors of `owner` return
/// `snapshot`. The collectors of other members, and other gathers of the registry, such as a
/// gather of the host, see none of it. The previous state returns on exit and on unwind.
pub(super) fn gather_with(
    owner: Owner,
    snapshot: Vec<MetricFamily>,
    gather: impl FnOnce() -> Vec<MetricFamily>,
) -> Vec<MetricFamily> {
    struct Restore(usize);
    impl Drop for Restore {
        fn drop(&mut self) {
            SNAPSHOTS.with_borrow_mut(|scrapes| scrapes.truncate(self.0));
        }
    }
    let depth = SNAPSHOTS.with_borrow_mut(|scrapes| {
        scrapes.push((owner, snapshot));
        scrapes.len() - 1
    });
    let _restore = Restore(depth);
    gather()
}

/// A collector of one snapshot family of one member. It returns the family from the innermost
/// scrape of its member that gathers on this thread, and nothing at other times.
pub(super) struct SnapshotFamily {
    desc: prometheus::core::Desc,
    owner: Owner,
}

impl SnapshotFamily {
    pub fn new(name: &str, owner: Owner) -> prometheus::Result<Self> {
        let desc = prometheus::core::Desc::new(
            name.to_owned(),
            "A family of the member snapshot.".to_owned(),
            Vec::new(),
            Default::default(),
        )?;
        Ok(Self { desc, owner })
    }
}

impl prometheus::core::Collector for SnapshotFamily {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        SNAPSHOTS.with_borrow_mut(|scrapes| {
            let Some((_, families)) = scrapes.iter_mut().rev().find(|(o, _)| *o == self.owner)
            else {
                return Vec::new();
            };
            let index = families.iter().position(|f| f.name() == self.desc.fq_name);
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
                "Whether or not a leader exists. 1 is existence, 0 is not.",
                i64::from(self.leader != 0),
            ),
            (
                "etcd_server_is_leader",
                "Whether or not this member is a leader. 1 if is, 0 otherwise.",
                i64::from(self.leader == self.id),
            ),
            (
                "etcd_server_is_learner",
                "Whether or not this member is a learner. 1 if is, 0 otherwise.",
                i64::from(self.learner),
            ),
            (
                "etcd_server_proposals_committed_total",
                "The total number of consensus proposals committed.",
                self.committed as i64,
            ),
            (
                "etcd_server_proposals_applied_total",
                "The total number of consensus proposals applied.",
                self.applied as i64,
            ),
            (
                "etcd_server_proposals_pending",
                "The current number of pending proposals to commit.",
                self.pending as i64,
            ),
            (
                "etcd_server_quota_backend_bytes",
                "Current backend storage quota size in bytes.",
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
                "Total size of the underlying database logically in use in bytes.",
                self.usage.total() as i64,
            ),
            (
                "etcd_debugging_mvcc_current_revision",
                "The current revision of store.",
                self.revision,
            ),
            (
                "etcd_debugging_mvcc_keys_total",
                "Total number of keys.",
                self.keys as i64,
            ),
            (
                "etcd_debugging_mvcc_compact_revision",
                "The revision of the last compaction in store.",
                self.compact,
            ),
            (
                "etcd_debugging_auth_revision",
                "The current revision of auth store.",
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
                "Total size of the underlying database physically allocated in bytes.",
                MetricType::GAUGE,
                vec![gauge(size.max(self.usage.total()) as i64, [])],
            );
        }
        let local = format!("{:x}", self.id);
        for (name, help, label, value) in [
            (
                "etcd_server_id",
                "Server or member ID in hexadecimal format. 1 for 'server_id' label with current \
                 ID.",
                "server_id",
                local.as_str(),
            ),
            (
                "etcd_cluster_version",
                "Which version is running. 1 for 'cluster_version' label with current cluster \
                 version",
                "cluster_version",
                "3.6",
            ),
            (
                "etcd_server_version",
                "Which version is running. 1 for 'server_version' label with current version.",
                "server_version",
                crate::ETCD_API_VERSION,
            ),
        ] {
            append(
                families,
                name,
                help,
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
        for (name, help, metrics) in [
            (
                "etcd_network_known_peers",
                "The current number of known peers.",
                known,
            ),
            (
                "etcd_network_active_peers",
                "The current number of active peer connections.",
                active,
            ),
        ] {
            append(families, name, help, MetricType::GAUGE, metrics);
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
            keys: 1,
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

    /// A snapshot with one gauge of `value` in each family.
    fn snapshot(value: i64) -> Vec<MetricFamily> {
        let mut families = Vec::new();
        for name in FAMILIES {
            append(
                &mut families,
                name,
                "help",
                MetricType::GAUGE,
                vec![gauge(value, [])],
            );
        }
        families
    }

    /// The registry of the snapshot family collectors of `owner`.
    fn registry(owner: Owner) -> prometheus::Registry {
        let registry = prometheus::Registry::new();
        for name in FAMILIES {
            let collector = SnapshotFamily::new(name, owner).unwrap();
            registry.register(Box::new(collector)).unwrap();
        }
        registry
    }

    /// The family names and the values of their first samples.
    fn values(families: &[MetricFamily]) -> BTreeSet<(String, i64)> {
        families
            .iter()
            .map(|f| {
                (
                    f.name().to_owned(),
                    f.get_metric()[0].get_gauge().get_value() as i64,
                )
            })
            .collect()
    }

    /// During the gather of member A, a collector gathers the registry of member B, before or
    /// after the collectors of A, and with or without a scrape of B. B gets only its own
    /// snapshot, and A gets all of its own.
    #[test]
    fn a_nested_gather_sees_only_its_own_member() {
        let all = |value| values(&snapshot(value));
        for nested_first in [true, false] {
            for b_scrapes in [false, true] {
                let (a, b) = (Owner::new(), Owner::new());
                let a_collectors: Vec<_> = FAMILIES
                    .iter()
                    .map(|name| SnapshotFamily::new(name, a).unwrap())
                    .collect();
                let b_registry = registry(b);
                let gather_b = || match b_scrapes {
                    true => gather_with(b, snapshot(2), || b_registry.gather()),
                    false => b_registry.gather(),
                };
                let (mut seen_by_b, mut seen_by_a) = (Vec::new(), Vec::new());
                gather_with(a, snapshot(1), || {
                    if nested_first {
                        seen_by_b = gather_b();
                    }
                    for collector in &a_collectors {
                        seen_by_a.extend(prometheus::core::Collector::collect(collector));
                    }
                    if !nested_first {
                        seen_by_b = gather_b();
                    }
                    Vec::new()
                });
                let case = format!("nested first {nested_first}, B scrapes {b_scrapes}");
                assert_eq!(values(&seen_by_a), all(1), "{case}");
                let expected = if b_scrapes { all(2) } else { BTreeSet::new() };
                assert_eq!(values(&seen_by_b), expected, "{case}");
                // Each scrape is gone after it ends.
                assert!(registry(a).gather().is_empty() && b_registry.gather().is_empty());
            }
        }
    }

    /// A scrape that unwinds leaves no snapshot behind.
    #[test]
    fn an_unwinding_gather_restores_the_previous_state() {
        let owner = Owner::new();
        let registry = registry(owner);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            gather_with(owner, snapshot(1), || panic!("gather fails"))
        }));
        assert!(result.is_err());
        assert!(registry.gather().is_empty());
        let families = gather_with(owner, snapshot(3), || registry.gather());
        assert_eq!(values(&families), values(&snapshot(3)));
    }
}
