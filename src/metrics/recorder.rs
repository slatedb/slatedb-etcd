//! SlateDB measurements as Prometheus families.
//!
//! SlateDB measures its object store requests, flushes, compactions, and caches through the
//! `MetricsRecorder` of a builder. Without a recorder, it discards the measurements.
//! `SlateDbMetrics` is a recorder for one database. It keeps the measurements in Prometheus
//! families, and a registry gathers them.
//!
//! A family name is the SlateDB name with `_` in place of each `.`. A counter name also gets the
//! suffix `_total`. So `slatedb.object_store.request_count` becomes
//! `slatedb_object_store_request_count_total`. The families keep the SlateDB labels and add the
//! label `db`. One registry can hold the families of several databases with different `db`
//! values. The histograms of durations (names that end in `_seconds`) use the SlateDB buckets
//! and `DURATION_BUCKETS`.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Result};
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::{
    HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
};
use slatedb_common::metrics::{
    CounterFn, GaugeFn, HistogramFn, MetricsRecorder, NoopMetricsRecorder, UpDownCounterFn,
};

/// The added buckets of a duration histogram, in seconds: 100 µs to 10 s.
pub const DURATION_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
    5.0, 10.0,
];

/// The label that names the database.
const DB: &str = "db";

/// A SlateDB `MetricsRecorder` that records the measurements of one database in Prometheus
/// families. Give it to the builder of the database with `with_metrics_recorder`.
///
/// One recorder can serve several databases or builders, such as a writer and its readers. Their
/// measurements with the same name and labels then add up in one series. A gauge shows the last
/// value that a database set.
pub struct SlateDbMetrics {
    db: String,
    /// The identity of the recorder in a registry. No family has this name.
    desc: Desc,
    /// The families by Prometheus name.
    families: Mutex<BTreeMap<String, Family>>,
}

struct Family {
    /// The SlateDB label names, sorted.
    keys: Vec<String>,
    kind: Kind,
}

enum Kind {
    Counter(IntCounterVec),
    Gauge(IntGaugeVec),
    Histogram(HistogramVec),
}

impl SlateDbMetrics {
    /// A recorder of the database `db`. Its families are in no registry.
    pub fn new(db: &str) -> Result<Arc<Self>> {
        let desc = Desc::new(
            "slatedb_metrics".into(),
            "The SlateDB families of one database.".into(),
            Vec::new(),
            HashMap::from([(DB.to_owned(), db.to_owned())]),
        )?;
        Ok(Arc::new(Self {
            db: db.to_owned(),
            desc,
            families: Mutex::default(),
        }))
    }

    /// A recorder of the database `db`, with its families in `registry`.
    ///
    /// Each database in a registry needs a different `db` value. A second recorder with the same
    /// value fails. Two databases can share one recorder instead.
    pub fn register(registry: &Registry, db: &str) -> Result<Arc<Self>> {
        let metrics = Self::new(db)?;
        registry
            .register(Box::new(Registered(metrics.clone())))
            .map_err(|error| match error {
                prometheus::Error::AlreadyReg => anyhow!(
                    "the registry already has the SlateDB metrics of the database db=\"{db}\""
                ),
                error => anyhow!(error).context(format!(
                    "cannot register the SlateDB metrics of db=\"{db}\""
                )),
            })?;
        Ok(metrics)
    }

    /// The value of the `db` label.
    pub fn db(&self) -> &str {
        &self.db
    }

    /// Find or make the family `name` of `kind`, and return its series for `labels`. `None` when
    /// the name has another kind or other label names, or when Prometheus refuses the family.
    fn series<T>(
        &self,
        name: String,
        help: &str,
        labels: &[(&str, &str)],
        make: impl FnOnce(Opts, &[&str]) -> prometheus::Result<Kind>,
        pick: impl FnOnce(&Kind, &[&str]) -> Option<T>,
    ) -> Option<T> {
        let mut labels: Vec<(String, &str)> = labels
            .iter()
            .map(|(key, value)| (label_name(key), *value))
            .collect();
        labels.sort();
        let keys: Vec<String> = labels.iter().map(|(key, _)| key.clone()).collect();
        let values: Vec<&str> = labels.iter().map(|(_, value)| *value).collect();
        // Prometheus accepts a label name twice, and a label named like the `db` label, but
        // the output is then invalid.
        if keys.iter().any(|key| key == DB) || keys.windows(2).any(|pair| pair[0] == pair[1]) {
            tracing::warn!(
                name,
                db = self.db,
                ?keys,
                "SlateDB metric with a taken label name"
            );
            return None;
        }
        let mut families = self.families.lock().unwrap();
        if !families.contains_key(&name) {
            let help = if help.is_empty() {
                format!("SlateDB metric {name}.")
            } else {
                help.to_owned()
            };
            let opts = Opts::new(name.clone(), help).const_label(DB, self.db.clone());
            let names: Vec<&str> = keys.iter().map(String::as_str).collect();
            match make(opts, &names) {
                Ok(kind) => {
                    families.insert(
                        name.clone(),
                        Family {
                            keys: keys.clone(),
                            kind,
                        },
                    );
                }
                Err(error) => {
                    tracing::warn!(name, db = self.db, %error, "SlateDB metric not exported");
                    return None;
                }
            }
        }
        let family = &families[&name];
        if family.keys != keys {
            tracing::warn!(
                name,
                db = self.db,
                ?keys,
                expected = ?family.keys,
                "SlateDB metric with other label names not exported"
            );
            return None;
        }
        let picked = pick(&family.kind, &values);
        if picked.is_none() {
            tracing::warn!(
                name,
                db = self.db,
                "SlateDB metric of another type not exported"
            );
        }
        picked
    }
}

impl MetricsRecorder for SlateDbMetrics {
    fn register_counter(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
    ) -> Arc<dyn CounterFn> {
        let series = self.series(
            family_name(name, "_total"),
            description,
            labels,
            |opts, keys| IntCounterVec::new(opts, keys).map(Kind::Counter),
            |kind, values| match kind {
                Kind::Counter(vec) => Some(vec.with_label_values(values)),
                _ => None,
            },
        );
        match series {
            Some(series) => Arc::new(Counter(series)),
            None => NoopMetricsRecorder.register_counter(name, description, labels),
        }
    }

    fn register_gauge(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
    ) -> Arc<dyn GaugeFn> {
        match self.gauge(name, description, labels) {
            Some(series) => Arc::new(Gauge(series)),
            None => NoopMetricsRecorder.register_gauge(name, description, labels),
        }
    }

    fn register_up_down_counter(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
    ) -> Arc<dyn UpDownCounterFn> {
        match self.gauge(name, description, labels) {
            Some(series) => Arc::new(Gauge(series)),
            None => NoopMetricsRecorder.register_up_down_counter(name, description, labels),
        }
    }

    fn register_histogram(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
        boundaries: &[f64],
    ) -> Arc<dyn HistogramFn> {
        let family = family_name(name, "");
        let buckets = buckets(&family, boundaries);
        let series = self.series(
            family,
            description,
            labels,
            |opts, keys| {
                let opts = HistogramOpts::from(opts).buckets(buckets);
                HistogramVec::new(opts, keys).map(Kind::Histogram)
            },
            |kind, values| match kind {
                Kind::Histogram(vec) => Some(vec.with_label_values(values)),
                _ => None,
            },
        );
        match series {
            Some(series) => Arc::new(Histogram(series)),
            None => NoopMetricsRecorder.register_histogram(name, description, labels, boundaries),
        }
    }
}

impl SlateDbMetrics {
    /// A gauge series. SlateDB gauges and up-down counters are both Prometheus gauges.
    fn gauge(&self, name: &str, description: &str, labels: &[(&str, &str)]) -> Option<IntGauge> {
        self.series(
            family_name(name, ""),
            description,
            labels,
            |opts, keys| IntGaugeVec::new(opts, keys).map(Kind::Gauge),
            |kind, values| match kind {
                Kind::Gauge(vec) => Some(vec.with_label_values(values)),
                _ => None,
            },
        )
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.families
            .lock()
            .unwrap()
            .values()
            .flat_map(|family| match &family.kind {
                Kind::Counter(vec) => vec.collect(),
                Kind::Gauge(vec) => vec.collect(),
                Kind::Histogram(vec) => vec.collect(),
            })
            .collect()
    }
}

/// The collector of a recorder in a registry.
struct Registered(Arc<SlateDbMetrics>);

impl Collector for Registered {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.0.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.0.collect()
    }
}

struct Counter(IntCounter);

impl CounterFn for Counter {
    fn increment(&self, value: u64) {
        self.0.inc_by(value);
    }
}

struct Gauge(IntGauge);

impl GaugeFn for Gauge {
    fn set(&self, value: i64) {
        self.0.set(value);
    }
}

impl UpDownCounterFn for Gauge {
    fn increment(&self, value: i64) {
        self.0.add(value);
    }
}

struct Histogram(prometheus::Histogram);

impl HistogramFn for Histogram {
    fn record(&self, value: f64) {
        self.0.observe(value);
    }
}

/// The Prometheus name of the SlateDB metric `name`, with `suffix` unless it ends with it.
fn family_name(name: &str, suffix: &str) -> String {
    let mut family = valid_name(name, true);
    if !family.ends_with(suffix) {
        family.push_str(suffix);
    }
    family
}

fn label_name(name: &str) -> String {
    valid_name(name, false)
}

/// `name` with `_` in place of each character that Prometheus does not accept.
fn valid_name(name: &str, colon: bool) -> String {
    let mut valid: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || (colon && c == ':') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if valid.is_empty() || valid.starts_with(|c: char| c.is_ascii_digit()) {
        valid.insert(0, '_');
    }
    valid
}

/// The buckets of the histogram `family`: the SlateDB `boundaries`, and `DURATION_BUCKETS` for a
/// duration.
fn buckets(family: &str, boundaries: &[f64]) -> Vec<f64> {
    let mut buckets: Vec<f64> = boundaries
        .iter()
        .copied()
        .filter(|b| b.is_finite())
        .collect();
    if family.ends_with("_seconds") {
        buckets.extend_from_slice(DURATION_BUCKETS);
    }
    buckets.sort_by(f64::total_cmp);
    buckets.dedup();
    buckets
}

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::proto::{Metric, MetricType};

    /// The series of family `name` in `registry`, with their labels.
    fn series(registry: &Registry, name: &str) -> Vec<(BTreeMap<String, String>, Metric)> {
        registry
            .gather()
            .into_iter()
            .filter(|family| family.name() == name)
            .flat_map(|family| family.get_metric().to_vec())
            .map(|metric| {
                let labels = metric
                    .get_label()
                    .iter()
                    .map(|label| (label.name().to_owned(), label.value().to_owned()))
                    .collect();
                (labels, metric)
            })
            .collect()
    }

    fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn names_and_buckets_follow_prometheus() {
        assert_eq!(
            family_name("slatedb.object_store.request_count", "_total"),
            "slatedb_object_store_request_count_total"
        );
        assert_eq!(
            family_name("slatedb.a.b_total", "_total"),
            "slatedb_a_b_total"
        );
        assert_eq!(family_name("9.x-y", ""), "_9_x_y");
        assert_eq!(label_name("store-type"), "store_type");
        let duration = buckets(
            "slatedb_object_store_request_duration_seconds",
            slatedb_common::metrics::LATENCY_BOUNDARIES,
        );
        assert_eq!(duration, DURATION_BUCKETS);
        assert_eq!(duration.first(), Some(&0.0001));
        assert_eq!(duration.last(), Some(&10.0));
        let sizes = slatedb_common::metrics::SIZE_BOUNDARIES;
        assert_eq!(buckets("slatedb_x_bytes", sizes), sizes);
    }

    /// Two databases share a registry. Their series differ in `db`, and a second recorder with
    /// a `db` value of the registry fails without a panic.
    #[test]
    fn a_registry_holds_the_families_of_two_databases() {
        let registry = Registry::new();
        let member = SlateDbMetrics::register(&registry, "member").unwrap();
        let host = SlateDbMetrics::register(&registry, "host").unwrap();
        for (metrics, value) in [(&member, 2), (&host, 3)] {
            let ops = metrics.register_counter("slatedb.db.write_ops", "Writes.", &[]);
            ops.increment(value);
            metrics
                .register_gauge("slatedb.db.l0_sst_count", "", &[])
                .set(value as i64);
            let bytes = metrics.register_up_down_counter("slatedb.db.mem_bytes", "Bytes.", &[]);
            bytes.increment(10);
            bytes.increment(-(value as i64));
        }
        let ops = series(&registry, "slatedb_db_write_ops_total");
        let found: Vec<_> = ops
            .iter()
            .map(|(labels, metric)| (labels.clone(), metric.get_counter().get_value()))
            .collect();
        let expected = vec![
            (labels(&[("db", "host")]), 3.0),
            (labels(&[("db", "member")]), 2.0),
        ];
        assert_eq!(found, expected);
        let bytes = series(&registry, "slatedb_db_mem_bytes");
        assert_eq!(bytes[1].1.get_gauge().get_value(), 8.0);
        let help = registry.gather();
        let help = help
            .iter()
            .find(|family| family.name() == "slatedb_db_l0_sst_count")
            .unwrap();
        assert_eq!(help.help(), "SlateDB metric slatedb_db_l0_sst_count.");
        assert_eq!(help.get_field_type(), MetricType::GAUGE);

        let error = SlateDbMetrics::register(&registry, "member").err().unwrap();
        assert!(error.to_string().contains("db=\"member\""), "{error:#}");
        // Another registry, such as the one of another member, accepts the same value.
        SlateDbMetrics::register(&Registry::new(), "member").unwrap();
        // A database that registers its metrics again, such as after a reopen, adds to the
        // same series.
        member
            .register_counter("slatedb.db.write_ops", "Writes.", &[])
            .increment(1);
        let ops = series(&registry, "slatedb_db_write_ops_total");
        assert_eq!(ops[1].1.get_counter().get_value(), 3.0);
    }

    /// A name that SlateDB registers again with other label names or another type keeps its
    /// first family. The later handle records nothing.
    #[test]
    fn a_name_with_other_labels_or_type_keeps_its_first_family() {
        let registry = Registry::new();
        let metrics = SlateDbMetrics::register(&registry, "member").unwrap();
        let first = metrics.register_counter("slatedb.x.count", "", &[("op", "get")]);
        let other_labels = metrics.register_counter("slatedb.x.count", "", &[("api", "get")]);
        let other_type = metrics.register_gauge("slatedb.x.count_total", "", &[("op", "get")]);
        let taken_label = metrics.register_counter("slatedb.x.db", "", &[("db", "other")]);
        let twice = metrics.register_counter("slatedb.x.db", "", &[("a.b", "1"), ("a-b", "2")]);
        first.increment(1);
        other_labels.increment(5);
        other_type.set(7);
        taken_label.increment(1);
        twice.increment(1);
        let found = series(&registry, "slatedb_x_count_total");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].0, labels(&[("db", "member"), ("op", "get")]));
        assert_eq!(found[0].1.get_counter().get_value(), 1.0);
        assert!(series(&registry, "slatedb_x_db_total").is_empty());
    }

    /// A write that flushes to the object store records the request latency with the `op` and
    /// `api` labels.
    #[tokio::test]
    async fn a_flush_records_the_object_store_requests() {
        let registry = Registry::new();
        let metrics = SlateDbMetrics::register(&registry, "member").unwrap();
        let store = Arc::new(slatedb::object_store::memory::InMemory::new());
        let db = slatedb::Db::builder("db", store)
            .with_metrics_recorder(metrics.clone())
            .build()
            .await
            .unwrap();
        db.put(b"key", b"value").await.unwrap();
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        })
        .await
        .unwrap();
        let name = "slatedb_object_store_request_duration_seconds";
        let found = series(&registry, name);
        let put = labels(&[
            ("api", "put"),
            ("component", "db"),
            ("db", "member"),
            ("op", "put"),
            ("store_type", "main"),
        ]);
        let (_, put) = found
            .iter()
            .find(|(labels, _)| *labels == put)
            .unwrap_or_else(|| panic!("{found:?}"));
        let histogram = put.get_histogram();
        assert!(histogram.get_sample_count() > 0);
        let bounds: Vec<f64> = histogram
            .get_bucket()
            .iter()
            .map(|bucket| bucket.upper_bound())
            .collect();
        assert_eq!(bounds, DURATION_BUCKETS);
        let requests = series(&registry, "slatedb_object_store_request_count_total");
        assert!(requests.iter().any(|(labels, metric)| {
            labels.get("api").map(String::as_str) == Some("put")
                && metric.get_counter().get_value() > 0.0
        }));
        db.close().await.unwrap();
    }
}
