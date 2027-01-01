//! Measurements from the state machine and pinned read views.

use anyhow::Result;
use prometheus::{
    exponential_buckets, Histogram, HistogramOpts, HistogramVec, IntCounter, IntGauge, Registry,
};

use super::{counter, gauge, register};
use crate::proto::etcdserverpb::request_op::Request as Op;
use crate::proto::etcdserverpb::response_op::Response as Resp;
use crate::proto::etcdserverpb::{RequestOp, ResponseOp, TxnRequest, TxnResponse};

pub(crate) struct StateMeters {
    pub registry: Registry,
    pub puts: IntCounter,
    pub deletes: IntCounter,
    ranges: IntCounter,
    txns: IntCounter,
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
            ranges: counter(
                &registry,
                "etcd_mvcc_range_total",
                "Total number of ranges seen by this member.",
            )?,
            txns: counter(
                &registry,
                "etcd_mvcc_txn_total",
                "Total number of txns seen by this member.",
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

/// The storage transactions that etcd runs for a KV request.
#[derive(Debug, Default, PartialEq, Eq)]
struct Work {
    /// Range calls of every transaction.
    ranges: u64,
    /// Transactions with more than one call.
    txns: u64,
}

impl StateMeters {
    /// Count the ranges and transactions of a read.
    pub fn read(&self, request: &RequestOp, response: Option<&ResponseOp>) {
        self.add(&Work::of(request, response));
    }

    fn add(&self, work: &Work) {
        if work.ranges > 0 {
            self.ranges.inc_by(work.ranges);
        }
        if work.txns > 0 {
            self.txns.inc_by(work.txns);
        }
    }
}

impl Work {
    fn of(request: &RequestOp, response: Option<&ResponseOp>) -> Self {
        let many = |calls: u64| u64::from(calls > 1);
        match &request.request {
            Some(Op::RequestTxn(txn)) => {
                let Some(Resp::ResponseTxn(response)) = response.and_then(|r| r.response.as_ref())
                else {
                    return Self::default();
                };
                let mut path = Path::default();
                path.walk(txn, response);
                let Path {
                    checks,
                    ranges,
                    writes,
                } = path;
                // A transaction that can write checks its conditions in a transaction of its own.
                let txns = match writable(txn) {
                    true => many(checks) + many(ranges + writes),
                    false => many(checks + ranges),
                };
                Self {
                    ranges: checks + ranges,
                    txns,
                }
            }
            Some(op) => {
                let (ranges, writes) = calls(op);
                Self {
                    ranges,
                    txns: many(ranges + writes),
                }
            }
            None => Self::default(),
        }
    }
}

/// etcd's `!IsTxnReadonly`: a nested transaction makes its parent one that can write.
fn writable(txn: &TxnRequest) -> bool {
    let mut ops = txn.success.iter().chain(&txn.failure);
    ops.any(|op| !matches!(op.request, Some(Op::RequestRange(_))))
}

/// The Range calls and the writes of one operation.
fn calls(op: &Op) -> (u64, u64) {
    match op {
        Op::RequestRange(_) => (1, 0),
        Op::RequestPut(p) => (u64::from(p.ignore_value || p.ignore_lease || p.prev_kv), 1),
        Op::RequestDeleteRange(d) => (u64::from(d.prev_kv), 1),
        Op::RequestTxn(_) => (0, 0),
    }
}

/// The calls on the path that a transaction took.
#[derive(Default)]
struct Path {
    /// Range calls of the compares, and of the check that a Put finds its old value.
    checks: u64,
    ranges: u64,
    writes: u64,
}

impl Path {
    fn walk(&mut self, txn: &TxnRequest, response: &TxnResponse) {
        // etcd stops at the first compare that fails. Which one that was is not in the response.
        self.checks += match response.succeeded {
            true => txn.compare.len() as u64,
            false => 1,
        };
        let ops = match response.succeeded {
            true => &txn.success,
            false => &txn.failure,
        };
        for (op, response) in ops.iter().zip(&response.responses) {
            match (&op.request, &response.response) {
                (Some(Op::RequestTxn(txn)), Some(Resp::ResponseTxn(response))) => {
                    self.walk(txn, response);
                }
                (Some(op), _) => {
                    let (ranges, writes) = calls(op);
                    self.ranges += ranges;
                    self.writes += writes;
                    if let Op::RequestPut(p) = op {
                        self.checks += u64::from(p.ignore_value || p.ignore_lease);
                    }
                }
                (None, _) => {}
            }
        }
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
    work: Work,
}

impl Writes {
    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        self.puts += 1;
        self.bytes += key.len() + value.len();
    }

    /// Count the ranges and transactions of the accepted `request` as etcd does.
    pub fn kv(&mut self, request: &RequestOp, response: &ResponseOp) {
        let work = Work::of(request, Some(response));
        self.work.ranges += work.ranges;
        self.work.txns += work.txns;
    }

    pub fn merge(&mut self, other: Self) {
        self.puts += other.puts;
        self.bytes += other.bytes;
        self.deletes += other.deletes;
        self.work.ranges += other.work.ranges;
        self.work.txns += other.work.txns;
    }

    pub fn publish(self, meters: &StateMeters) {
        meters.add(&self.work);
        if self.puts > 0 {
            meters.puts.inc_by(self.puts);
            meters.put_bytes.add(self.bytes as i64);
        }
        if self.deletes > 0 {
            meters.deletes.inc_by(self.deletes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::etcdserverpb::{Compare, DeleteRangeRequest, PutRequest, RangeRequest};

    fn op(op: Op) -> RequestOp {
        RequestOp { request: Some(op) }
    }

    fn put(prev_kv: bool, ignore_lease: bool) -> Op {
        Op::RequestPut(PutRequest {
            prev_kv,
            ignore_lease,
            ..Default::default()
        })
    }

    fn work(ranges: u64, txns: u64) -> Work {
        Work { ranges, txns }
    }

    #[test]
    fn counts_the_calls_of_one_operation() {
        let range = Op::RequestRange(RangeRequest::default());
        let delete = |prev_kv| {
            Op::RequestDeleteRange(DeleteRangeRequest {
                prev_kv,
                ..Default::default()
            })
        };
        for (request, expected) in [
            (range, work(1, 0)),
            (put(false, false), work(0, 0)),
            (put(true, false), work(1, 1)),
            (put(true, true), work(1, 1)),
            (delete(false), work(0, 0)),
            (delete(true), work(1, 1)),
        ] {
            assert_eq!(Work::of(&op(request), None), expected);
        }
    }

    #[test]
    fn counts_the_path_of_a_transaction() {
        let txn = |compares: usize, success: Vec<Op>, failure: Vec<Op>| TxnRequest {
            compare: vec![Compare::default(); compares],
            success: success.into_iter().map(op).collect(),
            failure: failure.into_iter().map(op).collect(),
        };
        let answer = |succeeded, responses| TxnResponse {
            succeeded,
            responses,
            ..Default::default()
        };
        let empty = |n| vec![ResponseOp::default(); n];
        let count = |request: &TxnRequest, response: TxnResponse| {
            let response = ResponseOp {
                response: Some(Resp::ResponseTxn(response)),
            };
            Work::of(&op(Op::RequestTxn(request.clone())), Some(&response))
        };
        let range = || Op::RequestRange(RangeRequest::default());

        let read = txn(1, vec![range()], vec![]);
        assert_eq!(count(&read, answer(true, empty(1))), work(2, 1));
        // The compares of a transaction that can write run in a transaction of their own.
        let write = txn(1, vec![put(false, false)], vec![range(), range()]);
        assert_eq!(count(&write, answer(true, empty(1))), work(1, 0));
        assert_eq!(count(&write, answer(false, empty(2))), work(3, 1));
        let both = txn(2, vec![put(true, true)], vec![]);
        assert_eq!(count(&both, answer(true, empty(1))), work(4, 2));
        let nested = txn(1, vec![Op::RequestTxn(read), range()], vec![]);
        let inner = ResponseOp {
            response: Some(Resp::ResponseTxn(answer(true, empty(1)))),
        };
        let response = answer(true, vec![inner, ResponseOp::default()]);
        assert_eq!(count(&nested, response), work(4, 2));
        // A refused transaction has no path.
        assert_eq!(Work::of(&op(Op::RequestTxn(nested)), None), Work::default());
    }
}
