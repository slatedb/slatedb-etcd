//! Deletes in the shared schedules (#145).
//!
//! A schedule deletes keys that a client wrote and that the cluster acknowledged: one key, a
//! range of two acknowledged keys, or one key in a transaction that also puts a new key. Such a
//! key is often in the base of a member, so its tombstone in the overlay must hide a row of the
//! base, survive a base switch, and go at the right time. The reference applies the same
//! entries, so each member view must equal it after each delete.
//!
//! A delete can fail to commit, and the schedule does not read its reply. So it forgets each
//! key that the delete can remove, and the check of the current rows makes no claim about it.
//! Each acknowledged Put stays in a second check: a read at the revision of its reply must
//! return its value, with or without a later delete. See `Simulation::assert_durable`.

use super::*;
use crate::proto::etcdserverpb::{DeleteRangeRequest, TxnRequest};

/// The deletes of the clients, and each Put that the cluster acknowledged.
#[derive(Default)]
pub(super) struct Deletes {
    /// The keys that a proposed delete can remove.
    deleted: BTreeSet<String>,
    /// The open replies of the deletes. A leader drops a waiting request whose client is gone,
    /// so each client stays until the clients give up.
    replies: Vec<oneshot::Receiver<Result<KvReply, ApiError>>>,
    /// Each acknowledged Put: its value and the revision of its reply.
    puts: BTreeMap<String, (String, i64)>,
}

impl Deletes {
    /// Record a Put that the cluster acknowledged at `revision`. Return true when no proposed
    /// delete can remove its key, so the key counts as a current row.
    pub(super) fn record(&mut self, key: &str, value: &str, revision: i64) -> bool {
        self.puts.insert(key.into(), (value.into(), revision));
        !self.deleted.contains(key)
    }

    /// The clients of the open deletes give up.
    pub(super) fn drop_clients(&mut self) {
        self.replies.clear();
    }
}

impl Simulation {
    /// Forget the proposed keys from `first` through `last`. A Put of such a key can still be on
    /// its way to the client, so its later acknowledgement must not count as a current row.
    fn forget(&mut self, first: &str, last: &str) {
        let keys = self.proposed.iter().map(|(key, _)| key);
        let keys = keys.filter(|key| (first..=last).contains(&key.as_str()));
        for key in keys.cloned().collect::<Vec<_>>() {
            self.acknowledged.remove(&key);
            self.deletes.deleted.insert(key);
        }
    }

    /// Check that each member returns each acknowledged Put at the revision of its reply. A
    /// later delete does not change that read, and a delete that never commits removes no key
    /// from this check. The shared schedules compact no revision.
    pub(super) async fn assert_durable(&self) {
        for (&id, node) in &self.nodes {
            for (key, (value, revision)) in &self.deletes.puts {
                let range = RangeRequest {
                    key: key.as_bytes().to_vec(),
                    revision: *revision,
                    ..Default::default()
                };
                let request = RequestOp {
                    request: Some(Op::RequestRange(range)),
                };
                let outcome = node.state.read.read(&request, None).await.unwrap();
                let Some(Resp::ResponseRange(response)) = outcome.result.unwrap().response else {
                    panic!("expected range");
                };
                let values: Vec<_> = response.kvs.iter().map(|kv| kv.value.as_slice()).collect();
                assert_eq!(
                    values,
                    [value.as_bytes()],
                    "seed {}: member {id} lost acknowledged {key} at revision {revision}",
                    self.seed
                );
            }
        }
    }

    /// Propose a delete of acknowledged keys on the leader: one key, two neighbors in key order
    /// with each key between them, or one key in a transaction that also puts a new key.
    pub(super) async fn propose_delete(&mut self) {
        let (Some(leader), false) = (self.leader(), self.acknowledged.is_empty()) else {
            return;
        };
        let pick = self.choose(self.acknowledged.len());
        let mut keys = self.acknowledged.keys().skip(pick).cloned();
        let (first, next) = (keys.next().unwrap(), keys.next());
        let delete = |range_end: Vec<u8>| RequestOp {
            request: Some(Op::RequestDeleteRange(DeleteRangeRequest {
                key: first.as_bytes().to_vec(),
                range_end,
                ..Default::default()
            })),
        };
        self.next_request += 1;
        let (kind, last, etcd) = match (self.choose(3), next) {
            (0, Some(next)) => {
                // The range ends after `next`.
                let end = [next.as_bytes(), &[0]].concat();
                ("range", next, delete(end))
            }
            (1, _) => {
                let key = format!("key-{}", self.next_request);
                let value = format!("value-{}", self.next_request);
                let put = RequestOp {
                    request: Some(Op::RequestPut(PutRequest {
                        key: key.as_bytes().to_vec(),
                        value: value.as_bytes().to_vec(),
                        lease: 77,
                        ..Default::default()
                    })),
                };
                self.proposed.insert((key, value));
                let txn = TxnRequest {
                    success: vec![delete(vec![]), put],
                    ..Default::default()
                };
                let etcd = RequestOp {
                    request: Some(Op::RequestTxn(txn)),
                };
                ("txn", first.clone(), etcd)
            }
            _ => ("key", first.clone(), delete(vec![])),
        };
        self.forget(&first, &last);
        let (tx, reply) = oneshot::channel();
        self.deletes.replies.push(reply);
        let id = format!("delete-{}", self.next_request);
        let command = RaftCommand::Etcd {
            origin: 1,
            id,
            etcd,
        };
        let node = self.nodes.get_mut(&leader).unwrap();
        node.propose(command, ClientResponse::Kv(tx)).unwrap();
        self.trace
            .push(format!("propose delete {kind} {leader} {first}"));
        self.drive().await;
    }
}
