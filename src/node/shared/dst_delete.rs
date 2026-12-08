//! Deletes in the shared schedules (#145).
//!
//! A schedule deletes keys that a client wrote and that the cluster acknowledged: one key, a
//! range of two acknowledged keys, or one key in a transaction that also puts a new key. Such a
//! key is often in the base of a member, so its tombstone in the overlay must hide a row of the
//! base, survive a base switch, and go at the right time. The reference applies the same
//! entries, so each member view must equal it after each delete.
//!
//! No client waits for a delete. The schedule forgets each key that the delete can remove, so
//! the checks of acknowledged writes make no claim about it.

use super::*;
use crate::proto::etcdserverpb::{DeleteRangeRequest, TxnRequest};

impl Simulation {
    /// Forget the proposed keys from `first` through `last`. A Put of such a key can still be on
    /// its way to the client, so its later acknowledgement must not count.
    fn forget(&mut self, first: &str, last: &str) {
        let keys = self.proposed.iter().map(|(key, _)| key);
        let keys = keys.filter(|key| (first..=last).contains(&key.as_str()));
        for key in keys.cloned().collect::<Vec<_>>() {
            self.acknowledged.remove(&key);
            self.deleted.insert(key);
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
        let (tx, _) = oneshot::channel();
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
