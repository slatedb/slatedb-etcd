use crate::proto::etcdserverpb::*;
use serde::{Deserialize, Serialize};

pub const ALARMS: &[u8] = b"etcd/alarms";
pub const HASH: &[u8] = b"etcd/hash/";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Command {
    Status,
    HashAll,
    Hash(i64),
    Defragment,
    Snapshot,
    Alarm(AlarmRequest),
    MoveLeader(u64),
    Downgrade(DowngradeRequest),
    /// An Alarm request with the rules of etcd v3.6.5. Log entries of `Alarm` keep the earlier
    /// rules, so that a replay after an upgrade applies them as before. The Raft log stores a
    /// maintenance command as JSON with its variant name, so keep the name `Alarm`.
    EtcdAlarm(AlarmRequest),
}

pub fn has_put(request: &RequestOp) -> bool {
    use request_op::Request as Op;
    match &request.request {
        Some(Op::RequestPut(_)) => true,
        Some(Op::RequestTxn(r)) => r.success.iter().chain(&r.failure).any(has_put),
        _ => false,
    }
}
