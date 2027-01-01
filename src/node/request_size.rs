//! The request size limit, like etcd's `--max-request-bytes`.
//!
//! etcd refuses a request that it proposes when `len(InternalRaftRequest.Marshal())` is over
//! the limit. This module computes that size from the etcd protobuf messages, so the limit
//! matches etcd for each request type. The member encodes its own Raft entries in another
//! form. A separate ceiling checks that each real entry fits in one Raft log entry.

use super::*;
use crate::auth::Command as Auth;
use crate::lease::LeaseCommand;
use crate::proto::etcdserverpb::{LeaseGrantRequest, LeaseRevokeRequest};
use prost::encoding::encoded_len_varint as varint;

/// The largest encoded Raft entry of a client request. A larger request cannot fit in one log
/// entry at any `--max-request-bytes`. The margin covers the entry overhead.
pub(super) const MAX_PROPOSAL_BYTES: usize = cache::MAX_ENTRY_BYTES - 1024;

/// The field numbers of etcd's `InternalRaftRequest` (`raft_internal.proto`).
mod field {
    pub const HEADER: u32 = 100;
    pub const COMPACTION: u32 = 7;
    pub const LEASE_GRANT: u32 = 8;
    pub const LEASE_REVOKE: u32 = 9;
    pub const ALARM: u32 = 10;
    pub const AUTH_ENABLE: u32 = 1000;
    pub const AUTH_DISABLE: u32 = 1011;
    pub const AUTHENTICATE: u32 = 1012;
    pub const AUTH_STATUS: u32 = 1013;
    pub const USER_ADD: u32 = 1100;
    pub const USER_DELETE: u32 = 1101;
    pub const USER_GET: u32 = 1102;
    pub const USER_CHANGE_PASSWORD: u32 = 1103;
    pub const USER_GRANT_ROLE: u32 = 1104;
    pub const USER_REVOKE_ROLE: u32 = 1105;
    pub const USER_LIST: u32 = 1106;
    pub const ROLE_LIST: u32 = 1107;
    pub const ROLE_ADD: u32 = 1200;
    pub const ROLE_DELETE: u32 = 1201;
    pub const ROLE_GET: u32 = 1202;
    pub const ROLE_GRANT_PERMISSION: u32 = 1203;
    pub const ROLE_REVOKE_PERMISSION: u32 = 1204;
    pub const DOWNGRADE_INFO_SET: u32 = 1302;
}

/// The bytes of a length-delimited protobuf field with `len` content bytes.
fn message_field(number: u32, len: usize) -> usize {
    varint(u64::from(number << 3 | 2)) + varint(len as u64) + len
}

/// The bytes of a string field. proto3 omits an empty string.
fn string_field(number: u32, value: &str) -> usize {
    if value.is_empty() {
        0
    } else {
        message_field(number, value.len())
    }
}

/// The content bytes of etcd's `RequestHeader`. etcd's request ID has its member bits at the
/// top, so its varint takes the full 10 bytes. With Auth, the header names the user and the
/// auth revision.
fn header_bytes(user: Option<(&str, u64)>) -> usize {
    let mut header = 1 + 10;
    if let Some((user, revision)) = user {
        header += string_field(2, user);
        if revision != 0 {
            header += 1 + varint(revision);
        }
    }
    header
}

/// The `InternalRaftRequest` field of a KV request, or `None` for a read that etcd does not
/// propose: a Range, or a Txn whose immediate branches hold only Ranges. `RequestOp` puts each
/// request in a field with a one-byte key, as `InternalRaftRequest` does, so its size is the
/// size of the field.
fn kv_field(request: &RequestOp) -> Option<usize> {
    use crate::proto::etcdserverpb::request_op::Request as Op;
    let read = match &request.request {
        Some(Op::RequestRange(_)) => true,
        Some(Op::RequestTxn(txn)) => txn
            .success
            .iter()
            .chain(&txn.failure)
            .all(|op| matches!(op.request, Some(Op::RequestRange(_)))),
        _ => false,
    };
    (!read).then(|| request.encoded_len())
}

/// The `InternalRaftRequest` field of an Auth request.
fn auth_field(auth: &Auth) -> usize {
    use field::*;
    let (number, len) = match auth {
        Auth::Enable(r) => (AUTH_ENABLE, r.encoded_len()),
        Auth::Disable(r) => (AUTH_DISABLE, r.encoded_len()),
        Auth::Status(r) => (AUTH_STATUS, r.encoded_len()),
        Auth::UserAdd(r) => (USER_ADD, r.encoded_len()),
        Auth::UserGet(r) => (USER_GET, r.encoded_len()),
        Auth::UserList(r) => (USER_LIST, r.encoded_len()),
        Auth::UserDelete(r) => (USER_DELETE, r.encoded_len()),
        Auth::UserChangePassword(r) => (USER_CHANGE_PASSWORD, r.encoded_len()),
        Auth::UserGrantRole(r) => (USER_GRANT_ROLE, r.encoded_len()),
        Auth::UserRevokeRole(r) => (USER_REVOKE_ROLE, r.encoded_len()),
        Auth::RoleAdd(r) => (ROLE_ADD, r.encoded_len()),
        Auth::RoleGet(r) => (ROLE_GET, r.encoded_len()),
        Auth::RoleList(r) => (ROLE_LIST, r.encoded_len()),
        Auth::RoleDelete(r) => (ROLE_DELETE, r.encoded_len()),
        Auth::RoleGrantPermission(r) => (ROLE_GRANT_PERMISSION, r.encoded_len()),
        Auth::RoleRevokePermission(r) => (ROLE_REVOKE_PERMISSION, r.encoded_len()),
        // etcd's `InternalAuthenticateRequest`: name, password, and simple token.
        Auth::IssueToken {
            name,
            password,
            token,
            ..
        } => (
            AUTHENTICATE,
            string_field(1, name) + string_field(2, password) + string_field(3, token),
        ),
        // etcd proposes nothing for it, and it has a fixed size.
        Auth::RenewToken { .. } => return 0,
    };
    message_field(number, len)
}

impl Node {
    /// The size of the `InternalRaftRequest` that etcd proposes for `command`, header included.
    /// `None` when etcd proposes no such request, as for a membership change, a lease renewal,
    /// or a KV read.
    fn etcd_request_bytes(&self, command: &RaftCommand) -> Option<usize> {
        use field::*;
        let (command, secured) = match command {
            RaftCommand::Secured {
                credentials,
                command,
                ..
            } => (command.as_ref(), Some(credentials)),
            command => (command, None),
        };
        let (body, credentials) = match command {
            RaftCommand::Etcd { etcd, .. } => (kv_field(etcd)?, secured),
            RaftCommand::Auth {
                auth, credentials, ..
            } => (auth_field(auth), Some(credentials)),
            RaftCommand::Lease { lease, .. } => {
                let body = match *lease {
                    LeaseCommand::Grant { id, ttl } => {
                        let grant = LeaseGrantRequest { ttl, id };
                        message_field(LEASE_GRANT, grant.encoded_len())
                    }
                    LeaseCommand::Revoke { id } => {
                        message_field(LEASE_REVOKE, LeaseRevokeRequest { id }.encoded_len())
                    }
                    _ => return None,
                };
                (body, secured)
            }
            RaftCommand::Compact { compact, .. } => {
                (message_field(COMPACTION, compact.encoded_len()), secured)
            }
            RaftCommand::Maintenance {
                request,
                credentials,
                ..
            } => {
                let body = match request {
                    crate::maintenance::Command::Alarm(alarm) => {
                        message_field(ALARM, alarm.encoded_len())
                    }
                    crate::maintenance::Command::Downgrade(downgrade) => {
                        message_field(DOWNGRADE_INFO_SET, downgrade.encoded_len())
                    }
                    _ => return None,
                };
                (body, Some(credentials))
            }
            _ => return None,
        };
        Some(body + message_field(HEADER, self.header_bytes(credentials)))
    }

    /// The content bytes of the etcd request header for `credentials`.
    fn header_bytes(&self, credentials: Option<&crate::auth::Credentials>) -> usize {
        let auth = &self.state.auth;
        let user = credentials.and_then(|c| auth.identity(c).ok());
        header_bytes(user.map(|user| (user, auth.revision)))
    }

    /// Whether to refuse a proposed client request as too large: its etcd request is over
    /// `--max-request-bytes`, or its encoded entry `data` does not fit in one log entry. Every
    /// replicated client request passes `propose`, so this check covers Auth, Lease, Compact,
    /// Maintenance, and KV.
    pub(super) fn proposal_too_large(&self, command: &RaftCommand, data: &[u8]) -> bool {
        data.len() > MAX_PROPOSAL_BYTES
            || self
                .etcd_request_bytes(command)
                .is_some_and(|bytes| bytes > self.options.max_request_bytes)
    }

    /// `proposal_too_large` for a KV request before the member encodes it, as for a batched
    /// Put. A KV entry is protobuf, within a few dozen bytes of the etcd request, so the etcd
    /// size also checks the entry ceiling.
    pub(super) fn too_large(
        &self,
        request: &RequestOp,
        credentials: Option<&crate::auth::Credentials>,
    ) -> bool {
        let Some(body) = kv_field(request) else {
            return false;
        };
        let bytes = body + message_field(field::HEADER, self.header_bytes(credentials));
        bytes > self.options.max_request_bytes.min(MAX_PROPOSAL_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::authpb::Permission;
    use crate::proto::etcdserverpb::{
        AuthRoleAddRequest, AuthRoleGrantPermissionRequest, PutRequest,
    };

    /// etcd's `RequestHeader`.
    #[derive(Clone, PartialEq, prost::Message)]
    struct RequestHeader {
        #[prost(uint64, tag = "1")]
        id: u64,
        #[prost(string, tag = "2")]
        username: String,
        #[prost(uint64, tag = "3")]
        auth_revision: u64,
    }

    /// The fields of etcd's `InternalRaftRequest` that these tests use.
    #[derive(Clone, PartialEq, prost::Message)]
    struct InternalRaftRequest {
        #[prost(message, optional, tag = "100")]
        header: Option<RequestHeader>,
        #[prost(message, optional, tag = "4")]
        put: Option<PutRequest>,
        #[prost(message, optional, tag = "1200")]
        auth_role_add: Option<AuthRoleAddRequest>,
        #[prost(message, optional, tag = "1203")]
        auth_role_grant_permission: Option<AuthRoleGrantPermissionRequest>,
    }

    /// The computed sizes equal the encoded etcd messages, with an etcd request ID and with
    /// and without Auth.
    #[test]
    fn sizes_equal_the_encoded_etcd_request() {
        let grant = AuthRoleGrantPermissionRequest {
            name: "reader".into(),
            perm: Some(Permission {
                key: vec![b'k'; 400],
                range_end: b"l".to_vec(),
                ..Default::default()
            }),
        };
        let put = PutRequest {
            key: b"key".to_vec(),
            value: vec![b'v'; 1000],
            ..Default::default()
        };
        let op = RequestOp {
            request: Some(crate::proto::etcdserverpb::request_op::Request::RequestPut(
                put.clone(),
            )),
        };
        for user in [None, Some(("root", 7))] {
            let header = RequestHeader {
                id: 0x8e2f_0000_0000_0001,
                username: user.map(|(name, _)| name.to_owned()).unwrap_or_default(),
                auth_revision: user.map(|(_, revision)| revision).unwrap_or_default(),
            };
            let expected = |request: InternalRaftRequest| {
                InternalRaftRequest {
                    header: Some(header.clone()),
                    ..request
                }
                .encoded_len()
            };
            let header = message_field(field::HEADER, header_bytes(user));
            assert_eq!(
                auth_field(&Auth::RoleGrantPermission(grant.clone())) + header,
                expected(InternalRaftRequest {
                    auth_role_grant_permission: Some(grant.clone()),
                    ..Default::default()
                })
            );
            let role = AuthRoleAddRequest {
                name: "r".repeat(1000),
            };
            assert_eq!(
                auth_field(&Auth::RoleAdd(role.clone())) + header,
                expected(InternalRaftRequest {
                    auth_role_add: Some(role),
                    ..Default::default()
                })
            );
            assert_eq!(
                kv_field(&op).unwrap() + header,
                expected(InternalRaftRequest {
                    put: Some(put.clone()),
                    ..Default::default()
                })
            );
        }
    }
}
