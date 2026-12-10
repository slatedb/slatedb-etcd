use crate::error::KvError;
use crate::proto::etcdserverpb::*;
use raft::eraftpb::{ConfChange, ConfChangeType, ConfState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use tonic::Code;

pub const KEY: &[u8] = b"etcd/members";

/// etcd's default for `--max-learners`.
pub const DEFAULT_MAX_LEARNERS: u32 = 1;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Store {
    pub members: BTreeMap<u64, Member>,
    pub removed: BTreeSet<u64>,
}

/// The payload of a `SeedMembers` entry. See `state::cluster`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seed {
    pub id: String,
    /// The leader that proposed the entry.
    pub origin: u64,
    /// The membership of the leader as row JSON.
    pub members: String,
    /// The digest of the row of the leader at index `applied`. `None` if it had no row.
    pub digest: Option<String>,
    pub applied: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    List(MemberListRequest),
    Add(Member),
    Remove(u64),
    Update(MemberUpdateRequest),
    Promote(u64),
    /// A started member publishes its attributes, as etcd does. `None` selects `node-{id}`, so
    /// that a member without a configured name writes the same entry as before.
    Publish {
        id: u64,
        client_urls: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}

impl Store {
    pub fn initial(peers: &BTreeMap<u64, String>) -> Self {
        Self {
            members: peers
                .iter()
                .map(|(&id, address)| {
                    (
                        id,
                        Member {
                            id,
                            name: default_name(id),
                            peer_ur_ls: vec![url(address)],
                            client_ur_ls: vec![url(address)],
                            is_learner: false,
                        },
                    )
                })
                .collect(),
            removed: BTreeSet::new(),
        }
    }

    /// The bootstrap membership of a member: its `--peer` flags and its client URL overrides.
    /// It is member-local input. Only apply of a `SeedMembers` entry stores it. See
    /// `state::cluster`.
    pub fn bootstrap(peers: &BTreeMap<u64, String>, clients: &BTreeMap<u64, String>) -> Self {
        let mut members = Self::initial(peers);
        for (&id, address) in clients {
            if let Some(member) = members.members.get_mut(&id) {
                member.client_ur_ls = vec![url(address)];
            }
        }
        members
    }

    /// The IDs of the members whose ID, peer URLs, or client URLs differ between the two stores.
    pub fn differences(&self, other: &Self) -> Vec<u64> {
        let ids: BTreeSet<u64> = self
            .members
            .keys()
            .chain(other.members.keys())
            .copied()
            .collect();
        ids.into_iter()
            .filter(|id| match (self.members.get(id), other.members.get(id)) {
                (Some(left), Some(right)) => {
                    left.peer_ur_ls != right.peer_ur_ls || left.client_ur_ls != right.client_ur_ls
                }
                _ => true,
            })
            .collect()
    }

    pub fn conf(&self) -> ConfState {
        ConfState::from((
            self.members
                .values()
                .filter(|m| !m.is_learner)
                .map(|m| m.id)
                .collect::<Vec<_>>(),
            self.members
                .values()
                .filter(|m| m.is_learner)
                .map(|m| m.id)
                .collect::<Vec<_>>(),
        ))
    }

    /// Check `request` against this membership. A member add may leave at most `max_learners`
    /// learners.
    pub fn validate(&self, request: &Command, max_learners: u32) -> Result<(), KvError> {
        let missing = || KvError::new(Code::NotFound, "member not found");
        match request {
            Command::List(_) => (),
            Command::Publish { id, .. } => {
                self.members.get(id).ok_or_else(missing)?;
            }
            Command::Add(member) => {
                if self.members.contains_key(&member.id) || self.removed.contains(&member.id) {
                    return Err(KvError::new(Code::AlreadyExists, "member ID already exist"));
                }
                self.check_urls(member.id, &member.peer_ur_ls)?;
                let learners = self.members.values().filter(|m| m.is_learner).count();
                if member.is_learner && learners >= max_learners as usize {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "too many learner members in cluster",
                    ));
                }
            }
            Command::Remove(id) => {
                let member = self.members.get(id).ok_or_else(missing)?;
                if !member.is_learner
                    && self.members.values().filter(|m| !m.is_learner).count() == 1
                {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "re-configuration failed due to not enough started members",
                    ));
                }
            }
            Command::Update(r) => {
                self.members.get(&r.id).ok_or_else(missing)?;
                self.check_urls(r.id, &r.peer_ur_ls)?;
            }
            Command::Promote(id) => {
                if !self.members.get(id).ok_or_else(missing)?.is_learner {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "can only promote a learner member",
                    ));
                }
            }
        }
        Ok(())
    }

    fn check_urls(&self, id: u64, urls: &[String]) -> Result<(), KvError> {
        if urls.is_empty() {
            return Err(KvError::new(
                Code::InvalidArgument,
                "member requires a peer URL",
            ));
        }
        let mut unique = BTreeSet::new();
        for url in urls {
            let parsed = reqwest::Url::parse(url)
                .map_err(|_| KvError::new(Code::InvalidArgument, "invalid peer URL"))?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.host_str().is_none()
                || parsed.port_or_known_default().is_none()
                || parsed.path() != "/"
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.query().is_some()
                || parsed.fragment().is_some()
            {
                return Err(KvError::new(Code::InvalidArgument, "invalid peer URL"));
            }
            if !unique.insert(url)
                || self
                    .members
                    .values()
                    .any(|m| m.id != id && m.peer_ur_ls.contains(url))
            {
                return Err(KvError::new(
                    Code::AlreadyExists,
                    "Peer URLs already exists",
                ));
            }
        }
        Ok(())
    }

    pub fn apply(&mut self, request: &Command) {
        match request {
            Command::Add(member) => {
                self.members.insert(member.id, member.clone());
            }
            Command::Remove(id) => {
                self.members.remove(id);
                self.removed.insert(*id);
            }
            Command::Update(r) => {
                self.members.get_mut(&r.id).unwrap().peer_ur_ls = r.peer_ur_ls.clone();
            }
            Command::Promote(id) => {
                self.members.get_mut(id).unwrap().is_learner = false;
            }
            Command::Publish {
                id,
                client_urls,
                name,
            } => {
                let member = self.members.get_mut(id).unwrap();
                member.name = name.clone().unwrap_or_else(|| default_name(*id));
                member.client_ur_ls = client_urls.clone();
            }
            Command::List(_) => (),
        }
    }
}

impl Command {
    pub fn change(&self) -> ConfChange {
        let (node_id, change_type) = match self {
            Self::Add(m) => (
                m.id,
                if m.is_learner {
                    ConfChangeType::AddLearnerNode
                } else {
                    ConfChangeType::AddNode
                },
            ),
            Self::Remove(id) => (*id, ConfChangeType::RemoveNode),
            Self::Promote(id) => (*id, ConfChangeType::AddNode),
            Self::Update(r) => (r.id, ConfChangeType::AddNode),
            Self::List(_) | Self::Publish { .. } => (0, ConfChangeType::AddNode),
        };
        ConfChange {
            node_id,
            change_type: change_type as i32,
            ..Default::default()
        }
    }
}

/// A short digest of the bytes of a stored `etcd/members` row: 16 hexadecimal digits.
pub fn digest(row: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(row)[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The name of a member without a configured name.
pub fn default_name(id: u64) -> String {
    format!("node-{id}")
}

pub fn url(address: &str) -> String {
    if address.contains("://") {
        address.to_owned()
    } else {
        format!("http://{address}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Publish without a name keeps the entry of earlier versions and the `node-<ID>` name.
    #[test]
    fn publish_sets_the_configured_or_default_name() {
        let mut store = Store::initial(&BTreeMap::from([(1, "127.0.0.1:2380".into())]));
        store.members.get_mut(&1).unwrap().name = String::new();
        let unnamed = Command::Publish {
            id: 1,
            client_urls: vec!["http://127.0.0.1:2379".into()],
            name: None,
        };
        let encoded = serde_json::to_string(&unnamed).unwrap();
        assert_eq!(
            encoded,
            r#"{"Publish":{"id":1,"client_urls":["http://127.0.0.1:2379"]}}"#
        );
        let decoded: Command = serde_json::from_str(&encoded).unwrap();
        store.apply(&decoded);
        assert_eq!(store.members[&1].name, "node-1");
        store.apply(&Command::Publish {
            id: 1,
            client_urls: vec!["http://127.0.0.1:2379".into()],
            name: Some("pd-1".into()),
        });
        assert_eq!(store.members[&1].name, "pd-1");
        assert_eq!(store.members[&1].client_ur_ls, ["http://127.0.0.1:2379"]);
    }
}
