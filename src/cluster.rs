use crate::error::KvError;
use crate::proto::etcdserverpb::*;
use raft::eraftpb::{ConfChange, ConfChangeType, ConfState};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use tonic::Code;

pub const KEY: &[u8] = b"etcd/members";
/// The row of the observers and their removed IDs. It stays apart from `KEY`, so a build without
/// observers never reads or rewrites it, and the members row stays the same bytes for every
/// build. See `Store::observers`.
pub const OBSERVERS_KEY: &[u8] = b"etcd/observers";

/// etcd's default for `--max-learners`.
pub const DEFAULT_MAX_LEARNERS: u32 = 1;

/// etcd has no observers; the default `--max-observers` keeps them off.
pub const DEFAULT_MAX_OBSERVERS: u32 = 0;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Store {
    pub members: BTreeMap<u64, Member>,
    pub removed: BTreeSet<u64>,
    /// Observers: read replicas outside the Raft configuration. They follow the committed log
    /// from other members and never vote, so `conf` leaves them out. MemberList shows them as
    /// learners. They are stored in their own row, `OBSERVERS_KEY`, never in the members row:
    /// a build without observers can recover from a checkpoint that has them without dropping
    /// them on its next members write, and it fails to decode an entry that changes them (apply
    /// stops there instead of diverging). Apply checks of member commands do not read them, so
    /// every build reaches the same result for those commands. See `validate`.
    #[serde(skip)]
    pub observers: BTreeMap<u64, Member>,
    /// The IDs of removed observers. They are never reused.
    #[serde(skip)]
    pub removed_observers: BTreeSet<u64>,
}

/// The stored form of `Store::observers`.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserversRow {
    pub observers: BTreeMap<u64, Member>,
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
    Publish {
        id: u64,
        client_urls: Vec<String>,
    },
    /// Add an observer. `max` is the proposer's `--max-observers`, so every member reaches the
    /// same result.
    AddObserver {
        member: Member,
        max: u32,
    },
    RemoveObserver(u64),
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
                            name: format!("node-{id}"),
                            peer_ur_ls: vec![url(address)],
                            client_ur_ls: vec![url(address)],
                            is_learner: false,
                        },
                    )
                })
                .collect(),
            removed: BTreeSet::new(),
            observers: BTreeMap::new(),
            removed_observers: BTreeSet::new(),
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

    /// Check `request` at apply, against this membership. A member add may leave at most
    /// `max_learners` learners. Checks of member commands read only the members row, which
    /// every build stores the same way, so every member reaches the same result; the leader
    /// also checks them against the observers before it proposes (`validate_proposal`).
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
                self.check_urls(member.id, &member.peer_ur_ls, false)?;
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
                self.check_urls(r.id, &r.peer_ur_ls, false)?;
            }
            Command::Promote(id) => {
                if !self.members.get(id).ok_or_else(missing)?.is_learner {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "can only promote a learner member",
                    ));
                }
            }
            Command::AddObserver { member, max } => {
                if self.known(member.id) {
                    return Err(KvError::new(Code::AlreadyExists, "member ID already exist"));
                }
                self.check_urls(member.id, &member.peer_ur_ls, true)?;
                for url in &member.client_ur_ls {
                    crate::tls::validate_url(url, true, false)
                        .map_err(|_| KvError::new(Code::InvalidArgument, "invalid client URL"))?;
                }
                if self.observers.len() >= *max as usize {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "too many observers in cluster",
                    ));
                }
            }
            Command::RemoveObserver(id) => {
                self.observers.get(id).ok_or_else(missing)?;
            }
        }
        Ok(())
    }

    /// Check `request` on the leader before it proposes it: `validate`, and for member commands
    /// also against the observers, which apply does not read.
    pub fn validate_proposal(&self, request: &Command, max_learners: u32) -> Result<(), KvError> {
        match request {
            Command::Add(member) if self.known(member.id) => {
                return Err(KvError::new(Code::AlreadyExists, "member ID already exist"));
            }
            Command::Add(member) => self.check_urls(member.id, &member.peer_ur_ls, true)?,
            Command::Update(r) if self.members.contains_key(&r.id) => {
                self.check_urls(r.id, &r.peer_ur_ls, true)?
            }
            Command::Promote(id) if self.observers.contains_key(id) => {
                return Err(KvError::new(
                    Code::FailedPrecondition,
                    "an observer cannot be promoted",
                ));
            }
            _ => {}
        }
        self.validate(request, max_learners)
    }

    /// Whether `id` names a member, an observer, or a removed member or observer.
    fn known(&self, id: u64) -> bool {
        self.members.contains_key(&id)
            || self.observers.contains_key(&id)
            || self.removed.contains(&id)
            || self.removed_observers.contains(&id)
    }

    /// The members and the observers as MemberList shows them. An observer is a learner there.
    pub fn listed(&self) -> Vec<&Member> {
        self.members
            .values()
            .chain(self.observers.values())
            .collect()
    }

    /// The stored observers row, or `None` while there were never observers.
    pub fn observers_row(&self) -> Option<Vec<u8>> {
        if self.observers.is_empty() && self.removed_observers.is_empty() {
            return None;
        }
        serde_json::to_vec(&ObserversRow {
            observers: self.observers.clone(),
            removed: self.removed_observers.clone(),
        })
        .ok()
    }

    /// Take the observers from their stored row.
    pub fn set_observers(&mut self, row: ObserversRow) {
        self.observers = row.observers;
        self.removed_observers = row.removed;
    }

    /// Check peer URLs: well formed and not used by another member, or also by another
    /// observer when `observers`.
    fn check_urls(&self, id: u64, urls: &[String], observers: bool) -> Result<(), KvError> {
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
                    .chain(self.observers.values().filter(|_| observers))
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
            Command::Publish { id, client_urls } => {
                let member = self.members.get_mut(id).unwrap();
                member.name = format!("node-{id}");
                member.client_ur_ls = client_urls.clone();
            }
            Command::AddObserver { member, .. } => {
                let mut member = member.clone();
                member.is_learner = true;
                self.observers.insert(member.id, member);
            }
            Command::RemoveObserver(id) => {
                self.observers.remove(id);
                self.removed_observers.insert(*id);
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
            // An observer change goes through the log as a configuration change of no node:
            // Raft then admits it only when no other configuration change is pending, so a
            // member add or update and an observer add cannot claim the same peer URL between
            // their checks and their apply. A new leader waits for the changes of its log too.
            Self::AddObserver { .. } | Self::RemoveObserver(_) => (0, ConfChangeType::AddNode),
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

    fn member(id: u64, port: u16) -> Member {
        Member {
            id,
            peer_ur_ls: vec![format!("http://127.0.0.1:{port}")],
            ..Default::default()
        }
    }

    fn three() -> Store {
        Store::initial(&(1..=3).map(|id| (id, format!("127.0.0.1:{id}"))).collect())
    }

    fn add(id: u64, port: u16, max: u32) -> Command {
        Command::AddObserver {
            member: member(id, port),
            max,
        }
    }

    /// The members row never holds observers: it is the same bytes with or without them, and
    /// rows of earlier builds decode. The observers have their own row.
    #[test]
    fn observers_stay_out_of_the_members_row() {
        let mut store = three();
        let row = serde_json::to_string(&store).unwrap();
        assert!(store.observers_row().is_none());
        store.apply(&add(9, 9, 1));
        assert_eq!(serde_json::to_string(&store).unwrap(), row);
        let decoded: Store = serde_json::from_str(&row).unwrap();
        assert!(decoded.observers.is_empty());
        let observers: ObserversRow =
            serde_json::from_slice(&store.observers_row().unwrap()).unwrap();
        assert_eq!(observers.observers.len(), 1);
        // An unknown field in the observers row is corrupt data, not something to skip.
        assert!(
            serde_json::from_str::<ObserversRow>(r#"{"observers":{},"removed":[],"other":1}"#)
                .is_err()
        );
    }

    /// An observer is listed as a learner but stays out of the Raft configuration.
    #[test]
    fn an_observer_is_listed_but_not_in_the_configuration() {
        let mut store = three();
        let before = store.conf();
        let request = add(9, 9, 1);
        store.validate(&request, DEFAULT_MAX_LEARNERS).unwrap();
        store.apply(&request);
        assert_eq!(store.conf(), before);
        let listed: Vec<_> = store
            .listed()
            .iter()
            .map(|m| (m.id, m.is_learner))
            .collect();
        assert_eq!(listed, [(1, false), (2, false), (3, false), (9, true)]);
    }

    #[test]
    fn observer_changes_are_checked() {
        let mut store = three();
        let code = |result: Result<(), KvError>| result.unwrap_err().code;
        // Off by default, and the cap is the proposer's.
        assert_eq!(
            code(store.validate(&add(9, 9, 0), DEFAULT_MAX_LEARNERS)),
            Code::FailedPrecondition as i32
        );
        store.apply(&add(9, 9, 1));
        assert_eq!(
            code(store.validate(&add(10, 10, 1), DEFAULT_MAX_LEARNERS)),
            Code::FailedPrecondition as i32
        );
        // An observer's ID and peer URLs are unique across members and observers.
        for request in [add(2, 10, 5), add(9, 10, 5), add(10, 9, 5), add(10, 1, 5)] {
            assert_eq!(
                code(store.validate(&request, DEFAULT_MAX_LEARNERS)),
                Code::AlreadyExists as i32,
                "{request:?}"
            );
        }
        assert_eq!(
            code(store.validate_proposal(&Command::Promote(9), DEFAULT_MAX_LEARNERS)),
            Code::FailedPrecondition as i32
        );
        assert_eq!(
            code(store.validate(&Command::RemoveObserver(2), DEFAULT_MAX_LEARNERS)),
            Code::NotFound as i32
        );
        // A removed observer's ID is never reused.
        store
            .validate(&Command::RemoveObserver(9), DEFAULT_MAX_LEARNERS)
            .unwrap();
        store.apply(&Command::RemoveObserver(9));
        assert!(store.observers.is_empty());
        assert_eq!(
            code(store.validate(&add(9, 11, 5), DEFAULT_MAX_LEARNERS)),
            Code::AlreadyExists as i32
        );
        assert_eq!(
            code(store.validate_proposal(&Command::Add(member(9, 12)), 5)),
            Code::AlreadyExists as i32
        );
    }

    /// Apply checks of member commands read only the members row, so a build without observers
    /// (which does not know them) and this build reach the same result for every member
    /// command. Only the leader's proposal check refuses a member at an observer's peer URL.
    #[test]
    fn member_commands_apply_the_same_with_or_without_observers() {
        let mut with = three();
        with.apply(&add(9, 9, 1));
        let without: Store = serde_json::from_slice(&serde_json::to_vec(&with).unwrap()).unwrap();
        let requests = [
            Command::Add(member(10, 9)),
            Command::Add(member(10, 10)),
            Command::Update(MemberUpdateRequest {
                id: 2,
                peer_ur_ls: vec!["http://127.0.0.1:9".into()],
            }),
            Command::Promote(9),
            Command::Remove(9),
        ];
        for request in &requests {
            assert_eq!(
                with.validate(request, 5).map_err(|e| e.code),
                without.validate(request, 5).map_err(|e| e.code),
                "{request:?}"
            );
        }
        assert_eq!(
            with.validate_proposal(&Command::Add(member(10, 9)), 5)
                .unwrap_err()
                .code,
            Code::AlreadyExists as i32
        );
    }
}
