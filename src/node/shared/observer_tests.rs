//! Observers end to end: an observer starts from a voter's checkpoint, tails the committed
//! entries, and serves linearizable reads through the leader's ReadIndex. Its Raft runs with a
//! local configuration that lists it as a learner, which the cluster never sees.

use super::tests::{channel, eventually, shared_config, status};
use super::*;
use crate::object::faults::FaultStore;
use crate::proto::etcdserverpb::{
    cluster_client::ClusterClient, kv_client::KvClient, maintenance_client::MaintenanceClient,
    MemberAddRequest, MemberListRequest, MemberRemoveRequest, MoveLeaderRequest, PutRequest,
    RangeRequest,
};
use crate::server::Server;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;

/// Shared voters that allow an observer, and the observer, which follows all of them.
struct Pool {
    voters: Vec<Server>,
    observer: Server,
    id: u64,
    _dir: tempfile::TempDir,
}

impl Pool {
    async fn start(voters: u64) -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir = tempfile::tempdir().unwrap();
        let mut peers: BTreeMap<u64, String> = (1..=voters)
            .map(|id| (id, crate::server::test_port()))
            .collect();
        let mut servers = vec![];
        for id in 1..=voters {
            let faults = Arc::new(FaultStore::new(store.clone()));
            let mut config = shared_config(&dir.path().join(id.to_string()), &faults);
            config.id = id;
            config.strict_reconfiguration = false;
            config.max_observers = 1;
            config.max_learners = 2;
            config.fault_controls = true;
            config.listen = peers[&id].parse().unwrap();
            config.peers = peers.clone();
            config.client_peers = peers.clone();
            servers.push(Server::start(config).await.unwrap());
        }
        for server in &servers {
            server.wait_ready(Duration::from_secs(20)).await.unwrap();
        }
        let leader = leader(&servers).await;
        // The members have a base once the leader published a checkpoint.
        eventually("the first checkpoint", async || {
            let status = status(&servers[leader as usize - 1]).await;
            status["shared_state"]["applied_view_checkpoints"].as_u64() > Some(0)
        })
        .await;
        let address = crate::server::test_port();
        let url = format!(
            "http://{}/members/observers",
            servers[leader as usize - 1].client_addr()
        );
        let added: Value = reqwest::Client::new()
            .post(url)
            .json(&serde_json::json!({ "peer_urls": [format!("http://{address}")] }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let id = added["result"]["Ok"]["member"]["id"]
            .as_u64()
            .unwrap_or_else(|| panic!("{added}"));
        let upstreams: Vec<String> = peers.values().map(|a| format!("http://{a}")).collect();
        peers.insert(id, address);
        let faults = Arc::new(FaultStore::new(store.clone()));
        let mut config = shared_config(&dir.path().join("observer"), &faults);
        config.strict_reconfiguration = false;
        config.id = id;
        config.listen = peers[&id].parse().unwrap();
        config.peers = peers.clone();
        config.client_peers = peers;
        config.join = true;
        config.observe_from = Some(upstreams.join(","));
        let observer = Server::start(config).await.unwrap();
        Self {
            voters: servers,
            observer,
            id,
            _dir: dir,
        }
    }

    fn voter(&self, id: u64) -> &Server {
        &self.voters[id as usize - 1]
    }

    async fn leading(&self) -> Option<u64> {
        leading(&self.voters).await
    }

    async fn leader(&self) -> u64 {
        leader(&self.voters).await
    }

    /// Put through the leader, retrying while leadership moves.
    async fn put(&self, key: &str, value: &str) {
        eventually("a Put", async || {
            let leader = self.leader().await;
            KvClient::new(channel(self.voter(leader)).await)
                .put(PutRequest {
                    key: key.into(),
                    value: value.into(),
                    ..Default::default()
                })
                .await
                .is_ok()
        })
        .await;
    }

    /// A linearizable Range of `key` on the observer.
    async fn read(&self, key: &str) -> Result<Option<Vec<u8>>, tonic::Status> {
        let mut request = tonic::Request::new(RangeRequest {
            key: key.into(),
            ..Default::default()
        });
        request.set_timeout(Duration::from_secs(10));
        let reply = KvClient::new(channel(&self.observer).await)
            .range(request)
            .await?
            .into_inner();
        Ok(reply.kvs.first().map(|kv| kv.value.clone()))
    }

    /// Write `rounds` values of `key`; after each Put returns, a linearizable read on the
    /// observer must return that value. A read may fail (the observer then has no proof yet),
    /// and is retried, but it must never return an earlier value.
    async fn check_reads(&self, key: &str, rounds: usize) {
        for n in 0..rounds {
            let value = format!("{key}-{n}");
            self.put(key, &value).await;
            let mut seen = None;
            eventually("a linearizable read on the observer", async || {
                match self.read(key).await {
                    Ok(read) => {
                        seen = Some(read);
                        true
                    }
                    Err(_) => false,
                }
            })
            .await;
            assert_eq!(
                seen.unwrap(),
                Some(value.clone().into_bytes()),
                "a linearizable read missed the Put before it"
            );
        }
    }

    /// The observer is never in a voter's Raft configuration, and its own Raft never leaves the
    /// follower role.
    async fn assert_outside(&self) {
        for server in &self.voters {
            let status = status(server).await;
            let conf = format!("{}", status["raft"]["conf_state"]);
            assert!(!conf.contains(&self.id.to_string()), "{conf}");
        }
        let status = status(&self.observer).await;
        assert_eq!(status["role"], "Follower", "{status}");
    }

    async fn shutdown(self) {
        self.observer.shutdown().await.unwrap();
        for server in self.voters {
            server.shutdown().await.unwrap();
        }
    }
}

/// The voter that reports itself as the leader.
async fn leading(voters: &[Server]) -> Option<u64> {
    for (n, server) in voters.iter().enumerate() {
        if status(server).await["role"] == "Leader" {
            return Some(n as u64 + 1);
        }
    }
    None
}

async fn leader(voters: &[Server]) -> u64 {
    let mut leader = None;
    eventually("a leader", async || {
        leader = leading(voters).await;
        leader.is_some()
    })
    .await;
    leader.unwrap()
}

/// An observer serves a linearizable read of each write acknowledged before it, stays out of
/// the voter's Raft configuration, and is listed as a learner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_serves_linearizable_reads() {
    let pool = Pool::start(1).await;
    pool.check_reads("k", 20).await;
    let members = ClusterClient::new(channel(pool.voter(1)).await)
        .member_list(MemberListRequest::default())
        .await
        .unwrap()
        .into_inner()
        .members;
    assert!(members.iter().any(|m| m.id == pool.id && m.is_learner));
    pool.assert_outside().await;
    pool.shutdown().await;
}

/// The observer's local configuration lists it as a learner, but nothing it sends reaches the
/// cluster's Raft: no voter receives a peer frame from it, so it cannot vote, append, change the
/// configuration, or send a snapshot. Its own Raft stays a follower.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_sends_no_raft_message() {
    let pool = Pool::start(3).await;
    pool.check_reads("k", 10).await;
    // Let ticks pass: an observer that could campaign would do so after an election timeout.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let observer = format!("From=\"{:x}\"", pool.id);
    for server in &pool.voters {
        let url = format!("http://{}/metrics", server.client_addr());
        let metrics = reqwest::get(url).await.unwrap().text().await.unwrap();
        let received: Vec<_> = metrics
            .lines()
            .filter(|line| line.starts_with("etcd_network_peer_received_bytes_total"))
            .collect();
        // The metric names peers by hexadecimal ID; the other voters appear.
        assert!(received.len() >= 2, "{received:?}");
        assert!(
            !received.iter().any(|line| line.contains(&observer)),
            "{received:?}"
        );
    }
    pool.assert_outside().await;
    pool.shutdown().await;
}

/// Real configuration changes reach the observer through the tail: a learner add, its removal,
/// and leader transfers. The observer applies them, keeps its own role, and keeps serving
/// linearizable reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configuration_changes_in_the_tail_keep_the_observer_outside() {
    let pool = Pool::start(3).await;
    pool.check_reads("a", 5).await;
    let leader = pool.leader().await;
    let mut cluster = ClusterClient::new(channel(pool.voter(leader)).await);
    let added = cluster
        .member_add(MemberAddRequest {
            peer_ur_ls: vec![format!("http://{}", crate::server::test_port())],
            is_learner: true,
        })
        .await
        .unwrap()
        .into_inner()
        .member
        .unwrap();
    pool.check_reads("b", 5).await;
    cluster
        .member_remove(MemberRemoveRequest { id: added.id })
        .await
        .unwrap();
    pool.check_reads("c", 5).await;
    for _ in 0..2 {
        let leader = pool.leader().await;
        let target = 1 + leader % 3;
        let _ = MaintenanceClient::new(channel(pool.voter(leader)).await)
            .move_leader(MoveLeaderRequest { target_id: target })
            .await;
        eventually("the new leader", async || {
            pool.leading().await == Some(target)
        })
        .await;
        pool.check_reads("d", 5).await;
    }
    pool.assert_outside().await;
    pool.shutdown().await;
}

/// A leader cut off from the other voters still answers the observer's HTTP requests, but it
/// cannot complete a ReadIndex round, so it never proves a read: the observer's reads fail
/// until it reaches the new leader, and then return the new leader's writes, never older ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deposed_leader_cannot_answer_an_observer_read() {
    let pool = Pool::start(3).await;
    pool.check_reads("k", 3).await;
    let old = pool.leader().await;
    let others: Vec<u64> = (1..=3).filter(|&id| id != old).collect();
    let partition = async |server: &Server, blocked: &[u64]| {
        let url = format!("http://{}/debug/partition", server.client_addr());
        reqwest::Client::new()
            .post(url)
            .json(&serde_json::json!({ "blocked": blocked }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    };
    partition(pool.voter(old), &others).await;
    for &id in &others {
        partition(pool.voter(id), &[old]).await;
    }
    // Ask the cut-off leader directly, as the observer would. Its round cannot reach a quorum,
    // so it proves nothing, whether it still believes it leads or has stepped down.
    for _ in 0..3 {
        let mut request = raft::eraftpb::Message {
            from: pool.id,
            to: old,
            entries: vec![raft::eraftpb::Entry {
                data: b"direct".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        request.set_msg_type(raft::eraftpb::MessageType::MsgReadIndex);
        let url = format!(
            "http://{}{}",
            pool.voter(old).client_addr(),
            crate::observer::READ_INDEX_ROUTE
        );
        let store = status(pool.voter(old)).await["shared_state"]["store_id"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_default();
        let response = reqwest::Client::new()
            .post(url)
            .header(crate::peer::CLUSTER, &pool.voter(old).config().cluster_id)
            .header(crate::peer::STORE, store)
            .body(prost::Message::encode_to_vec(&request))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "a cut-off leader answered a ReadIndex"
        );
    }
    let mut new = None;
    eventually("a new leader among the others", async || {
        for &id in &others {
            if status(pool.voter(id)).await["role"] == "Leader" {
                new = Some(id);
                return true;
            }
        }
        false
    })
    .await;
    let new = new.unwrap();
    // Writes through the new leader; the old leader's state stops at "k-2".
    for n in 0..5 {
        let value = format!("new-{n}");
        let mut kv = KvClient::new(channel(pool.voter(new)).await);
        eventually("a Put on the new leader", async || {
            kv.put(PutRequest {
                key: "k".into(),
                value: value.clone().into(),
                ..Default::default()
            })
            .await
            .is_ok()
        })
        .await;
        let mut seen = None;
        eventually(
            "an observer read after the leader change",
            async || match pool.read("k").await {
                Ok(read) => {
                    seen = Some(read);
                    true
                }
                Err(_) => false,
            },
        )
        .await;
        assert_eq!(seen.unwrap(), Some(value.into_bytes()), "a stale read");
    }
    partition(pool.voter(old), &[]).await;
    for &id in &others {
        partition(pool.voter(id), &[]).await;
    }
    pool.check_reads("k", 3).await;
    pool.assert_outside().await;
    pool.shutdown().await;
}
