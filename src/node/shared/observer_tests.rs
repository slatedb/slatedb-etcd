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
    /// The observer's configuration, to start it again.
    observer_config: crate::server::ServerConfig,
    /// The observer's view of the object store.
    observer_faults: Arc<FaultStore>,
    id: u64,
    _dir: tempfile::TempDir,
}

impl Pool {
    async fn start(voters: u64) -> Self {
        Self::start_with(voters, |_| {}).await
    }

    /// Start with `tweak` applied to each voter's configuration.
    async fn start_with(voters: u64, tweak: impl Fn(&mut crate::server::ServerConfig)) -> Self {
        Self::start_full(voters, tweak, |_| {}).await
    }

    /// Start with `tweak` applied to each voter's configuration and `observe` to the observer's.
    async fn start_full(
        voters: u64,
        tweak: impl Fn(&mut crate::server::ServerConfig),
        observe: impl FnOnce(&mut crate::server::ServerConfig),
    ) -> Self {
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
            tweak(&mut config);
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
        observe(&mut config);
        let observer = Server::start(config.clone()).await.unwrap();
        Self {
            voters: servers,
            observer,
            observer_config: config,
            observer_faults: faults,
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

    /// Stop the observer, run `meanwhile`, and start it again on its data directory.
    async fn restart_observer(&mut self, meanwhile: impl AsyncFnOnce(&Self)) {
        let config = self.observer_config.clone();
        let stopped = std::mem::replace(
            &mut self.observer,
            // A placeholder that `meanwhile` must not use.
            Server::start(crate::server::ServerConfig::single_node(
                self._dir.path().join("placeholder"),
                crate::object::Config::Test(
                    Arc::new(FaultStore::new(Arc::new(InMemory::new()))),
                    "placeholder".into(),
                ),
            ))
            .await
            .unwrap(),
        );
        stopped.shutdown().await.unwrap();
        meanwhile(self).await;
        let placeholder =
            std::mem::replace(&mut self.observer, Server::start(config).await.unwrap());
        placeholder.shutdown().await.unwrap();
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
    // etcdctl endpoint status agrees with MemberList.
    let status = MaintenanceClient::new(channel(&pool.observer).await)
        .status(crate::proto::etcdserverpb::StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(status.is_learner);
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

/// A restarted observer keeps serving linearizable reads, also after writes beyond its
/// upstreams' tail while it was down (it opens the newest checkpoint at start).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_observer_catches_up() {
    let mut pool = Pool::start_with(3, |config| config.observer_tail_bytes = 4096).await;
    pool.check_reads("k", 3).await;
    // A restart on an idle cluster: the first operation is a linearizable read, with no write to
    // teach the observer the leader through new entries.
    pool.restart_observer(async |_| {}).await;
    let mut seen = None;
    eventually("a read after an idle restart", async || {
        seen = pool.read("k").await.ok();
        seen.is_some()
    })
    .await;
    assert_eq!(seen.unwrap(), Some(b"k-2".to_vec()));
    pool.check_reads("k", 3).await;
    pool.restart_observer(async |pool| {
        for n in 0..200 {
            pool.put(&format!("fill-{n}"), &"x".repeat(100)).await;
        }
    })
    .await;
    pool.check_reads("k", 5).await;
    assert_eq!(
        pool.read("fill-199").await.unwrap(),
        Some("x".repeat(100).into_bytes())
    );
    pool.assert_outside().await;
    pool.shutdown().await;
}

/// A running observer that falls further behind than its upstreams keep (a paused tail and a
/// 4 KiB tail on the voters) gets 410 for its next entry, installs a newer checkpoint record
/// without copying data, and then serves linearizable reads of the newest writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_behind_the_tail_starts_again_from_a_checkpoint() {
    let pool = Pool::start_with(3, |config| config.observer_tail_bytes = 4096).await;
    pool.check_reads("k", 3).await;
    let installed = status(&pool.observer).await["installed_snapshots"].as_u64();
    let paused = pool.observer_config.observer_paused.clone();
    paused.store(true, std::sync::atomic::Ordering::Relaxed);
    for n in 0..200 {
        pool.put(&format!("fill-{n}"), &"x".repeat(100)).await;
    }
    paused.store(false, std::sync::atomic::Ordering::Relaxed);
    pool.check_reads("k", 5).await;
    let after = status(&pool.observer).await["installed_snapshots"].as_u64();
    assert!(after > installed, "{installed:?} -> {after:?}");
    assert_eq!(
        pool.read("fill-199").await.unwrap(),
        Some("x".repeat(100).into_bytes())
    );
    pool.assert_outside().await;
    pool.shutdown().await;
}

/// While the observer cannot read the object store, its reads fail or return the newest write;
/// after the store recovers it catches up and serves linearizable reads again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_recovers_from_an_object_store_outage() {
    let pool = Pool::start(3).await;
    pool.check_reads("k", 3).await;
    pool.observer_faults.set(crate::object::faults::FAIL_GET);
    for n in 0..20 {
        let value = format!("outage-{n}");
        pool.put("k", &value).await;
        if let Ok(read) = pool.read("k").await {
            assert_eq!(
                read,
                Some(value.into_bytes()),
                "a stale read during the outage"
            );
        }
    }
    pool.observer_faults.set(0);
    pool.check_reads("k", 5).await;
    pool.assert_outside().await;
    pool.shutdown().await;
}

/// An observer's configuration is checked before storage opens: it needs --join, at least one
/// upstream, and upstream URLs that pass the same checks as peer URLs. A voter's data directory
/// cannot start as an observer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_configuration_is_checked() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let dir = tempfile::tempdir().unwrap();
    let faults = Arc::new(FaultStore::new(store.clone()));
    let config = shared_config(&dir.path().join("1"), &faults);
    let observer = |join: bool, upstreams: &str| {
        let mut config = config.clone();
        config.join = join;
        config.observe_from = Some(upstreams.into());
        config
    };
    // Each refused start must leave the data directory untouched.
    for (join, upstreams) in [
        (false, "http://127.0.0.1:1"),
        (true, ","),
        (true, "http://10.1.2.3:2380"),
        (true, "not a url"),
    ] {
        let error = Server::start(observer(join, upstreams))
            .await
            .err()
            .unwrap_or_else(|| panic!("{join} {upstreams}: an observer started"));
        eprintln!("refused {join} {upstreams}: {error:#}");
        assert!(
            !dir.path().join("1").exists(),
            "{join} {upstreams}: the refused start opened storage"
        );
    }
    // A voter's directory: the member is in the cluster's configuration.
    let voter = Server::start(config.clone()).await.unwrap();
    voter.wait_ready(Duration::from_secs(20)).await.unwrap();
    voter.shutdown().await.unwrap();
    let error = Server::start(observer(true, "http://127.0.0.1:1"))
        .await
        .err()
        .expect("a voter's directory started as an observer");
    // The log identity or the membership check refuses it, before the member serves anything.
    let error = format!("{error:#}");
    assert!(
        error.contains("cannot run as an observer") || error.contains("another format"),
        "{error}"
    );
}

/// MemberRemove of an observer stops it: after the removal, a write on the voters never reaches
/// a read on the observer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_observer_stops_serving() {
    let pool = Pool::start(3).await;
    pool.check_reads("k", 3).await;
    let leader = pool.leader().await;
    ClusterClient::new(channel(pool.voter(leader)).await)
        .member_remove(MemberRemoveRequest { id: pool.id })
        .await
        .unwrap();
    pool.put("k", "after-removal").await;
    for _ in 0..20 {
        let mut request = tonic::Request::new(RangeRequest {
            key: "k".into(),
            serializable: true,
            ..Default::default()
        });
        request.set_timeout(Duration::from_secs(2));
        let read = match tonic::transport::Endpoint::from_shared(pool.observer.client_url())
            .unwrap()
            .connect()
            .await
        {
            Ok(channel) => KvClient::new(channel).range(request).await.ok(),
            Err(_) => None,
        };
        let value = read.and_then(|r| r.into_inner().kvs.first().map(|kv| kv.value.clone()));
        assert_ne!(
            value,
            Some(b"after-removal".to_vec()),
            "a removed observer served"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // The observer stopped with an error that names the removal.
    let stopped = pool.observer.shutdown().await.unwrap_err();
    assert!(
        format!("{stopped:#}").contains("was removed"),
        "{stopped:#}"
    );
    for server in pool.voters {
        server.shutdown().await.unwrap();
    }
}

/// The first upstream does not answer; the observer moves to the next and serves reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_moves_past_a_dead_upstream() {
    let dead = crate::server::test_port();
    let pool = Pool::start_full(
        3,
        |_| {},
        |config| {
            let upstreams = config.observe_from.take().unwrap();
            config.observe_from = Some(format!("http://{dead},{upstreams}"));
        },
    )
    .await;
    pool.check_reads("k", 5).await;
    pool.shutdown().await;
}

/// A backlog of many small Puts drains into an observer with a low pending log quota: each
/// tail reply fits a part of that quota.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backlog_drains_into_a_low_quota_observer() {
    let pool = Pool::start_full(
        3,
        |_| {},
        |config| config.log_memory.pending_bytes = 9 << 20,
    )
    .await;
    pool.check_reads("k", 2).await;
    let paused = pool.observer_config.observer_paused.clone();
    paused.store(true, std::sync::atomic::Ordering::Relaxed);
    let leader = pool.leader().await;
    let mut kv = KvClient::new(channel(pool.voter(leader)).await);
    for n in 0..3000 {
        kv.put(PutRequest {
            key: format!("small-{n}").into(),
            value: b"v".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    }
    paused.store(false, std::sync::atomic::Ordering::Relaxed);
    pool.check_reads("k", 2).await;
    assert_eq!(pool.read("small-2999").await.unwrap(), Some(b"v".to_vec()));
    pool.shutdown().await;
}

/// The leader takes only a short ReadIndex context, and a short request body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_read_index_route_takes_only_short_requests() {
    let pool = Pool::start(1).await;
    pool.check_reads("k", 1).await;
    let leader = pool.voter(1);
    let store = status(leader).await["shared_state"]["store_id"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_default();
    let post = async |context: Vec<u8>| {
        let mut request = raft::eraftpb::Message {
            from: pool.id,
            to: 1,
            entries: vec![raft::eraftpb::Entry {
                data: context,
                ..Default::default()
            }],
            ..Default::default()
        };
        request.set_msg_type(raft::eraftpb::MessageType::MsgReadIndex);
        reqwest::Client::new()
            .post(format!(
                "http://{}{}",
                leader.client_addr(),
                crate::observer::READ_INDEX_ROUTE
            ))
            .header(crate::peer::CLUSTER, &leader.config().cluster_id)
            .header(crate::peer::STORE, store.clone())
            .body(prost::Message::encode_to_vec(&request))
            .send()
            .await
            .unwrap()
            .status()
    };
    assert_eq!(post(vec![1; 24]).await, reqwest::StatusCode::OK);
    assert_eq!(
        post(vec![1; 1000]).await,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        post(vec![1; 8000]).await,
        reqwest::StatusCode::PAYLOAD_TOO_LARGE
    );
    pool.shutdown().await;
}

/// GET a tail page from `server` as observer `id`; return the status.
async fn tail_as(server: &Server, id: u64) -> reqwest::StatusCode {
    let store = status(server).await["shared_state"]["store_id"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_default();
    reqwest::Client::new()
        .get(format!(
            "http://{}{}?from=1",
            server.client_addr(),
            crate::node::TAIL_ROUTE
        ))
        .header(crate::peer::CLUSTER, &server.config().cluster_id)
        .header(crate::peer::STORE, store)
        .header(crate::observer::OBSERVER_HEADER, id.to_string())
        .send()
        .await
        .unwrap()
        .status()
}

/// A member serves its tail only to registered observers: an unused ID gets 403 and a voter's
/// ID 409. An observer process with a voter's ID stops with an error instead of running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_registered_observers_get_data() {
    let pool = Pool::start(3).await;
    pool.check_reads("k", 2).await;
    let voter = pool.voter(1);
    assert_ne!(
        tail_as(voter, pool.id).await,
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(tail_as(voter, 12345).await, reqwest::StatusCode::FORBIDDEN);
    assert_eq!(tail_as(voter, 2).await, reqwest::StatusCode::CONFLICT);
    // A process with an unregistered ID gets no data and serves no client: a read on it never
    // succeeds, not even an empty serializable one.
    let dir = tempfile::tempdir().unwrap();
    let mut config = pool.observer_config.clone();
    config.dir = dir.path().join("unregistered");
    config.id = 4242;
    // A separate peer listener: it carries the same KV and Watch services.
    let (client, peer) = (crate::server::test_port(), crate::server::test_port());
    config.listen = client.parse().unwrap();
    config.peer_listen = Some(peer.parse().unwrap());
    config.peers.insert(4242, peer.clone());
    config.client_peers.insert(4242, client.clone());
    let unregistered = Server::start(config).await.unwrap();
    for _ in 0..5 {
        for address in [&client, &peer] {
            let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
                .unwrap()
                .connect_timeout(Duration::from_millis(500))
                .timeout(Duration::from_millis(500));
            let read = match endpoint.connect().await {
                Ok(channel) => KvClient::new(channel)
                    .range(RangeRequest {
                        key: "k".into(),
                        serializable: true,
                        ..Default::default()
                    })
                    .await
                    .is_ok(),
                Err(_) => false,
            };
            assert!(!read, "an unregistered observer served a read on {address}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    unregistered.shutdown().await.unwrap();
    // A fresh directory that uses voter 2's ID as an observer ID stops at its first request.
    let dir = tempfile::tempdir().unwrap();
    let mut config = pool.observer_config.clone();
    config.dir = dir.path().join("impostor");
    config.id = 2;
    let address = crate::server::test_port();
    config.listen = address.parse().unwrap();
    config.peers.insert(2, address.clone());
    config.client_peers.insert(2, address);
    let impostor = Server::start(config).await.unwrap();
    let mut stopped = None;
    eventually("the impostor stops", async || {
        if impostor.client_addr().port() == 0 {
            return true;
        }
        stopped = Some(
            KvClient::new(
                match tonic::transport::Endpoint::from_shared(impostor.client_url())
                    .unwrap()
                    .connect()
                    .await
                {
                    Ok(channel) => channel,
                    Err(_) => return true,
                },
            )
            .range(RangeRequest {
                key: "k".into(),
                serializable: true,
                ..Default::default()
            })
            .await
            .is_err(),
        );
        stopped == Some(true)
    })
    .await;
    let error = impostor.shutdown().await.unwrap_err();
    assert!(
        format!("{error:#}").contains("cannot run as an observer"),
        "{error:#}"
    );
    pool.shutdown().await;
}

/// A slow observer whose apply lags behind a backlog larger than its whole pending log quota
/// waits for apply instead of failing, and the same process then catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_observer_waits_for_its_log_quota() {
    let pool = Pool::start_full(
        3,
        |_| {},
        |config| {
            config.log_memory.pending_bytes = 9 << 20;
            config.fault_controls = true;
        },
    )
    .await;
    pool.check_reads("k", 2).await;
    let delay = async |delay_ms: u64| {
        reqwest::Client::new()
            .post(format!(
                "http://{}/debug/apply-delay",
                pool.observer.client_addr()
            ))
            .json(&serde_json::json!({ "delay_ms": delay_ms }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    };
    delay(5000).await;
    let leader = pool.leader().await;
    let mut kv = KvClient::new(channel(pool.voter(leader)).await);
    // About 12 MiB of 4 KiB values: more than the observer's whole 9 MiB pending quota.
    for n in 0..3000 {
        kv.put(PutRequest {
            key: format!("big-{n}").into(),
            value: vec![b'x'; 4096],
            ..Default::default()
        })
        .await
        .unwrap();
    }
    delay(0).await;
    pool.check_reads("k", 2).await;
    assert_eq!(pool.read("big-2999").await.unwrap(), Some(vec![b'x'; 4096]));
    pool.shutdown().await;
}

/// A Watch on an observer never delivers a write that follows the observer's removal, also when
/// the removal and the write reach it together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_observer_delivers_no_later_watch_event() {
    use crate::proto::etcdserverpb::{
        watch_client::WatchClient, watch_request, WatchCreateRequest, WatchRequest,
    };
    let pool = Pool::start(3).await;
    pool.check_reads("w", 2).await;
    let (requests, receiver) = tokio::sync::mpsc::channel(4);
    requests
        .send(WatchRequest {
            request_union: Some(watch_request::RequestUnion::CreateRequest(
                WatchCreateRequest {
                    key: b"w".to_vec(),
                    ..Default::default()
                },
            )),
        })
        .await
        .unwrap();
    let mut events = WatchClient::new(channel(&pool.observer).await)
        .watch(tokio_stream::wrappers::ReceiverStream::new(receiver))
        .await
        .unwrap()
        .into_inner();
    // The created response.
    events.message().await.unwrap().unwrap();
    // The removal and the write apply on the voters while the observer is paused.
    let paused = pool.observer_config.observer_paused.clone();
    paused.store(true, std::sync::atomic::Ordering::Relaxed);
    // Wait until the observer saw the pause with no tail request outstanding, so no long poll
    // admitted earlier can deliver the removal to it.
    let seen = pool.observer_config.observer_pause_seen.clone();
    seen.store(false, std::sync::atomic::Ordering::Relaxed);
    eventually("the observer paused", async || {
        seen.load(std::sync::atomic::Ordering::Relaxed)
    })
    .await;
    let leader = pool.leader().await;
    ClusterClient::new(channel(pool.voter(leader)).await)
        .member_remove(MemberRemoveRequest { id: pool.id })
        .await
        .unwrap();
    pool.put("w", "after-removal").await;
    // Every upstream applied the removal before the observer asks again: it learns it from
    // them (409), not from its own log.
    for voter in &pool.voters {
        eventually("the removal on every voter", async || {
            tail_as(voter, pool.id).await == reqwest::StatusCode::CONFLICT
        })
        .await;
    }
    paused.store(false, std::sync::atomic::Ordering::Relaxed);
    // The Watch ends without the write, and the server exits with the removal.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match tokio::time::timeout_at(deadline, events.message()).await {
            Ok(Ok(Some(message))) => {
                for event in message.events {
                    let value = event.kv.map(|kv| kv.value).unwrap_or_default();
                    assert_ne!(
                        value,
                        b"after-removal".to_vec(),
                        "a removed observer delivered"
                    );
                }
            }
            Ok(_) => break,
            Err(_) => panic!("the Watch of a removed observer stayed open"),
        }
    }
    let stopped = pool.observer.shutdown().await.unwrap_err();
    assert!(format!("{stopped:#}").contains("removed"), "{stopped:#}");
    for server in pool.voters {
        server.shutdown().await.unwrap();
    }
}
