//! An observer follows a shared voter end to end: it starts from the voter's snapshot record,
//! tails the committed entries, and serves linearizable reads through the leader's ReadIndex.

use super::tests::{channel, eventually, shared_config};
use super::*;
use crate::object::faults::FaultStore;
use crate::proto::etcdserverpb::{
    cluster_client::ClusterClient, kv_client::KvClient, MemberListRequest, PutRequest, RangeRequest,
};
use crate::server::Server;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;

/// One shared voter that allows an observer, and the observer.
struct Pair {
    voter: Server,
    observer: Server,
    id: u64,
    _dir: tempfile::TempDir,
}

impl Pair {
    async fn start() -> Self {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir = tempfile::tempdir().unwrap();
        let mut peers = BTreeMap::from([(1, crate::server::test_port())]);
        let faults = Arc::new(FaultStore::new(store.clone()));
        let mut config = shared_config(&dir.path().join("1"), &faults);
        config.strict_reconfiguration = false;
        config.max_observers = 1;
        config.listen = peers[&1].parse().unwrap();
        config.peers = peers.clone();
        config.client_peers = peers.clone();
        let voter = Server::start(config).await.unwrap();
        voter.wait_ready(Duration::from_secs(20)).await.unwrap();
        // The voter has a snapshot record once it published a checkpoint.
        eventually("the first checkpoint", async || {
            let status = super::tests::status(&voter).await;
            status["shared_state"]["applied_view_checkpoints"].as_u64() > Some(0)
        })
        .await;
        let address = crate::server::test_port();
        let url = format!("http://{}/members/observers", voter.client_addr());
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
        peers.insert(id, address);
        let faults = Arc::new(FaultStore::new(store.clone()));
        let mut config = shared_config(&dir.path().join("observer"), &faults);
        config.strict_reconfiguration = false;
        config.id = id;
        config.listen = peers[&id].parse().unwrap();
        config.peers = peers.clone();
        config.client_peers = peers.clone();
        config.join = true;
        config.observe_from = Some(format!("http://{}", peers[&1]));
        let observer = Server::start(config).await.unwrap();
        Self {
            voter,
            observer,
            id,
            _dir: dir,
        }
    }

    async fn put(&self, key: &str, value: &str) {
        KvClient::new(channel(&self.voter).await)
            .put(PutRequest {
                key: key.into(),
                value: value.into(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    /// A Range of `key` on the observer.
    async fn get(&self, key: &str, serializable: bool) -> Result<Option<Vec<u8>>, tonic::Status> {
        let reply = KvClient::new(channel(&self.observer).await)
            .range(RangeRequest {
                key: key.into(),
                serializable,
                ..Default::default()
            })
            .await?
            .into_inner();
        Ok(reply.kvs.first().map(|kv| kv.value.clone()))
    }

    async fn shutdown(self) {
        self.observer.shutdown().await.unwrap();
        self.voter.shutdown().await.unwrap();
    }
}

/// An observer serves a linearizable read of each write acknowledged before it, stays out of
/// the voter's Raft configuration, and is listed as a learner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_serves_linearizable_reads() {
    let pair = Pair::start().await;
    pair.put("k0", "v0").await;
    eventually("the observer catches up", async || {
        pair.get("k0", false).await.ok().flatten() == Some(b"v0".to_vec())
    })
    .await;
    // Each read starts after the Put returned, so it must see it.
    for n in 1..=20 {
        let value = format!("v{n}");
        pair.put("k", &value).await;
        let read = pair.get("k", false).await.unwrap();
        assert_eq!(read, Some(value.into_bytes()), "read {n} missed its write");
    }
    let members = ClusterClient::new(channel(&pair.voter).await)
        .member_list(MemberListRequest::default())
        .await
        .unwrap()
        .into_inner()
        .members;
    let observer = members.iter().find(|m| m.id == pair.id).unwrap();
    assert!(observer.is_learner);
    let status = super::tests::status(&pair.voter).await;
    let conf = format!("{}", status["raft"]["conf_state"]);
    assert!(!conf.contains(&pair.id.to_string()), "{conf}");
    pair.shutdown().await;
}
