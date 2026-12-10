//! The first Raft state that a host sees comes from the recovered Raft state, not from the
//! first pass of the Raft loop.

use super::*;
use crate::proto::etcdserverpb::{
    cluster_client::ClusterClient, kv_client::KvClient, MemberAddRequest, PutRequest,
};

/// A member on `store`, with its Raft loop held while `hold` is true.
fn held(
    dir: &std::path::Path,
    store: &std::sync::Arc<dyn slatedb::object_store::ObjectStore>,
    hold: &watch::Sender<bool>,
) -> ServerConfig {
    let mut config = ServerConfig::single_node(
        dir,
        crate::object::Config::Test(store.clone(), "root".into()),
    );
    config.hold_raft_loop = Some(hold.subscribe());
    config
}

async fn put(server: &Server, key: &str) {
    KvClient::connect(server.client_url())
        .await
        .unwrap()
        .put(PutRequest {
            key: key.into(),
            value: b"value".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
}

/// A restarted member shows its recovered term and applied index before its Raft loop runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_member_starts_with_its_recovered_term() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::object::test_store(dir.path());
    let (hold, _) = watch::channel(false);
    let server = Server::start(held(&dir.path().join("1"), &store, &hold))
        .await
        .unwrap();
    server.wait_ready(Duration::from_secs(15)).await.unwrap();
    for key in ["a", "b", "c"] {
        put(&server, key).await;
    }
    let before = *server.raft_state().borrow();
    assert!(
        before.is_leader && before.term > 0 && before.applied_index > 0,
        "{before:?}"
    );
    let config = server.config().clone();
    server.shutdown().await.unwrap();

    hold.send_replace(true);
    let server = Server::start(config).await.unwrap();
    let mut receiver = server.raft_state();
    let first = *receiver.borrow_and_update();
    assert_eq!(first.id, 1);
    assert_eq!(first.term, before.term, "{first:?}");
    assert!(first.applied_index > 0, "{first:?}");
    assert!(first.applied_index <= before.applied_index, "{first:?}");
    assert_eq!(
        (first.leader_id, first.is_leader, first.is_learner),
        (0, false, false)
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !receiver.has_changed().unwrap(),
        "the held loop published a value"
    );
    hold.send_replace(false);
    let leading = tokio::time::timeout(
        Duration::from_secs(15),
        receiver.wait_for(|state| state.is_leader),
    )
    .await
    .unwrap()
    .unwrap()
    .to_owned();
    assert!(leading.term > before.term, "{leading:?}");
    server.shutdown().await.unwrap();
}

/// A joining learner shows `is_learner` before its Raft loop runs, and never leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_learner_starts_as_a_learner() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::object::test_store(dir.path());
    let (hold, _) = watch::channel(false);
    let voter = Server::start(held(&dir.path().join("1"), &store, &hold))
        .await
        .unwrap();
    voter.wait_ready(Duration::from_secs(15)).await.unwrap();
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reserved.local_addr().unwrap();
    let added = ClusterClient::connect(voter.client_url())
        .await
        .unwrap()
        .member_add(MemberAddRequest {
            peer_ur_ls: vec![format!("http://{address}")],
            is_learner: true,
        })
        .await
        .unwrap()
        .into_inner();
    let id = added.member.unwrap().id;

    hold.send_replace(true);
    let mut config = voter.config().clone();
    config.id = id;
    config.dir = dir.path().join("2");
    config.listen = address;
    config.peers.insert(id, address.to_string());
    config.client_peers.insert(id, address.to_string());
    config.join = true;
    config.hold_raft_loop = Some(hold.subscribe());
    drop(reserved);
    let learner = Server::start(config).await.unwrap();
    let mut receiver = learner.raft_state();
    let first = *receiver.borrow_and_update();
    assert_eq!(first.id, id);
    assert!(first.is_learner && !first.is_leader, "{first:?}");
    assert_eq!(first.leader_id, 0);
    hold.send_replace(false);
    let joined = tokio::time::timeout(
        Duration::from_secs(15),
        receiver.wait_for(|state| state.leader_id == 1 && state.applied_index > 0),
    )
    .await
    .unwrap()
    .unwrap()
    .to_owned();
    assert!(joined.is_learner && !joined.is_leader, "{joined:?}");
    learner.shutdown().await.unwrap();
    voter.shutdown().await.unwrap();
}
