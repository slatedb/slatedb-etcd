//! The Lock and Election services of a member, and a host service that replaces one.

use super::*;
use crate::proto::etcdserverpb::{kv_client::KvClient, RangeRequest, ResponseHeader};
use crate::proto::v3electionpb::{election_client::ElectionClient, LeaderRequest};
use crate::proto::v3lockpb::{
    lock_client::LockClient,
    lock_server::{Lock, LockServer},
    LockRequest, LockResponse, UnlockRequest, UnlockResponse,
};
use tonic::{Code, Request, Response, Status};

async fn start(dir: &std::path::Path, services: HostServices, peer_listener: bool) -> Server {
    let store = crate::object::test_store(dir);
    let mut config = ServerConfig::single_node(
        dir.join("member"),
        crate::object::Config::Test(store, "root".into()),
    );
    config.host_services = services;
    if peer_listener {
        config.peer_listen = Some("127.0.0.1:0".parse().unwrap());
    }
    let server = Server::start(config).await.unwrap();
    server.wait_ready(Duration::from_secs(15)).await.unwrap();
    server
}

fn named(name: &str) -> LockRequest {
    LockRequest {
        name: name.into(),
        lease: 0,
    }
}

struct HostLock;

#[tonic::async_trait]
impl Lock for HostLock {
    async fn lock(&self, _: Request<LockRequest>) -> Result<Response<LockResponse>, Status> {
        Ok(Response::new(LockResponse {
            header: Some(ResponseHeader::default()),
            key: b"host".to_vec(),
        }))
    }

    async fn unlock(&self, _: Request<UnlockRequest>) -> Result<Response<UnlockResponse>, Status> {
        Err(Status::not_found("host"))
    }
}

/// A host that mounts its own Lock service gets every Lock call. Election stays the service of
/// the member. Both get their series at the first call, as in etcd.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_service_replaces_the_lock_service() {
    for peer_listener in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let services = HostServices::default()
            .add_grpc_service(LockServer::new(HostLock))
            .add_grpc_descriptors(include_bytes!(concat!(env!("OUT_DIR"), "/services.pb")));
        let server = start(dir.path(), services, peer_listener).await;
        let mut lock = LockClient::connect(server.client_url()).await.unwrap();
        let reply = lock.lock(named("a")).await.unwrap().into_inner();
        assert_eq!(reply.key, b"host");
        let error = lock.unlock(UnlockRequest::default()).await.unwrap_err();
        assert_eq!(error.code(), Code::NotFound);
        let mut election = ElectionClient::connect(server.client_url()).await.unwrap();
        let error = election.leader(LeaderRequest::default()).await.unwrap_err();
        assert_eq!(
            (error.code(), error.message()),
            (Code::Unknown, "election: no leader")
        );
        let url = format!("{}/metrics", server.client_url());
        let text = reqwest::get(url).await.unwrap().text().await.unwrap();
        for (service, method) in [
            ("v3lockpb.Lock", "Lock"),
            ("v3lockpb.Lock", "Unlock"),
            ("v3electionpb.Election", "Leader"),
        ] {
            let series = format!(
                "grpc_server_started_total{{grpc_method=\"{method}\",\
                 grpc_service=\"{service}\",grpc_type=\"unary\"}} 1\n"
            );
            assert!(text.contains(&series), "{series}\n{text}");
        }
        assert!(!text.contains("grpc_method=\"Campaign\""), "{text}");
        server.shutdown().await.unwrap();
    }
}

/// As in etcd, a separate peer listener has no Lock and Election service.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_peer_listener_serves_no_lock() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), HostServices::default(), true).await;
    let mut client = LockClient::connect(server.client_url()).await.unwrap();
    client.lock(named("a")).await.unwrap();
    let peer = format!("http://{}", server.peer_addr());
    let mut peer = LockClient::connect(peer).await.unwrap();
    let error = peer.lock(named("a")).await.unwrap_err();
    assert_eq!(error.code(), Code::Unimplemented, "{error:?}");
    server.shutdown().await.unwrap();
}

/// A caller that goes away while it waits leaves no key, so it does not hold up later callers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_canceled_waiter_leaves_no_key() {
    let dir = tempfile::tempdir().unwrap();
    let server = start(dir.path(), HostServices::default(), false).await;
    let mut lock = LockClient::connect(server.client_url()).await.unwrap();
    let held = lock.lock(named("a")).await.unwrap().into_inner();
    let kv = KvClient::connect(server.client_url()).await.unwrap();
    let keys = async |count: i64| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let request = RangeRequest {
                key: b"a/".to_vec(),
                range_end: b"a0".to_vec(),
                ..Default::default()
            };
            let reply = kv.clone().range(request).await.unwrap().into_inner();
            if reply.count == count {
                return reply.kvs;
            }
            assert!(tokio::time::Instant::now() < deadline, "{reply:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let mut waiting = lock.clone();
    let waiter = tokio::spawn(async move { waiting.lock(named("a")).await });
    keys(2).await;
    waiter.abort();
    assert_eq!(keys(1).await[0].key, held.key);
    server.shutdown().await.unwrap();
}

/// A member that knows no leader ends Observe with etcd's `no leader` for a client that requires
/// a leader. Any other client gets the end of the stream without an error, as from etcd.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observe_needs_a_leader_only_on_request() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::object::test_store(dir.path());
    let peers = BTreeMap::from([(1, test_port()), (2, test_port()), (3, test_port())]);
    let config = ServerConfig {
        listen: peers[&1].parse().unwrap(),
        client_peers: peers.clone(),
        peers,
        ..ServerConfig::single_node(
            dir.path().join("member"),
            crate::object::Config::Test(store, "root".into()),
        )
    };
    let server = Server::start(config).await.unwrap();
    let mut election = ElectionClient::connect(server.client_url()).await.unwrap();
    for required in [false, true] {
        let mut request = Request::new(LeaderRequest::default());
        if required {
            let metadata = request.metadata_mut();
            metadata.insert("hasleader", "true".parse().unwrap());
        }
        let mut stream = election.observe(request).await.unwrap().into_inner();
        let end = tokio::time::timeout(Duration::from_secs(20), stream.message()).await;
        match end.unwrap() {
            Ok(end) => assert!(!required && end.is_none(), "{end:?}"),
            Err(error) => {
                assert!(required, "{error:?}");
                assert_eq!(
                    (error.code(), error.message()),
                    (Code::Unavailable, "etcdserver: no leader")
                );
            }
        }
    }
    server.shutdown().await.unwrap();
}
