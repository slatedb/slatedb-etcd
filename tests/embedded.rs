mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use slatedb_etcd::proto::etcdserverpb::{
    auth_client::AuthClient, kv_client::KvClient, lease_client::LeaseClient,
    maintenance_client::MaintenanceClient, watch_client::WatchClient, watch_request,
    AuthEnableRequest, AuthRoleAddRequest, AuthUserAddRequest, AuthUserGrantRoleRequest,
    LeaseGrantRequest, LeaseKeepAliveRequest, LeaseKeepAliveResponse, LeaseRevokeRequest,
    PutRequest, RangeRequest, RangeResponse, StatusRequest, WatchCreateRequest, WatchRequest,
};
use slatedb_etcd::proto::mvccpb::KeyValue;
use slatedb_etcd::server::{HostServices, RaftState, Server, ServerConfig};
use tokio::net::TcpListener;

/// A Put of `bytes` value bytes through a client that sends messages of any size.
async fn put_bytes(server: &Server, bytes: usize) -> Result<(), tonic::Status> {
    KvClient::connect(server.client_url())
        .await
        .unwrap()
        .max_encoding_message_size(usize::MAX)
        .put(PutRequest {
            key: b"large".to_vec(),
            value: vec![b'v'; bytes],
            ..Default::default()
        })
        .await
        .map(|_| ())
}

/// PD's 150 MiB `--max-request-bytes` admits a 2 MiB Put. With etcd's 1.5 MiB limit, the gRPC
/// receive limit refuses it, and the proposal check refuses a 1.75 MiB Put, as in etcd. An
/// embedder also sets PD's 8 GiB quota.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_request_size_limit_and_quota_are_configurable() {
    const MIB: usize = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    for (limit, raised) in [(150 * MIB, true), (1536 * 1024, false)] {
        let mut config = common::single_node(dir.path().join(limit.to_string()));
        config.max_request_bytes = limit;
        config.quota_bytes = 8 << 30;
        let server = Server::start(config).await.unwrap();
        ready(&server).await;
        let status = MaintenanceClient::connect(server.client_url())
            .await
            .unwrap()
            .status(StatusRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(status.db_size_quota, 8 << 30);
        let message = put_bytes(&server, 2 * MIB).await;
        let proposal = put_bytes(&server, 1536 * 1024 + 200 * 1024).await;
        if raised {
            message.unwrap();
            proposal.unwrap();
            // A write must still fit in one 8 MiB Raft log entry.
            let entry = put_bytes(&server, 8 * MIB).await.unwrap_err();
            assert_eq!(entry.code(), tonic::Code::InvalidArgument, "{entry}");
            assert_eq!(entry.message(), "etcdserver: request is too large");
            put_bytes(&server, 7 * MIB).await.unwrap();
            // A 3 MiB permission key is far below the limit as an etcd request, but the
            // member's own entry for it does not fit in one Raft log entry.
            use slatedb_etcd::proto::{authpb::Permission, etcdserverpb::*};
            let mut auth = AuthClient::connect(server.client_url())
                .await
                .unwrap()
                .max_encoding_message_size(usize::MAX);
            let name = "reader".to_owned();
            auth.role_add(AuthRoleAddRequest { name: name.clone() })
                .await
                .unwrap();
            let grant = AuthRoleGrantPermissionRequest {
                name,
                perm: Some(Permission {
                    key: vec![b'k'; 3 * MIB],
                    ..Default::default()
                }),
            };
            let entry = auth.role_grant_permission(grant).await.unwrap_err();
            assert_eq!(entry.code(), tonic::Code::InvalidArgument, "{entry}");
            assert_eq!(entry.message(), "etcdserver: request is too large");
        } else {
            let message = message.unwrap_err();
            assert_eq!(message.code(), tonic::Code::ResourceExhausted, "{message}");
            assert!(message
                .message()
                .starts_with("grpc: received message larger than max"));
            let proposal = proposal.unwrap_err();
            assert_eq!(proposal.code(), tonic::Code::InvalidArgument, "{proposal}");
            assert_eq!(proposal.message(), "etcdserver: request is too large");
        }
        put(&server, b"small", b"value").await;
        server.shutdown().await.unwrap();
    }
    let mut config = common::single_node(dir.path().join("zero"));
    config.max_request_bytes = 0;
    assert!(Server::start(config).await.is_err());
}

/// A raised limit admits a write near the 8 MiB Raft log entry limit, and peers replicate it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_replicate_a_write_near_the_entry_limit() {
    let dir = tempfile::tempdir().unwrap();
    let servers: Vec<_> = start_three_members(dir.path(), |config| {
        config.max_request_bytes = 150 * 1024 * 1024;
    })
    .await
    .into_iter()
    .flatten()
    .collect();
    let value = 7 * 1024 * 1024;
    put_bytes(&servers[0], value).await.unwrap();
    for server in &servers {
        let reply = KvClient::connect(server.client_url())
            .await
            .unwrap()
            .max_decoding_message_size(usize::MAX)
            .range(RangeRequest {
                key: b"large".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.kvs[0].value.len(), value);
    }
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

/// The request size limit covers every replicated client request, not only KV writes. With a
/// 1 KiB limit, as in a Go etcd comparison, a short role name and a 400-byte permission key pass,
/// and a 1,200-byte role name, user name, or permission key fails with etcd's error. The RoleAdd
/// boundary is etcd's. Small Lease and Compact requests pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_request_size_limit_covers_every_proposal() {
    use slatedb_etcd::proto::authpb::Permission;
    use slatedb_etcd::proto::etcdserverpb::{AuthRoleGrantPermissionRequest, CompactionRequest};
    let dir = tempfile::tempdir().unwrap();
    let mut config = common::single_node(dir.path());
    config.max_request_bytes = 1024;
    let server = Server::start(config).await.unwrap();
    ready(&server).await;
    let too_large = |result: Result<(), tonic::Status>| {
        let status = result.unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(status.message(), "etcdserver: request is too large");
    };
    let long = "r".repeat(1200);
    let mut auth = AuthClient::connect(server.client_url()).await.unwrap();
    let role = |name: &str| AuthRoleAddRequest { name: name.into() };
    auth.role_add(role("short")).await.unwrap();
    too_large(auth.role_add(role(&long)).await.map(|_| ()));
    let user = AuthUserAddRequest {
        name: long.clone(),
        password: "test-only".into(),
        ..Default::default()
    };
    too_large(auth.user_add(user).await.map(|_| ()));
    let grant = |key: Vec<u8>| AuthRoleGrantPermissionRequest {
        name: "short".into(),
        perm: Some(Permission {
            key,
            ..Default::default()
        }),
    };
    auth.role_grant_permission(grant(b"short".to_vec()))
        .await
        .unwrap();
    // etcd measures the protobuf request: a 400-byte key fits in 1 KiB.
    auth.role_grant_permission(grant(vec![b'k'; 400]))
        .await
        .unwrap();
    // The etcd request of a RoleAdd is its name plus 21 bytes: the boundary is 1,003 bytes.
    auth.role_add(role(&"b".repeat(1003))).await.unwrap();
    too_large(auth.role_add(role(&"c".repeat(1004))).await.map(|_| ()));
    too_large(
        auth.role_grant_permission(grant(long.clone().into_bytes()))
            .await
            .map(|_| ()),
    );
    let channel = tonic::transport::Endpoint::from_shared(server.client_url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut leases = LeaseClient::new(channel.clone());
    let lease = leases
        .lease_grant(LeaseGrantRequest { ttl: 60, id: 0 })
        .await
        .unwrap()
        .into_inner();
    leases
        .lease_revoke(LeaseRevokeRequest { id: lease.id })
        .await
        .unwrap();
    let mut kv = KvClient::new(channel);
    let written = kv
        .put(PutRequest {
            key: b"small".to_vec(),
            value: b"value".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    kv.compact(CompactionRequest {
        revision: written.header.unwrap().revision,
        physical: false,
    })
    .await
    .unwrap();
    let put = PutRequest {
        key: b"large".to_vec(),
        value: long.into_bytes(),
        ..Default::default()
    };
    too_large(kv.put(put).await.map(|_| ()));
    server.shutdown().await.unwrap();
}

async fn ready(server: &Server) {
    server.wait_ready(Duration::from_secs(15)).await.unwrap();
}

async fn put(server: &Server, key: &[u8], value: &[u8]) {
    KvClient::connect(server.client_url())
        .await
        .unwrap()
        .put(PutRequest {
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn get(server: &Server, key: &[u8]) -> Vec<u8> {
    let result = KvClient::connect(server.client_url())
        .await
        .unwrap()
        .range(RangeRequest {
            key: key.to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(result.kvs.len(), 1);
    result.kvs[0].value.clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn embedded_watch_lease_shutdown_and_immediate_restart() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::single_node(dir.path()))
        .await
        .unwrap();
    ready(&server).await;
    let config = server.config().clone();
    let channel = tonic::transport::Endpoint::from_shared(server.client_url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let lease = LeaseClient::new(channel.clone())
        .lease_grant(LeaseGrantRequest { ttl: 60, id: 0 })
        .await
        .unwrap()
        .into_inner();
    let (send, receive) = tokio::sync::mpsc::channel(1);
    send.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(
            WatchCreateRequest {
                key: b"leased".to_vec(),
                ..Default::default()
            },
        )),
    })
    .await
    .unwrap();
    let mut stream = WatchClient::new(channel.clone())
        .watch(tokio_stream::wrappers::ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    assert!(stream.message().await.unwrap().unwrap().created);
    let mut client = KvClient::new(channel);
    let written = client
        .put(PutRequest {
            key: b"leased".to_vec(),
            value: b"retained".to_vec(),
            lease: lease.id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let event = tokio::time::timeout(Duration::from_secs(5), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(event.events[0].kv.as_ref().unwrap().value, b"retained");
    server.shutdown().await.unwrap();
    let closed = tokio::time::timeout(Duration::from_secs(2), stream.message())
        .await
        .unwrap();
    assert!(closed.is_err() || closed.unwrap().is_none());
    let mut request = tonic::Request::new(RangeRequest {
        key: b"leased".to_vec(),
        ..Default::default()
    });
    request.set_timeout(Duration::from_secs(1));
    assert!(client.range(request).await.is_err());
    for _ in 0..3 {
        let server = Server::start(config.clone()).await.unwrap();
        ready(&server).await;
        let result = KvClient::connect(server.client_url())
            .await
            .unwrap()
            .range(RangeRequest {
                key: b"leased".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(result.kvs[0].value, b"retained");
        assert_eq!(result.kvs[0].lease, lease.id);
        assert!(result.header.unwrap().revision >= written.header.as_ref().unwrap().revision);
        server.shutdown().await.unwrap();
    }
}

// Keep each address reserved until its member starts. Only retry the initial bind race.
async fn start_three_members(
    dir: &std::path::Path,
    configure: impl Fn(&mut ServerConfig),
) -> Vec<Option<Server>> {
    let attempts = 4;
    'startup: for attempt in 1..=attempts {
        let mut reservations = Vec::new();
        let mut peers = BTreeMap::new();
        for id in 1..=3 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            peers.insert(id, listener.local_addr().unwrap().to_string());
            reservations.push((id, listener));
        }

        let mut servers = Vec::new();
        for (id, listener) in reservations {
            let mut config = common::single_node(dir.join(format!("{attempt}-{id}")));
            config.id = id;
            config.listen = listener.local_addr().unwrap();
            config.peers = peers.clone();
            config.client_peers = peers.clone();
            // The members share one store.
            config.object_store = common::object_store(&dir.join(attempt.to_string()));
            configure(&mut config);
            drop(listener);
            match Server::start(config).await {
                Ok(server) => servers.push(Some(server)),
                Err(error) => {
                    for server in servers.into_iter().flatten() {
                        server.shutdown().await.unwrap();
                    }
                    let collision = error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|err| err.kind() == std::io::ErrorKind::AddrInUse);
                    assert!(
                        collision && attempt < attempts,
                        "member {id} startup: {error:#}"
                    );
                    continue 'startup;
                }
            }
        }
        for server in servers.iter().flatten() {
            ready(server).await;
        }
        return servers;
    }
    unreachable!("the final startup error fails the test")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn embedded_three_members_fail_over_and_rejoin() {
    let dir = tempfile::tempdir().unwrap();
    let mut servers = start_three_members(dir.path(), |_| {}).await;
    let status = MaintenanceClient::connect(servers[0].as_ref().unwrap().client_url())
        .await
        .unwrap()
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    let leader = status.leader as usize - 1;
    put(servers[0].as_ref().unwrap(), b"before", b"durable").await;
    let stopped = servers[leader].take().unwrap();
    let restart = stopped.config().clone();
    stopped.shutdown().await.unwrap();
    let survivor = servers.iter().flatten().next().unwrap();
    ready(survivor).await;
    put(survivor, b"after", b"available").await;
    servers[leader] = Some(Server::start(restart).await.unwrap());
    for server in servers.iter().flatten() {
        ready(server).await;
        assert_eq!(get(server, b"before").await, b"durable");
        assert_eq!(get(server, b"after").await, b"available");
    }
    for server in servers.into_iter().flatten() {
        server.shutdown().await.unwrap();
    }
}

/// The value of `key` in the applied state of `server`, without a ReadIndex.
async fn local_value(server: &Server, key: &[u8]) -> Option<Vec<u8>> {
    let result = KvClient::connect(server.client_url())
        .await
        .unwrap()
        .range(RangeRequest {
            key: key.to_vec(),
            serializable: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    result.kvs.into_iter().next().map(|kv| kv.value)
}

async fn keep_alive(server: &Server, id: i64) -> LeaseKeepAliveResponse {
    let request = tokio_stream::iter([LeaseKeepAliveRequest { id }]);
    let mut stream = LeaseClient::connect(server.client_url())
        .await
        .unwrap()
        .lease_keep_alive(request)
        .await
        .unwrap()
        .into_inner();
    stream.message().await.unwrap().unwrap()
}

async fn apply_delay(server: &Server, delay_ms: u64) {
    reqwest::Client::new()
        .post(format!("{}/debug/apply-delay", server.client_url()))
        .json(&serde_json::json!({ "delay_ms": delay_ms }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
}

/// Like etcd, a follower answers a KeepAlive with the TTL of the leader. It does not wait until
/// its own apply reaches the leader: under load that wait made renewals late by tens of seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_renews_a_lease_without_waiting_for_its_apply() {
    let dir = tempfile::tempdir().unwrap();
    let servers = start_three_members(dir.path(), |config| config.fault_controls = true).await;
    let servers: Vec<_> = servers.into_iter().flatten().collect();
    let status = MaintenanceClient::connect(servers[0].client_url())
        .await
        .unwrap()
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    let leader = &servers[status.leader as usize - 1];
    let follower = servers
        .iter()
        .find(|s| s.config().id != status.leader)
        .unwrap();
    let mut leases = LeaseClient::connect(leader.client_url()).await.unwrap();
    let lease = leases
        .lease_grant(LeaseGrantRequest { ttl: 60, id: 0 })
        .await
        .unwrap()
        .into_inner();
    put(leader, b"before", b"applied").await;
    for _ in 0..100 {
        if local_value(follower, b"before").await.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(local_value(follower, b"before").await.is_some());

    let applied = MaintenanceClient::connect(follower.client_url())
        .await
        .unwrap()
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner();

    // The follower applies each entry 5 s late, so a wait for its apply shows.
    apply_delay(follower, 5000).await;
    put(leader, b"pending", b"unapplied").await;
    let started = std::time::Instant::now();
    let renewed = keep_alive(follower, lease.id).await;
    assert_eq!(renewed.ttl, 60);
    assert_eq!(renewed.id, lease.id);
    let header = renewed.header.unwrap();
    assert_eq!(header.member_id, follower.config().id);
    assert_eq!(
        local_value(follower, b"pending").await,
        None,
        "the renewal waited {:?} for the follower's apply",
        started.elapsed()
    );
    // The header is the follower's own, like etcd's: its term and the revision that it had
    // applied, not the leader's.
    assert_eq!(header.raft_term, applied.raft_term);
    assert_eq!(header.revision, applied.header.unwrap().revision);

    // The leader decides: the follower still holds the revoked lease, but reports TTL 0.
    leases
        .lease_revoke(LeaseRevokeRequest { id: lease.id })
        .await
        .unwrap();
    assert_eq!(keep_alive(follower, lease.id).await.ttl, 0);
    assert_eq!(local_value(follower, b"pending").await, None);

    apply_delay(follower, 0).await;
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn embedding_validates_before_storage_and_times_out_without_quorum() {
    let dir = tempfile::tempdir().unwrap();
    let busy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = common::single_node(dir.path().join("unused"));
    config.peer_listen = Some(busy.local_addr().unwrap());
    config
        .peers
        .insert(1, busy.local_addr().unwrap().to_string());
    assert!(Server::start(config.clone()).await.is_err());
    assert!(!config.dir.exists());
    config.peer_listen = None;
    config.object_store = common::object_store(dir.path());
    config.peers = BTreeMap::from([
        (1, "127.0.0.1:0".into()),
        (2, busy.local_addr().unwrap().to_string()),
        (3, busy.local_addr().unwrap().to_string()),
    ]);
    let server = Server::start(config).await.unwrap();
    assert!(server.wait_ready(Duration::from_millis(300)).await.is_err());
    assert!(Server::start(server.config().clone()).await.is_err());
    let config = server.config().clone();
    server.shutdown().await.unwrap();
    let server = Server::start(config).await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_works_with_auth_and_drop_requests_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::single_node(dir.path()))
        .await
        .unwrap();
    ready(&server).await;
    let mut auth = AuthClient::connect(server.client_url()).await.unwrap();
    auth.user_add(AuthUserAddRequest {
        name: "root".into(),
        password: "test-only".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    auth.role_add(AuthRoleAddRequest {
        name: "root".into(),
    })
    .await
    .unwrap();
    auth.user_grant_role(AuthUserGrantRoleRequest {
        user: "root".into(),
        role: "root".into(),
    })
    .await
    .unwrap();
    auth.auth_enable(AuthEnableRequest {}).await.unwrap();
    ready(&server).await;
    assert!(KvClient::connect(server.client_url())
        .await
        .unwrap()
        .range(RangeRequest {
            key: b"denied".to_vec(),
            ..Default::default()
        })
        .await
        .is_err());
    let config = server.config().clone();
    drop(server);
    let reopened = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(server) = Server::start(config.clone()).await {
                break server;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    ready(&reopened).await;
    reopened.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_failure_reaches_host_and_releases_storage() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = common::single_node(dir.path());
    config.fault_controls = true;
    let mut server = Server::start(config).await.unwrap();
    ready(&server).await;
    put(&server, b"anchor", b"durable").await;
    let config = server.config().clone();
    let mut conflict = common::single_node(dir.path());
    conflict.cluster_id = config.cluster_id.clone();
    assert!(Server::start(conflict).await.is_err());
    reqwest::Client::new()
        .post(format!("{}/debug/log-fault", server.client_url()))
        .json(&serde_json::json!({"fail": true}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let mut client = KvClient::connect(server.client_url()).await.unwrap();
    assert!(client
        .put(PutRequest {
            key: b"uncertain".to_vec(),
            value: b"value".to_vec(),
            ..Default::default()
        })
        .await
        .is_err());
    let failure = tokio::time::timeout(Duration::from_secs(5), server.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(failure.to_string().contains("log"), "{failure:#}");
    drop(server);
    let server = Server::start(config).await.unwrap();
    ready(&server).await;
    assert_eq!(get(&server, b"anchor").await, b"durable");
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fault_controls_are_off_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::single_node(dir.path()))
        .await
        .unwrap();
    ready(&server).await;
    let http = reqwest::Client::new();
    for path in [
        "/debug/partition",
        "/debug/snapshot-delay",
        "/debug/apply-delay",
        "/debug/log-fault",
        "/debug/log-read-fault",
    ] {
        let response = http
            .post(format!("{}{path}", server.client_url()))
            .json(&serde_json::json!({"fail": true, "delay_ms": 1, "blocked": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND, "{path}");
    }
    let status = http
        .get(format!("{}/status", server.client_url()))
        .send()
        .await
        .unwrap();
    assert!(status.status().is_success());
    put(&server, b"after", b"faults").await;
    server.shutdown().await.unwrap();
}

/// The CLI, like `ServerConfig`, leaves the fault routes off unless the flag is given.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_serves_no_fault_controls_without_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let addr = format!("127.0.0.1:{port}");
    struct Member(std::process::Child);
    impl Drop for Member {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut member = Member(
        std::process::Command::new(env!("CARGO_BIN_EXE_slatedb-etcd"))
            .args([
                "--id",
                "1",
                "--listen",
                &addr,
                "--peer",
                &format!("1={addr}"),
                "--dir",
            ])
            .arg(dir.path().join("member"))
            .args(common::cli_args(dir.path()))
            .spawn()
            .unwrap(),
    );
    let http = reqwest::Client::new();
    let url = format!("http://{addr}");
    // The deadline also covers a `/status` request that never gets an answer:
    // the member binds its socket before it opens storage and serves HTTP.
    tokio::time::timeout(Duration::from_secs(30), async {
        while !matches!(http.get(format!("{url}/status")).send().await, Ok(r) if r.status().is_success())
        {
            assert!(member.0.try_wait().unwrap().is_none(), "member exited");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("member not ready");
    let response = http
        .post(format!("{url}/debug/partition"))
        .json(&serde_json::json!({"blocked": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn restore_precedes_autotls_and_a_restart_keeps_the_certificates() {
    use slatedb_etcd::proto::etcdserverpb::SnapshotRequest;
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

    let dir = tempfile::tempdir().unwrap();
    let source = Server::start(common::single_node(dir.path().join("source")))
        .await
        .unwrap();
    ready(&source).await;
    let channel = Endpoint::from_shared(source.client_url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    KvClient::new(channel.clone())
        .put(PutRequest {
            key: b"restored".to_vec(),
            value: b"value".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut snapshot = MaintenanceClient::new(channel)
        .snapshot(SnapshotRequest {})
        .await
        .unwrap()
        .into_inner();
    let mut bytes = Vec::new();
    while let Some(part) = snapshot.message().await.unwrap() {
        bytes.extend(part.blob);
    }
    source.shutdown().await.unwrap();
    let backup = dir.path().join("snapshot");
    std::fs::write(&backup, bytes).unwrap();

    let target = dir.path().join("target");
    let mut config = common::single_node(&target);
    config.restore_snapshot = Some(backup);
    config.peer_listen = Some(config.listen);
    config.peers.insert(1, "https://127.0.0.1:0".into());
    config.client_peers = config.peers.clone();
    config.client_tls.auto_tls = std::num::NonZeroU32::new(1);
    config.peer_tls.auto_tls = std::num::NonZeroU32::new(1);
    let restored = Server::start(config.clone()).await.unwrap();
    ready(&restored).await;
    let path = target.join("fixtures/client/cert.pem");
    let cert = std::fs::read(&path).unwrap();
    let endpoint = Endpoint::from_shared(restored.client_url())
        .unwrap()
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.clone())))
        .unwrap();
    let row = KvClient::new(endpoint.connect().await.unwrap())
        .range(RangeRequest {
            key: b"restored".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(row.kvs[0].value, b"value");
    restored.shutdown().await.unwrap();
    // The same snapshot again is no restore, and the certificates stay.
    let restarted = Server::start(config).await.unwrap();
    ready(&restarted).await;
    restarted.shutdown().await.unwrap();
    assert_eq!(std::fs::read(path).unwrap(), cert);
}

/// Write a CA named `name` to `dir`, and a certificate and key that it signs for each CN.
fn write_pki(
    dir: &std::path::Path,
    name: &str,
    cns: &[&str],
) -> (
    std::path::PathBuf,
    Vec<(std::path::PathBuf, std::path::PathBuf)>,
) {
    use rcgen::{BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa};
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(DnType::CommonName, format!("{name} CA"));
    let ca = dir.join(format!("{name}-ca.pem"));
    std::fs::write(&ca, params.self_signed(&ca_key).unwrap().pem()).unwrap();
    let issuer = rcgen::Issuer::new(params, ca_key);
    let leaves = cns
        .iter()
        .map(|cn| {
            let mut params = CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
            params.distinguished_name.push(DnType::CommonName, *cn);
            params.extended_key_usages = vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ];
            let key = rcgen::KeyPair::generate().unwrap();
            let pem = params.signed_by(&key, &issuer).unwrap().pem();
            let paths = (
                dir.join(format!("{name}-{cn}.pem")),
                dir.join(format!("{name}-{cn}-key.pem")),
            );
            std::fs::write(&paths.0, pem).unwrap();
            std::fs::write(&paths.1, key.serialize_pem()).unwrap();
            paths
        })
        .collect();
    (ca, leaves)
}

/// An HTTPS client that trusts `ca` and presents the identity `(cert, key)`.
fn https_client(
    ca: &std::path::Path,
    (cert, key): &(std::path::PathBuf, std::path::PathBuf),
) -> reqwest::Client {
    use tokio_rustls::rustls::{
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
        ClientConfig, RootCertStore,
    };
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(ca).unwrap())
        .unwrap();
    let chain = vec![CertificateDer::from_pem_file(cert).unwrap()];
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, PrivateKeyDer::from_pem_file(key).unwrap())
        .unwrap();
    reqwest::Client::builder()
        .tls_backend_preconfigured(config)
        .build()
        .unwrap()
}

/// The client listener checks `client_tls.allowed_cns`, and the peer listener checks
/// `peer_tls.allowed_cns`, like etcd's `ClientTLSInfo.AllowedCNs` and `PeerTLSInfo.AllowedCNs`.
/// Each listener refuses another CN from its own CA.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_listener_checks_its_allowed_cns() {
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let dir = tempfile::tempdir().unwrap();
    let (client_ca, client) = write_pki(dir.path(), "client", &["server", "root", "other"]);
    let (peer_ca, peer) = write_pki(dir.path(), "peer", &["peer", "other"]);
    let mut config = common::single_node(dir.path().join("member"));
    config.peer_listen = Some(config.listen);
    config.peers.insert(1, "https://127.0.0.1:0".into());
    config.client_peers = config.peers.clone();
    config.client_tls = slatedb_etcd::tls::Options {
        cert: Some(client[0].0.clone()),
        key: Some(client[0].1.clone()),
        ca: Some(client_ca.clone()),
        client_auth: true,
        allowed_cns: vec!["root".into()],
        ..Default::default()
    };
    config.peer_tls = slatedb_etcd::tls::Options {
        cert: Some(peer[0].0.clone()),
        key: Some(peer[0].1.clone()),
        ca: Some(peer_ca.clone()),
        client_auth: true,
        allowed_cns: vec!["peer".into()],
        ..Default::default()
    };
    let server = Server::start(config).await.unwrap();
    ready(&server).await;
    let client_url = format!("https://{}/version", server.client_addr());
    let peer_url = format!("https://{}/status", server.peer_addr());
    for (ca, identity, url, accepted) in [
        (&client_ca, &client[1], &client_url, true),
        (&client_ca, &client[2], &client_url, false),
        (&client_ca, &client[0], &client_url, false),
        (&peer_ca, &peer[0], &peer_url, true),
        (&peer_ca, &peer[1], &peer_url, false),
    ] {
        let response = https_client(ca, identity).get(url).send().await;
        assert_eq!(
            response.is_ok(),
            accepted,
            "{identity:?} {url}: {response:?}"
        );
    }
    server.shutdown().await.unwrap();
}

/// A host that sets the retention directly gets the flag rules: zero disables automatic
/// compaction in both modes, and a negative revision count fails before storage is created.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn embedded_auto_compaction_retention_is_validated() {
    use slatedb_etcd::compactor::Retention;
    let dir = tempfile::tempdir().unwrap();
    let mut config = common::single_node(dir.path().join("negative"));
    config.auto_compaction = Some(Retention::Revision(-2));
    assert!(Server::start(config.clone()).await.is_err());
    assert!(!config.dir.exists());
    for (name, retention) in [
        ("revision", Retention::Revision(0)),
        ("periodic", Retention::Periodic(Duration::ZERO)),
    ] {
        let mut config = common::single_node(dir.path().join(name));
        config.auto_compaction = Some(retention);
        let server = Server::start(config).await.unwrap();
        assert_eq!(server.config().auto_compaction, None, "{name}");
        server.shutdown().await.unwrap();
    }
    let mut config = common::single_node(dir.path().join("kept"));
    config.auto_compaction = Some(Retention::Revision(5));
    let server = Server::start(config).await.unwrap();
    assert_eq!(
        server.config().auto_compaction,
        Some(Retention::Revision(5))
    );
    server.shutdown().await.unwrap();
}

/// A lone voter that campaigns when it opens becomes ready and serves writes, on first start
/// and on restart. `only_a_lone_voter_leads_before_its_first_event` checks the campaign itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_member_serves_writes_after_each_start() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = common::single_node(dir.path());
    for restart in [false, true] {
        let server = Server::start(config.clone()).await.unwrap();
        server
            .wait_ready(Duration::from_secs(10))
            .await
            .unwrap_or_else(|error| panic!("not ready, restart {restart}: {error}"));
        put(&server, b"key", b"value").await;
        assert_eq!(get(&server, b"key").await, b"value");
        config = server.config().clone();
        server.shutdown().await.unwrap();
    }
}

/// An unpaginated Range larger than 64 MiB returns every row, as etcd sends up to
/// `math.MaxInt32` bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unpaginated_range_above_64_mib_returns_every_row() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::single_node(dir.path()))
        .await
        .unwrap();
    ready(&server).await;
    let value = vec![b'v'; 1024 * 1024];
    for i in 0..72u32 {
        put(&server, format!("big/{i:03}").as_bytes(), &value).await;
    }
    let reply = KvClient::connect(server.client_url())
        .await
        .unwrap()
        .max_decoding_message_size(usize::MAX)
        .range(RangeRequest {
            key: b"big/".to_vec(),
            range_end: b"big0".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((reply.count, reply.kvs.len(), reply.more), (72, 72, false));
    assert!(reply.kvs.iter().all(|kv| kv.value == value));
}

/// A host gRPC service that answers `Echo` with the request key as its only row.
#[derive(Clone)]
struct Echo;

impl tonic::server::NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl tower::Service<axum::http::Request<tonic::body::Body>> for Echo {
    type Response = axum::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: axum::http::Request<tonic::body::Body>) -> Self::Future {
        struct Unary;
        impl tonic::server::UnaryService<RangeRequest> for Unary {
            type Response = RangeResponse;
            type Future = std::future::Ready<Result<tonic::Response<RangeResponse>, tonic::Status>>;

            fn call(&mut self, request: tonic::Request<RangeRequest>) -> Self::Future {
                let kv = KeyValue {
                    key: request.into_inner().key,
                    ..Default::default()
                };
                std::future::ready(Ok(tonic::Response::new(RangeResponse {
                    kvs: vec![kv],
                    ..Default::default()
                })))
            }
        }
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(grpc.unary(Unary, request).await)
        })
    }
}

/// The encoded descriptors of `test.Echo`.
fn echo_descriptors() -> Vec<u8> {
    use prost::Message as _;
    use prost_types::{
        FileDescriptorProto, FileDescriptorSet, MethodDescriptorProto, ServiceDescriptorProto,
    };
    let method = MethodDescriptorProto {
        name: Some("Echo".into()),
        input_type: Some(".etcdserverpb.RangeRequest".into()),
        output_type: Some(".etcdserverpb.RangeResponse".into()),
        ..Default::default()
    };
    let service = ServiceDescriptorProto {
        name: Some("Echo".into()),
        method: vec![method],
        ..Default::default()
    };
    let file = FileDescriptorProto {
        name: Some("test/echo.proto".into()),
        package: Some("test".into()),
        service: vec![service],
        ..Default::default()
    };
    FileDescriptorSet { file: vec![file] }.encode_to_vec()
}

async fn echo(server: &Server, key: &[u8]) -> Result<RangeResponse, tonic::Status> {
    let channel = tonic::transport::Endpoint::from_shared(server.client_url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.unwrap();
    let request = RangeRequest {
        key: key.to_vec(),
        ..Default::default()
    };
    let path = axum::http::uri::PathAndQuery::from_static("/test.Echo/Echo");
    let codec = tonic_prost::ProstCodec::default();
    let reply = grpc
        .unary(tonic::Request::new(request), path, codec)
        .await?;
    Ok(reply.into_inner())
}

/// A local address that is not loopback: the source address of the default route. A listener on
/// it is remote, but the test traffic stays on this host. UDP connect sends no packet.
fn remote_ip() -> Option<std::net::IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("192.0.2.1:9").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    (!ip.is_loopback() && !ip.is_unspecified()).then_some(ip)
}

/// Remote plaintext listeners and URLs need `allow_insecure_remote`. It excludes `allow_remote`,
/// and startup checks it before it opens storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plaintext_remote_addresses_need_the_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let base = common::single_node(dir.path().join("member"));
    let any: std::net::SocketAddr = "0.0.0.0:0".parse().unwrap();
    let remote_url = "http://192.0.2.1:2380".to_owned();
    let mut cases: Vec<(ServerConfig, &str)> = vec![];
    let mut config = base.clone();
    config.listen = any;
    cases.push((config, "remote listeners require"));
    let mut config = base.clone();
    config.peer_listen = Some(any);
    cases.push((config, "remote peer listeners require"));
    let mut config = base.clone();
    config.peers.insert(2, remote_url.clone());
    cases.push((config, "remote URLs require"));
    let mut config = base.clone();
    config.client_peers.insert(2, remote_url.clone());
    cases.push((config, "remote URLs require"));
    let mut config = base.clone();
    config.listen_metrics_urls = vec!["http://0.0.0.0:0".into()];
    cases.push((config, "remote URLs require"));
    let mut config = base.clone();
    config.allow_remote = true;
    config.allow_insecure_remote = true;
    cases.push((config, "excludes allow_insecure_remote"));
    for (config, expected) in cases {
        let error = Server::start(config).await.err().unwrap();
        assert!(error.to_string().contains(expected), "{error:#}");
    }
    assert!(!dir.path().join("member").exists());

    // The opt-in accepts each remote address. The member serves on all interfaces.
    let mut config = base;
    config.allow_insecure_remote = true;
    config.listen = any;
    config.peer_listen = Some(any);
    config.listen_metrics_urls = vec!["http://0.0.0.0:0".into()];
    let server = Server::start(config).await.unwrap();
    ready(&server).await;
    put(&server, b"remote", b"plaintext").await;
    assert_eq!(get(&server, b"remote").await, b"plaintext");
    assert!(server.client_url().starts_with("http://0.0.0.0:"));
    server.shutdown().await.unwrap();
}

/// Three members bind a non-loopback address and talk plaintext gRPC on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_members_serve_on_a_plaintext_remote_address() {
    let Some(ip) = remote_ip() else {
        eprintln!("skipped: this host has no non-loopback address");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let mut reservations = vec![];
    let mut peers = BTreeMap::new();
    for id in 1..=3u64 {
        let listener = TcpListener::bind((ip, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        peers.insert(id, format!("http://{address}"));
        reservations.push((id, address, listener));
    }
    let mut configs = vec![];
    for (id, address, _) in &reservations {
        let mut config = common::single_node(dir.path().join(id.to_string()));
        config.id = *id;
        config.listen = *address;
        config.peers = peers.clone();
        config.client_peers = peers.clone();
        config.object_store = common::object_store(&dir.path().join("cluster"));
        configs.push(config);
    }
    // Without the opt-in, each member refuses the remote address.
    let error = Server::start(configs[0].clone()).await.err().unwrap();
    assert!(
        error.to_string().contains("allow_insecure_remote"),
        "{error:#}"
    );
    drop(reservations);
    let mut servers = vec![];
    for mut config in configs {
        config.allow_insecure_remote = true;
        servers.push(Server::start(config).await.unwrap());
    }
    for server in &servers {
        ready(server).await;
        assert!(!server.client_addr().ip().is_loopback());
    }
    put(&servers[0], b"remote", b"cluster").await;
    for server in &servers {
        assert_eq!(get(server, b"remote").await, b"cluster");
    }
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

/// With separate plaintext listeners on a remote address, every initial member needs an
/// advertised client URL. A client reaches the cluster through the client URLs of MemberList.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn separate_plaintext_listeners_advertise_client_urls() {
    use slatedb_etcd::proto::etcdserverpb::{cluster_client::ClusterClient, MemberListRequest};
    let Some(ip) = remote_ip() else {
        eprintln!("skipped: this host has no non-loopback address");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let mut reservations = vec![];
    let (mut peers, mut clients) = (BTreeMap::new(), BTreeMap::new());
    for id in 1..=3u64 {
        let client = TcpListener::bind((ip, 0)).await.unwrap();
        let peer = TcpListener::bind((ip, 0)).await.unwrap();
        clients.insert(id, format!("http://{}", client.local_addr().unwrap()));
        peers.insert(id, format!("http://{}", peer.local_addr().unwrap()));
        reservations.push((id, client, peer));
    }
    let mut configs = vec![];
    for (id, client, peer) in &reservations {
        let mut config = common::single_node(dir.path().join(id.to_string()));
        config.id = *id;
        config.allow_insecure_remote = true;
        config.listen = client.local_addr().unwrap();
        config.peer_listen = Some(peer.local_addr().unwrap());
        config.peers = peers.clone();
        config.client_peers = clients.clone();
        config.object_store = common::object_store(&dir.path().join("cluster"));
        configs.push(config);
    }
    // A missing client URL of any initial member fails before storage opens.
    for missing in [1, 2] {
        let mut config = configs[0].clone();
        config.client_peers.remove(&missing);
        let error = Server::start(config).await.err().unwrap();
        assert!(
            error.to_string().contains("require a client URL"),
            "{error:#}"
        );
    }
    assert!(!configs[0].dir.exists());
    drop(reservations);
    let mut servers = vec![];
    for config in configs {
        servers.push(Server::start(config).await.unwrap());
    }
    for server in &servers {
        ready(server).await;
    }
    put(&servers[0], b"advertised", b"client").await;
    let members = ClusterClient::connect(servers[1].client_url())
        .await
        .unwrap()
        .member_list(MemberListRequest { linearizable: true })
        .await
        .unwrap()
        .into_inner()
        .members;
    assert_eq!(members.len(), 3);
    for member in members {
        assert_eq!(member.client_ur_ls, [clients[&member.id].clone()]);
        assert_ne!(member.client_ur_ls, member.peer_ur_ls);
        let mut kv = KvClient::connect(member.client_ur_ls[0].clone())
            .await
            .unwrap();
        let reply = kv
            .range(RangeRequest {
                key: b"advertised".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(reply.kvs[0].value, b"client");
    }
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

/// The host serves its own gRPC service and HTTP route on the client port, on a single listener
/// and with a separate peer listener. The etcd services and built-in HTTP paths do not change.
/// `/metrics` serves the host registry, and counts the host gRPC calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_services_share_the_client_listener() {
    let dir = tempfile::tempdir().unwrap();
    for separate_peer_listener in [false, true] {
        let mut config = common::single_node(dir.path().join(separate_peer_listener.to_string()));
        if separate_peer_listener {
            config.peer_listen = Some("127.0.0.1:0".parse().unwrap());
        }
        let routes = axum::Router::new()
            .route("/host/hello", axum::routing::get(|| async { "hello" }))
            .route("/version", axum::routing::get(|| async { "shadowed" }));
        let registry = slatedb_etcd::prometheus::Registry::new();
        let host = slatedb_etcd::prometheus::IntCounter::new("host_test_total", "Host test.");
        let host = host.unwrap();
        registry.register(Box::new(host.clone())).unwrap();
        host.inc();
        config.host_services = HostServices::default()
            .add_grpc_service(Echo)
            .add_grpc_descriptors(&echo_descriptors())
            .metrics_registry(registry)
            .merge_http(routes);
        let server = Server::start(config).await.unwrap();
        ready(&server).await;
        let reply = echo(&server, b"ping").await.unwrap();
        assert_eq!(reply.kvs[0].key, b"ping");
        put(&server, b"etcd", b"unchanged").await;
        assert_eq!(get(&server, b"etcd").await, b"unchanged");
        let http = reqwest::Client::new();
        let url = |path: &str| format!("{}{path}", server.client_url());
        let hello = http.get(url("/host/hello")).send().await.unwrap();
        assert_eq!(hello.text().await.unwrap(), "hello");
        let version = http.get(url("/version")).send().await.unwrap();
        assert!(version.text().await.unwrap().contains("etcdserver"));
        let missing = http.get(url("/host/missing")).send().await.unwrap();
        assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);
        let status = http.get(url("/metrics")).send().await.unwrap();
        assert!(status.status().is_success());
        let text = status.text().await.unwrap();
        let started = "grpc_server_started_total{grpc_method=\"Echo\",\
                       grpc_service=\"test.Echo\",grpc_type=\"unary\"} 1\n";
        for line in [
            "\nhost_test_total 1\n",
            started,
            "\netcd_server_has_leader 1\n",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
        if separate_peer_listener {
            // The peer listener serves no host route.
            let peer = format!("http://{}/host/hello", server.peer_addr());
            let reply = http.get(peer).send().await.unwrap();
            assert_eq!(reply.status(), reqwest::StatusCode::NOT_FOUND);
        }
        server.shutdown().await.unwrap();
    }
}

/// The sample count of the series `name{labels}` in a scrape, or `None` without the series.
fn sample_count(text: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    let prefix = format!("{name}_count{{");
    text.lines()
        .filter_map(|line| line.strip_prefix(&prefix))
        .find(|line| {
            labels
                .iter()
                .all(|(key, value)| line.contains(&format!("{key}=\"{value}\"")))
        })
        .map(|line| line.rsplit(' ').next().unwrap().parse().unwrap())
}

/// `/metrics` serves the object store requests of the member database after a write flushes,
/// by `op` and `api`. A host database in the same registry has its own series.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_member_exports_the_slatedb_metrics_of_its_database() {
    use slatedb_etcd::server::SlateDbMetrics;
    let dir = tempfile::tempdir().unwrap();
    let mut config = common::single_node(dir.path());
    config.view_max_age = Duration::from_millis(500);
    let registry = slatedb_etcd::prometheus::Registry::new();
    let host_metrics = SlateDbMetrics::register(&registry, "host").unwrap();
    config.host_services = HostServices::default().metrics_registry(registry.clone());
    let server = Server::start(config).await.unwrap();
    ready(&server).await;
    // The registry has the member database now, so a second one with its label fails.
    let error = SlateDbMetrics::register(&registry, "member").err().unwrap();
    assert!(error.to_string().contains("db=\"member\""), "{error:#}");

    let name = "slatedb_object_store_request_duration_seconds";
    let member_put = [
        ("api", "put"),
        ("component", "db"),
        ("db", "member"),
        ("op", "put"),
        ("store_type", "main"),
    ];
    let scrape = || async {
        let url = format!("{}/metrics", server.client_url());
        reqwest::get(url).await.unwrap().text().await.unwrap()
    };
    let before = sample_count(&scrape().await, name, &member_put).unwrap_or(0.0);
    put(&server, b"metrics", &[b'v'; 4096]).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let text = loop {
        let text = scrape().await;
        if sample_count(&text, name, &member_put).is_some_and(|count| count > before) {
            break text;
        }
        assert!(tokio::time::Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let get = [("db", "member"), ("op", "get")];
    assert!(sample_count(&text, name, &get).is_some(), "{text}");
    let bucket = "le=\"0.0001\"";
    assert!(
        text.lines()
            .any(|line| line.starts_with(&format!("{name}_bucket{{")) && line.contains(bucket)),
        "{text}"
    );
    assert!(
        text.contains("# TYPE slatedb_object_store_request_count_total counter"),
        "{text}"
    );

    // A host database on the same store records into the same families with its own label.
    let s3 = common::s3(dir.path());
    let host = slatedb::Db::builder("host-db", s3.store().unwrap())
        .with_metrics_recorder(host_metrics)
        .build()
        .await
        .unwrap();
    host.put(b"key", b"value").await.unwrap();
    host.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    })
    .await
    .unwrap();
    host.close().await.unwrap();
    let host_put = [
        ("api", "put"),
        ("component", "db"),
        ("db", "host"),
        ("op", "put"),
    ];
    let text = scrape().await;
    assert!(
        sample_count(&text, name, &host_put).unwrap() > 0.0,
        "{text}"
    );
    assert!(
        sample_count(&text, name, &member_put).unwrap() > before,
        "{text}"
    );
    server.shutdown().await.unwrap();
}

/// A host gRPC service cannot replace a built-in service or another host service.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_services_reject_a_taken_name() {
    let dir = tempfile::tempdir().unwrap();
    let (_, health) = tonic_health::server::health_reporter();
    let config = |services: HostServices| ServerConfig {
        host_services: services,
        ..common::single_node(dir.path())
    };
    for (services, name) in [
        (
            HostServices::default().add_grpc_service(health),
            "grpc.health.v1.Health",
        ),
        (
            HostServices::default()
                .add_grpc_service(Echo)
                .add_grpc_service(Echo),
            "test.Echo",
        ),
    ] {
        let error = Server::start(config(services)).await.err().unwrap();
        assert!(error.to_string().contains(name), "{error:#}");
        assert!(!dir.path().exists() || dir.path().read_dir().unwrap().next().is_none());
    }
}

/// The member names in a member list, by member ID. A linearizable list can fail with
/// `Unavailable` while leadership moves, so callers retry.
async fn member_names(server: &Server) -> Result<BTreeMap<u64, String>, tonic::Status> {
    use slatedb_etcd::proto::etcdserverpb::{cluster_client::ClusterClient, MemberListRequest};
    let reply = ClusterClient::connect(server.client_url())
        .await
        .unwrap()
        .member_list(MemberListRequest { linearizable: true })
        .await?;
    Ok(reply
        .into_inner()
        .members
        .into_iter()
        .map(|member| (member.id, member.name))
        .collect())
}

/// Wait until the member list of `server` shows `expected`.
async fn expect_names(server: &Server, expected: &BTreeMap<u64, String>) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let names = match member_names(server).await {
            Ok(names) if names == *expected => return,
            Ok(names) => format!("{names:?}"),
            Err(status) if status.code() == tonic::Code::Unavailable => format!("{status}"),
            Err(status) => panic!("member list failed: {status}"),
        };
        assert!(tokio::time::Instant::now() < deadline, "{names}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Each member publishes its configured name, as etcd's `--name`. A member without one shows
/// `node-<ID>`, and an added member that has not started shows an empty name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_publish_their_configured_names() {
    use slatedb_etcd::proto::etcdserverpb::{cluster_client::ClusterClient, MemberAddRequest};
    let dir = tempfile::tempdir().unwrap();
    let servers: Vec<_> = start_three_members(dir.path(), |config| {
        config.name = (config.id != 3).then(|| format!("pd-{}", config.id));
    })
    .await
    .into_iter()
    .flatten()
    .collect();
    let mut expected = BTreeMap::from([
        (1, "pd-1".to_owned()),
        (2, "pd-2".to_owned()),
        (3, "node-3".to_owned()),
    ]);
    expect_names(&servers[0], &expected).await;

    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reserved.local_addr().unwrap();
    let mut cluster = ClusterClient::connect(servers[0].client_url())
        .await
        .unwrap();
    let request = MemberAddRequest {
        peer_ur_ls: vec![format!("http://{address}")],
        is_learner: true,
    };
    // Strict reconfiguration waits until the leader saw every member active.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let added = loop {
        match cluster.member_add(request.clone()).await {
            Ok(added) => break added.into_inner(),
            Err(status) if status.code() == tonic::Code::Unavailable => {
                assert!(tokio::time::Instant::now() < deadline, "{status}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(status) => panic!("{status}"),
        }
    };
    let member = added.member.unwrap();
    assert_eq!(member.name, "");
    let listed: BTreeMap<_, _> = added
        .members
        .iter()
        .map(|m| (m.id, m.name.clone()))
        .collect();
    expected.insert(member.id, String::new());
    assert_eq!(listed, expected);
    expect_names(&servers[1], &expected).await;

    let mut config = servers[0].config().clone();
    config.id = member.id;
    config.name = Some("pd-learner".into());
    config.dir = dir.path().join("learner");
    config.listen = address;
    config.peers.insert(member.id, address.to_string());
    config.client_peers.insert(member.id, address.to_string());
    config.join = true;
    drop(reserved);
    let learner = Server::start(config).await.unwrap();
    expected.insert(member.id, "pd-learner".into());
    expect_names(&servers[2], &expected).await;

    // A restart with another name publishes it again.
    let mut restart = servers[1].config().clone();
    restart.name = Some("pd-renamed".into());
    let mut servers = servers;
    servers.remove(1).shutdown().await.unwrap();
    servers.push(Server::start(restart).await.unwrap());
    expected.insert(2, "pd-renamed".into());
    expect_names(&servers[0], &expected).await;

    learner.shutdown().await.unwrap();
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_member_name_is_rejected_before_storage() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = common::single_node(dir.path().join("member"));
    config.name = Some(String::new());
    let error = Server::start(config).await.err().unwrap();
    assert!(error.to_string().contains("member name"), "{error:#}");
    assert!(!dir.path().join("member").exists());
}

/// Wait until `receiver` shows a value that satisfies `done`.
async fn observe(
    receiver: &mut tokio::sync::watch::Receiver<RaftState>,
    done: impl FnMut(&RaftState) -> bool,
) -> RaftState {
    let state = tokio::time::timeout(Duration::from_secs(15), receiver.wait_for(done))
        .await
        .expect("Raft state timed out")
        .expect("member stopped");
    *state
}

/// Record each value that `receiver` shows until the member stops.
fn record(
    mut receiver: tokio::sync::watch::Receiver<RaftState>,
) -> tokio::task::JoinHandle<Vec<RaftState>> {
    tokio::spawn(async move {
        let mut seen = vec![*receiver.borrow_and_update()];
        while receiver.changed().await.is_ok() {
            seen.push(*receiver.borrow_and_update());
        }
        seen
    })
}

/// The leader among `servers`, from the Raft state that each member published.
async fn raft_leader(servers: &[Server]) -> usize {
    let mut receivers: Vec<_> = servers.iter().map(Server::raft_state).collect();
    let state = observe(&mut receivers[0], |state| state.leader_id != 0).await;
    let leader = servers
        .iter()
        .position(|server| server.config().id == state.leader_id)
        .unwrap();
    observe(&mut receivers[leader], |own| {
        own.leader_term() == Some(state.term)
    })
    .await;
    leader
}

/// The leader work pattern of docs/embedding.md: work belongs to the term that started it.
#[derive(Default)]
struct LeaderWork {
    term: Option<u64>,
    invalidated: Vec<u64>,
}

impl LeaderWork {
    /// Stop the work of an earlier term, and start work when this member leads a new term.
    fn observe(&mut self, state: &RaftState) {
        let term = state.leader_term();
        if term != self.term {
            self.invalidated.extend(self.term);
            self.term = term;
        }
    }
}

/// A receiver that subscribes before a transfer sees the successor and its term, though
/// nothing changes after the transfer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_state_shows_the_successor_of_a_transfer() {
    let dir = tempfile::tempdir().unwrap();
    let servers: Vec<_> = start_three_members(dir.path(), |_| {})
        .await
        .into_iter()
        .flatten()
        .collect();
    let leader = raft_leader(&servers).await;
    let before = *servers[leader].raft_state().borrow();
    assert!(before.is_leader && !before.is_learner);
    let mut receivers: Vec<_> = servers.iter().map(Server::raft_state).collect();
    let target = (leader + 1) % servers.len();
    let target_id = servers[target].config().id;
    servers[leader].move_leader(target_id).await.unwrap();
    // A quiet cluster: the members publish the successor, then no further change.
    for (index, receiver) in receivers.iter_mut().enumerate() {
        let state = observe(receiver, |state| state.leader_id == target_id).await;
        assert!(state.term > before.term, "{state:?} after {before:?}");
        assert_eq!(state.is_leader, index == target, "{state:?}");
        assert_eq!(state.id, servers[index].config().id);
        // A new subscriber gets the same latest value.
        let latest = *servers[index].raft_state().borrow();
        assert_eq!(
            (latest.leader_id, latest.term),
            (state.leader_id, state.term)
        );
    }
    // Only the leader transfers leadership, and only to a member.
    assert!(servers[leader].move_leader(target_id).await.is_err());
    assert!(servers[target].move_leader(99).await.is_err());
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

/// A consumer that does not read during A -> B -> A sees A lead again in a newer term. The
/// term invalidates its earlier work, and no observation goes back in term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_consumer_sees_a_newer_term_after_a_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let servers: Vec<_> = start_three_members(dir.path(), |_| {})
        .await
        .into_iter()
        .flatten()
        .collect();
    let a = raft_leader(&servers).await;
    let b = (a + 1) % servers.len();
    let (a_id, b_id) = (servers[a].config().id, servers[b].config().id);
    let recorders: Vec<_> = servers.iter().map(|s| record(s.raft_state())).collect();
    let mut held = servers[a].raft_state();
    let mut work = LeaderWork::default();
    let first = *held.borrow_and_update();
    work.observe(&first);
    assert_eq!(work.term, Some(first.term));

    servers[a].move_leader(b_id).await.unwrap();
    let mut on_b = servers[b].raft_state();
    let middle = observe(&mut on_b, |state| state.is_leader).await;
    servers[b].move_leader(a_id).await.unwrap();
    let mut on_a = servers[a].raft_state();
    observe(&mut on_a, |state| state.is_leader).await;

    // The held consumer reads once. A leads in both values, but the term changed.
    assert!(held.has_changed().unwrap());
    let last = *held.borrow_and_update();
    assert!(last.is_leader && first.is_leader);
    assert!(
        last.term > middle.term && middle.term > first.term,
        "{first:?} {middle:?} {last:?}"
    );
    work.observe(&last);
    assert_eq!(work.term, Some(last.term));
    assert_eq!(work.invalidated, vec![first.term]);

    for server in servers {
        server.shutdown().await.unwrap();
    }
    for recorder in recorders {
        let seen = recorder.await.unwrap();
        assert!(
            seen.windows(2).all(|pair| pair[0].term <= pair[1].term),
            "{seen:?}"
        );
        assert!(seen.iter().any(|state| state.leader_id == b_id), "{seen:?}");
        assert!(seen.windows(2).all(|pair| pair[0] != pair[1]), "{seen:?}");
    }
}

/// A learner shows `is_learner` and never leads, and leadership cannot move to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learner_reports_learner_state_and_never_leads() {
    use slatedb_etcd::proto::etcdserverpb::{cluster_client::ClusterClient, MemberAddRequest};
    let dir = tempfile::tempdir().unwrap();
    let voter = Server::start(common::single_node(dir.path().join("1")))
        .await
        .unwrap();
    ready(&voter).await;
    let reserved = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
    let mut config = voter.config().clone();
    config.id = id;
    config.dir = dir.path().join("2");
    config.listen = address;
    config.peers.insert(id, address.to_string());
    config.client_peers.insert(id, address.to_string());
    config.join = true;
    drop(reserved);
    let learner = Server::start(config).await.unwrap();
    let recorder = record(learner.raft_state());
    let state = observe(&mut learner.raft_state(), |state| {
        state.leader_id == 1 && state.is_learner && state.applied_index > 0
    })
    .await;
    assert!(state.is_learner && !state.is_leader, "{state:?}");
    assert_eq!(state.id, id);
    let error = voter.move_leader(id).await.unwrap_err();
    assert!(
        error.to_string().contains("bad leader transferee"),
        "{error:#}"
    );
    let error = learner.move_leader(1).await.unwrap_err();
    assert!(error.to_string().contains("not leader"), "{error:#}");
    put(&voter, b"after", b"learner").await;
    let voter_state = *voter.raft_state().borrow();
    assert!(voter_state.is_leader && !voter_state.is_learner);
    learner.shutdown().await.unwrap();
    voter.shutdown().await.unwrap();
    let seen = recorder.await.unwrap();
    assert!(seen.iter().all(|state| !state.is_leader), "{seen:?}");
    assert!(
        seen.windows(2).all(|pair| pair[0].term <= pair[1].term),
        "{seen:?}"
    );
}

/// A follower forwards Compact and lease requests, then waits until it applies their result.
/// Under load these waits failed with `too many pending read indexes`, because each took one of
/// the 256 read slots. Like the waiters of etcd's linearizable read loop, they now share the
/// ReadIndex batches without a read slot, and wait instead of failing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwarded_requests_wait_for_a_busy_read_index_table() {
    use slatedb_etcd::proto::etcdserverpb::CompactionRequest;
    let dir = tempfile::tempdir().unwrap();
    let servers = start_three_members(dir.path(), |config| config.fault_controls = true).await;
    let servers: Vec<_> = servers.into_iter().flatten().collect();
    let status = MaintenanceClient::connect(servers[0].client_url())
        .await
        .unwrap()
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    let leader = &servers[status.leader as usize - 1];
    let follower = servers
        .iter()
        .find(|s| s.config().id != status.leader)
        .unwrap();
    let set_apply_delay = |delay_ms: u64| {
        reqwest::Client::new()
            .post(format!("{}/debug/apply-delay", follower.client_url()))
            .json(&serde_json::json!({ "delay_ms": delay_ms }))
            .send()
    };
    // Each apply on the follower waits 500 ms, so its barriers wait together.
    set_apply_delay(500)
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let revision = KvClient::connect(leader.client_url())
        .await
        .unwrap()
        .put(PutRequest {
            key: b"compact".to_vec(),
            value: b"here".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .header
        .unwrap()
        .revision;
    let mut requests = tokio::task::JoinSet::new();
    // A connection serves up to 200 concurrent streams.
    for connection in 0..4 {
        let channel = tonic::transport::Endpoint::from_shared(follower.client_url())
            .unwrap()
            .connect()
            .await
            .unwrap();
        for _ in 0..80 {
            let mut leases = LeaseClient::new(channel.clone());
            requests.spawn(async move {
                let grant = LeaseGrantRequest { ttl: 60, id: 0 };
                leases.lease_grant(grant).await.map(|_| ())
            });
        }
        if connection == 0 {
            let mut kv = KvClient::new(channel);
            requests.spawn(async move {
                let compact = CompactionRequest {
                    revision,
                    physical: false,
                };
                kv.compact(compact).await.map(|_| ())
            });
        }
    }
    let mut failures = vec![];
    while let Some(result) = requests.join_next().await {
        if let Err(status) = result.unwrap() {
            failures.push(status.message().to_owned());
        }
    }
    assert!(
        failures.is_empty(),
        "{} of 321 failed, first: {:?}",
        failures.len(),
        failures.first()
    );
    set_apply_delay(0).await.unwrap();
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

/// Three members with separate client and peer listeners on loopback.
async fn start_three_members_with_peer_listeners(dir: &std::path::Path) -> Vec<Server> {
    let mut reservations = vec![];
    let (mut peers, mut clients) = (BTreeMap::new(), BTreeMap::new());
    for id in 1..=3u64 {
        let client = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        clients.insert(id, format!("http://{}", client.local_addr().unwrap()));
        peers.insert(id, format!("http://{}", peer.local_addr().unwrap()));
        reservations.push((id, client, peer));
    }
    let mut configs = vec![];
    for (id, client, peer) in &reservations {
        let mut config = common::single_node(dir.join(id.to_string()));
        config.id = *id;
        config.listen = client.local_addr().unwrap();
        config.peer_listen = Some(peer.local_addr().unwrap());
        config.peers = peers.clone();
        config.client_peers = clients.clone();
        config.object_store = common::object_store(&dir.join("cluster"));
        configs.push(config);
    }
    drop(reservations);
    let mut servers = vec![];
    for config in configs {
        servers.push(Server::start(config).await.unwrap());
    }
    for server in &servers {
        ready(server).await;
    }
    servers
}

/// A leader that stops serving clients, as etcd's `Close` does before its leadership transfer:
/// its client listener closes at once, an open Watch stream gets events until the deadline, and
/// Raft keeps running, so `move_leader` works. A member without a peer listener refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_stops_serving_clients_and_still_transfers() {
    let dir = tempfile::tempdir().unwrap();
    let servers = start_three_members_with_peer_listeners(dir.path()).await;
    let leader = raft_leader(&servers).await;
    let follower = (leader + 1) % servers.len();
    let channel = tonic::transport::Endpoint::from_shared(servers[leader].client_url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let (send, receive) = tokio::sync::mpsc::channel(1);
    send.send(WatchRequest {
        request_union: Some(watch_request::RequestUnion::CreateRequest(
            WatchCreateRequest {
                key: b"drained".to_vec(),
                ..Default::default()
            },
        )),
    })
    .await
    .unwrap();
    let mut stream = WatchClient::new(channel.clone())
        .watch(tokio_stream::wrappers::ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    assert!(stream.message().await.unwrap().unwrap().created);

    let timeout = Duration::from_secs(8);
    let start = tokio::time::Instant::now();
    servers[leader].stop_serving_clients(timeout).await.unwrap();
    // It does not wait for the open Watch stream.
    assert!(start.elapsed() < timeout, "{:?}", start.elapsed());
    assert!(
        tokio::net::TcpStream::connect(servers[leader].client_addr())
            .await
            .is_err(),
        "the client listener accepts"
    );
    // New streams on the open connection fail soon after its GOAWAY. The call's return is not
    // a barrier for them: the connection task sends GOAWAY after the call, and h2 takes new
    // streams for about one round trip of its graceful close.
    let refused = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let mut request = tonic::Request::new(RangeRequest {
                key: b"drained".to_vec(),
                ..Default::default()
            });
            request.set_timeout(Duration::from_millis(500));
            if KvClient::new(channel.clone()).range(request).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(refused.is_ok(), "the open connection takes new streams");
    // A second call keeps the first deadline and returns at once.
    servers[leader].stop_serving_clients(timeout).await.unwrap();

    // Raft and the open stream work on: a write through a follower reaches the Watch.
    let target_id = servers[follower].config().id;
    servers[leader].move_leader(target_id).await.unwrap();
    let mut state = servers[leader].raft_state();
    observe(&mut state, |state| state.leader_id == target_id).await;
    put(&servers[follower], b"drained", b"event").await;
    let event = tokio::time::timeout(Duration::from_secs(2), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(event.events[0].kv.as_ref().unwrap().value, b"event");
    // The connection closes at the deadline.
    let closed = tokio::time::timeout(timeout + Duration::from_secs(5), stream.message())
        .await
        .expect("the connection stays open after the deadline");
    assert!(closed.is_err() || closed.unwrap().is_none());
    assert!(start.elapsed() >= timeout, "{:?}", start.elapsed());
    for server in servers {
        server.shutdown().await.unwrap();
    }

    let server = Server::start(common::single_node(dir.path().join("single")))
        .await
        .unwrap();
    ready(&server).await;
    let error = server.stop_serving_clients(timeout).await.unwrap_err();
    assert!(
        error.to_string().contains("also serves the peers"),
        "{error:#}"
    );
    put(&server, b"still", b"served").await;
    server.shutdown().await.unwrap();
}

/// Clients of the lost cluster: an old lease is gone, its key too, and a watch from a lost revision
/// is canceled as compacted, also after a restart without the recovery flags.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_turns_old_leases_and_watches_away() {
    use slatedb_etcd::proto::etcdserverpb::SnapshotRequest;
    let dir = tempfile::tempdir().unwrap();
    let source = Server::start(common::single_node(dir.path().join("source")))
        .await
        .unwrap();
    ready(&source).await;
    let url = source.client_url();
    let mut lease = LeaseClient::connect(url.clone()).await.unwrap();
    lease
        .lease_grant(LeaseGrantRequest { id: 77, ttl: 60 })
        .await
        .unwrap();
    let mut kv = KvClient::connect(url.clone()).await.unwrap();
    kv.put(PutRequest {
        key: b"owner".to_vec(),
        value: b"a".to_vec(),
        lease: 77,
        ..Default::default()
    })
    .await
    .unwrap();
    kv.put(PutRequest {
        key: b"plain".to_vec(),
        value: b"p".to_vec(),
        ..Default::default()
    })
    .await
    .unwrap();
    let save = async |name: &str| {
        let mut snapshot = MaintenanceClient::connect(url.clone())
            .await
            .unwrap()
            .snapshot(SnapshotRequest {})
            .await
            .unwrap()
            .into_inner();
        let mut bytes = Vec::new();
        while let Some(part) = snapshot.message().await.unwrap() {
            bytes.extend(part.blob);
        }
        let path = dir.path().join(name);
        std::fs::write(&path, &bytes).unwrap();
        (path, hex::encode(&bytes[bytes.len() - 32..]))
    };
    let (backup, digest) = save("snapshot").await;
    let mut lost = 0;
    for n in 0..20 {
        lost = kv
            .put(PutRequest {
                key: b"plain".to_vec(),
                value: vec![n],
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .header
            .unwrap()
            .revision;
    }
    let (other, _) = save("other").await;
    assert_eq!(source.restored_snapshot().await.unwrap(), None);
    source.shutdown().await.unwrap();
    let mut config = common::single_node(dir.path().join("target"));
    config.restore_snapshot = Some(backup.clone());
    config.recovery = Some(slatedb_etcd::state::recovery::Recovery {
        bump_revision: 1_000_000_000,
        drop_prefixes: vec![],
    });
    for _ in 0..2 {
        let server = Server::start(config.clone()).await.unwrap();
        ready(&server).await;
        let url = server.client_url();
        let mut lease = LeaseClient::connect(url.clone()).await.unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(LeaseKeepAliveRequest { id: 77 }).await.unwrap();
        let mut alive = lease
            .lease_keep_alive(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let reply: LeaseKeepAliveResponse = alive.message().await.unwrap().unwrap();
        assert_eq!(reply.ttl, 0);
        let mut kv = KvClient::connect(url.clone()).await.unwrap();
        let owner = kv
            .range(RangeRequest {
                key: b"owner".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(owner.kvs.is_empty());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(WatchRequest {
            request_union: Some(watch_request::RequestUnion::CreateRequest(
                WatchCreateRequest {
                    key: b"plain".to_vec(),
                    start_revision: lost + 1,
                    ..Default::default()
                },
            )),
        })
        .await
        .unwrap();
        let mut watch = WatchClient::connect(url)
            .await
            .unwrap()
            .watch(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let mut compacted = 0;
        for _ in 0..3 {
            let r = tokio::time::timeout(Duration::from_secs(5), watch.message())
                .await
                .expect("watch hangs")
                .unwrap()
                .unwrap();
            if r.canceled {
                compacted = r.compact_revision;
                break;
            }
        }
        assert!(compacted > 1_000_000_000, "{compacted}");
        let put = kv
            .put(PutRequest {
                key: b"plain".to_vec(),
                value: b"n".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(put.header.unwrap().revision > compacted);
        let restored = server.restored_snapshot().await.unwrap();
        assert_eq!(restored.as_deref(), Some(digest.as_str()));
        server.shutdown().await.unwrap();
        config.restore_snapshot = None;
        config.recovery = None;
    }
    // A supervisor can keep the flags of the first start, but not name another snapshot.
    config.restore_snapshot = Some(backup.clone());
    let server = Server::start(config.clone()).await.unwrap();
    ready(&server).await;
    server.shutdown().await.unwrap();
    config.restore_snapshot = Some(other);
    let error = Server::start(config).await.err().unwrap();
    assert!(
        format!("{error:#}").contains("new, empty data directory"),
        "{error:#}"
    );
}
