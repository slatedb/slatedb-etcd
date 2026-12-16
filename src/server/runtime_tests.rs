//! A member on its own runtime serves clients while every worker of the host runtime blocks.

use super::*;
use crate::proto::etcdserverpb::{
    kv_client::KvClient, lease_client::LeaseClient, watch_client::WatchClient,
    watch_request::RequestUnion, LeaseGrantRequest, LeaseKeepAliveRequest, PutRequest,
    RangeRequest, WatchCreateRequest, WatchRequest,
};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::Instant;
use tokio::runtime::{Builder, Runtime};

const HOST_WORKERS: usize = 2;
/// The longest time that the host workers block.
const BLOCK: Duration = Duration::from_secs(5);
/// The longest time of one request to the member on its own runtime.
const PROMPT: Duration = Duration::from_secs(1);

/// Opens when the host workers can continue.
#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

/// Block every worker of `host` in a sync wait on `gate`, for at most `BLOCK`. Return when all
/// workers block.
fn block_workers(host: &Runtime, gate: &Arc<Gate>) -> Vec<JoinHandle<()>> {
    let blocked = Arc::new(Barrier::new(HOST_WORKERS + 1));
    let tasks = (0..HOST_WORKERS)
        .map(|_| {
            let (gate, blocked) = (gate.clone(), blocked.clone());
            host.spawn(async move {
                blocked.wait();
                let open = gate.open.lock().unwrap();
                let _ = gate.changed.wait_timeout_while(open, BLOCK, |open| !*open);
            })
        })
        .collect();
    blocked.wait();
    tasks
}

fn config(dir: &std::path::Path, runtime: Option<tokio::runtime::Handle>) -> ServerConfig {
    let store = crate::object::test_store(dir);
    let mut config = ServerConfig::single_node(
        dir.join("member"),
        crate::object::Config::Test(store, "root".into()),
    );
    config.runtime = runtime;
    config
}

fn put(key: &str) -> PutRequest {
    PutRequest {
        key: key.into(),
        value: b"value".to_vec(),
        ..Default::default()
    }
}

/// The host blocks all its workers for seconds, as a host that waits on a sync lock or a sync
/// call in async code does. The member on its own runtime still serves Puts, Watch events, lease
/// keepalives, and Ranges at once. A member on the host runtime serves nothing until the workers
/// return.
#[test]
fn a_member_on_its_own_runtime_serves_while_the_host_workers_block() {
    let host = Builder::new_multi_thread()
        .worker_threads(HOST_WORKERS)
        .enable_all()
        .build()
        .unwrap();
    let member = MemberRuntime::new(2).unwrap();
    // The clients run on the test thread, apart from both runtimes.
    let clients = Builder::new_current_thread().enable_all().build().unwrap();
    let own_dir = tempfile::tempdir().unwrap();
    let host_dir = tempfile::tempdir().unwrap();
    let (own, on_host) = host.block_on(async {
        let own = Server::start(config(own_dir.path(), Some(member.handle())))
            .await
            .unwrap();
        let on_host = Server::start(config(host_dir.path(), None)).await.unwrap();
        for server in [&own, &on_host] {
            server.wait_ready(Duration::from_secs(15)).await.unwrap();
        }
        (own, on_host)
    });
    let (mut kv, mut host_kv, mut lease, id, (_watches, mut events)) = clients.block_on(async {
        let kv = KvClient::connect(own.client_url()).await.unwrap();
        let host_kv = KvClient::connect(on_host.client_url()).await.unwrap();
        let mut lease = LeaseClient::connect(own.client_url()).await.unwrap();
        let id = lease
            .lease_grant(LeaseGrantRequest { ttl: 30, id: 0 })
            .await
            .unwrap()
            .into_inner()
            .id;
        // The Watch feed runs on a task of the member runtime too.
        let (watches, requests) = tokio::sync::mpsc::channel(1);
        let create = WatchCreateRequest {
            key: b"key-".to_vec(),
            range_end: b"key.".to_vec(),
            ..Default::default()
        };
        watches
            .send(WatchRequest {
                request_union: Some(RequestUnion::CreateRequest(create)),
            })
            .await
            .unwrap();
        let mut events = WatchClient::connect(own.client_url())
            .await
            .unwrap()
            .watch(tokio_stream::wrappers::ReceiverStream::new(requests))
            .await
            .unwrap()
            .into_inner();
        assert!(events.message().await.unwrap().unwrap().created);
        (kv, host_kv, lease, id, (watches, events))
    });

    let gate = Arc::new(Gate::default());
    let blocked = block_workers(&host, &gate);
    let start = Instant::now();
    let slowest = clients.block_on(async {
        // The stream opens when the member answers its first request.
        let (renew, requests) = tokio::sync::mpsc::channel(1);
        renew.send(LeaseKeepAliveRequest { id }).await.unwrap();
        let mut renewals = lease
            .lease_keep_alive(tokio_stream::wrappers::ReceiverStream::new(requests))
            .await
            .unwrap()
            .into_inner();
        let mut slowest = Duration::ZERO;
        for i in 0..20 {
            let key = format!("key-{i}");
            let at = Instant::now();
            kv.put(put(&key)).await.unwrap();
            let event = events.message().await.unwrap().unwrap();
            assert_eq!(event.events[0].kv.as_ref().unwrap().key, key.as_bytes());
            if i > 0 {
                renew.send(LeaseKeepAliveRequest { id }).await.unwrap();
            }
            let renewed = renewals.message().await.unwrap().unwrap();
            assert_eq!((renewed.id, renewed.ttl), (id, 30));
            let range = kv
                .range(RangeRequest {
                    key: key.into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(range.kvs.len(), 1);
            slowest = slowest.max(at.elapsed());
        }
        // The member on the host runtime has no free worker.
        let stalled = tokio::time::timeout(PROMPT, host_kv.put(put("stalled"))).await;
        assert!(
            stalled.is_err(),
            "a member on the blocked host runtime replied"
        );
        slowest
    });
    let served = start.elapsed();
    assert!(
        blocked.iter().all(|task| !task.is_finished()),
        "the host workers returned after {served:?}"
    );
    assert!(slowest < PROMPT, "the slowest request took {slowest:?}");
    gate.open();

    clients.block_on(async { host_kv.put(put("later")).await.unwrap() });
    host.block_on(async {
        for task in blocked {
            task.await.unwrap();
        }
        own.shutdown().await.unwrap();
        on_host.shutdown().await.unwrap();
    });
    // The runtime drops without a wait, even in async code.
    host.block_on(async move { drop(member) });
}

/// A start on a stopped member runtime fails with an error, not a panic.
#[tokio::test]
async fn a_start_on_a_stopped_runtime_fails() {
    let dir = tempfile::tempdir().unwrap();
    let member = MemberRuntime::new(1).unwrap();
    let handle = member.handle();
    drop(member);
    let error = Server::start(config(dir.path(), Some(handle)))
        .await
        .err()
        .unwrap();
    assert_eq!(
        error.to_string(),
        "the member runtime stopped during startup"
    );
}
