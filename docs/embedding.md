# Embed a member in Rust

Use `server::Server` to run a member inside a Rust process. The CLI uses the same API.
The host owns the Tokio runtime, logging, process signals, and shutdown policy.
The library installs the Rustls ring provider only when the process has no default provider.

This API is experimental. Pin a reviewed Git commit because the crate is not published to crates.io.
The Rust API can change before a stable release.

```toml
[dependencies]
anyhow = "1"
slatedb-etcd = { git = "https://github.com/slatedb/slatedb-etcd", rev = "<reviewed-commit>" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Start and stop

```rust
use std::time::Duration;
use slatedb_etcd::server::{Server, ServerConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let s3 = slatedb_etcd::object::S3 {
        bucket: "my-bucket".into(),
        region: "us-east-1".into(),
        endpoint: None,
        prefix: "slatedb-etcd".into(),
        allow_http: false,
    };
    let objects = slatedb_etcd::object::Config::S3(s3);
    let server = Server::start(ServerConfig::single_node("data/member-1", objects)).await?;
    let ready = server.wait_ready(Duration::from_secs(10)).await;
    if ready.is_ok() {
        println!("Client endpoint: {}", server.client_url());
    }
    let shutdown = server.shutdown().await;
    ready.and(shutdown)?;
    Ok(())
}
```

`start` validates configuration, binds both listeners, and opens the Raft log and object storage.
The log open recovers the log from all its files, which can take seconds for a large log. This step
and the other sync file work of the start (the data directory, the disk cache lock, the object store
binding, the AutoTLS files, and the JWT key files) run on the Tokio blocking pool. So a start does
not block an async worker of the host, but it uses one blocking thread for that time.
Startup does not wait for leader election.
This lets the host start all initial members without deadlock.
If the caller cancels startup, an owned task completes initialization.
It then shuts down any unclaimed member.
`wait_ready` confirms a ReadIndex with the quorum and waits for local apply.
Readiness describes that instant. A later failure can make the member unavailable.

`ServerConfig::single_node` creates member 1 on the given object store, with plaintext loopback
transport and an assigned port. Every member needs an S3-compatible store.
Use `server.config().clone()` to obtain the effective configuration, including assigned ports.
Preserve that configuration for restart. A production deployment should use fixed advertised URLs.

`wait` reports termination and propagates member, listener, and worker failures.
The host can select between `wait` and its own shutdown signal.
`shutdown` stops network connections and waits for apply, storage, and log workers.
It releases the directory lock before returning. Do not cancel shutdown or stop the runtime early.
Dropping `Server` requests shutdown but cannot wait for completion.

Shutdown can interrupt a request with an unknown result. Acknowledged writes remain in durable Raft.
Shutdown does not require a new state checkpoint. Recovery replays any required log entries.
An object store outage can delay shutdown while SlateDB finishes existing I/O.
There is no fixed shutdown deadline.

The [complete example](../examples/embedded.rs) writes and reads through the generated gRPC client:

```sh
scripts/cargo.sh run --locked --example embedded -- tmp/embedded-demo
```

## Run the member on its own runtime

By default the member runs all its tasks on the runtime that calls `Server::start`: the Raft loop,
apply, the peer links, the gRPC handlers, and SlateDB. A host thread that blocks a worker of that
runtime, as in a sync lock wait or a sync call in async code, then delays elections, lease
keepalives, and every request. The member also takes blocking locks on the workers. A long hold
of one of them blocks the worker that waits for it, and the host shares that worker.

Give the member a runtime of its own with `MemberRuntime` and `ServerConfig::runtime`:

```rust
use slatedb_etcd::server::{MemberRuntime, Server};

let runtime = MemberRuntime::new(4)?;
config.runtime = Some(runtime.handle());
let server = Server::start(config).await?;
// ...
server.shutdown().await?;
drop(runtime);
```

`MemberRuntime::new` builds a multi-thread runtime with the given number of worker threads.
Two to four workers suit one member. Several members can share one runtime.
The host can also give the handle of any runtime that it owns. The `Server` methods work from any
runtime, and the host gRPC services and HTTP routes run on the member runtime.

Shut down each member on a runtime before the runtime drops. A drop of `MemberRuntime` stops its
tasks without a wait, so it is safe in async code. A runtime that the host owns must also stop
with `Runtime::shutdown_background`, or drop on a thread outside every runtime.
A start on a stopped runtime fails.

## Configure a cluster

Create one `ServerConfig` for each member. Set these fields before `Server::start`:

| Fields | Requirement |
| --- | --- |
| `id`, `cluster_id`, `dir` | Use a unique member ID and directory, with one shared cluster ID. |
| `name` | Set the member name in member lists, as etcd's `--name`; `node-{id}` by default. |
| `listen`, `peer_listen` | Set the local client and peer socket addresses. |
| `peers` | Map every initial member ID to its peer URL. Include the local member. |
| `client_peers` | Map member IDs to their client URLs. Separate listeners need every member. |
| `client_tls`, `peer_tls` | Set certificate, key, and trusted CA paths, and allowed CNs. |
| `allow_remote` | Require separate listeners and mutual client and peer TLS for remote hosts. |
| `allow_insecure_remote` | Permit remote hosts without TLS. It excludes `allow_remote`. |
| `object_store` | Set `object::Config::S3` or `S3Client`. Every member needs an object store. |
| `log_memory`, `quota_bytes` | Set separate log budgets and the logical data quota. |
| `max_request_bytes` | Set the largest client write; 1.5 MiB by default, as in etcd. |
| `snapshot_every` | Set the automatic checkpoint interval. Zero disables it. |
| `snapshot_min_bytes` | Set the log bytes an automatic checkpoint waits for. Zero disables it. |
| `log_file_bytes` | Set the size of one Raft log file. Truncation frees whole files. |
| `auth_token` | Select the same simple or JWT token configuration as the CLI. |
| `auth_token_ttl` | Set the seconds that a simple token stays good after its last use. |
| `join`, `restore_snapshot` | Select member join or native restore. They cannot both be enabled. |
| `recovery` | [Recover](administration.md#recover-a-lost-cluster) with `restore_snapshot`. |
| `view_max_age` | Set the age of the oldest unflushed write that starts a checkpoint. |
| `strict_reconfiguration` | Enable quorum health checks for membership changes. |
| `initial_election_tick_advance` | Advance the election timer at start, as etcd; on by default. |
| `max_learners` | Most learners that a member add can leave; 1 by default, as in etcd. |
| `host_services` | Serve host gRPC services and HTTP routes on the client listener. |
| `runtime` | Run the member on this Tokio runtime, not on the runtime of the caller. |

`allow_insecure_remote` permits remote listeners, peer URLs, and client URLs without TLS.
Use it only on a network that the host protects, such as a private network or a service mesh.
Any host that can reach a plaintext listener can send Raft messages and use the etcd API.
The CLI has no flag for it.

`object::Config::S3` makes the member's client with the default pool (`object::Pool`: 32 idle
connections for 20 s). To set another pool, or to share one client with the host's own requests to
the same bucket, make the client with `S3::store_with` and pass it in `object::Config::S3Client`:

```rust
let pool = slatedb_etcd::object::Pool {
    max_idle: 16,
    idle_timeout: Duration::from_secs(15),
};
let store = s3.store_with(pool)?;
let objects = slatedb_etcd::object::Config::S3Client { s3, store: store.clone() };
// The host sends its own requests through `store` too.
```

The member sends every request through that client and uses `s3` for its namespace and binding.
Share a client only when the host and the member use the same Tokio runtime. The runtime that opens
a connection also drives it. So when the member has a runtime of its own (`ServerConfig::runtime`),
a blocked host runtime stalls the member's requests, and a request of the host can fail when the
member's runtime ends. In that case, give the member its own client.

Start all initial members before waiting for readiness.
A three-voter group needs two available voters.
See [configuration](configuration.md), [administration](administration.md), and
[remote storage](remote-storage.md) for field semantics and storage ownership rules.

Multiple members can run in one process with separate directories and ports.
They share one process failure domain. Use separate processes or machines for failure isolation.

## Follow the Raft role

`Server::raft_state` returns a `tokio::sync::watch::Receiver<RaftState>`.
`RaftState` holds the member ID, leader ID, term, applied index, and learner and leader flags.
The first value comes from the recovered Raft state, before `Server::start` returns.
It holds the recovered term and applied index, and no leader. A joining member is a learner.
The Raft owner publishes a new value after each change, at the end of an event batch.
The term in a sequence of values never decreases. A learner is never the leader.
`retired` says that [another cluster replaced this one](administration.md#recover-a-lost-cluster).
The member then never leads again, but it still gives a backup, so keep it running.

A watch keeps only the latest value. A slow receiver can miss an intermediate leader or term.
A member can lose and regain leadership between two reads, so `is_leader` can stay true.
Key leader work on `RaftState::leader_term`, and stop the work of an earlier term:

```rust
let mut states = server.raft_state();
let mut leading = None;
loop {
    let term = states.borrow_and_update().leader_term();
    if term != leading {
        stop_leader_work(leading); // The work of an earlier term is no longer valid.
        if let Some(term) = term {
            start_leader_work(term);
        }
        leading = term;
    }
    if states.changed().await.is_err() {
        break; // The member stopped.
    }
}
```

Do not hold the guard of `borrow` or `borrow_and_update`, as across a slow call or a wait.
The Raft owner writes each new value under the lock of this guard. While the host holds it, the
Raft loop stops on that write, and with it elections, heartbeats, and every request. Copy the
value out at once, as the example above does.

`Server::move_leader(target)` transfers leadership to the voter `target`, like etcd's
Maintenance MoveLeader. The local member must be the leader. The call has root permission.
It returns when the target leads, or fails after 10 seconds.

`Server::stop_serving_clients(timeout)` stops the client service before a shutdown, like the first
step of etcd's `Etcd.Close`. The client and metrics listeners close. HTTP/2 connections get
GOAWAY, and their open streams continue until `timeout` or `shutdown`. The call does not wait for
these streams. Its return is not a barrier for RPCs on open connections: they can start a new
stream for about one round trip after it. Raft and the peer listener keep running. A host that
stops a leader can call it, then `move_leader`, then `shutdown`. Clients then look for another
member before the transfer. It requires a separate peer listener.

## Integrate clients

Rust callers can use the generated Tonic clients in `proto::etcdserverpb`.
These clients expose KV, Txn, Watch, Lease, Auth, Cluster, and Maintenance methods.
`proto::v3lockpb` and `proto::v3electionpb` have the clients of the Lock and Election services.
Requests use the same gRPC handlers as external clients, including authentication and authorization.
The lifecycle API does not expose unrestricted access to the state machine.

## Serve host services

A host can serve its own gRPC services and HTTP routes on the client port.
Add them to `ServerConfig::host_services` before `Server::start`:

```rust
use slatedb_etcd::server::HostServices;

config.host_services = HostServices::default()
    .add_grpc_service(my_pb::my_server::MyServer::new(service))
    .add_grpc_descriptors(include_bytes!(concat!(env!("OUT_DIR"), "/my_descriptor.bin")))
    .merge_http(axum::Router::new().route("/my/api", axum::routing::get(handler)));
```

The services must use the Tonic 0.14 and axum 0.8 versions of this crate.
The built-in etcd services and HTTP paths keep precedence.
`start` rejects a gRPC service with a built-in name, such as `etcdserverpb.KV`.
A host service named `v3lockpb.Lock` or `v3electionpb.Election` replaces the service of the member.
It also rejects a service name that is added twice.
It also rejects a gRPC service that no descriptor set of `add_grpc_descriptors` describes.
`tonic_prost_build::Builder::file_descriptor_set_path` writes such a set.
Two sets can describe a method in the same way. `start` rejects two different descriptions.
A host HTTP route on a built-in path, such as `/metrics`, is never reached.
A request that matches no route gets the usual 404 or gRPC reply.
A separate peer listener serves no host route.

Host services use the client TLS settings of the listener.
They do not use etcd authentication.
The `grpc_server_*` meters count host gRPC calls like etcd calls, by service and method.
Set `ServerConfig::metrics` to `MetricsLevel::Extensive` for `grpc_server_handling_seconds`.
This level adds only that histogram. See [host gRPC services](metrics.md#host-grpc-services).

## Export host metrics

A host can export its own Prometheus metrics in the scrape of the member.
Give the member the registry of the host with `HostServices::metrics_registry`:

```rust
use slatedb_etcd::prometheus::{IntCounter, Registry};

let registry = Registry::new();
let requests = IntCounter::new("my_requests_total", "Host requests.")?;
registry.register(Box::new(requests.clone()))?;
config.host_services = HostServices::default().metrics_registry(registry);
```

The member registers its meters in this registry when it starts.
`/metrics` on the client listener and on each `listen_metrics_urls` listener serves the registry.
One scrape then returns the host metrics and the member metrics.
The prefix and the common labels of a registry from `Registry::new_custom` apply to all of them.
Use the `prometheus` crate that `slatedb_etcd::prometheus` re-exports.
The member does not read the default registry of the `prometheus` crate.

The member uses the names `etcd_*`, `slatedb_etcd_*`, `grpc_server_*`, and `promhttp_*`.
On Linux it also uses `process_*`. Its [SlateDB metrics](metrics.md#slatedb-metrics) use
`slatedb_*` with the label `db="member"`.
`start` fails when the registry already has one of the member names, and the error names it.
A host registration of a member name after the start also fails.
The meters stay in the registry after shutdown or a failed start.
Give each start a new registry.
Without a registry, the member uses a registry of its own and serves only that one.

A host can export the SlateDB metrics of its own databases in the same registry.
`SlateDbMetrics` is a SlateDB recorder whose series have a `db` label:

```rust
use slatedb_etcd::server::SlateDbMetrics;

let metrics = SlateDbMetrics::register(&registry, "catalog")?;
let db = slatedb::Db::builder("catalog", store)
    .with_metrics_recorder(metrics.clone())
    .build()
    .await?;
```

Each recorder in a registry needs its own `db` value. The member uses `member`.
`register` fails for a value that the registry already has, and the error names it.
Several databases can share one recorder, such as a writer and its readers.
Their series with the same labels then add up.

Go programs use the official `go.etcd.io/etcd/client/v3` client.
Configure it with the advertised client endpoints.
This release does not provide a Go process embedding API or an `embed.Etcd` replacement.
See [compatibility](../COMPATIBILITY.md) for protocol differences and supported operations.

The Rust integration tests start real members in the test process.
They check Watch, Lease, quorum readiness, leader failure, and authentication.
They also check connection shutdown and immediate directory reuse.
The normal compatibility suite also exercises this lifecycle through the CLI.

```sh
scripts/cargo.sh test --locked --test embedded
```
