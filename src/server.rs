//! Start an etcd-compatible member inside an existing Tokio runtime.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::api::{router, ApiState};
use crate::grpc::app::{App, HostGrpc, Listener};
pub use crate::node::RaftState;
use crate::node::{Event, LogMemory, Node, NodeOptions};
use crate::proto::etcdserverpb::{request_op, RangeRequest, RequestOp};

pub use crate::metrics::{MetricsLevel, SlateDbMetrics};

/// The default age limit of unflushed shared-mode writes.
pub const DEFAULT_VIEW_MAX_AGE: Duration = Duration::from_secs(10);
/// The default time that a shared-mode read view may pin its base checkpoint.
pub const DEFAULT_VIEW_PIN_MAX: Duration = Duration::from_secs(5 * 60);
/// The default soft limit of the shared-mode overlay.
pub const DEFAULT_OVERLAY_MAX_BYTES: u64 = 1 << 30;

/// The default quota usage fraction for the early warning.
pub const DEFAULT_QUOTA_WARNING_FRACTION: f64 = 0.8;

/// gRPC services and HTTP routes of the host on the client listener, next to the etcd services.
///
/// The built-in gRPC services and HTTP paths keep precedence. `Server::start` rejects a gRPC
/// service with the name of a built-in service, or a name that is added twice. A host HTTP
/// route on a built-in path is never reached. A request that matches no route gets the usual
/// reply. The host services see no etcd authentication.
///
/// The `grpc_server_*` meters of the etcd services also count the host gRPC services. They
/// read the methods from the descriptors of `add_grpc_descriptors`, and `Server::start` rejects
/// a host gRPC service without them.
#[derive(Clone, Default)]
pub struct HostServices {
    names: Vec<&'static str>,
    grpc: tonic::service::Routes,
    http: Option<axum::Router>,
    registry: Option<prometheus::Registry>,
    descriptors: Vec<Vec<u8>>,
}

impl HostServices {
    /// Serve a tonic service, such as a generated `FooServer`, at `/<NAME>/<method>`.
    pub fn add_grpc_service<S>(mut self, service: S) -> Self
    where
        S: tower::Service<axum::http::Request<tonic::body::Body>, Error = std::convert::Infallible>
            + tonic::server::NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Response: axum::response::IntoResponse,
        S::Future: Send + 'static,
    {
        // An axum route conflict panics. `validate` reports the duplicate name instead.
        if !self.names.contains(&S::NAME) {
            self.grpc = self.grpc.add_service(service);
        }
        self.names.push(S::NAME);
        self
    }

    /// Describe the methods of the host gRPC services with an encoded protobuf
    /// `FileDescriptorSet`, such as the file of `tonic_prost_build`'s `file_descriptor_set_path`.
    /// The set can describe other services too. The member uses the methods of the services that
    /// the host adds, and counts their calls in the `grpc_server_*` meters. Two sets can describe
    /// a method in the same way, but `Server::start` rejects two different descriptions.
    pub fn add_grpc_descriptors(mut self, file_descriptor_set: &[u8]) -> Self {
        self.descriptors.push(file_descriptor_set.to_vec());
        self
    }

    /// Serve the routes of `router` after the built-in HTTP paths.
    pub fn merge_http(mut self, router: axum::Router) -> Self {
        self.http = Some(match self.http.take() {
            Some(http) => http.merge(router),
            None => router,
        });
        self
    }

    /// Register the meters of the member in `registry`, and serve `registry` at `/metrics`.
    /// The host registers its own metrics in it, and one scrape returns both.
    ///
    /// `Server::start` fails when the registry already has a metric name of the member. A later
    /// host registration of such a name fails in the same way. The meters stay registered after
    /// shutdown or a failed start, so give each start a new registry. Without a registry, the
    /// member uses a registry of its own.
    pub fn metrics_registry(mut self, registry: prometheus::Registry) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Check the services, and return the methods of the host gRPC services.
    fn validate(&self) -> Result<Vec<crate::metrics::GrpcMethod>> {
        use prost::Message as _;
        for (index, name) in self.names.iter().enumerate() {
            ensure!(
                !crate::grpc::app::is_builtin(name),
                "the host gRPC service {name} has the name of a built-in service"
            );
            ensure!(
                !self.names[..index].contains(name),
                "the host gRPC service {name} is added twice"
            );
        }
        let mut methods: Vec<crate::metrics::GrpcMethod> = Vec::new();
        for encoded in &self.descriptors {
            let set = prost_types::FileDescriptorSet::decode(encoded.as_slice())
                .context("a host gRPC file descriptor set does not decode")?;
            let described =
                crate::metrics::GrpcMethod::described(&set, |name| self.names.contains(&name));
            // Keep one copy of a method that two sets describe in the same way.
            for method in described {
                let known = methods.iter().find(|known| {
                    (&known.service, &known.method) == (&method.service, &method.method)
                });
                match known {
                    Some(known) => ensure!(
                        known.shape == method.shape,
                        "the host gRPC method /{}/{} has conflicting descriptors: {} and {}",
                        method.service,
                        method.method,
                        known.shape,
                        method.shape
                    ),
                    None => methods.push(method),
                }
            }
        }
        for name in &self.names {
            ensure!(
                methods.iter().any(|method| method.service == *name),
                "the host gRPC service {name} has no method descriptors: \
                 add its file descriptor set with add_grpc_descriptors"
            );
        }
        Ok(methods)
    }

    fn grpc(&self) -> Option<HostGrpc> {
        (!self.names.is_empty()).then(|| HostGrpc {
            names: self.names.clone(),
            router: self.grpc.clone().prepare().into_axum_router(),
        })
    }
}

/// Configuration for one member. Preserve its ID, cluster ID, and directory across restarts.
#[derive(Clone)]
pub struct ServerConfig {
    pub id: u64,
    /// The member name in member lists, like etcd's `--name`. `None` selects `node-{id}`.
    /// A started member publishes it. A member that was added but has not started has an
    /// empty name, as in etcd.
    pub name: Option<String>,
    pub cluster_id: String,
    pub dir: PathBuf,
    pub listen: SocketAddr,
    pub peer_listen: Option<SocketAddr>,
    /// Extra HTTP or HTTPS listeners for Prometheus scrapes.
    pub listen_metrics_urls: Vec<String>,
    pub metrics: MetricsLevel,
    pub peers: BTreeMap<u64, String>,
    pub client_peers: BTreeMap<u64, String>,
    pub allow_remote: bool,
    /// Permit remote listeners, peer URLs, and client URLs without TLS. Off by default. The host
    /// must protect the network, for example with a private network or a service mesh. It
    /// excludes `allow_remote`, which requires mutual TLS.
    pub allow_insecure_remote: bool,
    pub client_tls: crate::tls::Options,
    pub peer_tls: crate::tls::Options,
    pub object_store: crate::object::Config,
    pub snapshot_every: u64,
    /// Interval between idle Watch progress responses.
    pub watch_progress_notify_interval: Duration,
    /// Automatic log truncation waits for this many appended log bytes.
    pub snapshot_min_bytes: u64,
    /// Size of one Raft log file.
    pub log_file_bytes: u64,
    pub log_memory: LogMemory,
    /// Weight budgets for cached SST blocks and SST metadata.
    pub state_cache: crate::state::StateCache,
    /// The directory that holds the SST disk cache in its `sst-cache` subdirectory. `None` uses
    /// the data directory. Another filesystem keeps cache writeback away from the Raft log.
    pub state_disk_cache_dir: Option<PathBuf>,
    /// Zero selects the default 2 GiB quota. A negative value disables the quota.
    pub quota_bytes: i64,
    /// The largest proposal of a client request, like etcd's `--max-request-bytes`. 1.5 MiB by
    /// default. Each etcd gRPC service receives messages up to this size plus 512 KiB.
    /// A write must also fit in one 8 MiB Raft log entry, so a larger write fails at any setting.
    pub max_request_bytes: usize,
    /// Quota usage fraction that raises the early warning. Zero disables the warning.
    pub quota_warning_fraction: f64,
    /// Automatic compaction retention, as etcd's `--auto-compaction-*` flags select it.
    /// `None` disables automatic compaction.
    pub auto_compaction: Option<crate::compactor::Retention>,
    pub auth_token: String,
    /// The seconds that a simple token stays good after its last use, as etcd's
    /// `--auth-token-ttl`. Zero selects the default.
    pub auth_token_ttl: u64,
    pub strict_reconfiguration: bool,
    /// The most learners that a member add can leave. The leader's value applies.
    pub max_learners: u32,
    /// A read replica: this member refuses the write probe before a promotion, and stops if it is
    /// a voter. See `--replica`.
    pub replica: bool,
    pub join: bool,
    pub restore_snapshot: Option<PathBuf>,
    /// The restored cluster replaces one whose last writes can be lost. All members of the new
    /// cluster need the same value. See `docs/administration.md#recover-a-lost-cluster`.
    pub recovery: Option<crate::state::recovery::Recovery>,
    /// Shared mode: flush and publish a checkpoint when the oldest unflushed write is this old.
    pub view_max_age: Duration,
    /// Shared mode: a read fails with a retryable error when its view is older than this.
    pub view_pin_max: Duration,
    /// Shared mode: new client writes wait above this overlay size, up to the request
    /// timeout, and apply waits above twice this size.
    pub overlay_max_bytes: u64,
    /// Shared mode: whether the leader deletes old view checkpoints. `Fenced` by default.
    pub view_retention: crate::state::ViewRetention,
    /// Serve the `/debug` fault controls (partition, delays, log faults). Off by default.
    pub fault_controls: bool,
    /// etcd's `--heartbeat-interval` and `--election-timeout`. 100 ms and 1 s by default.
    pub raft_timing: crate::node::RaftTiming,
    /// etcd's `--initial-election-tick-advance`: a member of more than one voter that sees more
    /// than one active peer within 5 s of its start adds the election timeout less two ticks to
    /// its election timer, and stops one tick before its randomized timeout. On by default.
    pub initial_election_tick_advance: bool,
    /// The gRPC services and HTTP routes of the host on the client listener. None by default.
    pub host_services: HostServices,
    /// The Tokio runtime of the member's tasks. `None` uses the runtime that calls `start`.
    /// See `MemberRuntime`.
    pub runtime: Option<tokio::runtime::Handle>,
    /// Tests: the wall clock of the shared writer.
    #[cfg(test)]
    pub(crate) now_ms: Option<crate::node::Millis>,
    /// Tests: the shared writer compacts only the jobs that a test submits.
    #[cfg(test)]
    pub(crate) manual_compaction: bool,
    /// Tests: the retries of each store call of the shared writer. See `Source::writer_retries`.
    #[cfg(test)]
    pub(crate) writer_retries: Option<u32>,
    /// Tests: the Raft loop starts only when this switch is false.
    #[cfg(test)]
    pub(crate) hold_raft_loop: Option<watch::Receiver<bool>>,
}

/// A free local port for a test member. A port 0 listener returns its port to the pool, and a
/// parallel test can take it. This process never gives out one port twice.
#[cfg(test)]
pub(crate) fn test_port() -> String {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let _ = NEXT.compare_exchange(
        0,
        21_000 + (std::process::id() % 1_000) as u16 * 10,
        Ordering::Relaxed,
        Ordering::Relaxed,
    );
    loop {
        let port = NEXT.fetch_add(1, Ordering::Relaxed);
        assert!(port < 32_000, "no free test port");
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return format!("127.0.0.1:{port}");
        }
    }
}

impl ServerConfig {
    /// Create a single-member configuration on `object_store`, with an assigned loopback port.
    pub fn single_node(dir: impl Into<PathBuf>, object_store: crate::object::Config) -> Self {
        let address = "127.0.0.1:0";
        Self {
            id: 1,
            name: None,
            cluster_id: "slatedb-raft-poc".into(),
            dir: dir.into(),
            listen: address.parse().unwrap(),
            peer_listen: None,
            listen_metrics_urls: Vec::new(),
            metrics: MetricsLevel::Basic,
            peers: BTreeMap::from([(1, address.into())]),
            client_peers: BTreeMap::from([(1, address.into())]),
            allow_remote: false,
            allow_insecure_remote: false,
            client_tls: crate::tls::Options::default(),
            peer_tls: crate::tls::Options::default(),
            object_store,
            watch_progress_notify_interval: crate::grpc::DEFAULT_WATCH_PROGRESS_INTERVAL,
            snapshot_every: 10_000,
            snapshot_min_bytes: crate::node::DEFAULT_SNAPSHOT_MIN_BYTES,
            log_file_bytes: crate::storage::DEFAULT_LOG_FILE_BYTES,
            log_memory: LogMemory::default(),
            state_cache: crate::state::StateCache::default(),
            state_disk_cache_dir: None,
            quota_bytes: 0,
            max_request_bytes: crate::node::DEFAULT_MAX_REQUEST_BYTES,
            quota_warning_fraction: DEFAULT_QUOTA_WARNING_FRACTION,
            auto_compaction: None,
            auth_token: "simple".into(),
            auth_token_ttl: crate::auth::DEFAULT_SIMPLE_TOKEN_TTL,
            strict_reconfiguration: true,
            max_learners: crate::cluster::DEFAULT_MAX_LEARNERS,
            replica: false,
            join: false,
            restore_snapshot: None,
            recovery: None,
            view_max_age: DEFAULT_VIEW_MAX_AGE,
            view_pin_max: DEFAULT_VIEW_PIN_MAX,
            overlay_max_bytes: DEFAULT_OVERLAY_MAX_BYTES,
            view_retention: crate::state::ViewRetention::Fenced,
            fault_controls: false,
            raft_timing: crate::node::RaftTiming::default(),
            initial_election_tick_advance: true,
            host_services: HostServices::default(),
            runtime: None,
            #[cfg(test)]
            now_ms: None,
            #[cfg(test)]
            manual_compaction: false,
            #[cfg(test)]
            writer_retries: None,
            #[cfg(test)]
            hold_raft_loop: None,
        }
    }
}

/// A multi-thread Tokio runtime that runs only members, apart from the runtime of the host.
///
/// Set `ServerConfig::runtime` to its handle. A host thread that blocks then cannot delay the
/// Raft loop, apply, or the gRPC handlers of the member. Shut down each member on it before it
/// drops. A drop stops the runtime without a wait for its tasks, so a drop in async code is safe.
pub struct MemberRuntime {
    runtime: Option<tokio::runtime::Runtime>,
}

impl MemberRuntime {
    /// Build a runtime with `workers` worker threads, at least one. Two to four suit one member.
    pub fn new(workers: usize) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers.max(1))
            .thread_name("slatedb-etcd")
            .enable_all()
            .build()
            .context("build the member runtime")?;
        Ok(Self {
            runtime: Some(runtime),
        })
    }

    /// The handle for `ServerConfig::runtime`.
    pub fn handle(&self) -> tokio::runtime::Handle {
        self.runtime.as_ref().unwrap().handle().clone()
    }
}

impl Drop for MemberRuntime {
    fn drop(&mut self) {
        // A plain drop panics in async code, and waits for blocking tasks.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// An owned member. Call `shutdown` and await it before reusing its directory.
///
/// Dropping this handle requests shutdown. It cannot wait for background tasks.
/// The host must keep its Tokio runtime alive until shutdown finishes.
pub struct Server {
    config: ServerConfig,
    events: mpsc::Sender<Event>,
    stop: watch::Sender<bool>,
    /// The deadline of `stop_serving_clients`, once called.
    drain: watch::Sender<Option<tokio::time::Instant>>,
    /// The client and metrics listeners that closed and asked their connections to close.
    closed: watch::Receiver<usize>,
    client_loops: usize,
    raft_state: watch::Receiver<RaftState>,
    shared: std::sync::Arc<crate::state::shared::Source>,
    task: Option<JoinHandle<Result<()>>>,
    /// Tests: the switch that holds apply. See `Node::apply_hold`.
    #[cfg(test)]
    apply_hold: watch::Sender<bool>,
}

impl Server {
    /// Bind all listeners and recover storage. This does not wait for a Raft quorum.
    ///
    /// The host owns logging, process signals, and the Tokio runtime. The member's tasks run on
    /// `ServerConfig::runtime`, or on the runtime of the caller.
    pub async fn start(config: ServerConfig) -> Result<Self> {
        // A cancelled caller must not interrupt storage initialization or cleanup. Every task of
        // the member comes from this task, so they all run on its runtime.
        let task = match config.runtime.clone() {
            Some(runtime) => runtime.spawn(Self::start_inner(config)),
            None => tokio::spawn(Self::start_inner(config)),
        };
        match task.await {
            Ok(result) => result,
            Err(error) if error.is_cancelled() => {
                anyhow::bail!("the member runtime stopped during startup")
            }
            Err(error) => Err(error).context("server startup panicked"),
        }
    }

    async fn start_inner(mut config: ServerConfig) -> Result<Self> {
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
        config.log_memory.validate()?;
        config.state_cache.validate()?;
        let host_methods = config.host_services.validate()?;
        ensure!(
            config.max_request_bytes > 0,
            "the request size limit must be positive"
        );
        ensure!(
            (0.0..=1.0).contains(&config.quota_warning_fraction),
            "the quota warning fraction must be from 0 to 1"
        );
        // A directly built retention gets the same zero and sign rules as the flags.
        config.auto_compaction = config
            .auto_compaction
            .map(crate::compactor::Retention::validate)
            .transpose()?
            .flatten();
        ensure!(
            !config.join || config.restore_snapshot.is_none(),
            "join cannot restore a snapshot"
        );
        if let Some(recovery) = &config.recovery {
            ensure!(
                config.restore_snapshot.is_some(),
                "a recovery needs a snapshot to restore"
            );
            recovery.validate()?;
        }
        ensure!(
            config.id != 0 && !config.peers.contains_key(&0),
            "invalid member ID"
        );
        ensure!(
            config.name.as_ref().is_none_or(|name| !name.is_empty()),
            "the member name must not be empty"
        );
        let peer_address = config.peer_listen.unwrap_or(config.listen);
        let mut client_options = config.client_tls.clone();
        let mut peer_options = config.peer_tls.clone();
        let mut client_tls = client_options.server()?;
        let mut peer_tls = peer_options.server()?;
        let client_auto = client_tls.is_none() && client_options.auto_tls.is_some();
        let peer_auto = peer_tls.is_none() && peer_options.auto_tls.is_some();
        let client_secure = client_tls.is_some() || client_auto;
        let peer_secure = peer_tls.is_some() || peer_auto;
        if !peer_auto {
            peer_options.auto_tls = None;
        }
        let mut transport = peer_options.transport()?;
        // A JWT token option reads its key files.
        let tokens = {
            let option = config.auth_token.clone();
            tokio::task::spawn_blocking(move || crate::auth::TokenIssuer::parse(&option))
                .await??
                .with_simple_ttl(config.auth_token_ttl)
        };
        ensure!(
            config.peer_listen.is_some() || (!client_secure && !peer_secure),
            "TLS requires a separate peer listener"
        );
        ensure!(
            !peer_secure || peer_options.client_auth || peer_auto,
            "peer TLS requires mutual authentication"
        );
        ensure!(
            !(config.allow_remote && config.allow_insecure_remote),
            "allow_remote requires mutual TLS and excludes allow_insecure_remote"
        );
        if config.allow_remote {
            ensure!(
                config.peer_listen.is_some()
                    && client_tls.is_some()
                    && config.client_tls.client_auth
                    && peer_tls.is_some()
                    && peer_options.client_auth,
                "remote mode requires separate listeners and mutual client and peer TLS"
            );
        }
        let remote = config.allow_remote || config.allow_insecure_remote;
        ensure!(
            remote || config.listen.ip().is_loopback(),
            "remote listeners require allow_remote or allow_insecure_remote"
        );
        ensure!(
            remote || peer_address.ip().is_loopback(),
            "remote peer listeners require allow_remote or allow_insecure_remote"
        );
        for address in config.peers.values() {
            crate::tls::validate_url(address, remote, peer_secure)?;
        }
        for address in config.client_peers.values() {
            crate::tls::validate_url(address, remote, client_secure)?;
        }
        // With separate listeners, a peer URL is not a client URL. The bootstrap membership and
        // the member publication fall back to the peer URL, so require each client URL. Remote
        // mode always has separate listeners.
        ensure!(
            config.peer_listen.is_none()
                || config
                    .peers
                    .keys()
                    .all(|id| config.client_peers.contains_key(id)),
            "separate client and peer listeners require a client URL for every initial peer"
        );
        let own_peer = config.peers.get(&config.id).context("missing local peer")?;
        let own_peer = reqwest::Url::parse(&crate::cluster::url(own_peer))?;
        ensure!(
            own_peer.port_or_known_default() == Some(peer_address.port()),
            "peer listener differs from advertised peer port"
        );
        // Bind both sockets before opening storage or starting any member tasks.
        let mut metrics_listeners = Vec::with_capacity(config.listen_metrics_urls.len());
        for address in &mut config.listen_metrics_urls {
            let url = reqwest::Url::parse(address)?;
            crate::tls::validate_url(address, remote, false)?;
            let secure = url.scheme() == "https";
            ensure!(
                !secure || client_secure,
                "HTTPS metrics require client TLS settings"
            );
            let host = url
                .host_str()
                .context("metrics URL has no host")?
                .trim_matches(['[', ']']);
            let port = url
                .port_or_known_default()
                .context("metrics URL has no port")?;
            let listener = TcpListener::bind((host, port)).await?;
            let bound = listener.local_addr()?;
            ensure!(
                bound.ip().is_loopback()
                    || (config.allow_remote && secure)
                    || config.allow_insecure_remote,
                "remote metrics require remote mode and client TLS"
            );
            *address = format!("{}://{bound}", url.scheme());
            metrics_listeners.push((listener, secure));
        }
        let listener = TcpListener::bind(config.listen).await?;
        config.listen = listener.local_addr()?;
        let peer_listener = match config.peer_listen {
            Some(address) => {
                let listener = TcpListener::bind(address).await?;
                config.peer_listen = Some(listener.local_addr()?);
                Some(listener)
            }
            None => None,
        };
        resolve_port(
            config.peers.get_mut(&config.id).unwrap(),
            config.peer_listen.unwrap_or(config.listen),
        )?;
        if let Some(address) = config.client_peers.get_mut(&config.id) {
            resolve_port(address, config.listen)?;
        }
        let mut restore = None;
        if let Some(backup) = config.restore_snapshot.take() {
            let members = crate::cluster::Store::bootstrap(&config.peers, &config.client_peers);
            // A new cluster gets the rows in its shared database when it opens.
            let recovery = config.recovery.take();
            restore = Some(
                crate::state::StateMachine::restore_shared(&backup, config.id, &members, recovery)
                    .await?,
            );
        }
        // Snapshot restore must see the original data directory before AutoTLS creates fixtures.
        // AutoTLS writes and syncs its fixture files, so it runs on the blocking pool.
        if client_auto {
            let (dir, ip) = (config.dir.clone(), config.listen.ip());
            client_tls = tokio::task::spawn_blocking(move || {
                client_options.prepare(&dir, "client", ip)?;
                client_options.server()
            })
            .await??;
        }
        if peer_auto {
            let (dir, ip) = (config.dir.clone(), peer_address.ip());
            (peer_tls, transport) = tokio::task::spawn_blocking(move || {
                peer_options.prepare(&dir, "peer", ip)?;
                anyhow::Ok((peer_options.server()?, peer_options.transport()?))
            })
            .await??;
        }
        let (events, receiver) = mpsc::channel(2048);
        let (peer_events, peer_receiver) = mpsc::channel(2048);
        let servers = crate::grpc::Servers::new(
            config.id,
            events.clone(),
            &config.peers,
            tokens,
            transport.clone(),
            config.watch_progress_notify_interval,
            config.max_request_bytes,
        )?;
        let node = Node::open(
            NodeOptions {
                id: config.id,
                name: config.name.clone(),
                cluster_id: config.cluster_id.clone(),
                dir: config.dir.clone(),
                peers: config.peers.clone(),
                client_peers: config.client_peers.clone(),
                snapshot_every: config.snapshot_every,
                snapshot_min_bytes: config.snapshot_min_bytes,
                log_file_bytes: config.log_file_bytes,
                log_memory: config.log_memory,
                state_cache: config.state_cache,
                state_disk_cache_dir: config.state_disk_cache_dir.clone(),
                quota_bytes: config.quota_bytes,
                max_request_bytes: config.max_request_bytes,
                quota_warning_fraction: config.quota_warning_fraction,
                auto_compaction: config.auto_compaction,
                strict_reconfiguration: config.strict_reconfiguration,
                max_learners: config.max_learners,
                replica: config.replica,
                join: config.join,
                object_store: config.object_store.clone(),
                require_peer_tls: config.allow_remote,
                view_max_age: config.view_max_age,
                view_pin_max: config.view_pin_max,
                overlay_max_bytes: config.overlay_max_bytes,
                view_retention: config.view_retention,
                restore,
                transport,
                raft_timing: config.raft_timing,
                initial_election_tick_advance: config.initial_election_tick_advance,
                registry: config.host_services.registry.clone(),
            },
            events.clone(),
        )
        .await?;
        #[cfg(test)]
        let node = {
            let mut node = node;
            if let Some(now_ms) = &config.now_ms {
                node.set_clock(now_ms.clone());
            }
            node.set_manual_compaction(config.manual_compaction);
            node.set_writer_retries(config.writer_retries);
            node
        };
        #[cfg(test)]
        let apply_hold = node.apply_hold();
        let raft_state = node.raft_state();
        let shared = node.shared_source();
        let diagnostics = router(ApiState {
            events: events.clone(),
            peer_events,
            peer: node.identity(),
            refusals: std::sync::Arc::new(crate::api::Refusals::new(
                node.metrics.refused_peer_stores.clone(),
            )),
            shared: shared.clone(),
            prober: node.write_prober(),
            replica: config.replica,
            fault_controls: config.fault_controls,
        });
        // Peer gRPC has no RPC metrics; diagnostics paths never collide with gRPC services.
        let peer_app = App::new(
            servers.clone(),
            Some(Listener::Peer),
            None,
            None,
            None,
            diagnostics.clone(),
        );
        // Like etcd, both listeners serve metrics and health; only the client serves `/version`.
        let health = crate::grpc::health_router(events.clone(), node.metrics.health.clone());
        let metrics_app = node
            .metrics
            .scrape_router(events.clone())
            .merge(health.clone());
        let (watch_meters, rpc) = node.metrics.rpc(config.metrics, &host_methods)?;
        let scrape = node
            .metrics
            .scrape_router(events.clone())
            .merge(health)
            .merge(crate::grpc::version_router());
        // Host routes come after every built-in path, and before the default 404 reply.
        let scrape = match config.host_services.http.clone() {
            Some(http) => scrape.fallback_service(http),
            None => scrape,
        };
        let host = config.host_services.grpc();
        let client_app = if peer_listener.is_some() {
            App::new(
                servers,
                Some(Listener::Client),
                Some(watch_meters),
                Some(rpc),
                host,
                scrape,
            )
        } else {
            App::new(
                servers,
                None,
                Some(watch_meters),
                Some(rpc),
                host,
                diagnostics.fallback_service(scrape),
            )
        };
        let (stop, _) = watch::channel(false);
        // `stop_serving_clients` drains the client and metrics listeners, as etcd's `Close`
        // stops them before its `Stop`. Without a peer listener the client listener carries Raft.
        let (drain, drain_deadline) = watch::channel(None);
        let (closed, closed_count) = watch::channel(0);
        let client_drain = crate::tls::Drain {
            deadline: drain_deadline,
            closed: std::sync::Arc::new(closed),
        };
        let client_loops = 1 + metrics_listeners.len();
        let mut tasks = tokio::task::JoinSet::new();
        for (metrics_listener, secure) in metrics_listeners {
            let tls = if secure { client_tls.clone() } else { None };
            tasks.spawn(crate::tls::serve_until(
                metrics_listener,
                metrics_app.clone(),
                tls,
                stopped(stop.subscribe()),
                Some(client_drain.clone()),
            ));
        }
        let run = node.run_until(receiver, peer_receiver, stopped(stop.subscribe()));
        #[cfg(test)]
        let run = {
            let hold = config.hold_raft_loop.clone();
            async move {
                if let Some(mut hold) = hold {
                    let _ = hold.wait_for(|held| !*held).await;
                }
                run.await
            }
        };
        tasks.spawn(run);
        let separate_peers = peer_listener.is_some();
        tasks.spawn(crate::tls::serve_until(
            listener,
            client_app,
            client_tls,
            stopped(stop.subscribe()),
            separate_peers.then_some(client_drain),
        ));
        if let Some(listener) = peer_listener {
            tasks.spawn(crate::tls::serve_until(
                listener,
                peer_app,
                peer_tls,
                stopped(stop.subscribe()),
                None,
            ));
        }
        let shutdown = stop.clone();
        let task = tokio::spawn(async move {
            let first = tasks.join_next().await.context("server has no tasks")?;
            shutdown.send_replace(true);
            let mut result = first.context("server task panicked").and_then(|r| r);
            while let Some(next) = tasks.join_next().await {
                result = result.and(next.context("server task panicked").and_then(|r| r));
            }
            result
        });
        Ok(Self {
            config,
            events,
            stop,
            drain,
            closed: closed_count,
            client_loops,
            raft_state,
            shared,
            task: Some(task),
            #[cfg(test)]
            apply_hold,
        })
    }

    /// Get the effective configuration, including assigned ports.
    pub fn config(&self) -> &ServerConfig {
        &self.config
    }

    /// Get the bound client socket address.
    pub fn client_addr(&self) -> SocketAddr {
        self.config.listen
    }

    /// Get the bound peer socket address.
    pub fn peer_addr(&self) -> SocketAddr {
        self.config.peer_listen.unwrap_or(self.config.listen)
    }

    /// Tests: the event queue of the node, for a gRPC service outside the listeners.
    #[cfg(test)]
    pub(crate) fn events(&self) -> tokio::sync::mpsc::Sender<crate::node::Event> {
        self.events.clone()
    }

    /// Tests: hold apply while `held` is true. Raft still commits entries, but no job that
    /// changes the state or prepares puts starts. Release the hold before `shutdown`.
    #[cfg(test)]
    pub(crate) fn hold_apply(&self, held: bool) {
        self.apply_hold.send_replace(held);
    }

    /// Get the local client endpoint. Remote hosts must use the advertised client URL.
    pub fn client_url(&self) -> String {
        let scheme =
            if self.config.client_tls.cert.is_some() || self.config.client_tls.auto_tls.is_some() {
                "https"
            } else {
                "http"
            };
        format!("{scheme}://{}", self.client_addr())
    }

    /// Wait for a quorum-confirmed read and local apply progress within the given timeout.
    ///
    /// Readiness is a point-in-time result. It does not guarantee future availability.
    pub async fn wait_ready(&self, timeout: Duration) -> Result<()> {
        tokio::time::timeout(timeout, async {
            loop {
                ensure!(!*self.stop.borrow(), "server stopped");
                let (tx, rx) = oneshot::channel();
                // This internal read returns no user data and does not need client credentials.
                let request = RequestOp {
                    request: Some(request_op::Request::RequestRange(RangeRequest {
                        key: vec![0],
                        count_only: true,
                        limit: 1,
                        ..Default::default()
                    })),
                };
                self.events
                    .send(Event::LinearRead(request, tx))
                    .await
                    .context("server stopped")?;
                if let Ok(value) = rx.await.context("server stopped")? {
                    let outcome: crate::mvcc::Outcome = serde_json::from_value(value)?;
                    if outcome.result.is_ok() {
                        return Ok(());
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .context("server readiness timed out")?
    }

    /// Watch the Raft role of this member: its leader, term, applied index, and learner state.
    ///
    /// The Raft owner publishes each change after it handles a batch of events. A watch keeps
    /// only the latest value, so a slow receiver can miss an intermediate leader or term. Key
    /// leader work on `RaftState::leader_term`. The sender closes when the member stops.
    pub fn raft_state(&self) -> watch::Receiver<RaftState> {
        self.raft_state.clone()
    }

    /// The SHA-256 of the snapshot that this cluster was restored from, in hexadecimal. `None` when
    /// it started empty, or when no checkpoint exists yet.
    ///
    /// It reads one object. The answer never changes once it is `Some`. A host can use it to do
    /// its own work after a restore exactly once: it writes the digest with that work.
    pub async fn restored_snapshot(&self) -> Result<Option<String>> {
        if !self.shared.bootstrapped().await? {
            return Ok(None);
        }
        self.shared.restored_snapshot().await
    }

    /// Transfer the leadership of this member to the voter `target`, like etcd's Maintenance
    /// MoveLeader. This member must be the leader. The call has root permission.
    ///
    /// It returns when `target` leads, or fails after 10 seconds. A target equal to this leader
    /// succeeds at once.
    pub async fn move_leader(&self, target: u64) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let root = crate::auth::Credentials {
            user: Some("root".into()),
            ..Default::default()
        };
        let request = Event::Maintenance(crate::maintenance::Command::MoveLeader(target), tx);
        self.events
            .send(Event::Authenticated(root, Box::new(request)))
            .await
            .context("server stopped")?;
        let value = rx
            .await
            .context("server stopped")?
            .map_err(|error| match error.leader_id {
                0 => anyhow::anyhow!("{}", error.error),
                leader => anyhow::anyhow!("{}: the leader is {leader}", error.error),
            })?;
        let outcome: crate::mvcc::Outcome<serde_json::Value> = serde_json::from_value(value)?;
        outcome
            .result
            .map(|_| ())
            .map_err(|error| anyhow::anyhow!("{}", error.message))
    }

    /// Stop serving clients while the member stays in its cluster, like the first step of
    /// etcd's `Etcd.Close` (`stopServers`), before the leadership transfer of `EtcdServer.Stop`.
    /// The client and metrics listeners close. Each client connection closes gracefully: HTTP/2
    /// sends GOAWAY, and the open streams continue. The connections left after `timeout` close at
    /// once, as do all connections at `shutdown`. etcd gives them its request timeout.
    ///
    /// It returns when the listeners closed and each connection was asked to close. The return
    /// is not a barrier for RPCs on open connections: a connection sends its GOAWAY soon after,
    /// and HTTP/2 can still take a new stream for about one round trip. Unlike etcd, it does not
    /// wait for the open streams, such as a Watch, so the host can transfer the leadership at
    /// once. Raft and the peer listener keep running, so `move_leader` still works.
    /// A second call keeps the first deadline. A member without a separate peer listener refuses:
    /// its client listener also carries Raft.
    pub async fn stop_serving_clients(&self, timeout: Duration) -> Result<()> {
        ensure!(
            self.config.peer_listen.is_some(),
            "the client listener also serves the peers"
        );
        let deadline = tokio::time::Instant::now() + timeout;
        self.drain.send_if_modified(|current| {
            let first = current.is_none();
            if first {
                *current = Some(deadline);
            }
            first
        });
        let mut closed = self.closed.clone();
        let loops = self.client_loops;
        tokio::select! {
            biased;
            done = closed.wait_for(|count| *count >= loops) => {
                done.context("server stopped")?;
                Ok(())
            }
            _ = stopped(self.stop.subscribe()) => anyhow::bail!("server stopped"),
        }
    }

    /// Wait for termination and return any server failure. Cancellation leaves the handle usable.
    pub async fn wait(&mut self) -> Result<()> {
        let result = self
            .task
            .as_mut()
            .context("server termination already collected")?
            .await;
        self.task.take();
        result.context("server supervisor panicked")?
    }

    /// Stop connections and workers, then release the data directory lock.
    ///
    /// In-flight requests can fail with an unknown result. Acknowledged writes remain in Raft.
    /// Storage I/O can delay shutdown. Keep this future running until it returns.
    pub async fn shutdown(mut self) -> Result<()> {
        self.stop.send_replace(true);
        self.wait().await
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

async fn stopped(mut stop: watch::Receiver<bool>) {
    let _ = stop.wait_for(|value| *value).await;
}

fn resolve_port(address: &mut String, listener: SocketAddr) -> Result<()> {
    let mut url = reqwest::Url::parse(&crate::cluster::url(address))?;
    if url.port() == Some(0) {
        url.set_port(Some(listener.port()))
            .map_err(|_| anyhow::anyhow!("invalid service port"))?;
        *address = url.as_str().trim_end_matches('/').to_owned();
    }
    Ok(())
}

#[cfg(test)]
mod raft_state_tests;

#[cfg(test)]
mod concurrency_tests;

#[cfg(test)]
mod host_metrics_tests;

#[cfg(test)]
mod runtime_tests;
