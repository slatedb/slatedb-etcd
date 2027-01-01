use std::collections::BTreeMap;
use std::time::Duration;

use prost::Message;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

mod admission;
pub(crate) mod app;
mod auth;
mod cluster;
mod concurrency;
mod forwarding;
mod health;
pub(crate) use health::{http_router as health_router, version_router};
mod lease;
mod maintenance;
mod watch;
#[cfg(test)]
pub(crate) use watch::{MAX_WAITING_CREATES, PARTIAL_PAGE_STOPS};

use crate::mvcc::{self, Outcome};
use crate::node::Event;
use crate::proto::etcdserverpb::kv_client::KvClient;
use crate::proto::etcdserverpb::kv_server::{Kv, KvServer};
use crate::proto::etcdserverpb::request_op::Request as Op;
use crate::proto::etcdserverpb::response_op::Response as Resp;
use crate::proto::etcdserverpb::*;
use crate::proto::v3electionpb::election_server::ElectionServer;
use crate::proto::v3lockpb::lock_server::LockServer;

/// Serializable point reads evaluated in gRPC tasks at once. More wait in the owner's queue.
const MAX_LOCAL_READS: usize = 1024;

pub const DEFAULT_WATCH_PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct Service {
    events: mpsc::Sender<Event>,
    read_admission: std::sync::Arc<admission::ReadAdmission>,
    revision_admission: std::sync::Arc<admission::ReadAdmission>,
    watch_progress_interval: Duration,
    forwarding: std::sync::Arc<forwarding::Forwarding>,
    /// Serializable point reads that run on the published applied view at once.
    local_reads: std::sync::Arc<tokio::sync::Semaphore>,
    member: u64,
    tokens: crate::auth::TokenIssuer,
    /// The simple tokens whose renewal runs. See `Service::used`.
    renewing: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

pub fn service(
    member: u64,
    events: mpsc::Sender<Event>,
    peers: &BTreeMap<u64, String>,
    tokens: crate::auth::TokenIssuer,
    transport: crate::tls::Transport,
) -> anyhow::Result<axum::Router> {
    service_with_watch_interval(
        member,
        events,
        peers,
        tokens,
        transport,
        DEFAULT_WATCH_PROGRESS_INTERVAL,
    )
}

pub(crate) fn service_with_watch_interval(
    member: u64,
    events: mpsc::Sender<Event>,
    peers: &BTreeMap<u64, String>,
    tokens: crate::auth::TokenIssuer,
    transport: crate::tls::Transport,
    interval: Duration,
) -> anyhow::Result<axum::Router> {
    let limit = crate::node::DEFAULT_MAX_REQUEST_BYTES;
    Ok(Servers::new(member, events, peers, tokens, transport, interval, limit)?.router())
}

/// The tonic servers for one member, configured once and shared by every listener.
#[derive(Clone)]
pub(crate) struct Servers {
    pub(crate) cluster: cluster_server::ClusterServer<Service>,
    pub(crate) health: tonic_health::pb::health_server::HealthServer<Service>,
    pub(crate) maintenance: maintenance_server::MaintenanceServer<Service>,
    pub(crate) auth: auth_server::AuthServer<Service>,
    pub(crate) kv: KvServer<Service>,
    pub(crate) lease: lease_server::LeaseServer<Service>,
    pub(crate) watch: watch_server::WatchServer<Service>,
    pub(crate) lock: LockServer<Service>,
    pub(crate) election: ElectionServer<Service>,
}

/// The largest encoded KV response. etcd sends up to `math.MaxInt32` bytes, so an unpaginated
/// Range of a large prefix succeeds as it does on etcd.
pub(crate) const MAX_RANGE_RESPONSE_BYTES: usize = i32::MAX as usize;

/// The gRPC overhead that etcd's gRPC server adds to `--max-request-bytes` for the largest
/// message that it receives. The node checks `--max-request-bytes` on each proposed write.
const GRPC_OVERHEAD_BYTES: usize = 512 * 1024;

/// Give a message that is over the decode limit grpc-go's status. Tonic answers `OutOfRange`,
/// and etcd's gRPC server answers `ResourceExhausted` with this text.
pub(crate) fn map_oversize<B>(mut response: axum::http::Response<B>) -> axum::http::Response<B> {
    let headers = response.headers();
    if headers
        .get("grpc-status")
        .is_none_or(|status| status != "11")
    {
        return response;
    }
    let Some(encoded) = headers.get("grpc-message").and_then(|m| m.to_str().ok()) else {
        return response;
    };
    // Tonic percent-encodes the message, for example each space as `%20`.
    let message = encoded
        .replace("%20", " ")
        .replace("%2C", ",")
        .replace("%3A", ":");
    let size = |prefix: &str| {
        let rest = message.split(prefix).nth(1)?;
        rest.split(' ').next()?.parse::<u64>().ok()
    };
    let (Some(found), Some(limit)) = (
        size("decoded message length too large: found "),
        size("the limit is: "),
    ) else {
        return response;
    };
    let text = format!("grpc: received message larger than max ({found} vs. {limit})");
    let headers = response.headers_mut();
    headers.insert("grpc-status", axum::http::HeaderValue::from_static("8"));
    if let Ok(value) = axum::http::HeaderValue::from_str(&text) {
        headers.insert("grpc-message", value);
    }
    response
}

impl Servers {
    pub(crate) fn new(
        member: u64,
        events: mpsc::Sender<Event>,
        peers: &BTreeMap<u64, String>,
        tokens: crate::auth::TokenIssuer,
        transport: crate::tls::Transport,
        interval: Duration,
        max_request_bytes: usize,
    ) -> anyhow::Result<Self> {
        let service = Service::new(member, events, peers, tokens, transport, interval)?;
        // Like etcd's gRPC server, every service receives the same largest message.
        let receive = max_request_bytes.saturating_add(GRPC_OVERHEAD_BYTES);
        Ok(Self {
            cluster: cluster_server::ClusterServer::new(service.clone())
                .max_decoding_message_size(receive),
            health: tonic_health::pb::health_server::HealthServer::new(service.clone())
                .max_decoding_message_size(receive),
            maintenance: maintenance_server::MaintenanceServer::new(service.clone())
                .max_decoding_message_size(receive)
                .max_encoding_message_size(64 * 1024 * 1024),
            auth: auth_server::AuthServer::new(service.clone()).max_decoding_message_size(receive),
            kv: KvServer::new(service.clone())
                .max_decoding_message_size(receive)
                .max_encoding_message_size(MAX_RANGE_RESPONSE_BYTES),
            lease: lease_server::LeaseServer::new(service.clone())
                .max_decoding_message_size(receive),
            lock: LockServer::new(service.clone()).max_decoding_message_size(receive),
            election: ElectionServer::new(service.clone()).max_decoding_message_size(receive),
            watch: watch_server::WatchServer::new(service)
                .max_decoding_message_size(receive)
                .max_encoding_message_size(64 * 1024 * 1024),
        })
    }

    /// Route each service by path. `app::App` dispatches the same paths without axum.
    pub(crate) fn router(self) -> axum::Router {
        axum::Router::new()
            .route_service("/etcdserverpb.Cluster/{*method}", self.cluster)
            .route_service("/grpc.health.v1.Health/{*method}", self.health)
            .route_service("/etcdserverpb.Maintenance/{*method}", self.maintenance)
            .route_service("/etcdserverpb.Auth/{*method}", self.auth)
            .route_service("/etcdserverpb.KV/{*method}", self.kv)
            .route_service("/etcdserverpb.Lease/{*method}", self.lease)
            .route_service("/etcdserverpb.Watch/{*method}", self.watch)
            .route_service("/v3lockpb.Lock/{*method}", self.lock)
            .route_service("/v3electionpb.Election/{*method}", self.election)
            // The same status mapping as `app::App`, for callers of this router.
            .layer(axum::middleware::map_response(
                |response: axum::response::Response| async move { map_oversize(response) },
            ))
    }
}

impl Service {
    pub(crate) fn new(
        member: u64,
        events: mpsc::Sender<Event>,
        peers: &BTreeMap<u64, String>,
        tokens: crate::auth::TokenIssuer,
        transport: crate::tls::Transport,
        interval: Duration,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            events,
            read_admission: std::sync::Arc::new(admission::ReadAdmission::reads()),
            revision_admission: std::sync::Arc::new(admission::ReadAdmission::barriers()),
            watch_progress_interval: if interval.is_zero() {
                DEFAULT_WATCH_PROGRESS_INTERVAL
            } else {
                interval.max(Duration::from_millis(100))
            },
            forwarding: std::sync::Arc::new(forwarding::Forwarding::new(peers, transport)?),
            local_reads: std::sync::Arc::new(tokio::sync::Semaphore::new(MAX_LOCAL_READS)),
            member,
            tokens,
            renewing: Default::default(),
        })
    }

    /// Queue `event` for the node. A full queue fails at once.
    fn submit(&self, event: Event) -> Result<(), Status> {
        self.events
            .try_send(event.queued())
            .map_err(|_| Status::unavailable("etcdserver: too many requests"))
    }

    /// Wait until this member applies a ReadIndex proven after the call. A forwarded result can
    /// then supply a revision for the next local STM read. Like a waiter of etcd's
    /// `linearizableReadNotify`, the barrier shares the proof of the next read batch.
    async fn local_barrier(&self) -> Result<(), Status> {
        let (tx, rx) = oneshot::channel();
        self.submit(Event::ReadBarrier(tx))?;
        let timed_out = "etcdserver: local apply timed out; outcome unknown";
        wait_reply(rx, Duration::from_secs(10), timed_out)
            .await?
            .map_err(|e| Status::unavailable(e.error))?;
        Ok(())
    }

    async fn execute(
        &self,
        op: Op,
        forwarded: bool,
        credentials: crate::auth::Credentials,
    ) -> Result<ResponseOp, Status> {
        let request = RequestOp { request: Some(op) };
        mvcc::validate(&request).map_err(|e| e.status())?;
        if let Some(response) = self.local_read(&request, &credentials).await? {
            return Ok(response);
        }
        if !forwarded && mvcc::batchable_put(&request) {
            if let Some(leader) = self.cached_remote_leader() {
                return self
                    .forward_kv(leader, request.request.unwrap(), &credentials)
                    .await;
            }
        }
        let read_only = mvcc::read_only(&request, false);
        let read_permit = if read_only && !mvcc::read_only(&request, true) {
            Some(self.read_admission.acquire().await?)
        } else {
            None
        };
        // A read can wait for its ReadIndex and then run in the read executor up to its limit.
        let wait = if read_only {
            crate::node::WIDE_READ_LIMIT + Duration::from_secs(10)
        } else {
            Duration::from_secs(10)
        };
        let redirect = if forwarded {
            None
        } else {
            request.request.clone().map(|op| (op, credentials.clone()))
        };
        let (tx, rx) = oneshot::channel();
        let event = Event::Kv(request, tx);
        self.submit(Event::Authenticated(credentials, Box::new(event)))?;
        let reply = wait_reply(rx, wait, TIMED_OUT).await?;
        drop(read_permit);
        match (reply, redirect) {
            (Ok(reply), _) => reply.into_outcome().result.map_err(|e| e.status()),
            (Err(error), Some((op, credentials))) if error.error == "not leader" => {
                self.forward_kv(error.leader_id, op, &credentials).await
            }
            (Err(error), _) => Err(node_status(error, "etcdserver: ")),
        }
    }
}

/// The status of a node error. etcd answers a write that it holds too long or cannot queue with
/// ResourceExhausted "etcdserver: too many requests". The node did not propose it. Other node
/// errors are Unavailable.
fn node_status(error: crate::ApiError, prefix: &str) -> Status {
    if error.error == crate::node::TOO_MANY_REQUESTS {
        return Status::resource_exhausted(format!("etcdserver: {}", error.error));
    }
    Status::unavailable(format!("{prefix}{}", error.error))
}

/// The deadline error of a request whose outcome the member does not know.
const TIMED_OUT: &str = "etcdserver: request timed out; outcome unknown";

/// Wait up to `limit` for the `reply` of the node. `timed_out` is the message of the deadline
/// error.
async fn wait_reply<T>(
    reply: oneshot::Receiver<T>,
    limit: Duration,
    timed_out: &'static str,
) -> Result<T, Status> {
    tokio::time::timeout(limit, reply)
        .await
        .map_err(|_| Status::deadline_exceeded(timed_out))?
        .map_err(|_| Status::unavailable("etcdserver: node unavailable"))
}

/// Decode the JSON outcome of a node reply.
fn decode<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T, Status> {
    serde_json::from_value::<Outcome<T>>(value)
        .map_err(|e| Status::internal(e.to_string()))?
        .result
        .map_err(|e| e.status())
}

fn forward<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("x-slatedb-forwarded", "true".parse().unwrap());
    request
}

fn credentials<T>(request: &Request<T>) -> crate::auth::Credentials {
    let user = if request
        .extensions()
        .get::<crate::tls::PeerServer>()
        .is_some()
    {
        request
            .metadata()
            .get("x-slatedb-user")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    } else {
        request
            .extensions()
            .get::<crate::tls::VerifiedUser>()
            .map(|u| u.0.clone())
    };
    crate::auth::Credentials {
        user,
        token: request
            .metadata()
            .get("token")
            // The name that etcd's HTTP gateway uses.
            .or_else(|| request.metadata().get("authorization"))
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned(),
        time: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    }
}

fn forward_auth<T>(body: T, auth: &crate::auth::Credentials) -> Request<T> {
    let mut request = forward(body);
    if let Some(user) = &auth.user {
        if let Ok(user) = user.parse() {
            request.metadata_mut().insert("x-slatedb-user", user);
        }
    }
    if !auth.token.is_empty() {
        if let Ok(token) = auth.token.parse() {
            request.metadata_mut().insert("token", token);
        }
    }
    request
}

fn is_forwarded<T>(request: &Request<T>) -> bool {
    request
        .extensions()
        .get::<crate::tls::ClientServer>()
        .is_none()
        && request.metadata().contains_key("x-slatedb-forwarded")
}

impl Service {
    /// Run one KV request. `response` takes the typed response out of the reply.
    async fn kv<T, R>(
        &self,
        request: Request<T>,
        op: fn(T) -> Op,
        response: fn(Resp) -> Option<R>,
    ) -> Result<Response<R>, Status> {
        let credentials = self.credentials(&request);
        let forwarded = is_forwarded(&request);
        let reply = self
            .execute(op(request.into_inner()), forwarded, credentials)
            .await?;
        reply
            .response
            .and_then(response)
            .map(Response::new)
            .ok_or_else(|| Status::internal("unexpected response"))
    }
}

#[tonic::async_trait]
impl Kv for Service {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        self.kv(request, Op::RequestRange, |response| match response {
            Resp::ResponseRange(r) => Some(r),
            _ => None,
        })
        .await
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        self.kv(request, Op::RequestPut, |response| match response {
            Resp::ResponsePut(r) => Some(r),
            _ => None,
        })
        .await
    }

    async fn delete_range(
        &self,
        request: Request<DeleteRangeRequest>,
    ) -> Result<Response<DeleteRangeResponse>, Status> {
        self.kv(request, Op::RequestDeleteRange, |response| match response {
            Resp::ResponseDeleteRange(r) => Some(r),
            _ => None,
        })
        .await
    }

    async fn txn(&self, request: Request<TxnRequest>) -> Result<Response<TxnResponse>, Status> {
        self.kv(request, Op::RequestTxn, |response| match response {
            Resp::ResponseTxn(r) => Some(r),
            _ => None,
        })
        .await
    }

    async fn compact(
        &self,
        request: Request<CompactionRequest>,
    ) -> Result<Response<CompactionResponse>, Status> {
        let credentials = self.credentials(&request);
        let forwarded = is_forwarded(&request);
        let request = request.into_inner();
        let (tx, rx) = oneshot::channel();
        self.submit(Event::Authenticated(
            credentials.clone(),
            Box::new(Event::EtcdCompact(request, tx)),
        ))?;
        let mut response = match wait_reply(rx, Duration::from_secs(10), TIMED_OUT).await? {
            Ok(value) => decode::<CompactionResponse>(value)?,
            Err(error) if error.error == "not leader" && !forwarded => {
                let used = self.peer_channel(error.leader_id).await?;
                let result = KvClient::new(used.channel())
                    .compact(forward_auth(request, &credentials))
                    .await;
                let result = self.forwarded(&used, result);
                let compacted = result.as_ref().is_err_and(|s| {
                    s.code() == tonic::Code::OutOfRange
                        && s.message().strip_prefix("etcdserver: ") == Some(crate::mvcc::COMPACTED)
                });
                if result.is_ok() || (request.physical && compacted) {
                    self.local_barrier().await?;
                    if request.physical {
                        self.wait_compaction(request.revision).await?;
                    }
                }
                result?.into_inner()
            }
            Err(error) => return Err(node_status(error, "etcdserver: ")),
        };
        if let Some(header) = &mut response.header {
            header.member_id = self.member;
        }
        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Review of #225: the public router maps an oversize KV message to grpc-go's status, as
    /// `app::App` does. etcd answers `ResourceExhausted` above 2 MiB.
    #[tokio::test]
    async fn the_router_answers_an_oversize_message_as_etcd() {
        let (events, _receiver) = mpsc::channel(4);
        let router = service(
            1,
            events,
            &BTreeMap::new(),
            crate::auth::TokenIssuer::parse("simple").unwrap(),
            crate::tls::Transport::default(),
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await });
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut kv = crate::proto::etcdserverpb::kv_client::KvClient::new(channel)
            .max_encoding_message_size(8 << 20);
        let put = PutRequest {
            key: b"k".to_vec(),
            value: vec![b'v'; 2 << 20],
            ..Default::default()
        };
        let status = kv.put(put).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        assert!(
            status
                .message()
                .starts_with("grpc: received message larger than max ("),
            "{status:?}"
        );
        assert!(status.message().ends_with(" vs. 2097152)"), "{status:?}");
    }

    /// Start a LIST through the KV handler and take the reply sender the node would hold.
    async fn start_range() -> (
        tokio::task::JoinHandle<Result<ResponseOp, Status>>,
        crate::node::KvResponse,
    ) {
        let (events, mut receiver) = mpsc::channel(4);
        let service = Service::new(
            1,
            events,
            &BTreeMap::new(),
            crate::auth::TokenIssuer::parse("simple").unwrap(),
            crate::tls::Transport::default(),
            DEFAULT_WATCH_PROGRESS_INTERVAL,
        )
        .unwrap();
        let range = Op::RequestRange(RangeRequest {
            key: b"a".to_vec(),
            range_end: b"z".to_vec(),
            ..Default::default()
        });
        let call = tokio::spawn(async move {
            service
                .execute(range, false, crate::auth::Credentials::default())
                .await
        });
        let Some(Event::Queued(_, event)) = receiver.recv().await else {
            panic!("expected a queued event");
        };
        let Event::Authenticated(_, event) = *event else {
            panic!("expected an authenticated event");
        };
        let Event::Kv(_, reply) = *event else {
            panic!("expected a KV event");
        };
        (call, reply)
    }

    /// A large LIST can run past the ten-second write wait. Its reply must still reach the caller
    /// after nearly five seconds of ReadIndex wait and nearly 60 seconds of execution.
    #[tokio::test(start_paused = true)]
    async fn a_slow_range_reply_reaches_the_caller() {
        let (call, reply) = start_range().await;
        tokio::time::advance(Duration::from_secs(64)).await;
        tokio::task::yield_now().await;
        assert!(!call.is_finished());
        let response = ResponseOp {
            response: Some(Resp::ResponseRange(RangeResponse {
                count: 1,
                ..Default::default()
            })),
        };
        reply
            .send(Ok(crate::node::KvReply::Owned(Outcome {
                result: Ok(response.clone()),
            })))
            .unwrap();
        assert_eq!(call.await.unwrap().unwrap(), response);
    }

    /// The handler still bounds the wait for a read reply. It gives up past the execution limit
    /// plus ten seconds and drops the reply channel.
    #[tokio::test(start_paused = true)]
    async fn a_range_reply_wait_ends_after_the_read_limit() {
        let started = tokio::time::Instant::now();
        let (call, reply) = start_range().await;
        let status = call.await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
        assert!(reply.is_closed());
        // The paused clock jumps to the next timer, so check when the handler gave up.
        assert_eq!(
            started.elapsed(),
            crate::node::WIDE_READ_LIMIT + Duration::from_secs(10)
        );
    }

    /// etcd's ErrGRPCTooManyRequests: a write that the leader held or could not queue.
    #[test]
    fn a_held_write_fails_with_etcds_too_many_requests() {
        let error = |message: &str| crate::ApiError {
            error: message.into(),
            leader_id: 1,
        };
        let status = node_status(error(crate::node::TOO_MANY_REQUESTS), "");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(status.message(), "etcdserver: too many requests");
        let status = node_status(error("not leader"), "etcdserver: ");
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), "etcdserver: not leader");
    }
}
