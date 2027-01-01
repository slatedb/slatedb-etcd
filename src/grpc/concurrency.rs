//! etcd's server-side `v3lockpb.Lock` and `v3electionpb.Election` services.
//!
//! etcd v3.6.5 runs the `concurrency` package of its Go client against its own KV, Lease, and
//! Watch services. This module sends the same requests to the services of this member, so the
//! keys, revisions, and errors match.

use super::*;
use crate::proto::mvccpb::{event::EventType, KeyValue};
use crate::proto::v3electionpb::{election_server::Election, *};
use crate::proto::v3lockpb::{lock_server::Lock, *};
use lease_server::Lease;
use range_request::{SortOrder, SortTarget};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt;

/// The TTL in seconds of the lease that a request without a lease gets.
const SESSION_TTL: i64 = 60;

/// The metadata key of a client that requires a leader.
const REQUIRE_LEADER: &str = "hasleader";
const NO_LEADER: &str = "etcdserver: no leader";

/// etcd returns the errors of its Go client, also those that started as a KV or Lease status.
/// They are not gRPC statuses, so each has the code `Unknown` and only its text.
fn plain(status: Status) -> Status {
    Status::unknown(status.message())
}

fn missing_leader() -> Status {
    Status::unknown("\"leader\" field must be provided")
}

fn not_leader() -> Status {
    Status::unknown("election: not leader")
}

/// The key of `lease` under `name`. Go prints a negative lease as a sign and its magnitude.
fn member_key(name: &[u8], lease: i64) -> Vec<u8> {
    let sign = if lease < 0 { "-" } else { "" };
    let suffix = format!("/{sign}{:x}", lease.unsigned_abs());
    [name, suffix.as_bytes()].concat()
}

/// Every key with the prefix `name/`. The byte after `/` is `0`.
fn members(name: &[u8]) -> (Vec<u8>, Vec<u8>) {
    ([name, b"/"].concat(), [name, b"0"].concat())
}

/// A read of the key under `name` with the first create revision in `order`.
fn first_created(name: &[u8], order: SortOrder) -> RangeRequest {
    let (key, range_end) = members(name);
    RangeRequest {
        key,
        range_end,
        limit: 1,
        sort_order: order.into(),
        sort_target: SortTarget::Create.into(),
        ..Default::default()
    }
}

fn get(key: &[u8]) -> RangeRequest {
    RangeRequest {
        key: key.to_vec(),
        ..Default::default()
    }
}

fn put(key: &[u8], value: &[u8], lease: i64) -> Op {
    Op::RequestPut(PutRequest {
        key: key.to_vec(),
        value: value.to_vec(),
        lease,
        ..Default::default()
    })
}

fn delete(key: &[u8]) -> DeleteRangeRequest {
    DeleteRangeRequest {
        key: key.to_vec(),
        ..Default::default()
    }
}

/// A transaction that compares the create revision of `key` with `revision`.
fn if_created(key: &[u8], revision: i64, success: Vec<Op>, failure: Vec<Op>) -> TxnRequest {
    let ops = |ops: Vec<Op>| {
        ops.into_iter()
            .map(|op| RequestOp { request: Some(op) })
            .collect()
    };
    TxnRequest {
        compare: vec![Compare {
            result: compare::CompareResult::Equal.into(),
            target: compare::CompareTarget::Create.into(),
            key: key.to_vec(),
            target_union: Some(compare::TargetUnion::CreateRevision(revision)),
            ..Default::default()
        }],
        success: ops(success),
        failure: ops(failure),
    }
}

/// Delete `key` if it still has the create revision `revision`.
fn resign(key: &[u8], revision: i64) -> TxnRequest {
    let delete = Op::RequestDeleteRange(delete(key));
    if_created(key, revision, vec![delete], vec![])
}

/// The first key of the Range at `index` in `response`.
fn read_key(response: &TxnResponse, index: usize) -> Option<&KeyValue> {
    match response.responses.get(index)?.response.as_ref()? {
        Resp::ResponseRange(range) => range.kvs.first(),
        _ => None,
    }
}

fn revision(header: Option<&ResponseHeader>) -> i64 {
    header.map_or(0, |header| header.revision)
}

/// Sends requests to the services of this member with the token and the certificate of a caller.
struct Session {
    service: Service,
    metadata: tonic::metadata::MetadataMap,
    extensions: tonic::Extensions,
}

impl Session {
    fn new<T>(service: &Service, request: Request<T>) -> (Self, T) {
        let (metadata, extensions, body) = request.into_parts();
        let session = Self {
            service: service.clone(),
            metadata,
            extensions,
        };
        (session, body)
    }

    /// As in etcd, a unary call that already waits does not fail when the leader is lost.
    fn unary<T>(service: &Service, request: Request<T>) -> (Self, T) {
        let (mut session, body) = Self::new(service, request);
        session.metadata.remove(REQUIRE_LEADER);
        (session, body)
    }

    fn request<T>(&self, body: T) -> Request<T> {
        Request::from_parts(self.metadata.clone(), self.extensions.clone(), body)
    }

    /// Return `id`, or a new lease for zero. A later failure keeps the new lease, as in etcd.
    async fn lease(&self, id: i64) -> Result<i64, Status> {
        if id != 0 {
            return Ok(id);
        }
        let request = LeaseGrantRequest {
            ttl: SESSION_TTL,
            id: 0,
        };
        let granted = self.service.lease_grant(self.request(request)).await;
        Ok(granted.map_err(plain)?.into_inner().id)
    }

    async fn range(&self, request: RangeRequest) -> Result<RangeResponse, Status> {
        let response = self.service.range(self.request(request)).await;
        Ok(response.map_err(plain)?.into_inner())
    }

    async fn txn(&self, request: TxnRequest) -> Result<TxnResponse, Status> {
        let response = self.service.txn(self.request(request)).await;
        Ok(response.map_err(plain)?.into_inner())
    }

    /// Watch `key`, or the range to a nonempty `range_end`, from `start_revision`.
    fn watch(&self, key: Vec<u8>, range_end: Vec<u8>, start_revision: i64) -> Events {
        let create = WatchCreateRequest {
            key,
            range_end,
            start_revision,
            ..Default::default()
        };
        let request = WatchRequest {
            request_union: Some(watch_request::RequestUnion::CreateRequest(create)),
        };
        let input = tokio_stream::iter([Ok(request)]);
        Events(self.service.open_watch(self.request(input)))
    }

    /// Wait until no key under `name` has a create revision up to `newest`.
    async fn wait_deletes(&self, name: &[u8], newest: i64) -> Result<(), Status> {
        loop {
            let last = RangeRequest {
                max_create_revision: newest,
                ..first_created(name, SortOrder::Descend)
            };
            let mut response = self.range(last).await?;
            let Some(kv) = response.kvs.pop() else {
                return Ok(());
            };
            let mut events = self.watch(kv.key, vec![], revision(response.header.as_ref()));
            let deleted = |response: &WatchResponse| {
                let mut events = response.events.iter();
                events.any(|event| event.r#type() == EventType::Delete)
            };
            while !deleted(&events.next().await?) {}
        }
    }

    /// Write `value` if `key` still has the create revision `created`.
    async fn proclaim(
        &self,
        key: &[u8],
        created: i64,
        value: &[u8],
        lease: i64,
    ) -> Result<Option<ResponseHeader>, Status> {
        let request = if_created(key, created, vec![put(key, value, lease)], vec![]);
        let response = self.txn(request).await?;
        match response.succeeded {
            true => Ok(response.header),
            false => Err(not_leader()),
        }
    }

    /// Send each leader of the election `name`, and each value that it proclaims, until an error.
    async fn observe(
        &self,
        name: &[u8],
        output: &mpsc::Sender<Result<LeaderResponse, Status>>,
    ) -> Result<std::convert::Infallible, Status> {
        let send = |header, kv| async move {
            let response = LeaderResponse { header, kv };
            let sent = output.send(Ok(response)).await;
            sent.map_err(|_| Status::cancelled("observe stream closed"))
        };
        loop {
            let mut response = self.range(first_created(name, SortOrder::Ascend)).await?;
            let (header, kv) = match response.kvs.pop() {
                Some(kv) => (response.header, kv),
                None => {
                    self.first_leader(name, revision(response.header.as_ref()))
                        .await?
                }
            };
            let mut events = self.watch(kv.key.clone(), vec![], revision(header.as_ref()) + 1);
            send(header, Some(kv)).await?;
            'leader: loop {
                let response = events.next().await?;
                for event in response.events {
                    if event.r#type() == EventType::Delete {
                        break 'leader;
                    }
                    send(response.header, event.kv).await?;
                }
            }
        }
    }

    /// Wait for the first Put under `name` from `start_revision`. The header has its revision.
    async fn first_leader(
        &self,
        name: &[u8],
        start_revision: i64,
    ) -> Result<(Option<ResponseHeader>, KeyValue), Status> {
        let (key, range_end) = members(name);
        let mut events = self.watch(key, range_end, start_revision);
        loop {
            let response = events.next().await?;
            let mut puts = response.events.into_iter();
            let put = puts.find(|event| event.r#type() == EventType::Put);
            if let Some(kv) = put.and_then(|event| event.kv) {
                let header = response.header.map(|header| ResponseHeader {
                    revision: kv.mod_revision,
                    ..header
                });
                return Ok((header, kv));
            }
        }
    }
}

/// The events of one watcher. Dropping it ends the watch.
struct Events(ReceiverStream<Result<WatchResponse, Status>>);

impl Events {
    /// Return the next response with events.
    async fn next(&mut self) -> Result<WatchResponse, Status> {
        loop {
            let response = match self.0.next().await {
                Some(response) => response.map_err(plain)?,
                None => return Err(Status::unknown("lost watcher waiting for delete")),
            };
            if response.compact_revision != 0 {
                let compacted = crate::mvcc::COMPACTED;
                return Err(Status::unknown(format!("etcdserver: {compacted}")));
            }
            if !response.events.is_empty() {
                return Ok(response);
            }
        }
    }
}

/// Removes the key of a waiter. The gRPC server drops the future of a canceled call, and the drop
/// then sends the request.
///
/// As in etcd, the request has no credentials. With Auth on it fails, and the key stays until
/// its lease ends.
struct Cleanup {
    service: Service,
    request: Option<Op>,
}

impl Cleanup {
    fn new(service: &Service, request: Op) -> Self {
        Self {
            service: service.clone(),
            request: Some(request),
        }
    }

    /// Keep the key.
    fn disarm(mut self) {
        self.request = None;
    }

    /// Remove the key now. A cancel does not stop the request.
    async fn run(mut self) {
        if let Some(task) = self.start() {
            let _ = task.await;
        }
    }

    fn start(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let request = self.request.take()?;
        let service = self.service.clone();
        // A runtime that shuts down drops the calls too. The key then stays until its lease ends.
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        Some(runtime.spawn(async move {
            let _ = service.execute(request, false, Default::default()).await;
        }))
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        self.start();
    }
}

#[tonic::async_trait]
impl Lock for Service {
    async fn lock(&self, request: Request<LockRequest>) -> Result<Response<LockResponse>, Status> {
        let (session, LockRequest { name, lease }) = Session::unary(self, request);
        let lease = session.lease(lease).await?;
        let key = member_key(&name, lease);
        let owner = Op::RequestRange(first_created(&name, SortOrder::Ascend));
        let acquire = if_created(
            &key,
            0,
            vec![put(&key, b"", lease), owner.clone()],
            vec![Op::RequestRange(get(&key)), owner],
        );
        let acquired = session.txn(acquire).await?;
        let created = match acquired.succeeded {
            true => revision(acquired.header.as_ref()),
            false => read_key(&acquired, 0).map_or(0, |kv| kv.create_revision),
        };
        if read_key(&acquired, 1).is_none_or(|owner| owner.create_revision == created) {
            let header = acquired.header;
            return Ok(Response::new(LockResponse { header, key }));
        }
        let cleanup = Cleanup::new(self, Op::RequestDeleteRange(delete(&key)));
        let waited = async {
            session.wait_deletes(&name, created - 1).await?;
            session.range(get(&key)).await
        };
        match waited.await {
            Ok(held) => {
                cleanup.disarm();
                if held.kvs.is_empty() {
                    return Err(Status::unknown("mutex: session is expired"));
                }
                let header = held.header;
                Ok(Response::new(LockResponse { header, key }))
            }
            Err(error) => {
                cleanup.run().await;
                Err(error)
            }
        }
    }

    async fn unlock(
        &self,
        request: Request<UnlockRequest>,
    ) -> Result<Response<UnlockResponse>, Status> {
        let (session, UnlockRequest { key }) = Session::unary(self, request);
        let deleted = self.delete_range(session.request(delete(&key))).await;
        let header = deleted.map_err(plain)?.into_inner().header;
        Ok(Response::new(UnlockResponse { header }))
    }
}

#[tonic::async_trait]
impl Election for Service {
    async fn campaign(
        &self,
        request: Request<CampaignRequest>,
    ) -> Result<Response<CampaignResponse>, Status> {
        let (session, CampaignRequest { name, lease, value }) = Session::unary(self, request);
        let lease = session.lease(lease).await?;
        let key = member_key(&name, lease);
        let entered = session
            .txn(if_created(
                &key,
                0,
                vec![put(&key, &value, lease)],
                vec![Op::RequestRange(get(&key))],
            ))
            .await?;
        let mut rev = revision(entered.header.as_ref());
        if let Some(kv) = read_key(&entered, 0) {
            rev = kv.create_revision;
            if kv.value != value {
                if let Err(error) = session.proclaim(&key, rev, &value, lease).await {
                    // After `not leader` the key is gone, and this changes nothing.
                    let _ = session.txn(resign(&key, rev)).await;
                    return Err(error);
                }
            }
        }
        let cleanup = Cleanup::new(self, Op::RequestTxn(resign(&key, rev)));
        let waited = session.wait_deletes(&name, rev - 1).await;
        // Only a cancel removes the key. After another error etcd keeps it until its lease ends.
        cleanup.disarm();
        waited?;
        Ok(Response::new(CampaignResponse {
            header: entered.header,
            leader: Some(LeaderKey {
                name,
                key,
                rev,
                lease,
            }),
        }))
    }

    async fn proclaim(
        &self,
        request: Request<ProclaimRequest>,
    ) -> Result<Response<ProclaimResponse>, Status> {
        let (session, ProclaimRequest { leader, value }) = Session::unary(self, request);
        let leader = leader.ok_or_else(missing_leader)?;
        let lease = session.lease(leader.lease).await?;
        let header = session
            .proclaim(&leader.key, leader.rev, &value, lease)
            .await?;
        Ok(Response::new(ProclaimResponse { header }))
    }

    async fn leader(
        &self,
        request: Request<LeaderRequest>,
    ) -> Result<Response<LeaderResponse>, Status> {
        let (session, LeaderRequest { name }) = Session::unary(self, request);
        let response = session
            .range(first_created(&name, SortOrder::Ascend))
            .await?;
        let header = response.header;
        match response.kvs.into_iter().next() {
            Some(kv) => Ok(Response::new(LeaderResponse {
                header,
                kv: Some(kv),
            })),
            None => Err(Status::unknown("election: no leader")),
        }
    }

    type ObserveStream = ReceiverStream<Result<LeaderResponse, Status>>;

    async fn observe(
        &self,
        request: Request<LeaderRequest>,
    ) -> Result<Response<Self::ObserveStream>, Status> {
        let (session, LeaderRequest { name }) = Session::new(self, request);
        let (output, responses) = mpsc::channel(1);
        tokio::spawn(async move {
            let Err(error) = tokio::select! {
                _ = output.closed() => return,
                result = session.observe(&name, &output) => result,
            };
            // etcd hides other errors and ends the stream with OK.
            if session.metadata.contains_key(REQUIRE_LEADER) && error.message() == NO_LEADER {
                let _ = output.send(Err(Status::unavailable(NO_LEADER))).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(responses)))
    }

    async fn resign(
        &self,
        request: Request<ResignRequest>,
    ) -> Result<Response<ResignResponse>, Status> {
        let (session, ResignRequest { leader }) = Session::unary(self, request);
        let leader = leader.ok_or_else(missing_leader)?;
        // As in etcd, a request without a lease gets one here too.
        session.lease(leader.lease).await?;
        let response = session.txn(resign(&leader.key, leader.rev)).await?;
        let header = response.header;
        Ok(Response::new(ResignResponse { header }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::{Server, ServerConfig};

    /// Go's `%x` of an `int64`.
    #[test]
    fn a_key_ends_with_the_lease_in_hex() {
        for (lease, suffix) in [
            (0x694d_77aa, "694d77aa"),
            (-1, "-1"),
            (-255, "-ff"),
            (i64::MIN, "-8000000000000000"),
        ] {
            let key = member_key(b"name", lease);
            assert_eq!(key, format!("name/{suffix}").into_bytes());
        }
    }

    /// A compaction between the read of an earlier key and the watch of its delete compacts the
    /// start revision of the watch. The caller gets etcd's text with the code `Unknown`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_compacted_wait_fails_with_etcds_text() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::object::test_store(dir.path());
        let server = Server::start(ServerConfig::single_node(
            dir.path().join("member"),
            crate::object::Config::Test(store, "root".into()),
        ))
        .await
        .unwrap();
        server.wait_ready(Duration::from_secs(15)).await.unwrap();
        let service = Service::new(
            1,
            server.events(),
            &BTreeMap::new(),
            crate::auth::TokenIssuer::parse("simple").unwrap(),
            crate::tls::Transport::default(),
            DEFAULT_WATCH_PROGRESS_INTERVAL,
        )
        .unwrap();
        for _ in 0..3 {
            let put = PutRequest {
                key: b"a/1".to_vec(),
                ..Default::default()
            };
            service.put(Request::new(put)).await.unwrap();
        }
        let compact = CompactionRequest {
            revision: 4,
            physical: false,
        };
        service.compact(Request::new(compact)).await.unwrap();
        let (session, ()) = Session::unary(&service, Request::new(()));
        let mut events = session.watch(b"a/1".to_vec(), vec![], 2);
        let error = events.next().await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unknown);
        assert_eq!(
            error.message(),
            "etcdserver: mvcc: required revision has been compacted"
        );
        drop(events);
        server.shutdown().await.unwrap();
    }
}
