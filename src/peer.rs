use std::collections::VecDeque;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use prost::Message as ProtobufMessage;
use raft::eraftpb::{Message, MessageType};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::api::ApiState;
use crate::node::Event;
use crate::proto::peer::{
    transport_client::TransportClient,
    transport_server::{Transport, TransportServer},
    Batch, Receipt,
};

mod receive;

pub(crate) fn decode_message(payload: bytes::Bytes) -> Result<Message> {
    let message = Message::decode(payload)?;
    MessageType::try_from(message.msg_type)?;
    for entry in &message.entries {
        raft::eraftpb::EntryType::try_from(entry.entry_type)?;
    }
    Ok(message)
}

const WINDOW: usize = 64;
const BYTE_TARGET: usize = 16 * 1024 * 1024;
const BATCH_LIMIT: usize = 8 * 1024 * 1024 + 1024;
const PROGRESS_TIMEOUT: Duration = Duration::from_secs(2);
/// Allow time for unconfirmed Raft data to cross a slow peer link.
const RECEIPT_BYTES_PER_SECOND: u64 = 64 * 1024;

pub(crate) struct Service(ApiState);

pub(crate) fn service(state: ApiState) -> TransportServer<Service> {
    TransportServer::new(Service(state)).max_decoding_message_size(BATCH_LIMIT)
}

#[tonic::async_trait]
impl Transport for Service {
    type FlowStream = ReceiverStream<Result<Receipt, Status>>;

    async fn flow(
        &self,
        request: Request<tonic::Streaming<Batch>>,
    ) -> Result<Response<Self::FlowStream>, Status> {
        let header = |name| request.metadata().get(name).and_then(|v| v.to_str().ok());
        self.0
            .admit(header(CLUSTER), header(STORE))
            .map_err(Status::permission_denied)?;
        let process = process_of(
            request
                .metadata()
                .get(PROCESS)
                .map(|value| value.as_bytes()),
        );
        let incoming = request.into_inner();
        let events = self.0.peer_events.clone();
        let (responses, stream) = mpsc::channel(WINDOW);
        tokio::spawn(async move {
            if let Err(error) = receive::run_batches(incoming, events, &responses, process).await {
                let _ = responses.send(Err(error)).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }
}

async fn report(events: &mpsc::Sender<Event>, peer: u64, snapshot: bool, success: bool) {
    let _ = events
        .send(Event::NetworkResult {
            peer,
            snapshot,
            success,
        })
        .await;
}

async fn failed(
    events: &mpsc::Sender<Event>,
    peer: u64,
    messages: &mut mpsc::Receiver<Message>,
    mut snapshot: bool,
    mut undelivered: usize,
    traffic: &crate::metrics::PeerTraffic,
) {
    // Drop the old backlog before reporting failure. Raft will retry on the new connection.
    for _ in 0..256 {
        let Ok(message) = messages.try_recv() else {
            break;
        };
        snapshot |= message.get_msg_type() == MessageType::MsgSnapshot;
        undelivered += 1;
    }
    traffic.failed(undelivered);
    report(events, peer, false, false).await;
    if snapshot {
        report(events, peer, true, false).await;
    }
}

/// The header and metadata name of the sender's cluster ID on peer traffic.
pub(crate) const CLUSTER: &str = "x-cluster-id";
/// The header and metadata name of the sender's shared store ID on peer traffic.
pub(crate) const STORE: &str = "x-store-id";

/// The cluster and the shared store that a member names on its peer traffic.
#[derive(Clone, Debug)]
pub(crate) struct Identity {
    pub cluster: String,
    /// The store ID of the cluster claim.
    pub store: Option<String>,
}

/// The part of a peer identity that differs from the identity of this member.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Mismatch {
    Cluster,
    Store,
}

#[cfg(test)]
impl From<&str> for Identity {
    fn from(cluster: &str) -> Self {
        Self {
            cluster: cluster.to_owned(),
            store: None,
        }
    }
}

impl Identity {
    /// Check the cluster and the store that a peer names. A member admits exactly the identity
    /// that it sends.
    ///
    /// A member on another bucket or prefix cannot open the checkpoints of this store. So its
    /// traffic stops before Raft can count it in a quorum. A peer that names no store is also
    /// refused.
    pub(crate) fn admits(
        &self,
        cluster: Option<&str>,
        store: Option<&str>,
    ) -> Result<(), Mismatch> {
        if cluster != Some(self.cluster.as_str()) {
            return Err(Mismatch::Cluster);
        }
        if store != self.store.as_deref() {
            return Err(Mismatch::Store);
        }
        Ok(())
    }

    /// Add the identity headers to a peer HTTP request.
    pub(crate) fn headers(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let request = request.header(CLUSTER, &self.cluster);
        match &self.store {
            Some(store) => request.header(STORE, store),
            None => request,
        }
    }
}

/// The header and metadata name of the sender's process ID on peer traffic.
pub(crate) const PROCESS: &str = "x-member-process";
/// The route of a view snapshot above its checkpoint row.
pub(crate) const COVERED_ROUTE: &str = "/raft/covered";
/// The header that names the receiver process of a snapshot on `COVERED_ROUTE`.
pub(crate) const TARGET_PROCESS: &str = "x-target-process";

/// A random ID of this OS process. A member sends it with its peer traffic and its `ViewAck`
/// reports, so the leader knows when a member runs a new process.
pub(crate) fn process_id() -> u64 {
    static ID: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *ID.get_or_init(|| uuid::Uuid::new_v4().as_u64_pair().0)
}

/// Read a process ID from peer request headers, if they hold one.
pub(crate) fn process_of(value: Option<&[u8]>) -> Option<u64> {
    std::str::from_utf8(value?).ok()?.parse().ok()
}

/// Send to a fixed address. Tests use this form.
#[cfg(test)]
pub(crate) async fn transport(
    peer: u64,
    address: String,
    identity: Identity,
    messages: mpsc::Receiver<Message>,
    events: mpsc::Sender<Event>,
    transport: crate::tls::Transport,
    traffic: std::sync::Arc<crate::metrics::PeerTraffic>,
) {
    let (_address, receiver) = tokio::sync::watch::channel(address);
    transport_to(
        peer, receiver, identity, messages, events, transport, traffic,
    )
    .await;
}

/// Send Raft messages to one peer on `Flow` streams.
///
/// Like etcd, a changed peer URL applies when the sender dials again. A healthy stream keeps its
/// connection, so a member update to an unreachable URL does not cut off a working peer.
///
/// After a failed stream, the sender drops its channel and the next stream dials again, as etcd's
/// rafthttp does. A partition can drop every packet and send no reset. TCP retransmission backs
/// off while it lasts, so on the old connection the first packet after the heal can come as late
/// as the partition lasted. The old socket can stay open meanwhile; the new connection does not
/// wait for it. The Receipt deadline of the stream allows for the bytes in flight, so a slow link
/// that works keeps its connection.
pub(crate) async fn transport_to(
    peer: u64,
    mut address: tokio::sync::watch::Receiver<String>,
    identity: Identity,
    mut messages: mpsc::Receiver<Message>,
    events: mpsc::Sender<Event>,
    transport: crate::tls::Transport,
    traffic: std::sync::Arc<crate::metrics::PeerTraffic>,
) {
    let mut current = address.borrow_and_update().clone();
    let Ok(channel) = transport.channel(&current) else {
        report(&events, peer, false, false).await;
        return;
    };
    // The channel of the last stream. None after a failed stream.
    let mut channel = Some(channel);
    let mut url = format!("{}/raft", crate::cluster::url(&current));
    while let Some(first) = messages.recv().await {
        if address.has_changed().unwrap_or(false) {
            let next = address.borrow_and_update().clone();
            if let Ok(next_channel) = transport.channel(&next) {
                channel = Some(next_channel);
                url = format!("{}/raft", crate::cluster::url(&next));
                current = next;
            }
        }
        if first.get_msg_type() == MessageType::MsgSnapshot {
            spawn_snapshot(&transport, &url, &identity, first, &traffic, &events, peer);
            continue;
        }
        // The channel connects at its first request, so a new one dials again.
        let stream_channel = match channel.take() {
            Some(channel) => channel,
            None => match transport.channel(&current) {
                Ok(channel) => channel,
                Err(error) => {
                    tracing::debug!(peer, %error, "cannot build the peer channel");
                    failed(&events, peer, &mut messages, false, 1, &traffic).await;
                    continue;
                }
            },
        };
        let link = Link {
            peer,
            identity: &identity,
            events: &events,
            transport: &transport,
            url: &url,
            traffic: &traffic,
        };
        match run_flow(first, &stream_channel, &mut messages, link).await {
            FlowEnd::Closed => return,
            FlowEnd::Failed => drop(stream_channel),
        }
    }
}

/// The wait between two tries of `probe`.
const PROBE_RETRY: Duration = Duration::from_millis(50);

/// Find out when `peer` becomes active, as the stream dial of etcd's rafthttp does. Open a `Flow`
/// stream and ask for a Receipt with one empty batch. The peer admits the stream only after its
/// member opened, and only for this cluster and store. Report the first Receipt as
/// `Event::PeerProbed`, which only the initial election tick advance reads. Try again until
/// `deadline`, and report no failure.
pub(crate) async fn probe(
    peer: u64,
    address: String,
    identity: Identity,
    events: mpsc::Sender<Event>,
    transport: crate::tls::Transport,
    deadline: Instant,
) {
    while Instant::now() < deadline {
        match probe_once(&address, &identity, &transport, deadline).await {
            Ok(()) => {
                let _ = events.send(Event::PeerProbed(peer)).await;
                return;
            }
            Err(error) => tracing::debug!(peer, %error, "peer probe failed"),
        }
        tokio::time::sleep(PROBE_RETRY).await;
    }
}

async fn probe_once(
    address: &str,
    identity: &Identity,
    transport: &crate::tls::Transport,
    deadline: Instant,
) -> Result<()> {
    let mut client = TransportClient::new(transport.channel(address)?);
    let batch = Batch {
        sequence: 1,
        messages: vec![],
        confirm: true,
    };
    let request = peer_request(identity, tokio_stream::once(batch)).context("invalid identity")?;
    let receipt = tokio::time::timeout_at(deadline, async {
        client.flow(request).await?.into_inner().message().await
    })
    .await??;
    ensure!(
        receipt.is_some_and(|receipt| receipt.sequence == 1),
        "no Receipt"
    );
    Ok(())
}

/// A batch takes queued messages up to this size, and always at least one message.
const BATCH_BYTES: usize = 1024 * 1024;
pub(super) const BATCH_MESSAGES: usize = 256;
/// The sender asks for a Receipt at least this often, as a probe of the peer and its RTT.
const PROBE_INTERVAL: Duration = Duration::from_secs(1);

struct Link<'a> {
    peer: u64,
    identity: &'a Identity,
    events: &'a mpsc::Sender<Event>,
    transport: &'a crate::tls::Transport,
    url: &'a str,
    traffic: &'a std::sync::Arc<crate::metrics::PeerTraffic>,
}

#[derive(PartialEq)]
enum FlowEnd {
    /// The node closed the message queue.
    Closed,
    /// The stream failed; the sender reported it.
    Failed,
}

/// The batches that a `Flow` request stream took from the sender.
#[derive(Default)]
struct Taken {
    state: std::sync::Mutex<TakenState>,
    notify: tokio::sync::Notify,
}

#[derive(Default)]
struct TakenState {
    /// When the stream last took a batch.
    last: Option<Instant>,
    /// The sequence of each batch that asks for a Receipt, and when the stream took it.
    probes: VecDeque<(u64, Instant)>,
}

impl Taken {
    fn record(&self, batch: &Batch) {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.last = Some(now);
        if batch.confirm {
            state.probes.push_back((batch.sequence, now));
        }
        drop(state);
        self.notify.notify_one();
    }

    /// The time from which the Receipt of probe `sequence`, built at `sent`, is due: when the
    /// stream took the probe, or else the later of `sent` and the last batch taken before it.
    fn since(&self, sequence: u64, sent: Instant) -> Instant {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while state
            .probes
            .front()
            .is_some_and(|&(taken, _)| taken < sequence)
        {
            state.probes.pop_front();
        }
        match (state.probes.front(), state.last) {
            (Some(&(taken, at)), _) if taken == sequence => at,
            (_, Some(last)) => last.max(sent),
            (_, None) => sent,
        }
    }
}

/// Add the sender identity to a peer stream request.
fn peer_request<T>(identity: &Identity, body: T) -> Option<Request<T>> {
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert(CLUSTER, identity.cluster.parse().ok()?);
    if let Some(store) = &identity.store {
        request.metadata_mut().insert(STORE, store.parse().ok()?);
    }
    if let Ok(process) = process_id().to_string().parse() {
        request.metadata_mut().insert(PROCESS, process);
    }
    Some(request)
}

/// Send messages to one peer on a `Flow` stream: each batch carries the messages that wait in the
/// queue. Raft needs no receipt for each message, so the sender asks for one only to probe the
/// peer, and before a snapshot, which must follow the messages before it.
async fn run_flow(
    first: Message,
    channel: &tonic::transport::Channel,
    messages: &mut mpsc::Receiver<Message>,
    link: Link<'_>,
) -> FlowEnd {
    let Link {
        peer,
        identity,
        events,
        transport,
        url,
        traffic,
    } = link;
    let mut client = TransportClient::new(channel.clone()).max_encoding_message_size(BATCH_LIMIT);
    let (batches, stream) = mpsc::channel::<Batch>(WINDOW);
    // The request stream records each batch that it takes, so the sender sees the progress of a
    // probe behind other batches even while new batches refill the channel.
    let taken = std::sync::Arc::new(Taken::default());
    let stream = tokio_stream::StreamExt::map(ReceiverStream::new(stream), {
        let taken = taken.clone();
        move |batch| {
            taken.record(&batch);
            batch
        }
    });
    let Some(request) = peer_request(identity, stream) else {
        report(events, peer, false, false).await;
        return FlowEnd::Closed;
    };
    let response = match tokio::time::timeout(PROGRESS_TIMEOUT, client.flow(request)).await {
        Ok(Ok(response)) => response,
        other => {
            tracing::debug!(peer, result = ?other.map(|r| r.map(|_| ())), "peer stream did not open");
            failed(events, peer, messages, false, 1, traffic).await;
            return FlowEnd::Failed;
        }
    };
    let mut receipts = response.into_inner();
    let mut carry = Some(first);
    let mut snapshot: Option<Message> = None;
    let mut sequence = 0_u64;
    // The batches that ask for a Receipt, in order: sequence, when it was built, and the
    // messages and bytes sent up to it.
    let mut confirms: VecDeque<(u64, Instant, usize, u64)> = VecDeque::new();
    let mut last_probe = Instant::now() - PROBE_INTERVAL;
    // When the sender took the last Receipt. The next one is due no earlier than from then.
    let mut last_receipt = Instant::now();
    let mut healthy = false;
    // Messages sent, and messages up to the last Receipt. A failure counts the rest as lost.
    let (mut sent_messages, mut confirmed_messages) = (0_usize, 0_usize);
    // Bytes sent, and bytes up to the last Receipt. The sender takes no message while
    // `BYTE_TARGET` bytes wait for a Receipt, so a slow peer leaves the backlog in the link's
    // queue instead of the stream.
    let (mut sent_bytes, mut confirmed_bytes) = (0_u64, 0_u64);
    // Bytes sent since the last batch that asked for a Receipt.
    let mut unasked_bytes = 0_usize;
    // A batch that waits for room in the stream. The sender takes no message meanwhile, so the
    // queue of the link fills.
    let mut held: Option<(Batch, Instant, usize)> = None;
    let result: Result<()> = async {
        loop {
            // Send what is ready: the carried message and the queue behind it, or a request for
            // a Receipt before a snapshot.
            let wants_snapshot_confirm =
                snapshot.is_some() && confirms.back().map(|c| c.0) != Some(sequence);
            let room = sent_bytes - confirmed_bytes < BYTE_TARGET as u64;
            if held.is_none() && ((carry.is_some() && room) || wants_snapshot_confirm) {
                let mut batch = Batch { sequence: 0, messages: Vec::new(), confirm: false };
                let mut bytes = 0;
                let mut count = 0;
                let mut next = carry.take();
                while let Some(message) = next.take() {
                    if message.get_msg_type() == MessageType::MsgSnapshot {
                        snapshot = Some(message);
                        break;
                    }
                    let size = message.encoded_len();
                    if size + 16 > BATCH_LIMIT {
                        // The unfinished batch and this message also count as lost.
                        sent_messages += count + 1;
                        anyhow::bail!("peer message is too large for a batch");
                    }
                    // Each message fits a batch alone, but two large ones together may not. The
                    // next batch takes a message that would pass the target.
                    if count > 0 && bytes + size > BATCH_BYTES {
                        carry = Some(message);
                        break;
                    }
                    let payload = message.encode_to_vec();
                    bytes += payload.len();
                    batch.messages.push(payload);
                    count += 1;
                    if bytes >= BATCH_BYTES
                        || count >= BATCH_MESSAGES
                        || sent_bytes - confirmed_bytes + bytes as u64 >= BYTE_TARGET as u64
                    {
                        break;
                    }
                    next = messages.try_recv().ok();
                }
                let now = Instant::now();
                // A batch asks for a Receipt when the link has none yet, about once a second,
                // before a snapshot, and after each MiB: a slow link that makes progress keeps
                // getting Receipts.
                let probe = (!healthy && confirms.is_empty())
                    || (confirms.is_empty() && now - last_probe >= PROBE_INTERVAL)
                    || snapshot.is_some()
                    || unasked_bytes + bytes >= BATCH_BYTES
                    || sent_bytes - confirmed_bytes + bytes as u64 >= BYTE_TARGET as u64;
                // An empty batch only asks for the Receipt before a snapshot.
                if !batch.messages.is_empty() || probe {
                    sequence = sequence.checked_add(1).context("peer sequence exhausted")?;
                    batch.sequence = sequence;
                    batch.confirm = probe;
                    sent_messages += count;
                    sent_bytes += bytes as u64;
                    unasked_bytes += bytes;
                    if probe {
                        confirms.push_back((sequence, now, sent_messages, sent_bytes));
                        last_probe = now;
                        unasked_bytes = 0;
                    }
                    match batches.try_send(batch) {
                        Ok(()) => traffic.sent.fetch_add(bytes as u64, std::sync::atomic::Ordering::Relaxed),
                        Err(mpsc::error::TrySendError::Full(batch)) => {
                            held = Some((batch, now, bytes));
                            0
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => anyhow::bail!("peer stream closed"),
                    };
                }
                // A message that did not fit this batch goes in the next one at once.
                if carry.is_some() && held.is_none() {
                    continue;
                }
            }
            // The oldest probe covers all bytes since the last Receipt, including its own batch.
            // While it waits in the request stream, each batch taken is progress.
            let deadline = match confirms.front() {
                Some(&(probe, sent, _, bytes)) => {
                    let since = taken.since(probe, sent).max(last_receipt);
                    Some((since, bytes))
                }
                // A sub-MiB append can fill the stream before another probe is due.
                // Give the bytes ahead of the held batch the same transfer allowance.
                None => held.as_ref().map(|(_, at, _)| (*at, sent_bytes)),
            }
            .map(|(since, bytes)| {
                let wire_time = Duration::from_millis(
                    (bytes - confirmed_bytes) * 1000 / RECEIPT_BYTES_PER_SECOND,
                );
                since + PROGRESS_TIMEOUT + wire_time
            });
            tokio::select! {
                receipt = receipts.message() => {
                    let receipt = receipt?.context("peer stream closed")?;
                    let (expected, sent_at, covered, covered_bytes) =
                        confirms.pop_front().context("unexpected peer receipt")?;
                    ensure!(receipt.sequence == expected, "peer receipt is out of order");
                    last_receipt = Instant::now();
                    traffic.observe_rtt(peer, last_receipt - sent_at);
                    confirmed_messages = covered;
                    confirmed_bytes = covered_bytes;
                    if !healthy {
                        report(events, peer, false, true).await;
                        healthy = true;
                    }
                    // The snapshot follows every message before it: wait for a Receipt of the last
                    // batch. Otherwise the next turn asks for one.
                    if receipt.sequence == sequence {
                        if let Some(message) = snapshot.take() {
                            spawn_snapshot(transport, url, identity, message, traffic, events, peer);
                        }
                    }
                }
                permit = batches.reserve(), if held.is_some() => {
                    let (batch, _, bytes) = held.take().unwrap();
                    permit.context("peer stream closed")?.send(batch);
                    traffic.sent.fetch_add(bytes as u64, std::sync::atomic::Ordering::Relaxed);
                }
                // A carried message waits for room in the stream; take no other one meanwhile.
                message = messages.recv(), if held.is_none() && carry.is_none() && snapshot.is_none()
                    && sent_bytes - confirmed_bytes < BYTE_TARGET as u64 => {
                    let Some(message) = message else { return Ok(()); };
                    carry = Some(message);
                }
                // The stream took a batch: look at the deadline again.
                _ = taken.notify.notified(), if !confirms.is_empty() => {}
                _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    anyhow::bail!("peer stream made no progress");
                }
            }
        }
    }
    .await;
    let lost = (sent_messages - confirmed_messages
        + usize::from(carry.is_some())
        + usize::from(snapshot.is_some()))
    .max(1);
    match result {
        Ok(()) => FlowEnd::Closed,
        Err(error) => {
            tracing::debug!(peer, %error, "peer stream failed");
            failed(events, peer, messages, snapshot.is_some(), lost, traffic).await;
            FlowEnd::Failed
        }
    }
}

/// Send a snapshot in its own task. The follower copies the checkpoint objects before it
/// replies, so the request can take minutes. Heartbeats continue on the stream meanwhile.
fn spawn_snapshot(
    transport: &crate::tls::Transport,
    url: &str,
    identity: &Identity,
    message: Message,
    traffic: &std::sync::Arc<crate::metrics::PeerTraffic>,
    events: &mpsc::Sender<Event>,
    peer: u64,
) {
    let (transport, url, identity) = (transport.clone(), url.to_owned(), identity.clone());
    let (traffic, events) = (traffic.clone(), events.clone());
    tokio::spawn(async move {
        // The task picks the HTTP client: a TLS file check must not delay the heartbeats. A
        // stalled check fails the transfer, so that Raft sends the snapshot again.
        let client = tokio::time::timeout(Duration::from_secs(10), transport.http()).await;
        let sent = match client {
            Ok(client) => post_snapshot(&client, &url, &identity, message, &traffic).await,
            Err(_) => {
                tracing::warn!(peer, "timed out waiting for the peer TLS files");
                traffic.failed(1);
                false
            }
        };
        report(&events, peer, true, sent).await;
    });
}

/// Send one snapshot, and return true when the peer took it. The node names a receiver process in
/// the context of a view snapshot above its checkpoint row, and zero when it knows none. Such a
/// snapshot goes to `COVERED_ROUTE`. Another process answers 409 before Raft sees the snapshot.
async fn post_snapshot(
    client: &reqwest::Client,
    url: &str,
    identity: &Identity,
    message: Message,
    traffic: &crate::metrics::PeerTraffic,
) -> bool {
    let target = <[u8; 8]>::try_from(message.context.as_ref())
        .ok()
        .map(u64::from_le_bytes);
    let covered = target.is_some();
    let result: Result<()> = async {
        let payload = message.encode_to_vec();
        let size = payload.len();
        let mut request = match (covered, url.strip_suffix("/raft")) {
            (true, Some(base)) => client.post(format!("{base}{COVERED_ROUTE}")),
            _ => client.post(url),
        };
        if let (true, Some(target)) = (covered, target) {
            request = request.header(TARGET_PROCESS, target.to_string());
        }
        let response = identity
            .headers(request)
            .header(PROCESS, process_id().to_string())
            // The follower copies the checkpoint objects before it replies. A retry continues
            // from the objects that it already copied.
            .timeout(Duration::from_secs(600))
            .body(payload)
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "peer returned {}",
            response.status()
        );
        response.bytes().await.context("read snapshot response")?;
        traffic
            .sent
            .fetch_add(size as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
    .await;
    if result.is_err() {
        traffic.failed(1);
    }
    result.is_ok()
}

#[cfg(test)]
mod blackhole;
#[cfg(test)]
mod tests;
