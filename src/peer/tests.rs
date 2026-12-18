use super::*;
use serde_json::json;

async fn server() -> (
    String,
    mpsc::Receiver<Event>,
    tokio::task::JoinHandle<Result<()>>,
) {
    let (address, received, task, _) = server_on(None).await;
    (address, received, task)
}

/// A peer server of cluster `stream-test` on shared store `store`. It also returns the counter
/// of refused stores.
async fn server_on(
    store: Option<&str>,
) -> (
    String,
    mpsc::Receiver<Event>,
    tokio::task::JoinHandle<Result<()>>,
    prometheus::IntCounter,
) {
    server_with(store, mpsc::channel(1).0).await
}

/// A peer server whose client requests go to `clients`.
async fn server_with(
    store: Option<&str>,
    clients: mpsc::Sender<Event>,
) -> (
    String,
    mpsc::Receiver<Event>,
    tokio::task::JoinHandle<Result<()>>,
    prometheus::IntCounter,
) {
    server_routes(store, clients).await
}

async fn server_routes(
    store: Option<&str>,
    clients: mpsc::Sender<Event>,
) -> (
    String,
    mpsc::Receiver<Event>,
    tokio::task::JoinHandle<Result<()>>,
    prometheus::IntCounter,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (peers, received) = mpsc::channel(256);
    let refused = prometheus::IntCounter::new("refused", "Refused peer stores.").unwrap();
    let memory = std::sync::Arc::new(slatedb::object_store::memory::InMemory::new());
    let cache = crate::state::StateCache::default();
    let state = ApiState {
        shared: crate::state::shared::offline_source(memory, "", cache).unwrap(),
        events: clients,
        peer_events: peers,
        peer: Identity {
            cluster: "stream-test".into(),
            store: store.map(str::to_owned),
        },
        refusals: std::sync::Arc::new(crate::api::Refusals::new(refused.clone())),
        prober: None,
        replica: false,
        fault_controls: false,
    };
    let task = tokio::spawn(crate::tls::serve(listener, crate::api::router(state), None));
    (address, received, task, refused)
}

fn message(snapshot: bool) -> Message {
    Message {
        from: 1,
        to: 2,
        msg_type: if snapshot {
            MessageType::MsgSnapshot as i32
        } else {
            MessageType::MsgHeartbeat as i32
        },
        ..Default::default()
    }
}

/// The next event that is not the process notice of a stream or request. A sender of this
/// binary names its process. A raw test stream names none.
async fn next_event(events: &mut mpsc::Receiver<Event>) -> Event {
    loop {
        match tokio::time::timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Event::PeerProcess { process, .. } => {
                assert!(process.is_none_or(|process| process == process_id()))
            }
            event => return event,
        }
    }
}

async fn step(events: &mut mpsc::Receiver<Event>, snapshot: bool) -> crate::node::Response {
    match next_event(events).await {
        Event::PeerFrame(message, _, response) => {
            assert_eq!(message.get_msg_type() == MessageType::MsgSnapshot, snapshot);
            response
        }
        _ => panic!("expected a peer message"),
    }
}

/// A batch whose Receipt does not come fails the stream after the progress timeout. The
/// receiver drops the waiting work, and the next stream works.
#[tokio::test]
async fn a_stalled_receipt_times_out_and_releases_server_work() {
    let (address, mut received, server) = server().await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    let sender = tokio::spawn(transport(
        2,
        address,
        "stream-test".into(),
        queue,
        events,
        crate::tls::Transport::default(),
        Default::default(),
    ));
    messages.send(message(false)).await.unwrap();
    let (_, held) = batch(&mut received).await;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(4), completed.recv())
            .await
            .unwrap(),
        Some(Event::NetworkResult {
            snapshot: false,
            success: false,
            ..
        })
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while !held.is_closed() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    messages.send(message(false)).await.unwrap();
    batch(&mut received).await.1.send(Ok(())).unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), completed.recv())
            .await
            .unwrap(),
        Some(Event::NetworkResult {
            snapshot: false,
            success: true,
            ..
        })
    ));
    drop(messages);
    sender.await.unwrap();
    server.abort();
    let _ = server.await;
}

/// The receiver admits at most `WINDOW` batches or about `BYTE_TARGET` bytes before the node
/// takes them, and sends the Receipts in order.
#[tokio::test]
async fn receiver_pipelines_with_count_bytes_and_ordered_receipt_limits() {
    for (payload_bytes, window) in [(0, WINDOW), (3 * 1024 * 1024, 6)] {
        let (address, mut received, server) = server().await;
        let channel = crate::tls::Transport::default().channel(&address).unwrap();
        let mut client = TransportClient::new(channel).max_encoding_message_size(BATCH_LIMIT);
        let mut message = message(false);
        message.context = vec![0; payload_bytes];
        let batches: Vec<_> = (1..=window + 1)
            .map(|sequence| Batch {
                sequence: sequence as u64,
                messages: vec![message.encode_to_vec()],
                confirm: true,
            })
            .collect();
        let mut request = Request::new(tokio_stream::iter(batches));
        request
            .metadata_mut()
            .insert("x-cluster-id", "stream-test".parse().unwrap());
        let mut receipts = client.flow(request).await.unwrap().into_inner();
        let mut held = VecDeque::new();
        for _ in 0..window {
            held.push_back(batch(&mut received).await.1);
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(20), received.recv())
                .await
                .is_err()
        );
        held.pop_back().unwrap().send(Ok(())).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), receipts.message())
                .await
                .is_err()
        );
        held.pop_front().unwrap().send(Ok(())).unwrap();
        assert_eq!(receipts.message().await.unwrap().unwrap().sequence, 1);
        batch(&mut received).await.1.send(Ok(())).unwrap();
        for response in held {
            response.send(Ok(())).unwrap();
        }
        for sequence in 2..=window + 1 {
            assert_eq!(
                receipts.message().await.unwrap().unwrap().sequence,
                sequence as u64
            );
        }
        assert!(receipts.message().await.unwrap().is_none());
        server.abort();
        let _ = server.await;
    }
}

#[tokio::test]
async fn changed_address_applies_when_the_sender_dials_again() {
    let (first_address, mut first, first_server) = server().await;
    let (address, receiver) = tokio::sync::watch::channel(first_address);
    let (messages, queue) = mpsc::channel(256);
    let (events, mut reports) = mpsc::channel(256);
    let sender = tokio::spawn(transport_to(
        2,
        receiver,
        "stream-test".into(),
        queue,
        events,
        crate::tls::Transport::default(),
        Default::default(),
    ));
    let reports = tokio::spawn(async move { while reports.recv().await.is_some() {} });
    messages.send(message(false)).await.unwrap();
    batch(&mut first).await.1.send(Ok(())).unwrap();

    // A member update to an unreachable URL keeps the working stream, as in etcd.
    address.send_replace("127.0.0.1:1".into());
    messages.send(message(false)).await.unwrap();
    batch(&mut first).await.1.send(Ok(())).unwrap();

    // After the stream fails, the sender dials the current URL.
    let (second_address, mut second, second_server) = server().await;
    address.send_replace(second_address);
    first_server.abort();
    drop(first);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            messages.send(message(false)).await.unwrap();
            if let Ok(Some(Event::PeerBatch(_, _, response))) =
                tokio::time::timeout(Duration::from_millis(200), second.recv()).await
            {
                response.send(Ok(())).unwrap();
                break;
            }
        }
    })
    .await
    .expect("sender did not dial the updated URL");
    drop(messages);
    sender.await.unwrap();
    reports.abort();
    second_server.abort();
}

/// A view snapshot above its checkpoint row, as a leader sends it to `process`.
fn covered_snapshot(process: Option<u64>) -> Message {
    let mut message = message(true);
    let mut snapshot = raft::eraftpb::Snapshot::default();
    snapshot.mut_metadata().index = 9;
    snapshot.data = crate::state::transfer::ViewDescriptor::above_row(uuid::Uuid::new_v4(), 7)
        .encode()
        .unwrap();
    message.set_snapshot(snapshot);
    message.context = process.unwrap_or(0).to_le_bytes().to_vec();
    message
}

/// This binary takes a snapshot above its row only when it names this process. A snapshot for
/// another process of the member gets 409 before Raft.
#[tokio::test]
async fn a_snapshot_above_its_row_must_name_the_receiver_process() {
    let (address, mut received, _task) = server().await;
    let client = reqwest::Client::new();
    let url = format!("http://{address}{COVERED_ROUTE}");
    for target in [None, Some(process_id().wrapping_add(1))] {
        let mut request = Identity::from("stream-test").headers(client.post(&url));
        if let Some(target) = target {
            request = request.header(TARGET_PROCESS, target.to_string());
        }
        let body = covered_snapshot(target).encode_to_vec();
        let response = request.body(body).send().await.unwrap();
        assert_eq!(
            response.status(),
            reqwest::StatusCode::CONFLICT,
            "{target:?}"
        );
    }
    assert!(received.try_recv().is_err());
    // The named process passes the check. This test server has no shared state, so the open of
    // the checkpoint fails later with an ordinary error.
    let sent = post_snapshot(
        &client,
        &format!("http://{address}/raft"),
        &"stream-test".into(),
        covered_snapshot(Some(process_id())),
        &crate::metrics::PeerTraffic::default(),
    )
    .await;
    assert!(!sent);
}

/// A member on another bucket or prefix cannot open the checkpoints of this store. Its stream,
/// its snapshots, and its view reports stop before Raft. A peer that names no store, like a
/// replicated member, is refused too. A sender on the same store gets through.
#[tokio::test]
async fn peers_of_another_store_or_no_store_are_refused_before_raft() {
    let (address, mut received, _task, refused) = server_on(Some("store-a")).await;
    let channel = crate::tls::Transport::default().channel(&address).unwrap();
    let mut client = TransportClient::new(channel);
    for store in [None, Some("store-b")] {
        let mut request = Request::new(tokio_stream::iter([Batch {
            sequence: 1,
            messages: vec![message(false).encode_to_vec()],
            confirm: true,
        }]));
        request
            .metadata_mut()
            .insert(CLUSTER, "stream-test".parse().unwrap());
        if let Some(store) = store {
            request.metadata_mut().insert(STORE, store.parse().unwrap());
        }
        let error = client.flow(request).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::PermissionDenied, "{store:?}");
        assert_eq!(error.message(), "peer shared store does not match");
    }
    let http = reqwest::Client::new();
    let mut routes = 0;
    for route in ["/raft", COVERED_ROUTE, "/raft/view-ack"] {
        for store in [None, Some("store-b")] {
            let identity = Identity {
                cluster: "stream-test".into(),
                store: store.map(str::to_owned),
            };
            let request = identity.headers(http.post(format!("http://{address}{route}")));
            let request = match route {
                "/raft/view-ack" => request.json(&json!({"member": 2, "checkpoints": []})),
                _ => request
                    .header(TARGET_PROCESS, process_id().to_string())
                    .body(covered_snapshot(Some(process_id())).encode_to_vec()),
            };
            let response = request.send().await.unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN, "{route}");
            routes += 1;
        }
    }
    assert_eq!(refused.get(), 2 + routes);
    assert!(received.try_recv().is_err());

    // A sender on the same store gets a receipt.
    let (messages, queue) = mpsc::channel(256);
    let (events, _completed) = mpsc::channel(16);
    let identity = Identity {
        cluster: "stream-test".into(),
        store: Some("store-a".into()),
    };
    let sender = tokio::spawn(transport(
        2,
        address,
        identity,
        queue,
        events,
        crate::tls::Transport::default(),
        Default::default(),
    ));
    messages.send(message(false)).await.unwrap();
    batch(&mut received).await.1.send(Ok(())).unwrap();
    assert_eq!(refused.get(), 2 + routes);
    drop(messages);
    sender.await.unwrap();
}

/// A write burst that fills the client queue does not drop peer frames. A dropped frame would
/// close the peer stream or refuse the HTTP request.
#[tokio::test]
async fn a_full_client_queue_does_not_drop_peer_frames() {
    use crate::proto::etcdserverpb::{request_op::Request as Op, PutRequest, RequestOp};
    let (clients, _queued) = mpsc::channel(16);
    let (address, mut received, _task, _) = server_with(None, clients.clone()).await;
    while clients.capacity() > 0 {
        let put = RequestOp {
            request: Some(Op::RequestPut(PutRequest {
                key: b"k".to_vec(),
                ..Default::default()
            })),
        };
        let (reply, _) = tokio::sync::oneshot::channel();
        clients.try_send(Event::Kv(put, reply)).unwrap();
    }

    let channel = crate::tls::Transport::default().channel(&address).unwrap();
    let mut request = Request::new(tokio_stream::iter([Batch {
        sequence: 1,
        messages: vec![message(false).encode_to_vec()],
        confirm: true,
    }]));
    request
        .metadata_mut()
        .insert(CLUSTER, "stream-test".parse().unwrap());
    let mut receipts = TransportClient::new(channel)
        .flow(request)
        .await
        .unwrap()
        .into_inner();
    batch(&mut received).await.1.send(Ok(())).unwrap();
    assert_eq!(receipts.message().await.unwrap().unwrap().sequence, 1);

    let post = Identity::from("stream-test")
        .headers(reqwest::Client::new().post(format!("http://{address}/raft")))
        .body(message(false).encode_to_vec())
        .send();
    let post = tokio::spawn(post);
    step(&mut received, false)
        .await
        .send(Ok(json!({})))
        .unwrap();
    assert_eq!(
        post.await.unwrap().unwrap().status(),
        reqwest::StatusCode::OK
    );

    let ack = Identity::from("stream-test")
        .headers(reqwest::Client::new().post(format!("http://{address}/raft/view-ack")))
        .json(&json!({"member": 2, "checkpoints": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(ack.status(), reqwest::StatusCode::NO_CONTENT);
    assert!(matches!(
        received.recv().await,
        Some(Event::ViewAck { member: 2, .. })
    ));
}

/// The next batch of a `Flow` stream, and the reply that the node would send.
async fn batch(
    events: &mut mpsc::Receiver<Event>,
) -> (
    Vec<Message>,
    tokio::sync::oneshot::Sender<Result<(), String>>,
) {
    match next_event(events).await {
        Event::PeerBatch(messages, _, response) => (messages, response),
        _ => panic!("expected a peer batch"),
    }
}

async fn network_result(events: &mut mpsc::Receiver<Event>) -> (bool, bool) {
    match tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
        .unwrap()
    {
        Event::NetworkResult {
            snapshot, success, ..
        } => (snapshot, success),
        _ => panic!("expected a network result"),
    }
}

fn flow_sender(
    address: String,
    queue: mpsc::Receiver<Message>,
    events: mpsc::Sender<Event>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(transport(
        2,
        address,
        "stream-test".into(),
        queue,
        events,
        crate::tls::Transport::default(),
        Default::default(),
    ))
}

/// The messages that wait in the queue leave in one batch, and the first batch asks for a
/// Receipt, which reports the link healthy.
#[tokio::test]
async fn flow_batches_queued_messages_and_confirms_the_first_batch() {
    let (address, mut received, server) = server().await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    for _ in 0..5 {
        messages.send(message(false)).await.unwrap();
    }
    let sender = flow_sender(address, queue, events);
    let (batch1, reply) = batch(&mut received).await;
    assert_eq!(batch1.len(), 5);
    reply.send(Ok(())).unwrap();
    assert_eq!(network_result(&mut completed).await, (false, true));
    // Later messages need no Receipt: they leave while the node has not answered.
    messages.send(message(false)).await.unwrap();
    let (batch2, _reply) = batch(&mut received).await;
    assert_eq!(batch2.len(), 1);
    messages.send(message(false)).await.unwrap();
    let (batch3, reply) = batch(&mut received).await;
    assert_eq!(batch3.len(), 1);
    drop(reply);
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// A snapshot leaves only after the Receipt of the last batch before it, and the messages
/// after it wait for the snapshot to leave.
#[tokio::test]
async fn flow_snapshot_follows_the_confirmed_batches_before_it() {
    for stored in [true, false] {
        let (address, mut received, server) = server().await;
        let (messages, queue) = mpsc::channel(256);
        let (events, mut completed) = mpsc::channel(16);
        let sender = flow_sender(address, queue, events);
        messages.send(message(false)).await.unwrap();
        let (first, reply) = batch(&mut received).await;
        assert_eq!(first.len(), 1);
        reply.send(Ok(())).unwrap();
        assert_eq!(network_result(&mut completed).await, (false, true));
        // This batch asks for no Receipt; the snapshot behind it makes the sender ask for one.
        messages.send(message(false)).await.unwrap();
        messages.send(message(true)).await.unwrap();
        messages.send(message(false)).await.unwrap();
        let (before, reply) = batch(&mut received).await;
        assert_eq!(before.len(), 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), received.recv())
                .await
                .is_err(),
            "the snapshot or a later message left before the Receipt"
        );
        reply.send(Ok(())).unwrap();
        // After the Receipt, the snapshot leaves on its own request, and the message behind it on
        // the stream. Either can reach the node first. The later message does not wait for the
        // snapshot to be stored.
        let (mut snapshot, mut after) = (None, false);
        while !(snapshot.is_some() && after) {
            match next_event(&mut received).await {
                Event::PeerFrame(message, _, response) => {
                    assert_eq!(message.get_msg_type(), MessageType::MsgSnapshot);
                    snapshot = Some(response);
                }
                Event::PeerBatch(messages, _, response) => {
                    assert_eq!(messages.len(), 1);
                    assert!(messages
                        .iter()
                        .all(|m| m.get_msg_type() != MessageType::MsgSnapshot));
                    response.send(Ok(())).unwrap();
                    after = true;
                }
                _ => panic!("unexpected event"),
            }
        }
        let reply = if stored {
            Ok(json!({"accepted": true}))
        } else {
            Err(crate::ApiError {
                error: "snapshot storage failed".into(),
                leader_id: 0,
            })
        };
        snapshot.unwrap().send(reply).unwrap();
        assert_eq!(network_result(&mut completed).await, (true, stored));
        drop(messages);
        let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
        server.abort();
        let _ = server.await;
    }
}

/// A message that the node refuses ends the stream. The sender reports the failure and opens a
/// new stream for the next message.
#[tokio::test]
async fn flow_refused_batch_fails_the_stream_and_reconnects() {
    let (address, mut received, server) = server().await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    // Two heartbeats and a snapshot wait before the stream opens. The snapshot waits for the
    // Receipt of their batch, which the node refuses. Two more heartbeats wait behind it.
    messages.send(message(false)).await.unwrap();
    messages.send(message(false)).await.unwrap();
    messages.send(message(true)).await.unwrap();
    messages.send(message(false)).await.unwrap();
    messages.send(message(false)).await.unwrap();
    let traffic = std::sync::Arc::new(crate::metrics::PeerTraffic::default());
    let sender = tokio::spawn(transport(
        2,
        address,
        "stream-test".into(),
        queue,
        events,
        crate::tls::Transport::default(),
        traffic.clone(),
    ));
    let (batch1, reply) = batch(&mut received).await;
    assert_eq!(batch1.len(), 2);
    reply.send(Err("peer message rejected".into())).unwrap();
    let mut results = vec![
        network_result(&mut completed).await,
        network_result(&mut completed).await,
    ];
    results.sort();
    assert_eq!(results, [(false, false), (true, false)]);
    // The failure drops the queue: the batch, the snapshot, and the two heartbeats are lost.
    assert_eq!(messages.capacity(), 256);
    assert_eq!(traffic.failures(), 5);
    messages.send(message(false)).await.unwrap();
    let (_, reply) = batch(&mut received).await;
    reply.send(Ok(())).unwrap();
    assert_eq!(network_result(&mut completed).await, (false, true));
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn flow_counts_the_unfinished_batch_when_a_message_is_too_large() {
    let (address, mut received, server) = server().await;
    let (messages, queue) = mpsc::channel(4);
    let (events, mut completed) = mpsc::channel(4);
    let traffic = std::sync::Arc::new(crate::metrics::PeerTraffic::default());
    let sender = tokio::spawn(transport(
        2,
        address,
        "stream-test".into(),
        queue,
        events,
        crate::tls::Transport::default(),
        traffic.clone(),
    ));
    messages.send(message(false)).await.unwrap();
    batch(&mut received).await.1.send(Ok(())).unwrap();
    assert_eq!(network_result(&mut completed).await, (false, true));
    messages.try_send(message(false)).unwrap();
    messages.try_send(message(false)).unwrap();
    messages.try_send(append(BATCH_LIMIT)).unwrap();
    messages.try_send(message(false)).unwrap();

    assert_eq!(network_result(&mut completed).await, (false, false));
    assert_eq!(traffic.failures(), 4);
    drop(messages);
    sender.await.unwrap();
    server.abort();
}

/// The receiver refuses a stream without the cluster ID, checks the batch sequence, refuses an
/// empty batch that asks for nothing, and confirms an empty batch that asks for a Receipt.
#[tokio::test]
async fn flow_receiver_checks_sequences_and_empty_batches() {
    let (address, mut received, server) = server().await;
    let channel = crate::tls::Transport::default().channel(&address).unwrap();
    let mut client = TransportClient::new(channel);
    let open = |batches: Vec<Batch>| {
        let mut request = Request::new(tokio_stream::iter(batches));
        request
            .metadata_mut()
            .insert("x-cluster-id", "stream-test".parse().unwrap());
        request
    };
    let error = client
        .flow(Request::new(tokio_stream::empty::<Batch>()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    for bad in [
        Batch {
            sequence: 2,
            messages: vec![message(false).encode_to_vec()],
            confirm: false,
        },
        Batch {
            sequence: 1,
            messages: vec![],
            confirm: false,
        },
        Batch {
            sequence: 1,
            messages: vec![message(true).encode_to_vec()],
            confirm: false,
        },
        Batch {
            sequence: 1,
            messages: vec![vec![255]],
            confirm: false,
        },
    ] {
        let error = client
            .flow(open(vec![bad]))
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    assert!(received.try_recv().is_err());
    let mut receipts = client
        .flow(open(vec![Batch {
            sequence: 1,
            messages: vec![],
            confirm: true,
        }]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(receipts.message().await.unwrap().unwrap().sequence, 1);
    server.abort();
    let _ = server.await;
}

fn append(bytes: usize) -> Message {
    Message {
        from: 1,
        to: 2,
        msg_type: MessageType::MsgAppend as i32,
        entries: vec![raft::eraftpb::Entry {
            data: vec![b'x'; bytes],
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Two messages that each fit a batch, but not together, leave in two batches of one stream.
#[tokio::test]
async fn flow_keeps_large_messages_in_separate_batches() {
    let (address, mut received, server) = server().await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    messages.send(append(768 * 1024)).await.unwrap();
    messages
        .send(append(7 * 1024 * 1024 + 512 * 1024))
        .await
        .unwrap();
    let sender = flow_sender(address, queue, events);
    let (first, reply) = batch(&mut received).await;
    assert_eq!(first.len(), 1);
    reply.send(Ok(())).unwrap();
    let (second, reply) = batch(&mut received).await;
    assert_eq!(second.len(), 1);
    assert!(second[0].entries[0].data.len() > 7 * 1024 * 1024);
    reply.send(Ok(())).unwrap();
    // One success report and no failure: both went on the first stream.
    assert_eq!(network_result(&mut completed).await, (false, true));
    assert!(
        tokio::time::timeout(Duration::from_millis(300), completed.recv())
            .await
            .is_err(),
        "the stream failed"
    );
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// A peer that confirms the first batch and then stops reading, without closing the stream.
struct StalledPeer;

#[tonic::async_trait]
impl Transport for StalledPeer {
    type FlowStream = ReceiverStream<Result<Receipt, Status>>;

    async fn flow(
        &self,
        request: Request<tonic::Streaming<Batch>>,
    ) -> Result<Response<Self::FlowStream>, Status> {
        let mut incoming = request.into_inner();
        let (responses, stream) = mpsc::channel(4);
        tokio::spawn(async move {
            if let Ok(Some(batch)) = incoming.message().await {
                let _ = responses
                    .send(Ok(Receipt {
                        sequence: batch.sequence,
                    }))
                    .await;
            }
            // Keep the stream open and read nothing more.
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(incoming);
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }
}

async fn assert_stalled_timeout(
    first: Option<Message>,
    queued: Message,
    count: usize,
    expected: std::ops::Range<Duration>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    // Keep the HTTP/2 receive window smaller than one batch of heartbeats.
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .initial_stream_window_size(1024)
            .add_service(TransportServer::new(StalledPeer))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let (messages, queue) = mpsc::channel(count + 1);
    let (events, mut completed) = mpsc::channel(16);
    let sender = flow_sender(address, queue, events);
    tokio::time::pause();
    messages.send(message(false)).await.unwrap();
    // Run the socket handshake without advancing the probe clock.
    let start = std::time::Instant::now();
    while completed.is_empty() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "peer did not open"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(network_result(&mut completed).await, (false, true));
    let filled = Instant::now();
    if let Some(first) = first {
        messages.try_send(first).unwrap();
    }
    for _ in 0..count {
        messages.try_send(queued.clone()).unwrap();
    }
    let failure = tokio::time::timeout(expected.end, completed.recv())
        .await
        .expect("the sender kept the stalled stream");
    assert!(matches!(
        failure,
        Some(Event::NetworkResult { success: false, .. })
    ));
    assert!(
        expected.contains(&filled.elapsed()),
        "{:?}",
        filled.elapsed()
    );
    sender.abort();
    server.abort();
}

/// The stream fills before the next timed probe and below the byte threshold for a Receipt.
#[tokio::test]
async fn flow_fails_a_stream_that_stops_taking_batches() {
    let count = 2 * WINDOW * BATCH_MESSAGES;
    let heartbeat = message(false);
    assert!((count + 1) * heartbeat.encoded_len() < BATCH_BYTES);
    let upper = PROGRESS_TIMEOUT + Duration::from_secs(4);
    assert_stalled_timeout(None, heartbeat, count, PROGRESS_TIMEOUT..upper).await;
}

/// A sub-MiB append fills the transport window before a probe is due. The queued
/// heartbeats must not cause a timeout before the append has time to transfer.
#[tokio::test]
async fn full_stream_allows_time_for_an_unconfirmed_append() {
    let append = append(700 * 1024);
    let count = 2 * WINDOW * BATCH_MESSAGES;
    let heartbeat = message(false);
    let bytes = append.encoded_len() + count * heartbeat.encoded_len();
    assert!(bytes < BATCH_BYTES);
    let lower = PROGRESS_TIMEOUT + Duration::from_secs(10);
    let upper = PROGRESS_TIMEOUT + Duration::from_secs(16);
    assert_stalled_timeout(Some(append), heartbeat, count, lower..upper).await;
}

/// One outstanding MiB gets 16 seconds of transfer time and two seconds for the response.
#[tokio::test]
async fn flow_bounds_the_wait_for_a_large_receipt() {
    let lower = Duration::from_secs(18);
    assert_stalled_timeout(
        None,
        append(1024 * 1024),
        1,
        lower..lower + Duration::from_millis(100),
    )
    .await;
}

/// A peer that reads one batch every 100 ms and answers each requested Receipt at once. It counts
/// the messages and the Receipts.
struct PacedPeer(
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
);

#[tonic::async_trait]
impl Transport for PacedPeer {
    type FlowStream = ReceiverStream<Result<Receipt, Status>>;

    async fn flow(
        &self,
        request: Request<tonic::Streaming<Batch>>,
    ) -> Result<Response<Self::FlowStream>, Status> {
        let mut incoming = request.into_inner();
        let messages = self.0.clone();
        let confirmed = self.1.clone();
        let (responses, stream) = mpsc::channel(64);
        tokio::spawn(async move {
            while let Ok(Some(batch)) = incoming.message().await {
                messages.fetch_add(batch.messages.len(), std::sync::atomic::Ordering::SeqCst);
                if batch.confirm {
                    confirmed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let _ = responses
                        .send(Ok(Receipt {
                            sequence: batch.sequence,
                        }))
                        .await;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }
}

/// A probe that waits behind batches on a slow but progressing link does not fail the stream,
/// also while heartbeats keep coming and refill the stream's free room.
#[tokio::test]
async fn flow_keeps_a_slow_link_that_makes_progress() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let delivered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let confirmed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let router = axum::Router::new().route_service(
        "/slatedb.peer.Transport/Flow",
        TransportServer::new(PacedPeer(delivered.clone(), confirmed.clone())),
    );
    let server = tokio::spawn(crate::tls::serve(listener, router, None));
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    let sender = flow_sender(address, queue, events);
    messages.send(message(false)).await.unwrap();
    assert_eq!(network_result(&mut completed).await, (false, true));
    for _ in 0..40 {
        messages.send(append(768 * 1024)).await.unwrap();
    }
    // A heartbeat every 50 ms: the next probe falls due and waits behind the appends, and the
    // heartbeats refill the room that the stream frees.
    let mut sent = 41;
    let all = tokio::time::timeout(Duration::from_secs(20), async {
        while delivered.load(std::sync::atomic::Ordering::SeqCst) < 41
            || confirmed.load(std::sync::atomic::Ordering::SeqCst) < 2
        {
            if messages.try_send(message(false)).is_ok() {
                sent += 1;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        all.is_ok(),
        "the slow link took {} of {sent} messages and sent {} Receipts",
        delivered.load(std::sync::atomic::Ordering::SeqCst),
        confirmed.load(std::sync::atomic::Ordering::SeqCst)
    );
    assert!(
        completed.try_recv().is_err(),
        "the sender reported a failure"
    );
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// A slow peer: it reads every batch at once and counts the payload bytes, but holds each
/// requested Receipt after the first until the gate opens.
struct GatedPeer(
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    tokio::sync::watch::Receiver<bool>,
);

#[tonic::async_trait]
impl Transport for GatedPeer {
    type FlowStream = ReceiverStream<Result<Receipt, Status>>;

    async fn flow(
        &self,
        request: Request<tonic::Streaming<Batch>>,
    ) -> Result<Response<Self::FlowStream>, Status> {
        let mut incoming = request.into_inner();
        let bytes = self.0.clone();
        let mut gate = self.1.clone();
        let (responses, stream) = mpsc::channel(256);
        tokio::spawn(async move {
            let mut held = VecDeque::new();
            let mut first = true;
            loop {
                tokio::select! {
                    batch = incoming.message() => {
                        let Ok(Some(batch)) = batch else { return; };
                        let size: usize = batch.messages.iter().map(Vec::len).sum();
                        bytes.fetch_add(size, std::sync::atomic::Ordering::SeqCst);
                        if batch.confirm {
                            held.push_back(batch.sequence);
                        }
                    }
                    _ = gate.changed() => {}
                }
                while (first || *gate.borrow()) && !held.is_empty() {
                    first = false;
                    let sequence = held.pop_front().unwrap();
                    let _ = responses.send(Ok(Receipt { sequence })).await;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }
}

/// A peer that takes batches but holds their Receipts gets at most about `BYTE_TARGET` bytes:
/// the rest waits in the link's queue, as on the old stream. Its Receipts release the backlog.
#[tokio::test]
async fn flow_stops_at_the_byte_budget_of_a_slow_peer() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let delivered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (open, gate) = tokio::sync::watch::channel(false);
    let router = axum::Router::new().route_service(
        "/slatedb.peer.Transport/Flow",
        TransportServer::new(GatedPeer(delivered.clone(), gate)),
    );
    let server = tokio::spawn(crate::tls::serve(listener, router, None));
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    let sender = flow_sender(address, queue, events);
    messages.send(message(false)).await.unwrap();
    assert_eq!(network_result(&mut completed).await, (false, true));
    // 36 MiB, well within the 64 batches of the stream.
    let size = 768 * 1024;
    for _ in 0..48 {
        messages.send(append(size)).await.unwrap();
    }
    // Wait for the batches up to the budget, then give the sender time to cross it.
    let floor = BYTE_TARGET - 2 * size;
    tokio::time::timeout(Duration::from_millis(1500), async {
        while delivered.load(std::sync::atomic::Ordering::SeqCst) < floor {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the sender stopped below the budget");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let held = delivered.load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        (floor..BYTE_TARGET + BATCH_BYTES + size).contains(&held),
        "a slow peer took {held} bytes"
    );
    assert!(messages.capacity() < 256 - 16, "{}", messages.capacity());
    open.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while delivered.load(std::sync::atomic::Ordering::SeqCst) < 48 * size {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the Receipts did not release the backlog");
    assert!(
        completed.try_recv().is_err(),
        "the sender reported a failure"
    );
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// A large probe gets time to cross the link. Its Receipt starts the next small probe's timeout.
#[tokio::test]
async fn flow_each_receipt_restarts_the_progress_timeout() {
    for answer_second in [true, false] {
        let (address, mut received, server) = server().await;
        let (messages, queue) = mpsc::channel(256);
        let (events, mut completed) = mpsc::channel(16);
        let sender = flow_sender(address, queue, events);
        messages.send(append(1024 * 1024)).await.unwrap();
        let (_, first) = batch(&mut received).await;
        // The pending snapshot makes the heartbeat request a Receipt too.
        messages.send(message(false)).await.unwrap();
        messages.send(message(true)).await.unwrap();
        let (_, second) = batch(&mut received).await;
        tokio::time::sleep(PROGRESS_TIMEOUT + Duration::from_millis(300)).await;
        first.send(Ok(())).unwrap();
        assert_eq!(network_result(&mut completed).await, (false, true));
        tokio::time::sleep(Duration::from_millis(1200)).await;
        if answer_second {
            second.send(Ok(())).unwrap();
            step(&mut received, true).await.send(Ok(json!({}))).unwrap();
            assert_eq!(network_result(&mut completed).await, (true, true));
        } else {
            // A missing small Receipt still fails before the receiver's five-second deadline.
            let result = tokio::time::timeout(Duration::from_millis(1200), completed.recv())
                .await
                .expect("the sender kept a stream without its Receipt");
            assert!(matches!(
                result,
                Some(Event::NetworkResult {
                    success: false,
                    snapshot: false,
                    ..
                })
            ));
            drop(second);
        }
        drop(messages);
        let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
        server.abort();
        let _ = server.await;
    }
}

/// A message that does not fit a batch leaves in the next one, also when more messages follow
/// and the first Receipt is late, and also on a quiet link after the first probe.
#[tokio::test]
async fn flow_sends_a_message_that_starts_the_next_batch() {
    let (address, mut received, server) = server().await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    messages.send(append(768 * 1024)).await.unwrap();
    messages
        .send(append(7 * 1024 * 1024 + 512 * 1024))
        .await
        .unwrap();
    messages.send(message(false)).await.unwrap();
    let sender = flow_sender(address, queue, events);
    let mut sizes = Vec::new();
    let mut replies = Vec::new();
    while sizes.len() < 3 {
        let (batch, reply) = batch(&mut received).await;
        sizes.extend(
            batch
                .iter()
                .map(|m| m.entries.first().map_or(0, |e| e.data.len())),
        );
        replies.push(reply);
    }
    assert_eq!(sizes, [768 * 1024, 7 * 1024 * 1024 + 512 * 1024, 0]);
    for reply in replies {
        reply.send(Ok(())).unwrap();
    }
    assert_eq!(network_result(&mut completed).await, (false, true));
    // After the first probe, a split with no traffic behind it.
    messages.send(append(768 * 1024)).await.unwrap();
    messages
        .send(append(7 * 1024 * 1024 + 512 * 1024))
        .await
        .unwrap();
    let mut sizes = Vec::new();
    while sizes.len() < 2 {
        let (batch, reply) = batch(&mut received).await;
        sizes.extend(batch.iter().map(|m| m.entries[0].data.len()));
        reply.send(Ok(())).unwrap();
    }
    assert_eq!(sizes, [768 * 1024, 7 * 1024 * 1024 + 512 * 1024]);
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// The receiver refuses a batch above the sender's message limit before it decodes any message.
#[tokio::test]
async fn flow_receiver_refuses_too_many_messages() {
    let (address, mut received, server) = server().await;
    let channel = crate::tls::Transport::default().channel(&address).unwrap();
    let mut client = TransportClient::new(channel);
    let mut request = Request::new(tokio_stream::iter([Batch {
        sequence: 1,
        messages: vec![message(false).encode_to_vec(); BATCH_MESSAGES + 1],
        confirm: false,
    }]));
    request
        .metadata_mut()
        .insert("x-cluster-id", "stream-test".parse().unwrap());
    let error = client
        .flow(request)
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(received.try_recv().is_err());
    server.abort();
    let _ = server.await;
}

/// A partition that drops every packet and sends no reset leaves the peer connection open. TCP
/// retransmission backs off meanwhile, so the next packet after the heal can come as late as the
/// partition lasted. A failed stream closes its connection, and the next stream dials again. So
/// the peer gets Raft messages soon after the heal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_healed_partition_reaches_the_peer_without_the_tcp_backoff() {
    const PARTITION: Duration = Duration::from_secs(20);
    const RECOVERY: Duration = Duration::from_secs(5);
    let (address, mut received, server) = server().await;
    let proxy = super::blackhole::Proxy::start(address).await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut reports) = mpsc::channel(256);
    let sender = tokio::spawn(transport(
        2,
        proxy.address.clone(),
        "stream-test".into(),
        queue,
        events,
        crate::tls::Transport::default(),
        Default::default(),
    ));
    let reports = tokio::spawn(async move { while reports.recv().await.is_some() {} });
    // The peer takes each batch and counts the messages.
    let (count, mut delivered) = tokio::sync::watch::channel(0_usize);
    let peer = tokio::spawn(async move {
        while let Some(event) = received.recv().await {
            if let Event::PeerBatch(batch, _, response) = event {
                let _ = response.send(Ok(()));
                count.send_modify(|count| *count += batch.len());
            }
        }
    });
    messages.send(message(false)).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        delivered.wait_for(|&count| count > 0),
    )
    .await
    .unwrap()
    .unwrap();
    // The leader sends a heartbeat each 100 ms, as Raft does.
    let heartbeats = tokio::spawn(async move {
        let mut ticks = tokio::time::interval(Duration::from_millis(100));
        loop {
            ticks.tick().await;
            let _ = messages.try_send(message(false));
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    proxy.partition();
    tokio::time::sleep(PARTITION).await;
    let before = *delivered.borrow_and_update();
    proxy.heal();
    let healed = Instant::now();
    let reached =
        tokio::time::timeout(4 * PARTITION, delivered.wait_for(|&count| count > before)).await;
    let recovery = healed.elapsed();
    eprintln!(
        "first message {recovery:?} after the heal, {} connections",
        proxy.accepted()
    );
    assert!(reached.is_ok_and(|changed| changed.is_ok()));
    assert!(
        recovery <= RECOVERY,
        "first message {recovery:?} after the heal"
    );

    heartbeats.abort();
    let _ = heartbeats.await;
    sender.await.unwrap();
    reports.await.unwrap();
    server.abort();
    let _ = server.await;
    peer.abort();
}

/// A slow link that works keeps its connection. Two 1 MiB appends at full speed let the HTTP/2
/// windows grow. Then the link slows to 64 KiB/s, and a third append takes about 16 s, which the
/// Receipt deadline allows for its bytes. The heartbeats queue behind it. The sender reports no
/// failure and does not dial again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_link_carries_a_large_append_on_one_connection() {
    const RATE: u64 = 64 * 1024;
    let (address, mut received, server) = server().await;
    let proxy = super::blackhole::Proxy::start(address).await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut reports) = mpsc::channel(256);
    let sender = tokio::spawn(transport(
        2,
        proxy.address.clone(),
        "stream-test".into(),
        queue,
        events,
        crate::tls::Transport::default(),
        Default::default(),
    ));
    let failures = tokio::spawn(async move {
        let mut failures = 0;
        while let Some(event) = reports.recv().await {
            if matches!(event, Event::NetworkResult { success: false, .. }) {
                failures += 1;
            }
        }
        failures
    });
    // The peer takes each batch and counts the appends.
    let (count, mut appends) = tokio::sync::watch::channel(0_usize);
    let peer = tokio::spawn(async move {
        while let Some(event) = received.recv().await {
            if let Event::PeerBatch(batch, _, response) = event {
                let _ = response.send(Ok(()));
                let append = |m: &Message| m.get_msg_type() == MessageType::MsgAppend;
                count.send_modify(|count| *count += batch.iter().filter(|m| append(m)).count());
            }
        }
    });
    let sender_messages = messages.clone();
    let heartbeats = tokio::spawn(async move {
        let mut ticks = tokio::time::interval(Duration::from_millis(100));
        loop {
            ticks.tick().await;
            let _ = sender_messages.try_send(message(false));
        }
    });
    for sent in 1..=2 {
        messages.send(append(1024 * 1024)).await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            appends.wait_for(|&count| count >= sent),
        )
        .await
        .unwrap()
        .unwrap();
    }
    proxy.pace(Some(RATE));
    let started = Instant::now();
    messages.send(append(1024 * 1024)).await.unwrap();
    let reached = tokio::time::timeout(
        Duration::from_secs(60),
        appends.wait_for(|&count| count >= 3),
    )
    .await;
    let elapsed = started.elapsed();
    eprintln!(
        "capped append reached the peer after {elapsed:?}, {} connections",
        proxy.accepted()
    );
    assert!(reached.is_ok_and(|changed| changed.is_ok()), "no append");
    // The heartbeats behind the append also arrive on the same connection.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(proxy.accepted(), 1, "the sender dialed again");

    heartbeats.abort();
    let _ = heartbeats.await;
    drop(messages);
    sender.await.unwrap();
    assert_eq!(failures.await.unwrap(), 0, "the sender reported a failure");
    server.abort();
    let _ = server.await;
    peer.abort();
}
