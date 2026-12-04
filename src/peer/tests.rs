use super::*;
use crate::ApiError;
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
    server_routes(store, clients, false).await
}

/// A peer server of an older binary: it routes `Exchange` and the snapshot endpoint, but no
/// `Flow`.
async fn old_server() -> (
    String,
    mpsc::Receiver<Event>,
    tokio::task::JoinHandle<Result<()>>,
) {
    let (address, received, task, _) = server_routes(None, mpsc::channel(1).0, true).await;
    (address, received, task)
}

async fn server_routes(
    store: Option<&str>,
    clients: mpsc::Sender<Event>,
    old: bool,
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
    let router = if old {
        axum::Router::new().route_service(
            "/slatedb.peer.Transport/Exchange",
            crate::peer::service(state),
        )
    } else {
        crate::api::router(state)
    };
    let task = tokio::spawn(crate::tls::serve(listener, router, None));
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

async fn consumed(messages: &mpsc::Sender<Message>, left: usize) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while messages.capacity() != 256 - left {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stream_window_and_snapshot_storage_ack_bound_the_sender() {
    for snapshot_success in [true, false] {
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
        for _ in 0..WINDOW {
            messages.send(message(false)).await.unwrap();
        }
        messages.send(message(true)).await.unwrap();
        messages.send(message(false)).await.unwrap();
        let first = step(&mut received, false).await;
        consumed(&messages, 2).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            messages.capacity(),
            254,
            "stream exceeded its unconfirmed window"
        );
        first.send(Ok(json!({"accepted": true}))).unwrap();
        for _ in 1..WINDOW {
            step(&mut received, false)
                .await
                .send(Ok(json!({"accepted": true})))
                .unwrap();
        }
        // The snapshot waits for earlier frames. Later heartbeats flow while the follower copies.
        let mut pending = None;
        let mut heartbeat = None;
        for _ in 0..2 {
            match next_event(&mut received).await {
                Event::PeerFrame(message, _, response) => {
                    if message.get_msg_type() == MessageType::MsgSnapshot {
                        pending = Some(response);
                    } else {
                        heartbeat = Some(response);
                    }
                }
                _ => panic!("expected a peer message"),
            }
        }
        heartbeat
            .expect("a heartbeat waited for the snapshot")
            .send(Ok(json!({"accepted": true})))
            .unwrap();
        pending
            .expect("the snapshot was not sent")
            .send(if snapshot_success {
                Ok(json!({"accepted": true}))
            } else {
                Err(ApiError {
                    error: "snapshot storage failed".into(),
                    leader_id: 0,
                })
            })
            .unwrap();
        loop {
            match tokio::time::timeout(Duration::from_secs(3), completed.recv())
                .await
                .unwrap()
                .unwrap()
            {
                Event::NetworkResult {
                    snapshot: true,
                    success,
                    ..
                } => {
                    assert_eq!(success, snapshot_success);
                    break;
                }
                Event::NetworkResult {
                    snapshot: false,
                    success: true,
                    ..
                } => (),
                _ => panic!("unexpected transport failure"),
            }
        }
        drop(messages);
        tokio::time::timeout(Duration::from_secs(3), sender)
            .await
            .unwrap()
            .unwrap();
        server.abort();
        let _ = server.await;
    }
}

#[tokio::test]
async fn rejected_stream_reports_a_waiting_snapshot_and_reconnects() {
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
    messages.send(message(true)).await.unwrap();
    let response = step(&mut received, false).await;
    consumed(&messages, 0).await;
    response
        .send(Err(ApiError {
            error: "peer partitioned".into(),
            leader_id: 0,
        }))
        .unwrap();
    for expected_snapshot in [false, true] {
        match tokio::time::timeout(Duration::from_secs(3), completed.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Event::NetworkResult {
                snapshot,
                success: false,
                ..
            } => {
                assert_eq!(snapshot, expected_snapshot);
            }
            _ => panic!("failed stream or snapshot was not reported"),
        }
    }
    messages.send(message(false)).await.unwrap();
    step(&mut received, false)
        .await
        .send(Ok(json!({"accepted": true})))
        .unwrap();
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

#[tokio::test]
async fn stream_rejects_wrong_clusters_sequences_payloads_and_snapshots() {
    let (address, mut received, server) = server().await;
    let channel = crate::tls::Transport::default().channel(&address).unwrap();
    let mut client = TransportClient::new(channel);
    let error = client
        .exchange(Request::new(tokio_stream::empty::<Frame>()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    for frame in [
        Frame {
            sequence: 2,
            payload: message(false).encode_to_vec(),
        },
        Frame {
            sequence: 1,
            payload: vec![255],
        },
        Frame {
            sequence: 1,
            payload: message(true).encode_to_vec(),
        },
    ] {
        let mut request = Request::new(tokio_stream::iter([frame]));
        request
            .metadata_mut()
            .insert("x-cluster-id", "stream-test".parse().unwrap());
        let error = client
            .exchange(request)
            .await
            .unwrap()
            .into_inner()
            .message()
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    assert!(received.try_recv().is_err());
    server.abort();
    let _ = server.await;
}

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
    let held = step(&mut received, false).await;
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
    step(&mut received, false)
        .await
        .send(Ok(json!({"accepted": true})))
        .unwrap();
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

#[tokio::test]
async fn large_frames_stop_at_the_independent_byte_target() {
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
    let mut large = message(false);
    large.entries.push(raft::eraftpb::Entry {
        data: vec![0; 3 * 1024 * 1024],
        ..Default::default()
    });
    for _ in 0..8 {
        messages.send(large.clone()).await.unwrap();
    }
    let first = step(&mut received, false).await;
    // Six 3 MiB frames cross the target. The sender must leave the final two queued.
    consumed(&messages, 2).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(messages.capacity(), 254);
    first.send(Ok(json!({"accepted": true}))).unwrap();
    for _ in 1..8 {
        step(&mut received, false)
            .await
            .send(Ok(json!({"accepted": true})))
            .unwrap();
    }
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

#[tokio::test]
async fn failed_stream_discards_its_backlog_and_rejects_a_queued_snapshot() {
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
    for _ in 0..WINDOW + 2 {
        messages.send(message(false)).await.unwrap();
    }
    messages.send(message(true)).await.unwrap();
    let first = step(&mut received, false).await;
    consumed(&messages, 3).await;
    first
        .send(Err(ApiError {
            error: "injected peer failure".into(),
            leader_id: 0,
        }))
        .unwrap();
    for expected_snapshot in [false, true] {
        match tokio::time::timeout(Duration::from_secs(3), completed.recv())
            .await
            .unwrap()
            .unwrap()
        {
            Event::NetworkResult {
                snapshot,
                success: false,
                ..
            } => {
                assert_eq!(snapshot, expected_snapshot);
            }
            _ => panic!("failure was not reported"),
        }
    }
    assert_eq!(messages.capacity(), 256);
    while let Ok(event) = received.try_recv() {
        let Event::PeerFrame(_, _, response) = event else {
            continue;
        };
        assert!(
            response.is_closed(),
            "failed stream kept an accepted message waiter"
        );
    }
    messages.send(message(false)).await.unwrap();
    step(&mut received, false)
        .await
        .send(Ok(json!({"accepted": true})))
        .unwrap();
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

#[tokio::test]
async fn receiver_pipelines_with_count_bytes_and_ordered_receipt_limits() {
    for (payload_bytes, window) in [(0, WINDOW), (3 * 1024 * 1024, 6)] {
        let (address, mut received, server) = server().await;
        let channel = crate::tls::Transport::default().channel(&address).unwrap();
        let mut client = TransportClient::new(channel).max_encoding_message_size(FRAME_LIMIT);
        let mut message = message(false);
        message.context = vec![0; payload_bytes];
        let frames: Vec<_> = (1..=window + 1)
            .map(|sequence| Frame {
                sequence: sequence as u64,
                payload: message.encode_to_vec(),
            })
            .collect();
        let mut request = Request::new(tokio_stream::iter(frames));
        request
            .metadata_mut()
            .insert("x-cluster-id", "stream-test".parse().unwrap());
        let mut receipts = client.exchange(request).await.unwrap().into_inner();
        let mut held = VecDeque::new();
        for _ in 0..window {
            held.push_back(step(&mut received, false).await);
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(20), received.recv())
                .await
                .is_err()
        );
        held.pop_back().unwrap().send(Ok(json!({}))).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), receipts.message())
                .await
                .is_err()
        );
        held.pop_front().unwrap().send(Ok(json!({}))).unwrap();
        assert_eq!(receipts.message().await.unwrap().unwrap().sequence, 1);
        step(&mut received, false)
            .await
            .send(Ok(json!({})))
            .unwrap();
        for response in held {
            response.send(Ok(json!({}))).unwrap();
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
        let mut request = Request::new(tokio_stream::iter([Frame {
            sequence: 1,
            payload: message(false).encode_to_vec(),
        }]));
        request
            .metadata_mut()
            .insert(CLUSTER, "stream-test".parse().unwrap());
        if let Some(store) = store {
            request.metadata_mut().insert(STORE, store.parse().unwrap());
        }
        let error = client.exchange(request).await.unwrap_err();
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
    step(&mut received, false)
        .await
        .send(Ok(json!({})))
        .unwrap();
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
    let mut request = Request::new(tokio_stream::iter([Frame {
        sequence: 1,
        payload: message(false).encode_to_vec(),
    }]));
    request
        .metadata_mut()
        .insert(CLUSTER, "stream-test".parse().unwrap());
    let mut receipts = TransportClient::new(channel)
        .exchange(request)
        .await
        .unwrap()
        .into_inner();
    step(&mut received, false)
        .await
        .send(Ok(json!({})))
        .unwrap();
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
    tokio::spawn(transport_flow(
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
    // the stream. Either can reach the node first, as on the old stream.
    let (mut snapshot, mut after) = (false, false);
    while !(snapshot && after) {
        match next_event(&mut received).await {
            Event::PeerFrame(message, _, response) => {
                assert_eq!(message.get_msg_type(), MessageType::MsgSnapshot);
                response.send(Ok(json!({"accepted": true}))).unwrap();
                snapshot = true;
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
    assert_eq!(network_result(&mut completed).await, (true, true));
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// A message that the node refuses ends the stream. The sender reports the failure and opens a
/// new stream for the next message.
#[tokio::test]
async fn flow_refused_batch_fails_the_stream_and_reconnects() {
    let (address, mut received, server) = server().await;
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    // Two heartbeats and a snapshot wait before the stream opens. The snapshot waits for the
    // Receipt of their batch, which the node refuses.
    messages.send(message(false)).await.unwrap();
    messages.send(message(false)).await.unwrap();
    messages.send(message(true)).await.unwrap();
    let traffic = std::sync::Arc::new(crate::metrics::PeerTraffic::default());
    let sender = tokio::spawn(transport_flow(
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
    assert_eq!(traffic.failures(), 3);
    messages.send(message(false)).await.unwrap();
    let (_, reply) = batch(&mut received).await;
    reply.send(Ok(())).unwrap();
    assert_eq!(network_result(&mut completed).await, (false, true));
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// A peer of an older binary has no `Flow`. The sender moves the link to `Exchange`, and Raft's
/// next messages arrive there.
#[tokio::test]
async fn flow_falls_back_to_exchange_for_an_older_peer() {
    let (address, mut received, server) = old_server().await;
    let (messages, queue) = mpsc::channel(256);
    let (events, _completed) = mpsc::channel(16);
    let sender = flow_sender(address, queue, events);
    // A message sent before the sender learned of the fallback can be lost; Raft sends again.
    let delivered = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            messages.send(message(false)).await.unwrap();
            if let Ok(Some(event)) =
                tokio::time::timeout(Duration::from_millis(200), received.recv()).await
            {
                match event {
                    Event::PeerProcess { .. } => continue,
                    Event::PeerFrame(_, _, response) => {
                        let _ = response.send(Ok(json!({"accepted": true})));
                        return;
                    }
                    _ => panic!("expected a frame of the old stream"),
                }
            }
        }
    })
    .await;
    assert!(delivered.is_ok(), "no message reached the older peer");
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// The receiver checks the batch sequence, refuses an empty batch that asks for nothing, and
/// confirms an empty batch that asks for a Receipt.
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

/// Two messages that each fit a frame, but not together, leave in two batches of one stream.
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
    type ExchangeStream = ReceiverStream<Result<Receipt, Status>>;
    type FlowStream = ReceiverStream<Result<Receipt, Status>>;

    async fn exchange(
        &self,
        _: Request<tonic::Streaming<Frame>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        Err(Status::unimplemented("stalled peer"))
    }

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

/// A full stream that takes no batch fails after the progress timeout, although no Receipt is
/// due, well before any receiver deadline.
#[tokio::test]
async fn flow_fails_a_stream_that_stops_taking_batches() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let router = axum::Router::new().route_service(
        "/slatedb.peer.Transport/Flow",
        TransportServer::new(StalledPeer),
    );
    let server = tokio::spawn(crate::tls::serve(listener, router, None));
    let (messages, queue) = mpsc::channel(256);
    let (events, mut completed) = mpsc::channel(16);
    let sender = flow_sender(address, queue, events);
    messages.send(message(false)).await.unwrap();
    assert_eq!(network_result(&mut completed).await, (false, true));
    // Fill the stream before the next probe is due.
    let started = Instant::now();
    let failure = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            tokio::select! {
                result = completed.recv() => return result,
                _ = messages.send(append(128 * 1024)) => (),
            }
        }
    })
    .await
    .expect("the sender kept a stalled stream");
    assert!(matches!(
        failure,
        Some(Event::NetworkResult { success: false, .. })
    ));
    // The capacity timeout, not a peer deadline, ended the stream.
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    drop(messages);
    let _ = tokio::time::timeout(Duration::from_secs(5), sender).await;
    server.abort();
    let _ = server.await;
}

/// A peer that reads one frame every 100 ms and answers each requested Receipt at once. It counts
/// the messages and the Receipts.
struct PacedPeer(
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
);

#[tonic::async_trait]
impl Transport for PacedPeer {
    type ExchangeStream = ReceiverStream<Result<Receipt, Status>>;
    type FlowStream = ReceiverStream<Result<Receipt, Status>>;

    async fn exchange(
        &self,
        _: Request<tonic::Streaming<Frame>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        Err(Status::unimplemented("paced peer"))
    }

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
    type ExchangeStream = ReceiverStream<Result<Receipt, Status>>;
    type FlowStream = ReceiverStream<Result<Receipt, Status>>;

    async fn exchange(
        &self,
        _: Request<tonic::Streaming<Frame>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        Err(Status::unimplemented("gated peer"))
    }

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

/// Each Receipt gives the next outstanding one a full progress timeout: two probes that left
/// together keep the stream when the node answers them 1.2 s apart, and the stream still fails
/// when the second answer does not come.
#[tokio::test]
async fn flow_each_receipt_restarts_the_progress_timeout() {
    for answer_second in [true, false] {
        let (address, mut received, server) = server().await;
        let (messages, queue) = mpsc::channel(256);
        let (events, mut completed) = mpsc::channel(16);
        let sender = flow_sender(address, queue, events);
        messages.send(message(false)).await.unwrap();
        let (_, reply) = batch(&mut received).await;
        reply.send(Ok(())).unwrap();
        assert_eq!(network_result(&mut completed).await, (false, true));
        // Two 1 MiB appends: each batch asks for a Receipt.
        messages.send(append(1024 * 1024)).await.unwrap();
        messages.send(append(1024 * 1024)).await.unwrap();
        let (_, first) = batch(&mut received).await;
        let (_, second) = batch(&mut received).await;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        first.send(Ok(())).unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        if answer_second {
            second.send(Ok(())).unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(1500), completed.recv())
                    .await
                    .is_err(),
                "the sender dropped a stream that made progress"
            );
        } else {
            // The sender fails near 3.2 s, before the receiver's own 5 s deadline.
            let result = tokio::time::timeout(Duration::from_millis(1600), completed.recv())
                .await
                .expect("the sender kept a stream without its Receipt");
            assert!(matches!(
                result,
                Some(Event::NetworkResult { success: false, .. })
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

/// A member of an older binary routes only `Exchange`. A `Flow` call to it must fail with
/// Unimplemented, so that a newer sender falls back to `Exchange` on that link.
#[tokio::test]
async fn flow_to_a_member_without_it_is_unimplemented() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = axum::Router::new()
        .route("/kv", axum::routing::post(|| async { "" }))
        .route_service(
            "/slatedb.peer.Transport/Exchange",
            axum::routing::any(|| async { "" }),
        );
    let task = tokio::spawn(crate::tls::serve(listener, router, None));
    let channel = crate::tls::Transport::default()
        .channel(&format!("http://{address}"))
        .unwrap();
    let mut client = TransportClient::new(channel);
    let status = match client
        .flow(Request::new(tokio_stream::empty::<Batch>()))
        .await
    {
        Err(status) => status,
        Ok(response) => response.into_inner().message().await.unwrap_err(),
    };
    assert_eq!(status.code(), tonic::Code::Unimplemented, "{status:?}");
    task.abort();
}
