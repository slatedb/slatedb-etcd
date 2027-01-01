//! A host registry serves the host metrics and the member metrics in one scrape.

use std::collections::BTreeSet;

use super::*;

fn config(dir: &std::path::Path, services: HostServices) -> ServerConfig {
    let store = crate::object::test_store(dir);
    let mut config = ServerConfig::single_node(
        dir.join("member"),
        crate::object::Config::Test(store, "root".into()),
    );
    config.host_services = services;
    config
}

async fn scrape(server: &Server) -> String {
    let url = format!("{}/metrics", server.client_url());
    let reply = reqwest::get(url).await.unwrap();
    assert!(reply.status().is_success());
    reply.text().await.unwrap()
}

/// The names of the families in a scrape.
fn families(text: &str) -> BTreeSet<String> {
    text.lines()
        .filter_map(|line| line.strip_prefix("# TYPE "))
        .map(|line| line.split(' ').next().unwrap().to_owned())
        .collect()
}

/// A host counter appears beside the etcd families. A later host registration of a member name
/// fails, also for a family of the member snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_registry_serves_host_and_member_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let registry = prometheus::Registry::new();
    let host = prometheus::IntCounter::new("pd_host_test_total", "A host counter.").unwrap();
    registry.register(Box::new(host.clone())).unwrap();
    host.inc_by(7);
    let services = HostServices::default().metrics_registry(registry.clone());
    let server = Server::start(config(dir.path(), services)).await.unwrap();
    server.wait_ready(Duration::from_secs(15)).await.unwrap();
    let text = scrape(&server).await;
    assert!(text.contains("\npd_host_test_total 7\n"), "{text}");
    for name in [
        "etcd_server_has_leader",
        "etcd_mvcc_put_total",
        "grpc_server_started_total",
    ] {
        assert!(families(&text).contains(name), "{name}");
    }
    for name in ["etcd_mvcc_put_total", "etcd_server_has_leader"] {
        let taken = prometheus::IntGauge::new(name, "A host gauge.").unwrap();
        assert!(registry.register(Box::new(taken)).is_err(), "{name}");
    }
    server.shutdown().await.unwrap();
}

/// A host metric with a member name stops the start, and the error names the metric.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_taken_metric_name_fails_the_start() {
    for name in [
        "etcd_mvcc_put_total",
        "etcd_server_has_leader",
        "grpc_server_handled_total",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let registry = prometheus::Registry::new();
        let taken = prometheus::IntGauge::new(name, "A host gauge.").unwrap();
        registry.register(Box::new(taken)).unwrap();
        let services = HostServices::default().metrics_registry(registry);
        let error = Server::start(config(dir.path(), services))
            .await
            .err()
            .unwrap();
        assert!(format!("{error:#}").contains(name), "{error:#}");
    }
}

/// The prefix and the common labels of a host registry apply to every family, the snapshot
/// families included. A host family with the final name of a snapshot family stays unique.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registry_prefix_and_labels_apply_to_every_family() {
    let dir = tempfile::tempdir().unwrap();
    let labels = std::collections::HashMap::from([("site".to_owned(), "west".to_owned())]);
    let registry = prometheus::Registry::new_custom(Some("etcd".into()), Some(labels)).unwrap();
    let host = prometheus::IntGauge::new("server_has_leader", "A host gauge.").unwrap();
    registry.register(Box::new(host.clone())).unwrap();
    host.set(5);
    let services = HostServices::default().metrics_registry(registry);
    let server = Server::start(config(dir.path(), services)).await.unwrap();
    server.wait_ready(Duration::from_secs(15)).await.unwrap();
    let text = scrape(&server).await;
    let mut names = Vec::new();
    for line in text.lines() {
        if let Some(type_line) = line.strip_prefix("# TYPE ") {
            names.push(type_line.split(' ').next().unwrap().to_owned());
        } else if !line.starts_with('#') && !line.is_empty() {
            assert!(line.contains("site=\"west\""), "{line}");
        }
    }
    let unique: BTreeSet<_> = names.iter().collect();
    assert_eq!(unique.len(), names.len(), "{text}");
    assert!(
        names.iter().all(|name| name.starts_with("etcd_")),
        "{names:?}"
    );
    let site = [("site", "west")];
    assert_eq!(value(&text, "etcd_server_has_leader", &site), Some(5.0));
    assert_eq!(
        value(&text, "etcd_etcd_server_has_leader", &site),
        Some(1.0)
    );
    let peers = [("site", "west"), ("Local", "1"), ("Remote", "1")];
    assert_eq!(
        value(&text, "etcd_etcd_network_known_peers", &peers),
        Some(1.0)
    );
    server.shutdown().await.unwrap();
}

/// A host collector that gathers another registry, and keeps the family names it saw.
struct GatherOther {
    desc: prometheus::core::Desc,
    other: prometheus::Registry,
    seen: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl prometheus::core::Collector for GatherOther {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let names = self.other.gather().into_iter().map(|f| f.name().to_owned());
        self.seen.lock().unwrap().extend(names);
        Vec::new()
    }
}

/// Two members in one process. During a scrape of member A, a host collector gathers the
/// registry of member B. B shows none of A's snapshot families, and A's scrape has all of them.
/// The unit tests of `metrics::sample` cover both collector orders.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_nested_gather_of_another_member_takes_no_snapshot_family() {
    let dir = tempfile::tempdir().unwrap();
    let (a_registry, b_registry) = (prometheus::Registry::new(), prometheus::Registry::new());
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let probe = GatherOther {
        desc: prometheus::core::Desc::new(
            "host_gather_other".into(),
            "A probe.".into(),
            Vec::new(),
            Default::default(),
        )
        .unwrap(),
        other: b_registry.clone(),
        seen: seen.clone(),
    };
    a_registry.register(Box::new(probe)).unwrap();
    let mut servers = Vec::new();
    for (name, registry) in [("a", a_registry), ("b", b_registry)] {
        let services = HostServices::default().metrics_registry(registry);
        let server = Server::start(config(&dir.path().join(name), services))
            .await
            .unwrap();
        server.wait_ready(Duration::from_secs(15)).await.unwrap();
        servers.push(server);
    }
    let text = scrape(&servers[0]).await;
    let found = families(&text);
    // A one-member scrape has every snapshot family but the peer traffic and physical size.
    let expected: Vec<_> = crate::metrics::SNAPSHOT_FAMILIES
        .iter()
        .filter(|name| !name.starts_with("etcd_network_") || **name == "etcd_network_known_peers")
        .filter(|name| **name != "etcd_mvcc_db_total_size_in_bytes")
        .collect();
    assert_eq!(expected.len(), 20);
    for name in expected {
        assert!(found.contains(*name), "{name}\n{text}");
    }
    let seen = seen.lock().unwrap().clone();
    assert!(
        seen.iter().any(|name| name == "etcd_mvcc_put_total"),
        "{seen:?}"
    );
    for name in crate::metrics::SNAPSHOT_FAMILIES {
        assert!(!seen.iter().any(|seen| seen == name), "{name}");
    }
    for server in servers {
        server.shutdown().await.unwrap();
    }
}

/// With a host registry, a scrape has the families of a member without one, and the host
/// families.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_registry_adds_only_host_families() {
    let mut scraped = Vec::new();
    for shared in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut services = HostServices::default();
        if shared {
            let registry = prometheus::Registry::new();
            let host = prometheus::IntGauge::new("pd_host_test", "A host gauge.").unwrap();
            registry.register(Box::new(host)).unwrap();
            services = services.metrics_registry(registry);
        }
        let server = Server::start(config(dir.path(), services)).await.unwrap();
        server.wait_ready(Duration::from_secs(15)).await.unwrap();
        scraped.push(families(&scrape(&server).await));
        server.shutdown().await.unwrap();
    }
    let added: Vec<_> = scraped[1]
        .difference(&scraped[0])
        .map(String::as_str)
        .collect();
    let removed: Vec<_> = scraped[0]
        .difference(&scraped[1])
        .map(String::as_str)
        .collect();
    assert_eq!((added, removed), (vec!["pd_host_test"], Vec::<&str>::new()));
}

/// The value of the series `name` with the labels `labels` in a scrape.
fn value(text: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    let mut expected: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    expected.sort();
    text.lines().find_map(|line| {
        let (series, number) = line.rsplit_once(' ')?;
        let (family, rest) = series.split_once('{').unwrap_or((series, "}"));
        let mut found: Vec<String> = rest
            .strip_suffix('}')?
            .split(',')
            .filter(|pair| !pair.is_empty())
            .map(str::to_owned)
            .collect();
        found.sort();
        (family == name && found == expected).then(|| number.parse().unwrap())
    })
}

use crate::proto::etcdserverpb::{RangeRequest, RangeResponse};
use crate::proto::mvccpb::KeyValue;

/// A host gRPC service `test.Host`. `Echo` answers with the request key, `Fail` fails with
/// `NotFound`, `Stream` sends three replies, and `Pending` sends one reply and never ends. The
/// descriptors also name `Unused`, which nobody calls.
#[derive(Clone)]
struct Host;

impl tonic::server::NamedService for Host {
    const NAME: &'static str = "test.Host";
}

fn reply(key: Vec<u8>) -> RangeResponse {
    RangeResponse {
        kvs: vec![KeyValue {
            key,
            ..Default::default()
        }],
        ..Default::default()
    }
}

impl tower::Service<axum::http::Request<tonic::body::Body>> for Host {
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
        type Stream = std::pin::Pin<
            Box<dyn futures::Stream<Item = Result<RangeResponse, tonic::Status>> + Send>,
        >;
        struct Unary(bool);
        impl tonic::server::UnaryService<RangeRequest> for Unary {
            type Response = RangeResponse;
            type Future = std::future::Ready<Result<tonic::Response<RangeResponse>, tonic::Status>>;

            fn call(&mut self, request: tonic::Request<RangeRequest>) -> Self::Future {
                std::future::ready(match self.0 {
                    true => Ok(tonic::Response::new(reply(request.into_inner().key))),
                    false => Err(tonic::Status::not_found("no such key")),
                })
            }
        }
        struct Replies {
            pending: bool,
        }
        impl tonic::server::ServerStreamingService<RangeRequest> for Replies {
            type Response = RangeResponse;
            type ResponseStream = Stream;
            type Future = std::future::Ready<Result<tonic::Response<Stream>, tonic::Status>>;

            fn call(&mut self, request: tonic::Request<RangeRequest>) -> Self::Future {
                use futures::StreamExt as _;
                let key = request.into_inner().key;
                let stream: Stream = match self.pending {
                    false => Box::pin(futures::stream::iter(vec![Ok(reply(key)); 3])),
                    true => Box::pin(
                        futures::stream::iter([Ok(reply(key))]).chain(futures::stream::pending()),
                    ),
                };
                std::future::ready(Ok(tonic::Response::new(stream)))
            }
        }
        Box::pin(async move {
            let mut grpc = tonic::server::Grpc::new(tonic_prost::ProstCodec::default());
            Ok(match request.uri().path() {
                "/test.Host/Echo" => grpc.unary(Unary(true), request).await,
                "/test.Host/Fail" => grpc.unary(Unary(false), request).await,
                "/test.Host/Stream" => {
                    let replies = Replies { pending: false };
                    grpc.server_streaming(replies, request).await
                }
                "/test.Host/Pending" => {
                    let replies = Replies { pending: true };
                    grpc.server_streaming(replies, request).await
                }
                _ => tonic::Status::unimplemented("no such method").into_http(),
            })
        })
    }
}

/// The encoded descriptors of `test.Host`.
fn host_descriptors() -> Vec<u8> {
    described_host(false)
}

/// The encoded descriptors of `test.Host`, with a streaming `Echo` if `streaming_echo`.
fn described_host(streaming_echo: bool) -> Vec<u8> {
    use prost::Message as _;
    use prost_types::{
        FileDescriptorProto, FileDescriptorSet, MethodDescriptorProto, ServiceDescriptorProto,
    };
    let method = |name: &str, server_streaming| MethodDescriptorProto {
        name: Some(name.into()),
        input_type: Some(".etcdserverpb.RangeRequest".into()),
        output_type: Some(".etcdserverpb.RangeResponse".into()),
        client_streaming: Some(false),
        server_streaming: Some(server_streaming),
        ..Default::default()
    };
    let service = |name: &str, methods| ServiceDescriptorProto {
        name: Some(name.into()),
        method: methods,
        ..Default::default()
    };
    FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("test/host.proto".into()),
            package: Some("test".into()),
            service: vec![
                service(
                    "Host",
                    vec![
                        method("Echo", streaming_echo),
                        method("Fail", false),
                        method("Stream", true),
                        method("Pending", true),
                        method("Unused", false),
                    ],
                ),
                // A service that the host does not add.
                service("Other", vec![method("Echo", false)]),
            ],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

async fn host_client(server: &Server) -> tonic::client::Grpc<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(server.client_url())
        .unwrap()
        .connect()
        .await
        .unwrap();
    tonic::client::Grpc::new(channel)
}

/// Call `/test.Host/<method>` and return the number of replies.
async fn call_host(server: &Server, method: &'static str) -> Result<usize, tonic::Status> {
    let mut grpc = host_client(server).await;
    grpc.ready().await.unwrap();
    let path = axum::http::uri::PathAndQuery::from_static(match method {
        "Echo" => "/test.Host/Echo",
        "Fail" => "/test.Host/Fail",
        "Stream" => "/test.Host/Stream",
        _ => "/test.Host/Missing",
    });
    let request = tonic::Request::new(RangeRequest {
        key: b"key".to_vec(),
        ..Default::default()
    });
    let codec = tonic_prost::ProstCodec::<RangeRequest, RangeResponse>::default();
    if method == "Stream" {
        let mut stream = grpc
            .server_streaming(request, path, codec)
            .await?
            .into_inner();
        let mut replies = 0;
        while stream.message().await?.is_some() {
            replies += 1;
        }
        Ok(replies)
    } else {
        grpc.unary(request, path, codec).await.map(|_| 1)
    }
}

/// The services of `test.Host`. The same descriptors come twice, and count once.
fn host_services() -> HostServices {
    HostServices::default()
        .add_grpc_service(Host)
        .add_grpc_descriptors(&host_descriptors())
        .add_grpc_descriptors(&host_descriptors())
}

/// Host calls reach the per-call meters of the etcd services, with the service and method of
/// their path, and at the metrics level of the member. A method gets its series at its first
/// call, as a service that Go PD adds to etcd's gRPC server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_grpc_calls_share_the_etcd_meters() {
    for level in [MetricsLevel::Basic, MetricsLevel::Extensive] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(dir.path(), host_services());
        config.metrics = level;
        let server = Server::start(config).await.unwrap();
        server.wait_ready(Duration::from_secs(15)).await.unwrap();
        assert_eq!(call_host(&server, "Echo").await.unwrap(), 1);
        assert_eq!(call_host(&server, "Echo").await.unwrap(), 1);
        let error = call_host(&server, "Fail").await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert_eq!(call_host(&server, "Stream").await.unwrap(), 3);
        let error = call_host(&server, "Missing").await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        let text = scrape(&server).await;
        let series = |name, method, shape, extra: Option<(&'static str, &'static str)>| {
            let mut labels = vec![
                ("grpc_service", "test.Host"),
                ("grpc_method", method),
                ("grpc_type", shape),
            ];
            labels.extend(extra);
            value(&text, name, &labels)
        };
        let ok = Some(("grpc_code", "OK"));
        for (name, method, shape, extra, expected) in [
            ("grpc_server_started_total", "Echo", "unary", None, 2.0),
            ("grpc_server_msg_received_total", "Echo", "unary", None, 2.0),
            ("grpc_server_msg_sent_total", "Echo", "unary", None, 2.0),
            ("grpc_server_handled_total", "Echo", "unary", ok, 2.0),
            ("grpc_server_started_total", "Fail", "unary", None, 1.0),
            ("grpc_server_msg_received_total", "Fail", "unary", None, 1.0),
            ("grpc_server_msg_sent_total", "Fail", "unary", None, 0.0),
            (
                "grpc_server_handled_total",
                "Fail",
                "unary",
                Some(("grpc_code", "NotFound")),
                1.0,
            ),
            (
                "grpc_server_started_total",
                "Stream",
                "server_stream",
                None,
                1.0,
            ),
            (
                "grpc_server_msg_received_total",
                "Stream",
                "server_stream",
                None,
                1.0,
            ),
            (
                "grpc_server_msg_sent_total",
                "Stream",
                "server_stream",
                None,
                3.0,
            ),
            (
                "grpc_server_handled_total",
                "Stream",
                "server_stream",
                ok,
                1.0,
            ),
        ] {
            let found = series(name, method, shape, extra);
            assert_eq!(found, Some(expected), "{name} {method} {extra:?}\n{text}");
        }
        // Only the codes that a method returned have a series.
        assert_eq!(
            series(
                "grpc_server_handled_total",
                "Echo",
                "unary",
                Some(("grpc_code", "NotFound"))
            ),
            None
        );
        let histogram = level == MetricsLevel::Extensive;
        for (method, shape, count) in [("Echo", "unary", 2.0), ("Stream", "server_stream", 1.0)] {
            let found = series("grpc_server_handling_seconds_count", method, shape, None);
            assert_eq!(found, histogram.then_some(count), "{method}\n{text}");
        }
        // The etcd methods keep their series from the start.
        let etcd = value(
            &text,
            "grpc_server_started_total",
            &[
                ("grpc_service", "etcdserverpb.Lease"),
                ("grpc_method", "LeaseGrant"),
                ("grpc_type", "unary"),
            ],
        );
        assert_eq!(etcd, Some(0.0));
        // No series for a method that nobody called, a method that the descriptors do not
        // name, or a service that the host does not add.
        for absent in ["Unused", "Missing"] {
            assert!(
                !text.contains(&format!("grpc_method=\"{absent}\"")),
                "{absent}"
            );
        }
        assert!(!text.contains("test.Other"));
        server.shutdown().await.unwrap();
    }
}

/// A host stream that the client cancels while the server keeps it open counts once, as
/// `Canceled`, like an etcd stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_canceled_host_stream_counts_as_canceled() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(config(dir.path(), host_services()))
        .await
        .unwrap();
    server.wait_ready(Duration::from_secs(15)).await.unwrap();
    let mut grpc = host_client(&server).await;
    grpc.ready().await.unwrap();
    let path = axum::http::uri::PathAndQuery::from_static("/test.Host/Pending");
    let codec = tonic_prost::ProstCodec::<RangeRequest, RangeResponse>::default();
    let request = tonic::Request::new(RangeRequest::default());
    let mut stream = grpc
        .server_streaming(request, path, codec)
        .await
        .unwrap()
        .into_inner();
    stream.message().await.unwrap().unwrap();
    let labels = [
        ("grpc_service", "test.Host"),
        ("grpc_method", "Pending"),
        ("grpc_type", "server_stream"),
    ];
    let handled = |text: &str, code| {
        let labels = [labels.as_slice(), &[("grpc_code", code)]].concat();
        value(text, "grpc_server_handled_total", &labels)
    };
    // The stream is open: started, one reply sent, and no code yet.
    let text = scrape(&server).await;
    assert_eq!(
        value(&text, "grpc_server_started_total", &labels),
        Some(1.0)
    );
    assert_eq!(
        value(&text, "grpc_server_msg_sent_total", &labels),
        Some(1.0)
    );
    for code in ["OK", "Canceled"] {
        assert_eq!(handled(&text, code), None, "{code}");
    }
    // Dropping the response stream resets the HTTP/2 stream.
    drop(stream);
    let mut text = String::new();
    for _ in 0..250 {
        text = scrape(&server).await;
        if handled(&text, "Canceled").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(handled(&text, "Canceled"), Some(1.0), "{text}");
    let codes = text
        .lines()
        .filter(|line| {
            line.starts_with("grpc_server_handled_total{") && line.contains("\"Pending\"")
        })
        .count();
    assert_eq!(codes, 1, "{text}");
    drop(grpc);
    server.shutdown().await.unwrap();
}

/// A host gRPC service needs method descriptors. They must decode and agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_grpc_services_need_descriptors() {
    let dir = tempfile::tempdir().unwrap();
    for (services, text) in [
        (
            HostServices::default().add_grpc_service(Host),
            "test.Host has no method descriptors",
        ),
        (
            HostServices::default()
                .add_grpc_service(Host)
                .add_grpc_descriptors(b"\xff"),
            "does not decode",
        ),
        (
            host_services().add_grpc_descriptors(&described_host(true)),
            "the host gRPC method /test.Host/Echo has conflicting descriptors: \
             unary and server_stream",
        ),
    ] {
        let error = Server::start(config(dir.path(), services))
            .await
            .err()
            .unwrap();
        assert!(format!("{error:#}").contains(text), "{error:#}");
        assert!(!dir.path().join("member").exists());
    }
}

/// A client Put waits in the owner and apply queues, its log write in the log queue, and its
/// view and event batch in the Watch queue. The scrape shows the four queue histograms and the
/// lock histograms.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_put_records_its_queue_waits() {
    use crate::lock::METERS;
    use prometheus::core::Collector;
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(config(dir.path(), HostServices::default()))
        .await
        .unwrap();
    server.wait_ready(Duration::from_secs(15)).await.unwrap();
    let owner = METERS.owner_queue.get_sample_count();
    let apply = METERS.apply_queue.get_sample_count();
    let watch = METERS.watch_queue.get_sample_count();
    let log = METERS.log_queue.get_sample_count();
    crate::proto::etcdserverpb::kv_client::KvClient::connect(server.client_url())
        .await
        .unwrap()
        .put(crate::proto::etcdserverpb::PutRequest {
            key: b"key".to_vec(),
            value: b"value".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    // Other tests of this process can add samples, never remove them.
    assert!(METERS.owner_queue.get_sample_count() > owner);
    assert!(METERS.apply_queue.get_sample_count() > apply);
    // The Watch queue passes the event batch on after the Put has its answer.
    tokio::time::timeout(Duration::from_secs(15), async {
        while METERS.watch_queue.get_sample_count() <= watch {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert!(METERS.log_queue.get_sample_count() > log);
    let bounds: Vec<f64> = METERS
        .log_queue
        .collect()
        .remove(0)
        .take_metric()
        .remove(0)
        .get_histogram()
        .get_bucket()
        .iter()
        .map(|bucket| bucket.upper_bound())
        .collect();
    assert_eq!((bounds[0], bounds[bounds.len() - 1]), (0.0001, 1.0));
    let text = scrape(&server).await;
    for name in [
        "slatedb_etcd_lock_wait_duration_seconds",
        "slatedb_etcd_lock_hold_duration_seconds",
        "slatedb_etcd_owner_queue_wait_duration_seconds",
        "slatedb_etcd_apply_queue_wait_duration_seconds",
        "slatedb_etcd_watch_queue_wait_duration_seconds",
        "slatedb_etcd_log_queue_wait_duration_seconds",
    ] {
        assert!(families(&text).contains(name), "{name}");
    }
    server.shutdown().await.unwrap();
}
