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
