use super::*;
use tokio_stream::wrappers::ReceiverStream;
use tonic_health::pb::{
    health_check_response::ServingStatus, HealthCheckRequest, HealthCheckResponse,
};

#[tonic::async_trait]
impl tonic_health::pb::health_server::Health for Service {
    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        if !matches!(request.get_ref().service.as_str(), "" | "etcdserverpb.KV") {
            return Err(Status::not_found("unknown service"));
        }
        // Like etcd's health Range, the check runs the read path, not only a ReadIndex barrier:
        // a member whose KV reads fail is not serving.
        let status = if read_check(&self.events, false, Duration::from_secs(10))
            .await
            .is_ok()
        {
            ServingStatus::Serving
        } else {
            ServingStatus::NotServing
        };
        Ok(Response::new(HealthCheckResponse {
            status: status as i32,
        }))
    }
    type WatchStream = ReceiverStream<Result<HealthCheckResponse, Status>>;
    async fn watch(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let service = self.clone();
        let body = request.into_inner();
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(async move {
            let mut previous = None;
            loop {
                let result = service
                    .check(Request::new(body.clone()))
                    .await
                    .map(Response::into_inner);
                let status = result.as_ref().ok().map(|r| r.status);
                if previous != status || result.is_err() {
                    let failed = result.is_err();
                    if tx.send(result).await.is_err() || failed {
                        break;
                    }
                    previous = status;
                }
                tokio::select! { _ = tx.closed() => break, _ = tokio::time::sleep(Duration::from_secs(1)) => () }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// Run etcd's health Range on this member, without auth like etcd's root context. A
/// linearizable read waits for a quorum ReadIndex and local apply; a serializable read only
/// needs the applied state.
pub(super) async fn read_check(
    events: &mpsc::Sender<Event>,
    serializable: bool,
    limit: Duration,
) -> Result<(), Status> {
    let request = RequestOp {
        request: Some(Op::RequestRange(RangeRequest {
            key: vec![0],
            limit: 1,
            keys_only: true,
            serializable,
            ..Default::default()
        })),
    };
    let (tx, rx) = oneshot::channel();
    let (event, timed_out) = if serializable {
        (
            Event::EtcdRead(request, tx),
            "etcdserver: request timed out",
        )
    } else {
        (
            Event::LinearRead(request, tx),
            "etcdserver: local apply timed out; outcome unknown",
        )
    };
    events
        .try_send(event)
        .map_err(|_| Status::unavailable("etcdserver: too many requests"))?;
    let value = wait_reply(rx, limit, timed_out)
        .await?
        .map_err(|e| Status::unavailable(e.error))?;
    decode::<ResponseOp>(value)?;
    Ok(())
}

/// The HTTP health endpoints of etcd's client and metrics listeners: `/health`, `/livez`, and
/// `/readyz`, with etcd's bodies, status codes, and query options.
pub(crate) fn http_router(
    events: mpsc::Sender<Event>,
    checks: crate::metrics::Health,
) -> axum::Router {
    use axum::routing::any;
    let health = move |method, query, events| {
        let checks = checks.clone();
        async move {
            let response = http::health(method, query, events).await;
            match response.status() {
                axum::http::StatusCode::OK => checks.count(true),
                axum::http::StatusCode::SERVICE_UNAVAILABLE => checks.count(false),
                _ => {}
            }
            response
        }
    };
    let mut router = axum::Router::new()
        .route("/health", any(health))
        .route("/livez", any(http::livez))
        .route("/readyz", any(http::readyz));
    // Each check also has its own path, like `/readyz/linearizable_read`.
    for (root, checks) in [("livez", http::LIVEZ), ("readyz", http::READYZ)] {
        for &check in checks {
            router = router.route(
                &format!("/{root}/{check}"),
                any(move |method, query, events| http::one_check(check, method, query, events)),
            );
        }
    }
    router.with_state(events)
}

/// etcd's `/version` of the client listener.
pub(crate) fn version_router() -> axum::Router {
    axum::Router::new().route("/version", axum::routing::any(http::version))
}

mod http {
    use super::*;
    use crate::node::HealthView;
    use axum::extract::{RawQuery, State};
    use axum::http::{header, HeaderValue, Method, StatusCode};
    use axum::response::{IntoResponse, Response};

    type Events = State<mpsc::Sender<Event>>;

    /// etcd's request timeout with its default 100 ms heartbeat and 1 s election timeout:
    /// 5 s plus two election timeouts.
    const CHECK_TIMEOUT: Duration = Duration::from_secs(7);
    pub(super) const LIVEZ: &[&str] = &["serializable_read"];
    pub(super) const READYZ: &[&str] = &[
        "data_corruption",
        "serializable_read",
        "linearizable_read",
        "non_learner",
    ];

    /// A plain text body with a newline, like Go's `http.Error`.
    fn text(status: StatusCode, body: &str) -> Response {
        (
            status,
            [
                (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            format!("{body}\n"),
        )
            .into_response()
    }

    /// etcd answers 405 to every method but GET.
    fn only_get(method: &Method) -> Option<Response> {
        (method != Method::GET).then(|| {
            let mut response = text(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
            response
                .headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static("GET"));
            response
        })
    }

    fn query(raw: &Option<String>) -> Vec<(String, String)> {
        form_urlencoded::parse(raw.as_deref().unwrap_or("").as_bytes())
            .into_owned()
            .collect()
    }

    /// The values of `name`, without empty ones, like etcd's `getQuerySet`.
    fn query_set<'a>(query: &'a [(String, String)], name: &'a str) -> Vec<&'a str> {
        query
            .iter()
            .filter(|(k, v)| k == name && !v.is_empty())
            .map(|(_, v)| v.as_str())
            .collect()
    }

    async fn view(events: &mpsc::Sender<Event>) -> Result<HealthView, String> {
        let (tx, rx) = oneshot::channel();
        events
            .try_send(Event::Health(tx))
            .map_err(|_| "etcdserver: too many requests".to_owned())?;
        wait_reply(rx, CHECK_TIMEOUT, "etcdserver: request timed out")
            .await
            .map_err(|e| e.message().to_owned())
    }

    fn alarm_name(alarm: i32) -> &'static str {
        AlarmType::try_from(alarm).map_or("UNKNOWN", |a| a.as_str_name())
    }

    #[derive(serde::Serialize)]
    struct Health {
        health: &'static str,
        reason: String,
    }

    /// etcd's `/health`: active alarms not in `exclude`, then the leader unless
    /// `serializable=true`, then a Range of the same consistency.
    pub(super) async fn health(
        method: Method,
        RawQuery(raw): RawQuery,
        State(events): Events,
    ) -> Response {
        if let Some(response) = only_get(&method) {
            return response;
        }
        let query = query(&raw);
        let excluded = query_set(&query, "exclude");
        let serializable = query
            .iter()
            .find(|(k, _)| k == "serializable")
            .is_some_and(|(_, v)| v == "true");
        let reason = match view(&events).await {
            Err(error) => Some(format!("RANGE ERROR:{error}")),
            Ok(view) => {
                if let Some(alarm) = view
                    .alarms
                    .iter()
                    .map(|&a| alarm_name(a))
                    .find(|name| !excluded.contains(name))
                {
                    let alarm = if matches!(alarm, "NOSPACE" | "CORRUPT") {
                        alarm
                    } else {
                        "UNKNOWN"
                    };
                    Some(format!("ALARM {alarm}"))
                } else if !serializable && view.leader == 0 {
                    Some("RAFT NO LEADER".to_owned())
                } else {
                    read_check(&events, serializable, CHECK_TIMEOUT)
                        .await
                        .err()
                        .map(|e| format!("RANGE ERROR:{}", e.message()))
                }
            }
        };
        let body = Health {
            health: if reason.is_none() { "true" } else { "false" },
            reason: reason.clone().unwrap_or_default(),
        };
        let json = serde_json::to_string(&body).unwrap_or_default();
        if reason.is_some() {
            tracing::warn!(output = %json, "/health error");
            return text(StatusCode::SERVICE_UNAVAILABLE, &json);
        }
        // Go sniffs the type of a body without one.
        ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], json).into_response()
    }

    async fn run_check(events: &mpsc::Sender<Event>, name: &str) -> Result<(), String> {
        match name {
            "serializable_read" | "linearizable_read" => {
                read_check(events, name == "serializable_read", CHECK_TIMEOUT)
                    .await
                    .map_err(|e| e.message().to_owned())
            }
            "data_corruption" => {
                let corrupt = AlarmType::Corrupt as i32;
                if view(events).await?.alarms.contains(&corrupt) {
                    Err("alarm activated: CORRUPT".to_owned())
                } else {
                    Ok(())
                }
            }
            "non_learner" if view(events).await?.learner => {
                Err("not supported for learner".to_owned())
            }
            _ => Ok(()),
        }
    }

    /// Run `checks` and answer like etcd's `CheckRegistry`: 503 with every result on a
    /// failure, otherwise `ok`, after the results when the query has `verbose`.
    async fn run_checks(
        method: Method,
        raw: Option<String>,
        events: mpsc::Sender<Event>,
        checks: Vec<&str>,
    ) -> Response {
        if let Some(response) = only_get(&method) {
            return response;
        }
        let mut reason = String::new();
        let mut failed = false;
        for name in checks {
            match run_check(&events, name).await {
                Ok(()) => reason.push_str(&format!("[+]{name} ok\n")),
                Err(error) => {
                    failed = true;
                    reason.push_str(&format!("[-]{name} failed: {error}\n"));
                }
            }
        }
        if failed {
            tracing::warn!(%reason, "health check error");
            return text(StatusCode::SERVICE_UNAVAILABLE, &reason);
        }
        if !query(&raw).iter().any(|(k, _)| k == "verbose") {
            reason.clear();
        }
        text(StatusCode::OK, &format!("{reason}ok"))
    }

    /// The checks of `registry`, without those that `exclude` names.
    fn filtered<'a>(registry: &[&'a str], raw: &Option<String>) -> Vec<&'a str> {
        let query = query(raw);
        let excluded = query_set(&query, "exclude");
        registry
            .iter()
            .copied()
            .filter(|c| !excluded.contains(c))
            .collect()
    }

    pub(super) async fn livez(method: Method, RawQuery(raw): RawQuery, events: Events) -> Response {
        let checks = filtered(LIVEZ, &raw);
        run_checks(method, raw, events.0, checks).await
    }

    pub(super) async fn readyz(
        method: Method,
        RawQuery(raw): RawQuery,
        events: Events,
    ) -> Response {
        let checks = filtered(READYZ, &raw);
        run_checks(method, raw, events.0, checks).await
    }

    pub(super) async fn one_check(
        check: &'static str,
        method: Method,
        RawQuery(raw): RawQuery,
        events: Events,
    ) -> Response {
        run_checks(method, raw, events.0, vec![check]).await
    }

    #[derive(serde::Serialize)]
    struct Versions {
        etcdserver: &'static str,
        etcdcluster: String,
        // etcd v3.6 names this field `storage`.
        storage: String,
    }

    pub(super) async fn version(method: Method) -> Response {
        if let Some(response) = only_get(&method) {
            return response;
        }
        // etcd reports the cluster and storage versions as major.minor.0.
        let minor = crate::ETCD_API_VERSION
            .rsplit_once('.')
            .map_or(crate::ETCD_API_VERSION, |(minor, _)| minor);
        let body = Versions {
            etcdserver: crate::ETCD_API_VERSION,
            etcdcluster: format!("{minor}.0"),
            storage: format!("{minor}.0"),
        };
        (
            [(header::CONTENT_TYPE, "application/json")],
            serde_json::to_string(&body).unwrap_or_default(),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic_health::pb::health_server::Health;

    /// gRPC health runs the KV read, so a member whose ReadIndex barrier passes but whose read
    /// executor fails reports NOT_SERVING.
    #[tokio::test]
    async fn grpc_health_needs_a_kv_read_not_only_a_barrier() {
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
        let barriers = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = barriers.clone();
        tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                match event {
                    Event::ReadBarrier(reply) => {
                        counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let _ = reply.send(Ok(serde_json::Value::Null));
                    }
                    Event::LinearRead(_, reply) => {
                        let _ = reply.send(Err(crate::ApiError {
                            error: "read executor failed".into(),
                            leader_id: 1,
                        }));
                    }
                    _ => {}
                }
            }
        });
        let status = service
            .check(Request::new(HealthCheckRequest {
                service: "etcdserverpb.KV".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .status;
        assert_eq!(status, ServingStatus::NotServing as i32);
        assert_eq!(barriers.load(std::sync::atomic::Ordering::Relaxed), 0);
    }
}
