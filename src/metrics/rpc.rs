//! Count gRPC messages and terminal status at the client listener.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use anyhow::Result;
use axum::body::Bytes;
use axum::http::{HeaderMap, Request, Response};
use http_body::{Body as HttpBody, Frame, SizeHint};
use prometheus::{IntCounter, IntCounterVec, Opts, Registry};
use prost::Message;

const CODES: [&str; 17] = [
    "OK",
    "Canceled",
    "Unknown",
    "InvalidArgument",
    "DeadlineExceeded",
    "NotFound",
    "AlreadyExists",
    "PermissionDenied",
    "ResourceExhausted",
    "FailedPrecondition",
    "Aborted",
    "OutOfRange",
    "Unimplemented",
    "Internal",
    "Unavailable",
    "DataLoss",
    "Unauthenticated",
];

pub(crate) struct Observer {
    methods: HashMap<String, Entry>,
    meters: Meters,
}

/// A gRPC method that the client listener serves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GrpcMethod {
    /// The full service name, such as `etcdserverpb.KV`.
    pub service: String,
    pub method: String,
    /// The `grpc_type` label: `unary`, `client_stream`, `server_stream`, or `bidi_stream`.
    pub shape: &'static str,
}

impl GrpcMethod {
    /// The methods of the services in `set` whose full names pass `select`.
    pub(crate) fn described(
        set: &prost_types::FileDescriptorSet,
        mut select: impl FnMut(&str) -> bool,
    ) -> Vec<Self> {
        let mut methods = Vec::new();
        for file in &set.file {
            for service in &file.service {
                let name = match file.package() {
                    "" => service.name().to_owned(),
                    package => format!("{package}.{}", service.name()),
                };
                if !select(&name) {
                    continue;
                }
                for method in &service.method {
                    methods.push(Self {
                        service: name.clone(),
                        method: method.name().to_owned(),
                        shape: match (method.client_streaming(), method.server_streaming()) {
                            (false, false) => "unary",
                            (false, true) => "server_stream",
                            (true, false) => "client_stream",
                            (true, true) => "bidi_stream",
                        },
                    });
                }
            }
        }
        methods
    }
}

/// The meters of one method. etcd methods have them from the start, as etcd's do. Lock, Election,
/// and host methods get them at their first call, as the services that etcd and Go PD add to
/// etcd's server after it predefines the series.
struct Entry {
    labels: GrpcMethod,
    meters: OnceLock<Arc<Method>>,
}

/// The metric families of the per-call meters.
struct Meters {
    started: IntCounterVec,
    received: IntCounterVec,
    sent: IntCounterVec,
    handled: IntCounterVec,
    requests: IntCounterVec,
    duration: Option<prometheus::HistogramVec>,
    received_bytes: IntCounter,
    sent_bytes: IntCounter,
}

struct Traffic {
    messages: IntCounter,
    bytes: IntCounter,
}

pub(crate) struct Method {
    started: IntCounter,
    received: Traffic,
    sent: Traffic,
    handled: Handled,
    duration: Option<prometheus::Histogram>,
    shape: &'static str,
    current_client: IntCounter,
    unknown_client: IntCounter,
}

/// The `grpc_server_handled_total` series of one method, one for each code.
struct Handled {
    vec: IntCounterVec,
    labels: [String; 3],
    codes: [OnceLock<IntCounter>; CODES.len()],
}

impl Handled {
    fn get(&self, code: usize) -> &IntCounter {
        self.codes[code].get_or_init(|| {
            let [shape, service, method] = &self.labels;
            self.vec
                .with_label_values(&[shape.as_str(), service, method, CODES[code]])
        })
    }
}

impl Meters {
    fn method(&self, labels: &GrpcMethod) -> Method {
        let GrpcMethod {
            service,
            method,
            shape,
        } = labels;
        let values = [*shape, service, method];
        let kind = if *shape == "unary" { "unary" } else { "stream" };
        Method {
            current_client: self.requests.with_label_values(&[kind, "3.6"]),
            unknown_client: self.requests.with_label_values(&[kind, "unknown"]),
            started: self.started.with_label_values(&values),
            duration: self
                .duration
                .as_ref()
                .map(|vec| vec.with_label_values(&values)),
            received: Traffic {
                messages: self.received.with_label_values(&values),
                bytes: self.received_bytes.clone(),
            },
            sent: Traffic {
                messages: self.sent.with_label_values(&values),
                bytes: self.sent_bytes.clone(),
            },
            handled: Handled {
                vec: self.handled.clone(),
                labels: values.map(str::to_owned),
                codes: Default::default(),
            },
            shape,
        }
    }
}

impl Observer {
    /// Create the meters of the etcd methods, and prepare those of the host methods `host`.
    pub fn new(
        registry: &Registry,
        level: super::MetricsLevel,
        host: &[GrpcMethod],
    ) -> Result<Self> {
        let vector = |name, help, labels: &[&str]| -> Result<IntCounterVec> {
            super::register(registry, IntCounterVec::new(Opts::new(name, help), labels)?)
        };
        let labels = ["grpc_type", "grpc_service", "grpc_method"];
        let meters = Meters {
            started: vector(
                "grpc_server_started_total",
                "Total number of RPCs started on the server.",
                &labels,
            )?,
            received: vector(
                "grpc_server_msg_received_total",
                "Total number of RPC stream messages received on the server.",
                &labels,
            )?,
            sent: vector(
                "grpc_server_msg_sent_total",
                "Total number of gRPC stream messages sent by the server.",
                &labels,
            )?,
            handled: vector(
                "grpc_server_handled_total",
                "Total number of RPCs completed on the server, regardless of success or failure.",
                &["grpc_type", "grpc_service", "grpc_method", "grpc_code"],
            )?,
            requests: vector(
                "etcd_server_client_requests_total",
                "The total number of client requests per client version.",
                &["type", "client_api_version"],
            )?,
            duration: match level {
                super::MetricsLevel::Basic => None,
                super::MetricsLevel::Extensive => Some(super::register(
                    registry,
                    prometheus::HistogramVec::new(
                        prometheus::HistogramOpts::new(
                            "grpc_server_handling_seconds",
                            "Histogram of response latency (seconds) of gRPC that had been \
                             application-level handled by the server.",
                        ),
                        &labels,
                    )?,
                )?),
            },
            received_bytes: super::counter(
                registry,
                "etcd_network_client_grpc_received_bytes_total",
                "The total number of bytes received from grpc clients.",
            )?,
            sent_bytes: super::counter(
                registry,
                "etcd_network_client_grpc_sent_bytes_total",
                "The total number of bytes sent to grpc clients.",
            )?,
        };
        let descriptors = prost_types::FileDescriptorSet::decode(
            include_bytes!(concat!(env!("OUT_DIR"), "/services.pb")).as_slice(),
        )?;
        let mut etcd =
            GrpcMethod::described(&descriptors, |name| name.starts_with("etcdserverpb."));
        for (method, shape) in [("Check", "unary"), ("Watch", "server_stream")] {
            etcd.push(GrpcMethod {
                service: "grpc.health.v1.Health".into(),
                method: method.into(),
                shape,
            });
        }
        let late = GrpcMethod::described(&descriptors, crate::grpc::app::is_replaceable);
        let mut methods = HashMap::new();
        // The first entry of a path wins, so a host service replaces Lock or Election here too.
        for (labels, eager) in etcd.into_iter().map(|method| (method, true)).chain(
            host.iter()
                .cloned()
                .chain(late)
                .map(|method| (method, false)),
        ) {
            let entry = Entry {
                meters: OnceLock::new(),
                labels,
            };
            if eager {
                let method = Arc::new(meters.method(&entry.labels));
                for code in 0..CODES.len() {
                    method.handled.get(code);
                }
                let _ = entry.meters.set(method);
            }
            let path = format!("/{}/{}", entry.labels.service, entry.labels.method);
            methods.entry(path).or_insert(entry);
        }
        Ok(Self { methods, meters })
    }
}

fn status(headers: &HeaderMap) -> Option<usize> {
    headers.get("grpc-status").map(|value| {
        value
            .to_str()
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&code| code < CODES.len())
            .unwrap_or(2)
    })
}

impl Observer {
    /// Count a request to a known gRPC method and wrap its body. The returned observation
    /// belongs to the response: pass it to [`Observer::response`], or drop it to record
    /// `Canceled` if the response never arrives.
    pub(crate) fn request<B>(
        &self,
        req: Request<B>,
    ) -> (Request<ObservedBody<B>>, Option<Observation>) {
        let Some(method) = self.method(&req) else {
            return (req.map(ObservedBody::plain), None);
        };
        method.started.inc();
        let start = method.duration.as_ref().map(|_| std::time::Instant::now());
        let version = req
            .headers()
            .get("client-api-version")
            .and_then(|v| v.to_str().ok());
        // Limit client-controlled label values to canonical etcd v3 minor versions.
        let version = match version {
            None => "unknown",
            Some(v)
                if v.strip_prefix("3.").is_some_and(|n| {
                    !n.is_empty() && n.len() <= 2 && n.bytes().all(|c| c.is_ascii_digit())
                }) =>
            {
                v
            }
            Some(_) => "other",
        };
        let kind = if method.shape == "unary" {
            "unary"
        } else {
            "stream"
        };
        match version {
            "3.6" => method.current_client.inc(),
            "unknown" => method.unknown_client.inc(),
            _ => self
                .meters
                .requests
                .with_label_values(&[kind, version])
                .inc(),
        }
        let incoming = Observation::Request(method.clone());
        let outgoing = Observation::Response {
            method,
            start,
            finished: false,
        };
        let req = req.map(|body| ObservedBody::new(body, Some(incoming)));
        (req, Some(outgoing))
    }

    /// Only gRPC POSTs to a method this member serves are counted.
    fn method<B>(&self, req: &Request<B>) -> Option<Arc<Method>> {
        let grpc = req.method() == axum::http::Method::POST
            && req
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| {
                    v.split(';').next().is_some_and(|t| {
                        t == "application/grpc" || t.starts_with("application/grpc+")
                    })
                });
        if !grpc {
            return None;
        }
        let entry = self.methods.get(req.uri().path())?;
        let method = entry
            .meters
            .get_or_init(|| Arc::new(self.meters.method(&entry.labels)));
        Some(method.clone())
    }

    /// Record a trailers-only status now; the body records the trailers of a full response.
    pub(crate) fn response<B>(
        outgoing: Option<Observation>,
        response: Response<B>,
    ) -> Response<ObservedBody<B>> {
        let Some(mut outgoing) = outgoing else {
            return response.map(ObservedBody::plain);
        };
        if let Some(code) = status(response.headers()) {
            outgoing.finish(code);
        }
        response.map(|body| ObservedBody::new(body, Some(outgoing)))
    }
}

#[derive(Default)]
struct MessageFrames {
    header: [u8; 5],
    filled: usize,
    remaining: usize,
}

impl MessageFrames {
    fn consume(&mut self, mut data: &[u8]) -> (u64, u64) {
        let (mut messages, mut bytes) = (0, 0);
        while !data.is_empty() {
            if self.filled < 5 {
                let n = (5 - self.filled).min(data.len());
                self.header[self.filled..self.filled + n].copy_from_slice(&data[..n]);
                data = &data[n..];
                self.filled += n;
                if self.filled < 5 {
                    break;
                }
                self.remaining = u32::from_be_bytes(self.header[1..].try_into().unwrap()) as usize;
            }
            let n = self.remaining.min(data.len());
            data = &data[n..];
            self.remaining -= n;
            if self.remaining == 0 {
                messages += 1;
                bytes += u64::from(u32::from_be_bytes(self.header[1..].try_into().unwrap()));
                self.filled = 0;
            }
        }
        (messages, bytes)
    }
}

/// A request or response body that counts gRPC messages and the final status of its RPC.
pub(crate) struct ObservedBody<B> {
    inner: B,
    frames: MessageFrames,
    observation: Option<Observation>,
}

impl<B> ObservedBody<B> {
    fn new(inner: B, observation: Option<Observation>) -> Self {
        Self {
            inner,
            frames: MessageFrames::default(),
            observation,
        }
    }

    pub(crate) fn plain(inner: B) -> Self {
        Self::new(inner, None)
    }
}

pub(crate) enum Observation {
    Request(Arc<Method>),
    Response {
        method: Arc<Method>,
        start: Option<std::time::Instant>,
        finished: bool,
    },
}

impl Observation {
    fn traffic(&self) -> &Traffic {
        match self {
            Self::Request(method) => &method.received,
            Self::Response { method, .. } => &method.sent,
        }
    }

    fn finish(&mut self, code: usize) {
        if let Self::Response {
            method,
            start,
            finished,
        } = self
        {
            if !std::mem::replace(finished, true) {
                method.handled.get(code).inc();
                if let (Some(duration), Some(start)) = (&method.duration, start) {
                    duration.observe(start.elapsed().as_secs_f64());
                }
            }
        }
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        self.finish(1);
    }
}

impl<B> HttpBody for ObservedBody<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let this = &mut *self;
        let result = std::task::ready!(Pin::new(&mut this.inner).poll_frame(cx));
        let Some(observation) = &mut this.observation else {
            return Poll::Ready(result);
        };
        match &result {
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    let (n, bytes) = this.frames.consume(data);
                    if n != 0 {
                        let traffic = observation.traffic();
                        traffic.messages.inc_by(n);
                        traffic.bytes.inc_by(bytes);
                    }
                } else if let Some(code) = frame.trailers_ref().and_then(status) {
                    observation.finish(code);
                }
            }
            Some(Err(_)) | None => observation.finish(2),
        }
        Poll::Ready(result)
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_complete_messages_across_data_frames() {
        let stream = [
            0, 0, 0, 0, 2, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 3, 4, 5, 0, 0,
        ];
        for split in 0..=stream.len() {
            let mut frames = MessageFrames::default();
            let a = frames.consume(&stream[..split]);
            let b = frames.consume(&stream[split..]);
            assert_eq!((a.0 + b.0, a.1 + b.1), (3, 5));
        }
    }
}
