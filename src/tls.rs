mod auto;
mod coalesce;
mod local;
mod names;
mod reload;
mod self_signed;

use anyhow::{ensure, Context, Result};
use axum::http::Uri;
use axum::{Extension, Router};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
pub use reload::Watched;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{self, RootCertStore};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

#[derive(Clone, Default)]
pub struct Options {
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
    pub client_auth: bool,
    /// Generate a self-signed identity valid for this many years.
    pub auto_tls: Option<std::num::NonZeroU32>,
    /// Allowed certificate common names, as etcd's `TLSInfo.AllowedCNs`. The listener accepts
    /// only client certificates whose CN is in the list. Peer connections also accept only
    /// servers whose CN is in the list, after the host name check. The CN is the last CN
    /// attribute, as in Go. An empty list allows any name. A list requires client certificate
    /// authentication. With or without a list, a certificate whose issuer or subject names Go
    /// 1.25 cannot decode fails.
    pub allowed_cns: Vec<String>,
}

#[derive(Clone, Default)]
pub struct Transport {
    /// AutoTLS peer connections, which trust any self-signed peer.
    auto_tls: Option<ClientTlsConfig>,
    /// Mutual TLS peer connections. They reload when the certificate, key, or CA files change.
    peer_tls: Option<Arc<Watched<PeerClients>>>,
    http: reqwest::Client,
}

#[derive(Clone)]
pub struct VerifiedUser(pub String);

#[derive(Clone)]
pub struct PeerServer;

#[derive(Clone)]
pub struct ClientServer;

pub fn validate_url(address: &str, allow_remote: bool, require_tls: bool) -> Result<()> {
    let url = reqwest::Url::parse(&crate::cluster::url(address))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.port_or_known_default().is_some()
            && url.path() == "/"
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "invalid service URL"
    );
    ensure!(
        !require_tls || url.scheme() == "https",
        "TLS requires an HTTPS URL"
    );
    let loopback = url
        .host_str()
        .and_then(|host| {
            host.trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<std::net::IpAddr>()
                .ok()
        })
        .is_some_and(|ip| ip.is_loopback());
    ensure!(
        allow_remote || loopback,
        "remote URLs require --allow-remote"
    );
    Ok(())
}

/// A server TLS configuration that follows its files. See [`Watched`].
pub type ServerTls = Watched<rustls::ServerConfig>;

/// The peer clients of one version of the peer certificate, key, and CA files.
pub struct PeerClients {
    grpc: Arc<rustls::ClientConfig>,
    http: reqwest::Client,
}

fn server_config(
    cert: &Path,
    key: &Path,
    ca: Option<&Path>,
    allowed_cns: &[String],
) -> Result<rustls::ServerConfig> {
    let certificates = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("cannot read TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key).context("cannot read TLS private key")?;
    let config = rustls::ServerConfig::builder();
    let config = match ca {
        Some(ca) => config.with_client_cert_verifier(Arc::new(names::Allowed {
            inner: rustls::server::WebPkiClientVerifier::builder(Arc::new(roots(ca)?)).build()?,
            names: allowed_cns.to_vec(),
        })),
        None => config.with_no_client_auth(),
    };
    let mut config = config.with_single_cert(certificates, key)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}

fn roots(ca: &Path) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(ca)
        .with_context(|| format!("cannot read TLS CA {}", ca.display()))?
    {
        roots.add(cert?)?;
    }
    ensure!(!roots.is_empty(), "no CA certificate in {}", ca.display());
    Ok(roots)
}

fn peer_clients(ca: &Path, cert: &Path, key: &Path, allowed_cns: &[String]) -> Result<PeerClients> {
    let certificates = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("cannot read TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key).context("cannot read TLS private key")?;
    let verifier = names::Allowed {
        inner: rustls::client::WebPkiServerVerifier::builder(Arc::new(roots(ca)?)).build()?,
        names: allowed_cns.to_vec(),
    };
    let config = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_client_auth_cert(certificates, key)?;
    let mut http = config.clone();
    http.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let http = reqwest::Client::builder()
        .https_only(true)
        .tls_backend_preconfigured(http)
        .build()?;
    let mut grpc = config;
    grpc.alpn_protocols = vec![b"h2".to_vec()];
    Ok(PeerClients {
        grpc: Arc::new(grpc),
        http,
    })
}

impl Options {
    /// The listener TLS configuration. It reloads when the certificate, key, or CA files change.
    pub fn server(&self) -> Result<Option<Arc<ServerTls>>> {
        ensure!(
            self.allowed_cns.is_empty() || self.client_auth,
            "allowed CNs require client certificate authentication"
        );
        ensure!(
            self.cert.is_some() == self.key.is_some(),
            "TLS requires both certificate and key"
        );
        let Some(cert) = self.cert.clone() else {
            ensure!(
                !self.client_auth && self.ca.is_none(),
                "TLS authentication requires a certificate"
            );
            return Ok(None);
        };
        let key = self.key.clone().unwrap();
        let ca = if self.client_auth {
            Some(
                self.ca
                    .clone()
                    .context("client certificate authentication requires a CA")?,
            )
        } else {
            None
        };
        let mut paths = vec![cert.clone(), key.clone()];
        paths.extend(ca.clone());
        let allowed_cns = self.allowed_cns.clone();
        let load = move || server_config(&cert, &key, ca.as_deref(), &allowed_cns);
        Ok(Some(Arc::new(Watched::open(paths, load)?)))
    }

    pub fn transport(&self) -> Result<Transport> {
        if self.cert.is_none() {
            return Ok(Transport::default());
        }
        if self.auto_tls.is_some() {
            let config = rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(self_signed::SelfSigned))
                .with_no_client_auth();
            let http = reqwest::Client::builder()
                .https_only(true)
                .tls_backend_preconfigured(config)
                .build()?;
            return Ok(Transport {
                auto_tls: Some(ClientTlsConfig::new()),
                peer_tls: None,
                http,
            });
        }
        let ca = self.ca.clone().context("peer TLS requires a trusted CA")?;
        let cert = self.cert.clone().unwrap();
        let key = self.key.clone().context("peer TLS requires a key")?;
        let paths = vec![ca.clone(), cert.clone(), key.clone()];
        let allowed_cns = self.allowed_cns.clone();
        let clients = Watched::open(paths, move || peer_clients(&ca, &cert, &key, &allowed_cns))?;
        // `http()` takes the current client. A default client would need system CA roots.
        let http = clients.last().http.clone();
        Ok(Transport {
            auto_tls: None,
            peer_tls: Some(Arc::new(clients)),
            http,
        })
    }
}

impl Transport {
    /// The HTTP client for peer requests, with the current peer TLS files.
    pub async fn http(&self) -> reqwest::Client {
        match &self.peer_tls {
            Some(clients) => clients.current().await.http.clone(),
            None => self.http.clone(),
        }
    }

    /// Peer connections use TLS.
    pub fn is_secure(&self) -> bool {
        self.auto_tls.is_some() || self.peer_tls.is_some()
    }

    pub fn channel(&self, address: &str) -> Result<Channel> {
        if self.auto_tls.is_some() {
            validate_url(address, false, true)?;
        }
        let url = crate::cluster::url(address);
        ensure!(
            !self.is_secure() || url.starts_with("https://"),
            "peer TLS cannot use a plaintext peer URL"
        );
        if let Some(clients) = &self.peer_tls {
            // Tonic's own TLS fixes the client identity, so this connector runs the handshake
            // with the current configuration. Tonic connects to the `http` URI, and the requests
            // carry the `https` origin.
            let origin: Uri = url.parse()?;
            let host = origin.host().context("peer URL has no host")?;
            let host = host.trim_matches(['[', ']']).to_owned();
            let endpoint = Endpoint::from_shared(plain_uri(&origin)?)?
                .origin(origin)
                .timeout(Duration::from_secs(10));
            let clients = clients.clone();
            let connector = tower::service_fn(move |uri: Uri| {
                let (clients, host) = (clients.clone(), host.clone());
                // One deadline covers the file check, the TCP connection, and the handshake, so
                // that a stalled check fails this dial and a later retry can check again.
                let connect = async move {
                    connect_tls(clients.current().await.grpc.clone(), uri, host).await
                };
                async move {
                    tokio::time::timeout(PEER_CONNECT_TIMEOUT, connect)
                        .await
                        .map_err(|_| {
                            std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "peer TLS connection timed out",
                            )
                        })?
                }
            });
            return Ok(endpoint.connect_with_connector_lazy(connector));
        }
        let mut endpoint = Endpoint::from_shared(url)?
            .timeout(Duration::from_secs(10))
            .connect_timeout(PEER_DIAL_TIMEOUT);
        if let Some(tls) = &self.auto_tls {
            endpoint = endpoint
                .tls_config_with_verifier(tls.clone(), Arc::new(self_signed::SelfSigned))?;
        }
        Ok(endpoint.connect_lazy())
    }
}

/// The longest time for a peer TLS connection, from the file check to the end of the handshake.
const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest TCP connection attempt to a peer. etcd's peer dial timeout is one second plus the
/// election timeout, which is two seconds by default. A partition drops the SYN, and its
/// retransmission backs off. So a short attempt and a new try reach a healed peer sooner.
const PEER_DIAL_TIMEOUT: Duration = Duration::from_secs(2);

/// The `http` URI that the TLS connector dials for the `https` URI `origin`, with its port.
fn plain_uri(origin: &Uri) -> Result<String> {
    let host = origin.host().context("peer URL has no host")?;
    Ok(format!(
        "http://{host}:{}",
        origin.port_u16().unwrap_or(443)
    ))
}

/// Connect to `uri` and run the TLS handshake for `host` with `config`. Hyper's connector tries
/// each address family in turn, like Tonic's own connector.
async fn connect_tls(
    config: Arc<rustls::ClientConfig>,
    uri: Uri,
    host: String,
) -> std::io::Result<TokioIo<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>> {
    let server_name = rustls::pki_types::ServerName::try_from(host)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let mut http = hyper_util::client::legacy::connect::HttpConnector::new();
    http.set_nodelay(true);
    http.set_connect_timeout(Some(PEER_DIAL_TIMEOUT));
    let stream = tower::ServiceExt::oneshot(http, uri)
        .await
        .map_err(std::io::Error::other)?
        .into_inner();
    let stream = tokio_rustls::TlsConnector::from(config)
        .connect(server_name, stream)
        .await?;
    // gRPC needs HTTP/2, which Tonic's own TLS also requires.
    if stream.get_ref().1.alpn_protocol() != Some(b"h2") {
        return Err(std::io::Error::other("the peer did not negotiate HTTP/2"));
    }
    Ok(TokioIo::new(stream))
}

pub async fn serve(listener: TcpListener, app: Router, tls: Option<Arc<ServerTls>>) -> Result<()> {
    serve_until(listener, app, tls, std::future::pending(), None).await
}

/// A request to stop serving the clients of a listener while the member runs, as etcd's
/// `stopServers`. The listener closes, and each connection closes gracefully: HTTP/2 sends
/// GOAWAY, and the open streams continue. The connections left at the deadline close at once.
/// Then the server loop waits for its `stop`, which closes the connections left at once.
#[derive(Clone)]
pub(crate) struct Drain {
    /// The deadline, once the host asks for the drain.
    pub(crate) deadline: tokio::sync::watch::Receiver<Option<tokio::time::Instant>>,
    /// Counts the listeners that closed and asked their connections to close.
    pub(crate) closed: Arc<tokio::sync::watch::Sender<usize>>,
}

impl Drain {
    async fn requested(&self) -> tokio::time::Instant {
        let mut deadline = self.deadline.clone();
        let requested = deadline.wait_for(Option::is_some).await.map(|at| *at);
        match requested {
            Ok(at) => at.expect("a requested drain has a deadline"),
            // The server dropped the sender: only `stop` ends the loop.
            Err(_) => std::future::pending().await,
        }
    }
}

/// A per-connection HTTP service that can carry the verified client certificate user.
pub(crate) trait ConnectionService:
    tower::Service<
        hyper::Request<hyper::body::Incoming>,
        Response = hyper::Response<Self::Body>,
        Error = std::convert::Infallible,
        Future: Send + 'static,
    > + Clone
    + Send
    + 'static
{
    type Body: http_body::Body<Data = bytes::Bytes, Error: Into<Box<dyn std::error::Error + Send + Sync>>>
        + Send
        + 'static;

    fn with_user(self, user: VerifiedUser) -> Self;
}

impl ConnectionService for Router {
    type Body = axum::body::Body;

    fn with_user(self, user: VerifiedUser) -> Self {
        self.layer(Extension(user))
    }
}

/// The source of the connections of a server loop. Tests use it to inject failures.
trait Accept {
    async fn accept(&mut self) -> std::io::Result<tokio::net::TcpStream>;

    /// Set the socket options of an accepted connection.
    fn prepare(&self, stream: &tokio::net::TcpStream) -> std::io::Result<()>;

    /// The time to wait after the process ran out of a resource, such as file descriptors.
    fn backoff(&self) -> Duration {
        Duration::from_secs(1)
    }
}

impl Accept for TcpListener {
    async fn accept(&mut self) -> std::io::Result<tokio::net::TcpStream> {
        TcpListener::accept(self).await.map(|(stream, _)| stream)
    }

    fn prepare(&self, stream: &tokio::net::TcpStream) -> std::io::Result<()> {
        // Send small client and Raft replies without waiting for a delayed ACK.
        stream.set_nodelay(true)
    }
}

/// The effect of an `accept` error on the listener.
#[derive(Debug, PartialEq, Eq)]
enum AcceptError {
    /// The error is about one connection. The listener accepts the next one.
    Connection,
    /// The process ran out of a resource. The listener waits, then accepts again.
    Resource,
    /// The listener cannot accept connections.
    Fatal,
}

/// Classify an `accept` error like the accept loops of Hyper and Tonic: only an error of the
/// listener itself stops it.
fn accept_error(error: &std::io::Error) -> AcceptError {
    use std::io::ErrorKind;
    if matches!(
        error.kind(),
        ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionRefused
            | ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::TimedOut
    ) {
        return AcceptError::Connection;
    }
    match error.raw_os_error() {
        // Linux `accept` returns the pending network error of the new socket. accept(2) tells
        // the caller to retry, as for EAGAIN.
        Some(
            libc::ENETDOWN
            | libc::EPROTO
            | libc::ENOPROTOOPT
            | libc::EHOSTDOWN
            | libc::EHOSTUNREACH
            | libc::EOPNOTSUPP
            | libc::ENETUNREACH,
        ) => AcceptError::Connection,
        #[cfg(target_os = "linux")]
        Some(libc::ENONET) => AcceptError::Connection,
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM) => AcceptError::Resource,
        _ => AcceptError::Fatal,
    }
}

pub(crate) async fn serve_until<S: ConnectionService>(
    listener: TcpListener,
    app: S,
    tls: Option<Arc<ServerTls>>,
    stop: impl std::future::Future<Output = ()>,
    drain: Option<Drain>,
) -> Result<()> {
    serve_accepted(listener, app, tls, stop, drain).await
}

async fn serve_accepted<S: ConnectionService>(
    mut listener: impl Accept,
    app: S,
    tls: Option<Arc<ServerTls>>,
    stop: impl std::future::Future<Output = ()>,
    drain: Option<Drain>,
) -> Result<()> {
    let permits = Arc::new(tokio::sync::Semaphore::new(1024));
    let mut connections = tokio::task::JoinSet::new();
    let (closing, _) = tokio::sync::watch::channel(false);
    let requested = {
        let drain = drain.clone();
        async move {
            match drain {
                Some(drain) => drain.requested().await,
                None => std::future::pending().await,
            }
        }
    };
    tokio::pin!(stop, requested);
    let mut deadline = None;
    let result = loop {
        let incoming = tokio::select! {
            _ = &mut stop => break Ok(()),
            at = &mut requested => {
                deadline = Some(at);
                break Ok(());
            }
            _ = connections.join_next(), if !connections.is_empty() => continue,
            incoming = listener.accept() => incoming,
        };
        let stream = match incoming {
            Ok(stream) => stream,
            Err(error) => match accept_error(&error) {
                AcceptError::Connection => {
                    tracing::debug!(%error, "an incoming connection failed before accept");
                    continue;
                }
                AcceptError::Resource => {
                    // The wait limits this warning to one for each backoff.
                    tracing::warn!(%error, "cannot accept a connection, retry after a wait");
                    tokio::select! {
                        _ = &mut stop => break Ok(()),
                        at = &mut requested => {
                            deadline = Some(at);
                            break Ok(());
                        }
                        _ = tokio::time::sleep(listener.backoff()) => continue,
                    }
                }
                AcceptError::Fatal => break Err(error.into()),
            },
        };
        // A peer can reset the connection before this step. Then macOS returns EINVAL. The
        // connection is not usable, so drop it and accept the next one.
        if let Err(error) = listener.prepare(&stream) {
            tracing::debug!(%error, "cannot set up an accepted connection");
            continue;
        }
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            continue;
        };
        let tls = tls.clone();
        let app = app.clone();
        let closing = closing.subscribe();
        connections.spawn(async move {
            let _permit = permit;
            let Some(tls) = tls else {
                let (executor, streams) = local::executor();
                let builder = connection_builder(executor);
                let turn = Arc::new(coalesce::Turn::default());
                let connection = builder.serve_connection_with_upgrades(
                    TokioIo::new(coalesce::Coalesce::new(stream, turn.clone())),
                    TowerToHyperService::new(app),
                );
                let _ = local::drive(graceful(connection, closing), streams, turn).await;
                return;
            };
            // Each connection takes the current configuration of the TLS files.
            let accept = async {
                let acceptor = tokio_rustls::TlsAcceptor::from(tls.current().await);
                acceptor.accept(stream).await
            };
            let stream = match tokio::time::timeout(Duration::from_secs(5), accept).await {
                Ok(Ok(stream)) => stream,
                _ => return,
            };
            // Rustls verifies the certificate chain before exposing its subject.
            let user = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .and_then(|cert| names::common_name(cert).ok().flatten());
            let app = if let Some(user) = user {
                app.with_user(VerifiedUser(user))
            } else {
                app
            };
            let (executor, streams) = local::executor();
            let builder = connection_builder(executor);
            let turn = Arc::new(coalesce::Turn::default());
            let connection = builder.serve_connection_with_upgrades(
                TokioIo::new(coalesce::Coalesce::new(stream, turn.clone())),
                TowerToHyperService::new(app),
            );
            let _ = local::drive(graceful(connection, closing), streams, turn).await;
        });
    };
    drop(listener);
    if let (Some(deadline), Some(drain)) = (deadline, drain) {
        // Each connection gets GOAWAY and closes after its last stream. A connection in its TLS
        // handshake gets it after the handshake.
        closing.send_replace(true);
        drain.closed.send_modify(|count| *count += 1);
        let closed = async { while connections.join_next().await.is_some() {} };
        let stopped = tokio::select! {
            _ = tokio::time::timeout_at(deadline, closed) => false,
            _ = &mut stop => true,
        };
        connections.shutdown().await;
        if !stopped {
            stop.await;
        }
        return Ok(());
    }
    connections.shutdown().await;
    result
}

/// Serve `connection` until it ends. When `closing` turns true, close it gracefully: HTTP/2 sends
/// GOAWAY, and HTTP/1 closes after the response in flight.
async fn graceful<C: hyper_util::server::graceful::GracefulConnection>(
    connection: C,
    mut closing: tokio::sync::watch::Receiver<bool>,
) -> C::Output {
    tokio::pin!(connection);
    let requested = async { closing.wait_for(|closing| *closing).await.is_ok() };
    tokio::select! {
        biased;
        output = connection.as_mut() => return output,
        requested = requested => {
            if !requested {
                // The server loop ended. It aborts this connection.
                return connection.await;
            }
        }
    }
    connection.as_mut().graceful_shutdown();
    connection.await
}

/// The HTTP/2 connection window. h2 closes a connection whose unread small DATA frames exceed a
/// budget of half this window, about 216 bytes per frame. A Watch client may pipeline thousands
/// of small requests on one stream; a stream reads them at once, but a burst can arrive before
/// it runs. With 16 MiB, the largest window that grpc-go grows to, the budget covers about
/// 38,000 small frames; hyper's 1 MiB default covered about 2,400. The window also bounds the
/// unread request bytes that one connection can hold.
const CONNECTION_WINDOW: u32 = 16 << 20;

fn connection_builder<E>(executor: E) -> hyper_util::server::conn::auto::Builder<E> {
    let mut builder = hyper_util::server::conn::auto::Builder::new(executor);
    builder
        .http2()
        .initial_connection_window_size(CONNECTION_WINDOW);
    builder
}

#[cfg(test)]
mod url_tests {
    use super::{plain_uri, validate_url};

    #[test]
    fn peer_tls_dials_the_https_port() {
        for (url, plain) in [
            ("https://peer.example", "http://peer.example:443"),
            ("https://peer.example:2380", "http://peer.example:2380"),
            ("https://[::1]", "http://[::1]:443"),
            ("https://127.0.0.1:2380", "http://127.0.0.1:2380"),
        ] {
            assert_eq!(plain_uri(&url.parse().unwrap()).unwrap(), plain);
        }
    }

    #[test]
    fn remote_urls_require_tls_and_local_urls_use_literal_loopback() {
        assert!(validate_url("127.0.0.1:2379", false, false).is_ok());
        assert!(validate_url("http://[::1]:2379", false, false).is_ok());
        assert!(validate_url("https://node.example:2379", true, true).is_ok());
        for url in [
            "http://node.example",
            "https://user:password@node.example",
            "https://node.example/path",
            "https://node.example?token=value",
        ] {
            assert!(validate_url(url, true, true).is_err());
        }
        assert!(validate_url("http://localhost:2379", false, false).is_err());
        assert!(validate_url("http://192.0.2.1:2379", false, false).is_err());
    }
}

#[cfg(test)]
mod reload_tests {
    use super::*;
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
        KeyPair, KeyUsagePurpose,
    };

    /// Write a new CA and a peer identity that it signs to `ca`, `cert`, and `key`.
    fn write_pki(ca: &Path, cert: &Path, key: &Path, name: &str) {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, format!("{name} CA"));
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca_pem = ca_params.self_signed(&ca_key).unwrap().pem();
        let issuer = Issuer::new(ca_params, ca_key);
        let leaf_key = KeyPair::generate().unwrap();
        let mut leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
        leaf.distinguished_name.push(DnType::CommonName, "peer");
        leaf.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let leaf_pem = leaf.signed_by(&leaf_key, &issuer).unwrap().pem();
        for (path, data) in [
            (ca, ca_pem),
            (cert, leaf_pem),
            (key, leaf_key.serialize_pem()),
        ] {
            let next = path.with_extension("next");
            std::fs::write(&next, data).unwrap();
            std::fs::rename(next, path).unwrap();
        }
    }

    /// The peer HTTP client and a listener that requires client certificates both follow a
    /// rotation to a new CA. After it, each side trusts only the new CA.
    #[tokio::test]
    async fn peer_http_client_and_listener_follow_rotated_files() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let dir = tempfile::tempdir().unwrap();
        let [ca, cert, key] = ["ca.pem", "cert.pem", "key.pem"].map(|name| dir.path().join(name));
        write_pki(&ca, &cert, &key, "first");
        let options = Options {
            cert: Some(cert.clone()),
            key: Some(key.clone()),
            ca: Some(ca.clone()),
            client_auth: true,
            ..Options::default()
        };
        let server = options.server().unwrap().unwrap();
        let transport = options.transport().unwrap();
        // Two listeners with the same files: the second takes fresh connections after rotation.
        let app = Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let mut urls = vec![];
        let mut tasks = vec![];
        for _ in 0..2 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("https://{}/", listener.local_addr().unwrap()));
            tasks.push(tokio::spawn(serve(
                listener,
                app.clone(),
                Some(server.clone()),
            )));
        }
        let get = |client: reqwest::Client, url: String| async move {
            client
                .get(url)
                .send()
                .await
                .map(|r| (r.status(), r.version()))
        };
        let first = transport.http().await;
        let ok = (reqwest::StatusCode::OK, reqwest::Version::HTTP_2);
        assert_eq!(get(first.clone(), urls[0].clone()).await.unwrap(), ok);

        write_pki(&ca, &cert, &key, "second");
        server.expire();
        transport.peer_tls.as_ref().unwrap().expire();
        assert_eq!(
            get(transport.http().await, urls[1].clone()).await.unwrap(),
            ok
        );
        // The client of the first files cannot open a new connection.
        assert!(get(first, urls[1].clone()).await.is_err());
        for task in tasks {
            task.abort();
        }
    }

    /// The gRPC connector refuses a TLS peer that does not select HTTP/2.
    #[tokio::test]
    async fn peer_grpc_requires_http2() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let dir = tempfile::tempdir().unwrap();
        let [ca, cert, key] = ["ca.pem", "cert.pem", "key.pem"].map(|name| dir.path().join(name));
        write_pki(&ca, &cert, &key, "alpn");
        let mut config = server_config(&cert, &key, Some(&ca), &[]).unwrap();
        config.alpn_protocols.clear();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _stream = acceptor.accept(stream).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let clients = peer_clients(&ca, &cert, &key, &[]).unwrap();
        let uri: Uri = format!("http://{address}").parse().unwrap();
        let error = connect_tls(clients.grpc, uri, "127.0.0.1".into())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("HTTP/2"), "{error}");
        task.abort();
    }
}

#[cfg(test)]
mod accept_tests {
    use super::{accept_error, serve, serve_accepted, Accept, AcceptError};
    use axum::Router;
    use std::collections::VecDeque;
    use std::io::Error;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::AsyncReadExt;
    use tokio::net::{TcpListener, TcpStream};

    fn app() -> Router {
        Router::new().route("/", axum::routing::get(|| async { "ok" }))
    }

    async fn get(url: &str) -> reqwest::StatusCode {
        let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
        reqwest::Client::new()
            .get(url)
            .send()
            .await
            .unwrap()
            .status()
    }

    #[test]
    fn only_listener_errors_are_fatal() {
        for (code, expected) in [
            (libc::ECONNABORTED, AcceptError::Connection),
            (libc::ECONNRESET, AcceptError::Connection),
            (libc::EINTR, AcceptError::Connection),
            (libc::EAGAIN, AcceptError::Connection),
            (libc::EPROTO, AcceptError::Connection),
            (libc::ENETUNREACH, AcceptError::Connection),
            (libc::EMFILE, AcceptError::Resource),
            (libc::ENFILE, AcceptError::Resource),
            (libc::ENOBUFS, AcceptError::Resource),
            (libc::ENOMEM, AcceptError::Resource),
            (libc::EBADF, AcceptError::Fatal),
            (libc::EINVAL, AcceptError::Fatal),
            (libc::ENOTSOCK, AcceptError::Fatal),
        ] {
            let error = Error::from_raw_os_error(code);
            assert_eq!(accept_error(&error), expected, "{error}");
        }
    }

    /// A listener that returns `errors` from `accept` first, then fails the setup of the next
    /// `failures` connections with EINVAL, as macOS does after a reset.
    struct Faulty {
        listener: TcpListener,
        errors: VecDeque<Error>,
        failures: AtomicUsize,
    }

    impl Accept for Faulty {
        async fn accept(&mut self) -> std::io::Result<TcpStream> {
            match self.errors.pop_front() {
                Some(error) => Err(error),
                None => Accept::accept(&mut self.listener).await,
            }
        }

        fn prepare(&self, stream: &TcpStream) -> std::io::Result<()> {
            let failed = self
                .failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
            match failed {
                Ok(_) => Err(Error::from_raw_os_error(libc::EINVAL)),
                Err(_) => self.listener.prepare(stream),
            }
        }

        fn backoff(&self) -> Duration {
            Duration::from_millis(10)
        }
    }

    /// Errors of single connections and a lack of file descriptors do not stop the listener.
    /// It drops each connection whose setup fails, then serves the next one.
    #[tokio::test]
    async fn connection_errors_do_not_stop_the_listener() {
        const FAILURES: usize = 20;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let errors = [libc::ECONNABORTED, libc::EMFILE, libc::EPROTO, libc::ENFILE];
        let faulty = Faulty {
            listener,
            errors: errors.into_iter().map(Error::from_raw_os_error).collect(),
            failures: AtomicUsize::new(FAILURES),
        };
        let server = tokio::spawn(serve_accepted(
            faulty,
            app(),
            None,
            std::future::pending(),
            None,
        ));
        // Each of these connections fails its setup. The server closes it without a reply.
        for _ in 0..FAILURES {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut [0; 1]))
                .await
                .expect("the server keeps a connection whose setup failed");
            assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
        }
        assert_eq!(get(&format!("http://{address}/")).await, 200);
        assert!(!server.is_finished());
        server.abort();
    }

    /// Clients that reset their connections at once do not stop the listener. On macOS a
    /// reset before `set_nodelay` makes it return EINVAL.
    #[tokio::test]
    async fn reset_connections_do_not_stop_the_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve(listener, app(), None));
        for _ in 0..200 {
            let stream = TcpStream::connect(address).await.unwrap();
            stream.set_zero_linger().unwrap();
            drop(stream);
        }
        assert_eq!(get(&format!("http://{address}/")).await, 200);
        assert!(!server.is_finished());
        server.abort();
    }
}

#[cfg(test)]
mod ping_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// An HTTP/2 frame header: length, type, flags, stream 0.
    fn frame(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
        let len = payload.len() as u32;
        let mut out = len.to_be_bytes()[1..].to_vec();
        out.extend_from_slice(&[kind, flags, 0, 0, 0, 0]);
        out.extend_from_slice(payload);
        out
    }

    /// A PING without any stream is acknowledged at once: the connection task holds its
    /// flushes only until the end of its turn, and no reply needs to follow.
    #[tokio::test]
    async fn a_lone_ping_is_acknowledged() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(serve(listener, Router::new(), None));
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
        hello.extend(frame(4, 0, &[]));
        client.write_all(&hello).await.unwrap();
        // Read until the server's SETTINGS, then send a PING alone.
        let mut pinged = false;
        let ack = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let mut header = [0; 9];
                client.read_exact(&mut header).await.unwrap();
                let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
                let mut payload = vec![0; len];
                client.read_exact(&mut payload).await.unwrap();
                if header[3] == 6 && header[4] & 1 == 1 {
                    return payload;
                }
                if header[3] == 4 && header[4] & 1 == 0 && !pinged {
                    pinged = true;
                    let mut ping = frame(4, 1, &[]);
                    ping.extend(frame(6, 0, b"12345678"));
                    client.write_all(&ping).await.unwrap();
                }
            }
        })
        .await
        .expect("the PING is acknowledged");
        assert_eq!(ack, b"12345678");
        server.abort();
    }
}

#[cfg(test)]
mod drain_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::watch;

    /// A listener loop with a drain, and the switches of its stop and its drain.
    struct Served {
        addr: std::net::SocketAddr,
        stop: watch::Sender<bool>,
        deadline: watch::Sender<Option<tokio::time::Instant>>,
        closed: watch::Receiver<usize>,
        task: tokio::task::JoinHandle<Result<()>>,
    }

    async fn served() -> Served {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .route(
                "/slow",
                axum::routing::get(|| async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    "late"
                }),
            );
        let (stop, stopped) = watch::channel(false);
        let (deadline, requested) = watch::channel(None);
        let (closed, count) = watch::channel(0);
        let drain = Drain {
            deadline: requested,
            closed: Arc::new(closed),
        };
        let mut stopped = stopped;
        let task = tokio::spawn(serve_until(
            listener,
            app,
            None,
            async move {
                let _ = stopped.wait_for(|stop| *stop).await;
            },
            Some(drain),
        ));
        Served {
            addr,
            stop,
            deadline,
            closed: count,
            task,
        }
    }

    /// Read HTTP/2 frames until a GOAWAY, after the client preface and SETTINGS.
    async fn goaway(client: &mut tokio::net::TcpStream) {
        loop {
            let mut header = [0; 9];
            client.read_exact(&mut header).await.unwrap();
            let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
            let mut payload = vec![0; len];
            client.read_exact(&mut payload).await.unwrap();
            if header[3] == 7 {
                return;
            }
        }
    }

    /// Open an idle HTTP/2 connection and an HTTP/1 request that waits for a minute.
    async fn connections(
        addr: std::net::SocketAddr,
    ) -> (
        tokio::net::TcpStream,
        tokio::task::JoinHandle<reqwest::Result<()>>,
    ) {
        let mut h2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
        hello.extend([0, 0, 0, 4, 0, 0, 0, 0, 0]);
        h2.write_all(&hello).await.unwrap();
        let url = format!("http://{addr}/slow");
        let slow = tokio::spawn(async move { reqwest::get(url).await.map(|_| ()) });
        tokio::time::sleep(Duration::from_millis(200)).await;
        (h2, slow)
    }

    /// The drain closes the listener and sends GOAWAY to an HTTP/2 connection at once. A
    /// request in flight continues until the deadline. The loop then serves nothing until its
    /// stop.
    #[tokio::test]
    async fn a_drain_closes_the_listener_then_the_connections() {
        let served = served().await;
        let (mut h2, slow) = connections(served.addr).await;
        let start = tokio::time::Instant::now();
        served
            .deadline
            .send_replace(Some(start + Duration::from_secs(1)));
        let mut closed = served.closed.clone();
        closed.wait_for(|count| *count == 1).await.unwrap();
        assert!(tokio::net::TcpStream::connect(served.addr).await.is_err());
        tokio::time::timeout(Duration::from_millis(500), goaway(&mut h2))
            .await
            .expect("no GOAWAY");
        assert!(!slow.is_finished());
        assert!(slow.await.unwrap().is_err());
        assert!(start.elapsed() >= Duration::from_secs(1));
        assert!(!served.task.is_finished());
        served.stop.send_replace(true);
        served.task.await.unwrap().unwrap();
    }

    /// The stop closes the connections that a drain left, before the deadline.
    #[tokio::test]
    async fn the_stop_ends_a_drain() {
        let served = served().await;
        let (_h2, slow) = connections(served.addr).await;
        let start = tokio::time::Instant::now();
        served
            .deadline
            .send_replace(Some(start + Duration::from_secs(60)));
        let mut closed = served.closed.clone();
        closed.wait_for(|count| *count == 1).await.unwrap();
        served.stop.send_replace(true);
        served.task.await.unwrap().unwrap();
        assert!(slow.await.unwrap().is_err());
        assert!(start.elapsed() < Duration::from_secs(10));
    }

    /// A listener that runs out of file descriptors once, then waits a minute before it accepts
    /// again. It signals when the loop enters that wait.
    struct Exhausted {
        listener: TcpListener,
        failed: bool,
        waiting: Arc<tokio::sync::Notify>,
    }

    impl Accept for Exhausted {
        async fn accept(&mut self) -> std::io::Result<tokio::net::TcpStream> {
            if !std::mem::replace(&mut self.failed, true) {
                return Err(std::io::Error::from_raw_os_error(libc::EMFILE));
            }
            Accept::accept(&mut self.listener).await
        }

        fn prepare(&self, stream: &tokio::net::TcpStream) -> std::io::Result<()> {
            self.listener.prepare(stream)
        }

        fn backoff(&self) -> Duration {
            self.waiting.notify_one();
            Duration::from_secs(60)
        }
    }

    /// A drain during the wait after a resource error closes the listener at once.
    #[tokio::test]
    async fn a_drain_interrupts_the_resource_backoff() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let waiting = Arc::new(tokio::sync::Notify::new());
        let exhausted = Exhausted {
            listener,
            failed: false,
            waiting: waiting.clone(),
        };
        let (stop, mut stopped) = watch::channel(false);
        let (deadline, requested) = watch::channel(None);
        let (closed, mut count) = watch::channel(0);
        let drain = Drain {
            deadline: requested,
            closed: Arc::new(closed),
        };
        let task = tokio::spawn(serve_accepted(
            exhausted,
            Router::new(),
            None,
            async move {
                let _ = stopped.wait_for(|stop| *stop).await;
            },
            Some(drain),
        ));
        tokio::time::timeout(Duration::from_secs(5), waiting.notified())
            .await
            .expect("the loop does not wait after the resource error");
        deadline.send_replace(Some(tokio::time::Instant::now() + Duration::from_secs(1)));
        tokio::time::timeout(Duration::from_secs(5), count.wait_for(|count| *count == 1))
            .await
            .expect("the drain waits for the backoff")
            .unwrap();
        assert!(tokio::net::TcpStream::connect(addr).await.is_err());
        assert!(!task.is_finished());
        stop.send_replace(true);
        task.await.unwrap().unwrap();
    }
}
