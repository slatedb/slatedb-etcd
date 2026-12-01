mod auto;
mod coalesce;
mod local;
mod reload;
mod self_signed;

use anyhow::{ensure, Context, Result};
use axum::{Extension, Router};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::rustls;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

#[derive(Clone, Default)]
pub struct Options {
    pub cert: Option<PathBuf>,
    pub key: Option<PathBuf>,
    pub ca: Option<PathBuf>,
    pub client_auth: bool,
    /// Generate a self-signed identity valid for this many years.
    pub auto_tls: Option<std::num::NonZeroU32>,
}

#[derive(Clone, Default)]
pub struct Transport {
    /// AutoTLS peer connections, which trust any self-signed peer.
    auto_tls: Option<ClientTlsConfig>,
    /// Mutual TLS peer connections. The identity and the CA reload when their files change.
    peer_tls: Option<Arc<rustls::ClientConfig>>,
    pub http: reqwest::Client,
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

impl Options {
    pub fn server(&self) -> Result<Option<Arc<rustls::ServerConfig>>> {
        ensure!(
            self.cert.is_some() == self.key.is_some(),
            "TLS requires both certificate and key"
        );
        let Some(cert) = &self.cert else {
            ensure!(
                !self.client_auth && self.ca.is_none(),
                "TLS authentication requires a certificate"
            );
            return Ok(None);
        };
        let identity = reload::Identity::open(cert, self.key.as_ref().unwrap())?;
        let config = rustls::ServerConfig::builder();
        let config = if self.client_auth {
            let ca = self
                .ca
                .as_ref()
                .context("client certificate authentication requires a CA")?;
            config.with_client_cert_verifier(reload::ClientVerifier::open(ca)?)
        } else {
            config.with_no_client_auth()
        };
        let mut config = config.with_cert_resolver(identity);
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Some(Arc::new(config)))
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
        let ca = self.ca.as_ref().context("peer TLS requires a trusted CA")?;
        let key = self.key.as_ref().context("peer TLS requires a key")?;
        let config = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(reload::ServerVerifier::open(ca)?)
            .with_client_cert_resolver(reload::Identity::open(self.cert.as_ref().unwrap(), key)?);
        let http = reqwest::Client::builder()
            .https_only(true)
            .tls_backend_preconfigured(config.clone())
            .build()?;
        let mut grpc = config;
        grpc.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Transport {
            auto_tls: None,
            peer_tls: Some(Arc::new(grpc)),
            http,
        })
    }
}

impl Transport {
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
        if let Some(config) = &self.peer_tls {
            // Tonic's own TLS fixes the client identity, so this connector runs the handshake
            // with the reloading configuration. Tonic sees a plain connection.
            let uri: axum::http::Uri = url.parse()?;
            let host = uri.host().context("peer URL has no host")?.to_owned();
            let port = uri.port_u16().unwrap_or(443);
            let endpoint = Endpoint::from_shared(format!("http://{}", uri.authority().unwrap()))?
                .timeout(Duration::from_secs(10));
            let config = config.clone();
            let connector = tower::service_fn(move |_: axum::http::Uri| {
                connect_tls(config.clone(), host.clone(), port)
            });
            return Ok(endpoint.connect_with_connector_lazy(connector));
        }
        let mut endpoint = Endpoint::from_shared(url)?.timeout(Duration::from_secs(10));
        if let Some(tls) = &self.auto_tls {
            endpoint = endpoint
                .tls_config_with_verifier(tls.clone(), Arc::new(self_signed::SelfSigned))?;
        }
        Ok(endpoint.connect_lazy())
    }
}

/// Open a TCP connection to `host` and run the TLS handshake with the current identity and CA.
async fn connect_tls(
    config: Arc<rustls::ClientConfig>,
    host: String,
    port: u16,
) -> std::io::Result<TokioIo<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>> {
    let name = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let server_name = rustls::pki_types::ServerName::try_from(name.clone())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    let connect = async {
        let stream = tokio::net::TcpStream::connect((name.as_str(), port)).await?;
        stream.set_nodelay(true)?;
        tokio_rustls::TlsConnector::from(config)
            .connect(server_name, stream)
            .await
    };
    let stream = tokio::time::timeout(Duration::from_secs(10), connect)
        .await
        .map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::TimedOut, "TLS handshake timed out")
        })??;
    Ok(TokioIo::new(stream))
}

pub async fn serve(
    listener: TcpListener,
    app: Router,
    tls: Option<Arc<rustls::ServerConfig>>,
) -> Result<()> {
    serve_until(listener, app, tls, std::future::pending()).await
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

pub(crate) async fn serve_until<S: ConnectionService>(
    listener: TcpListener,
    app: S,
    tls: Option<Arc<rustls::ServerConfig>>,
    stop: impl std::future::Future<Output = ()>,
) -> Result<()> {
    let acceptor = tls.map(tokio_rustls::TlsAcceptor::from);
    let permits = Arc::new(tokio::sync::Semaphore::new(1024));
    let mut connections = tokio::task::JoinSet::new();
    tokio::pin!(stop);
    let result = loop {
        let incoming = tokio::select! {
            _ = &mut stop => break Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => continue,
            incoming = listener.accept() => incoming,
        };
        let (stream, _) = match incoming {
            Ok(incoming) => incoming,
            Err(error) => break Err(error.into()),
        };
        // Send small client and Raft replies without waiting for a delayed ACK.
        if let Err(error) = stream.set_nodelay(true) {
            break Err(error.into());
        }
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            continue;
        };
        let acceptor = acceptor.clone();
        let app = app.clone();
        connections.spawn(async move {
            let _permit = permit;
            let Some(acceptor) = acceptor else {
                let (executor, streams) = local::executor();
                let builder = hyper_util::server::conn::auto::Builder::new(executor);
                let connection = builder.serve_connection_with_upgrades(
                    TokioIo::new(coalesce::Coalesce::new(stream)),
                    TowerToHyperService::new(app),
                );
                let _ = local::drive(connection, streams).await;
                return;
            };
            let stream =
                match tokio::time::timeout(Duration::from_secs(5), acceptor.accept(stream)).await {
                    Ok(Ok(stream)) => stream,
                    _ => return,
                };
            // Rustls verifies the certificate chain before exposing its subject.
            let user = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .and_then(|cert| x509_parser::parse_x509_certificate(cert.as_ref()).ok())
                .and_then(|(_, cert)| {
                    cert.subject()
                        .iter_common_name()
                        .next()
                        .and_then(|cn| cn.as_str().ok())
                        .map(str::to_owned)
                });
            let app = if let Some(user) = user {
                app.with_user(VerifiedUser(user))
            } else {
                app
            };
            let (executor, streams) = local::executor();
            let builder = hyper_util::server::conn::auto::Builder::new(executor);
            let connection = builder.serve_connection_with_upgrades(
                TokioIo::new(coalesce::Coalesce::new(stream)),
                TowerToHyperService::new(app),
            );
            let _ = local::drive(connection, streams).await;
        });
    };
    drop(listener);
    connections.shutdown().await;
    result
}

#[cfg(test)]
mod url_tests {
    use super::validate_url;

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
