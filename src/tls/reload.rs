//! Certificate, key, and CA files that reload when they change, like etcd's `GetCertificate`.
//!
//! Each handshake asks for the current value. At most once per [`CHECK_INTERVAL`] that call
//! compares the files' metadata with the loaded version and loads them again after a change.
//! A file that does not load, such as a key that does not match its certificate, keeps the
//! previous value and logs an error. Open connections keep the identity of their handshake.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::client::{ResolvesClientCert, WebPkiServerVerifier};
use tokio_rustls::rustls::pki_types::{
    pem::PemObject, CertificateDer, PrivateKeyDer, ServerName, UnixTime,
};
use tokio_rustls::rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use tokio_rustls::rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use tokio_rustls::rustls::sign::CertifiedKey;
use tokio_rustls::rustls::{
    self, DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme,
};

/// The shortest time between two checks of the files.
pub(super) const CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The metadata that identifies one version of a file.
type Stamp = Option<(SystemTime, u64, u64)>;

fn stamp(path: &Path) -> Stamp {
    let metadata = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&metadata);
    #[cfg(not(unix))]
    let inode = 0;
    Some((metadata.modified().ok()?, metadata.len(), inode))
}

/// A value loaded from `paths` that follows their changes.
struct Watched<T> {
    paths: Vec<PathBuf>,
    load: fn(&[PathBuf]) -> Result<T>,
    state: Mutex<State<T>>,
}

struct State<T> {
    checked: Instant,
    stamps: Vec<Stamp>,
    value: Arc<T>,
}

impl<T> Watched<T> {
    fn open(paths: Vec<PathBuf>, load: fn(&[PathBuf]) -> Result<T>) -> Result<Self> {
        let stamps = paths.iter().map(|p| stamp(p)).collect();
        let value = Arc::new(load(&paths)?);
        Ok(Self {
            paths,
            load,
            state: Mutex::new(State {
                checked: Instant::now(),
                stamps,
                value,
            }),
        })
    }

    fn get(&self) -> Arc<T> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.checked.elapsed() >= CHECK_INTERVAL {
            state.checked = Instant::now();
            let stamps: Vec<_> = self.paths.iter().map(|p| stamp(p)).collect();
            if stamps != state.stamps {
                // Record the new version also when it fails, so that each change logs once. A
                // later write, such as the matching key, changes the stamps again.
                state.stamps = stamps;
                match (self.load)(&self.paths) {
                    Ok(value) => {
                        state.value = Arc::new(value);
                        tracing::info!(files = ?self.paths, "reloaded TLS files");
                    }
                    Err(error) => tracing::error!(
                        files = ?self.paths,
                        error = format!("{error:#}"),
                        "cannot reload TLS files; keeping the previous version"
                    ),
                }
            }
        }
        state.value.clone()
    }
}

impl<T> std::fmt::Debug for Watched<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Watched")
            .field("paths", &self.paths)
            .finish()
    }
}

fn load_identity(paths: &[PathBuf]) -> Result<CertifiedKey> {
    let certificates = CertificateDer::pem_file_iter(&paths[0])
        .with_context(|| format!("cannot read TLS certificate {}", paths[0].display()))?
        .collect::<Result<Vec<_>, _>>()?;
    anyhow::ensure!(
        !certificates.is_empty(),
        "no certificate in {}",
        paths[0].display()
    );
    let key = PrivateKeyDer::from_pem_file(&paths[1])
        .with_context(|| format!("cannot read TLS private key {}", paths[1].display()))?;
    CertifiedKey::from_der(certificates, key, &rustls::crypto::ring::default_provider())
        .context("the TLS private key does not match the certificate")
}

fn load_roots(paths: &[PathBuf]) -> Result<Arc<RootCertStore>> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(&paths[0])
        .with_context(|| format!("cannot read TLS CA {}", paths[0].display()))?
    {
        roots.add(cert?)?;
    }
    anyhow::ensure!(
        !roots.is_empty(),
        "no CA certificate in {}",
        paths[0].display()
    );
    Ok(Arc::new(roots))
}

fn load_client_verifier(paths: &[PathBuf]) -> Result<Arc<dyn ClientCertVerifier>> {
    Ok(WebPkiClientVerifier::builder(load_roots(paths)?).build()?)
}

fn load_server_verifier(paths: &[PathBuf]) -> Result<Arc<WebPkiServerVerifier>> {
    Ok(WebPkiServerVerifier::builder(load_roots(paths)?).build()?)
}

/// The certificate and key of this member, for its listeners and its outgoing peer connections.
#[derive(Debug)]
pub(super) struct Identity(Watched<CertifiedKey>);

impl Identity {
    pub(super) fn open(cert: &Path, key: &Path) -> Result<Arc<Self>> {
        let paths = vec![cert.to_owned(), key.to_owned()];
        Ok(Arc::new(Self(Watched::open(paths, load_identity)?)))
    }
}

impl ResolvesServerCert for Identity {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.get())
    }
}

impl ResolvesClientCert for Identity {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        Some(self.0.get())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// Verify client certificates against the current CA file.
#[derive(Debug)]
pub(super) struct ClientVerifier(Watched<Arc<dyn ClientCertVerifier>>);

impl ClientVerifier {
    pub(super) fn open(ca: &Path) -> Result<Arc<Self>> {
        Ok(Arc::new(Self(Watched::open(
            vec![ca.to_owned()],
            load_client_verifier,
        )?)))
    }
}

impl ClientCertVerifier for ClientVerifier {
    /// No CA hints: they would name the CA of the first load after a rotation. Clients then
    /// offer their certificate whatever its issuer, which the verifier still checks.
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.0
            .get()
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.get().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.get().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.get().supported_verify_schemes()
    }
}

/// Verify peer server certificates against the current CA file.
#[derive(Debug)]
pub(super) struct ServerVerifier(Watched<Arc<WebPkiServerVerifier>>);

impl ServerVerifier {
    pub(super) fn open(ca: &Path) -> Result<Arc<Self>> {
        Ok(Arc::new(Self(Watched::open(
            vec![ca.to_owned()],
            load_server_verifier,
        )?)))
    }
}

impl ServerCertVerifier for ServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.0
            .get()
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.get().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.get().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.get().supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(name: &str) -> (String, String) {
        let pair = rcgen::KeyPair::generate().unwrap();
        let params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
        (
            params.self_signed(&pair).unwrap().pem(),
            pair.serialize_pem(),
        )
    }

    fn write(path: &Path, data: &str) {
        let next = path.with_extension("next");
        std::fs::write(&next, data).unwrap();
        std::fs::rename(next, path).unwrap();
    }

    /// Let the next call check the files.
    fn expire(identity: &Identity) {
        identity.0.state.lock().unwrap().checked = Instant::now() - CHECK_INTERVAL;
    }

    fn served(identity: &Identity) -> Vec<u8> {
        identity.0.get().cert[0].to_vec()
    }

    #[test]
    fn identity_reloads_changed_files_and_keeps_a_bad_version() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
        let (first_cert, first_key) = identity("first");
        write(&cert, &first_cert);
        write(&key, &first_key);
        let watched = Identity::open(&cert, &key).unwrap();
        let first = served(&watched);

        // A change is seen only after the check interval.
        let (second_cert, second_key) = identity("second");
        write(&key, &second_key);
        write(&cert, &second_cert);
        assert_eq!(served(&watched), first);
        expire(&watched);
        let second = served(&watched);
        assert_ne!(second, first);

        // A certificate without its key, or a broken file, keeps the loaded identity.
        write(&cert, &identity("third").0);
        expire(&watched);
        assert_eq!(served(&watched), second);
        write(&cert, "not a certificate");
        expire(&watched);
        assert_eq!(served(&watched), second);

        // The matching files load again.
        write(&cert, &first_cert);
        write(&key, &first_key);
        expire(&watched);
        assert_eq!(served(&watched), first);
    }

    #[test]
    fn opening_bad_files_fails() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
        write(&cert, &identity("cert").0);
        write(&key, &identity("other").1);
        assert!(Identity::open(&cert, &key).is_err());
        assert!(ServerVerifier::open(&key).is_err());
    }
}
