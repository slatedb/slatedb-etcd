//! Read certificate names as Go and etcd read them.

use tokio_rustls::rustls::pki_types::CertificateDer;

/// The common name as Go's `Subject.CommonName` reads it: the last CN attribute of the subject.
/// etcd takes the user name of a client certificate from it.
pub(super) fn common_name(cert: &CertificateDer<'_>) -> Option<String> {
    let (_, cert) = x509_parser::parse_x509_certificate(cert.as_ref()).ok()?;
    let name = cert.subject().iter_common_name().last()?.as_str().ok()?;
    Some(name.to_owned())
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::*;
    use super::common_name;
    use rcgen::{
        BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose,
        IsCa, Issuer, KeyPair, KeyUsagePurpose,
    };

    /// A test CA that writes the certificates that it issues to a temporary directory.
    pub(crate) struct Pki {
        dir: tempfile::TempDir,
        pub(crate) ca: PathBuf,
        issuer: Issuer<'static, KeyPair>,
    }

    impl Pki {
        pub(crate) fn new() -> Self {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let dir = tempfile::tempdir().unwrap();
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params.distinguished_name = DistinguishedName::new();
            params
                .distinguished_name
                .push(DnType::CommonName, "test CA");
            params.key_usages = vec![
                KeyUsagePurpose::KeyCertSign,
                KeyUsagePurpose::DigitalSignature,
            ];
            let ca = dir.path().join("ca.pem");
            std::fs::write(&ca, params.self_signed(&key).unwrap().pem()).unwrap();
            let issuer = Issuer::new(params, key);
            Self { dir, ca, issuer }
        }

        /// Issue a certificate with the subject CNs `cns` in order, and with the SANs `sans`.
        /// Return the paths of its certificate and key.
        pub(crate) fn issue(&self, file: &str, cns: &[&str], sans: &[&str]) -> (PathBuf, PathBuf) {
            let sans: Vec<String> = sans.iter().map(|san| san.to_string()).collect();
            let mut params = CertificateParams::new(sans).unwrap();
            params.distinguished_name = DistinguishedName::new();
            // rcgen keeps one value for each attribute type. A custom type with the CN object
            // identifier adds a second CN.
            assert!(cns.len() <= 2);
            for (i, cn) in cns.iter().enumerate() {
                let kind = match i {
                    0 => DnType::CommonName,
                    _ => DnType::CustomDnType(vec![2, 5, 4, 3]),
                };
                params.distinguished_name.push(kind, *cn);
            }
            params.extended_key_usages = vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ];
            let key = KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &self.issuer).unwrap();
            let paths =
                [".pem", "-key.pem"].map(|end| self.dir.path().join(format!("{file}{end}")));
            std::fs::write(&paths[0], cert.pem()).unwrap();
            std::fs::write(&paths[1], key.serialize_pem()).unwrap();
            let [cert, key] = paths;
            (cert, key)
        }

        /// Listener options for the identity `file`, with client certificates from this CA.
        pub(crate) fn server(&self, file: &str) -> Options {
            let (cert, key) = self.issue(file, &["server"], &["127.0.0.1"]);
            Options {
                cert: Some(cert),
                key: Some(key),
                ca: Some(self.ca.clone()),
                client_auth: true,
                ..Options::default()
            }
        }
    }

    /// Serve the verified user of each request on a listener with `options`. Return its URL.
    pub(crate) async fn listen(options: &Options) -> (String, tokio::task::JoinHandle<Result<()>>) {
        let tls = options.server().unwrap();
        let app = Router::new().route(
            "/",
            axum::routing::get(|request: axum::extract::Request| async move {
                let user = request.extensions().get::<VerifiedUser>();
                user.map(|user| user.0.clone()).unwrap_or_default()
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}/", listener.local_addr().unwrap());
        (url, tokio::spawn(serve(listener, app, tls)))
    }

    /// The body of a GET of `url`.
    pub(crate) async fn get(client: &reqwest::Client, url: &str) -> reqwest::Result<String> {
        client.get(url).send().await?.text().await
    }

    #[test]
    fn the_common_name_is_the_last_cn_attribute() {
        let pki = Pki::new();
        for (cns, expected) in [
            (&["first", "last"][..], Some("last")),
            (&["only"][..], Some("only")),
            (&[][..], None),
        ] {
            let (cert, _) = pki.issue("leaf", cns, &["127.0.0.1"]);
            let cert = CertificateDer::from_pem_file(cert).unwrap();
            assert_eq!(common_name(&cert).as_deref(), expected, "{cns:?}");
        }
    }

    /// The verified user of a certificate with two CNs is the last CN, as in etcd.
    #[tokio::test]
    async fn the_verified_user_is_the_last_cn() {
        let pki = Pki::new();
        let (url, task) = listen(&pki.server("server")).await;
        for (cns, user) in [(&["first", "last"][..], "last"), (&[][..], "")] {
            let (cert, key) = pki.issue("client", cns, &[]);
            let client = peer_clients(&pki.ca, &cert, &key).unwrap().http;
            assert_eq!(get(&client, &url).await.unwrap(), user, "{cns:?}");
        }
        task.abort();
    }
}
