//! Read and check certificate names as Go and etcd do.

use std::sync::Arc;
use tokio_rustls::rustls::{
    self,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    client::WebPkiServerVerifier,
    pki_types::{CertificateDer, ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
    CertificateError, DigitallySignedStruct, DistinguishedName, OtherError, SignatureScheme,
};
use x509_parser::asn1_rs::{Any, Class, Tag};
use x509_parser::oid_registry::OID_X509_COMMON_NAME;

/// etcd's error when a certificate name is not allowed (`TLSInfo.baseConfig` in
/// client/pkg/transport/listener.go). etcd uses it for the client and the server certificate.
const NOT_ALLOWED: &str = "client certificate authentication failed";

/// A certificate that does not parse, or a name attribute that does not decode. Go refuses such
/// a certificate.
#[derive(Debug, PartialEq)]
pub(super) struct BadName;

/// The common name as Go's `Subject.CommonName` reads it: the last CN attribute of the subject.
/// `None` means that the subject has no CN. etcd takes the user name of a client certificate from
/// it.
///
/// Go 1.25, the version of Go PD, decodes every issuer and subject attribute with
/// `parseASN1String` and refuses the certificate if one fails. So does this function.
pub(super) fn common_name(cert: &CertificateDer<'_>) -> Result<Option<String>, BadName> {
    let (_, cert) = x509_parser::parse_x509_certificate(cert.as_ref()).map_err(|_| BadName)?;
    for attribute in cert.issuer().iter_attributes() {
        decode(attribute.attr_value())?;
    }
    let mut name = None;
    for attribute in cert.subject().iter_attributes() {
        let value = decode(attribute.attr_value())?;
        if attribute.attr_type() == &OID_X509_COMMON_NAME {
            name = Some(value);
        }
    }
    Ok(name)
}

/// Decode an attribute value as Go 1.25's `parseASN1String` (crypto/x509/parser.go). Go refuses
/// a value of any other type.
fn decode(value: &Any<'_>) -> Result<String, BadName> {
    // Go compares the whole identifier, so a string is universal and primitive. `tag()` holds
    // only the tag number.
    if value.header.class() != Class::Universal || value.header.is_constructed() {
        return Err(BadName);
    }
    let bytes = value.data;
    let latin1 = || Ok(bytes.iter().map(|&b| char::from(b)).collect());
    match value.tag() {
        // Go reads T.61 as Latin-1.
        Tag::T61String => latin1(),
        Tag::Utf8String => String::from_utf8(bytes.to_vec()).map_err(|_| BadName),
        Tag::BmpString => bmp(bytes),
        Tag::PrintableString if bytes.iter().all(|&b| printable(b)) => latin1(),
        Tag::Ia5String if bytes.is_ascii() => latin1(),
        Tag::NumericString if bytes.iter().all(|&b| b.is_ascii_digit() || b == b' ') => latin1(),
        _ => Err(BadName),
    }
}

/// Go's PrintableString characters, with `*` and `&`, which Go also accepts.
fn printable(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b" '()+,-./:=?*&".contains(&b)
}

/// Decode UCS-2 as Go does: drop one trailing NUL, and refuse surrogates and noncharacters.
fn bmp(bytes: &[u8]) -> Result<String, BadName> {
    if !bytes.len().is_multiple_of(2) {
        return Err(BadName);
    }
    let bytes = bytes.strip_suffix(&[0, 0]).unwrap_or(bytes);
    bytes
        .chunks_exact(2)
        .map(|unit| match u16::from_be_bytes([unit[0], unit[1]]) {
            0xd800..=0xdfff | 0xfdd0..=0xfdef | 0xfffe | 0xffff => Err(BadName),
            unit => char::from_u32(unit.into()).ok_or(BadName),
        })
        .collect()
}

/// Check `cert` against etcd's `AllowedCNs`. An empty list allows any name. As in Go, a
/// certificate without a CN has the empty name. A name that does not decode always fails, as Go
/// cannot parse the certificate.
fn check(allowed: &[String], cert: &CertificateDer<'_>) -> Result<(), rustls::Error> {
    let name = common_name(cert).map_err(|BadName| CertificateError::BadEncoding)?;
    if allowed.is_empty() || allowed.contains(&name.unwrap_or_default()) {
        return Ok(());
    }
    let error = Arc::new(std::io::Error::other(NOT_ALLOWED));
    Err(CertificateError::Other(OtherError(error)).into())
}

/// A certificate verifier that checks the names after the `inner` verifier accepts the
/// certificate.
#[derive(Debug)]
pub(super) struct Allowed<V: ?Sized> {
    pub(super) inner: Arc<V>,
    pub(super) names: Vec<String>,
}

impl ClientCertVerifier for Allowed<dyn ClientCertVerifier> {
    fn offer_client_auth(&self) -> bool {
        self.inner.offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        self.inner.client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.inner.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let verified = self
            .inner
            .verify_client_cert(end_entity, intermediates, now)?;
        check(&self.names, end_entity)?;
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        self.inner.requires_raw_public_keys()
    }
}

/// etcd's client configuration checks the server CN too. The inner verifier first checks the
/// chain and the host name, so the name check adds to the host name check.
impl ServerCertVerifier for Allowed<WebPkiServerVerifier> {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let verified = self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )?;
        check(&self.names, end_entity)?;
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        self.inner.requires_raw_public_keys()
    }

    fn root_hint_subjects(&self) -> Option<&[DistinguishedName]> {
        self.inner.root_hint_subjects()
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::*;
    use super::{check, common_name, BadName};
    use rcgen::{
        string::{BmpString, PrintableString, TeletexString, UniversalString},
        BasicConstraints, CertificateParams, DistinguishedName, DnType, DnValue,
        ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose,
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
            let names = cns.iter().map(|cn| DnValue::from(*cn)).collect();
            self.issue_names(file, cn_names(names), sans)
        }

        /// Issue a certificate with the subject attributes `names` and the SANs `sans`.
        pub(crate) fn issue_names(
            &self,
            file: &str,
            names: Vec<(DnType, DnValue)>,
            sans: &[&str],
        ) -> (PathBuf, PathBuf) {
            let sans: Vec<String> = sans.iter().map(|san| san.to_string()).collect();
            let mut params = CertificateParams::new(sans).unwrap();
            params.distinguished_name = DistinguishedName::new();
            for (kind, value) in names {
                params.distinguished_name.push(kind, value);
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

    /// The second CN type. rcgen keeps one value for each attribute type, so a custom type with
    /// the CN object identifier adds a second CN.
    fn cn2() -> DnType {
        DnType::CustomDnType(vec![2, 5, 4, 3])
    }

    /// Subject attributes for the CNs `cns`, in order. rcgen takes at most two.
    fn cn_names(cns: Vec<DnValue>) -> Vec<(DnType, DnValue)> {
        assert!(cns.len() <= 2);
        let kinds = [DnType::CommonName, cn2()];
        kinds.into_iter().zip(cns).collect()
    }

    /// Where `self_signed` changes bytes. The issuer repeats the subject, before it.
    #[derive(Clone, Copy, Debug)]
    enum Patch {
        None,
        Subject(&'static [u8], &'static [u8]),
        Issuer(&'static [u8], &'static [u8]),
    }

    /// A self-signed certificate with the subject attributes `names`, and the change `patch`. The
    /// signature then fails, but the parser does not check it.
    fn self_signed(names: Vec<(DnType, DnValue)>, patch: Patch) -> CertificateDer<'static> {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.distinguished_name = DistinguishedName::new();
        for (kind, value) in names {
            params.distinguished_name.push(kind, value);
        }
        let mut der = params
            .self_signed(&KeyPair::generate().unwrap())
            .unwrap()
            .der()
            .to_vec();
        let (from, to, at) = match patch {
            Patch::None => return CertificateDer::from(der),
            Patch::Subject(from, to) => {
                (from, to, der.windows(from.len()).rposition(|w| w == from))
            }
            Patch::Issuer(from, to) => (from, to, der.windows(from.len()).position(|w| w == from)),
        };
        let at = at.unwrap();
        der[at..at + from.len()].copy_from_slice(to);
        CertificateDer::from(der)
    }

    fn utf8(value: &str) -> DnValue {
        DnValue::Utf8String(value.into())
    }

    fn universal(value: &str) -> DnValue {
        DnValue::UniversalString(UniversalString::try_from(value).unwrap())
    }

    /// The parser tells apart an absent CN, a decoded CN, and a name that does not decode, as Go
    /// 1.25's `parseName` does. Go refuses the certificate for a bad value in any issuer or
    /// subject attribute, also a value that is not a supported string type.
    #[test]
    fn common_names_decode_as_in_go() {
        let bmp = |name: &str| DnValue::BmpString(BmpString::try_from(name).unwrap());
        let t61 = DnValue::TeletexString(TeletexString::try_from("t61x").unwrap());
        let printable = DnValue::PrintableString(PrintableString::try_from("org").unwrap());
        let (cn, org) = (DnType::CommonName, DnType::OrganizationName);
        let bad_utf8 = Patch::Subject(b"bad!", b"bad\xff");
        for (names, patch, expected) in [
            (vec![], Patch::None, Ok(None)),
            (
                vec![(cn.clone(), utf8("first"))],
                Patch::None,
                Ok(Some("first")),
            ),
            (
                vec![(cn.clone(), bmp("\u{fc}n\u{ef}"))],
                Patch::None,
                Ok(Some("\u{fc}n\u{ef}")),
            ),
            // One trailing NUL ends a BMPString.
            (vec![(cn.clone(), bmp("ab\0"))], Patch::None, Ok(Some("ab"))),
            // A surrogate does not decode.
            (
                vec![(cn.clone(), bmp("zz"))],
                Patch::Subject(&[0, b'z', 0, b'z'], &[0xd8, 0, 0, b'z']),
                Err(BadName),
            ),
            (vec![(cn.clone(), utf8("bad!"))], bad_utf8, Err(BadName)),
            // Go reads T.61 as Latin-1.
            (
                vec![(cn.clone(), t61)],
                Patch::Subject(b"t61x", b"t61\xe9"),
                Ok(Some("t61\u{e9}")),
            ),
            // A CN that is not a string: an OCTET STRING, then a UniversalString.
            (
                vec![(cn.clone(), utf8("first")), (cn2(), utf8("skip"))],
                Patch::Subject(b"\x0c\x04skip", b"\x04\x04skip"),
                Err(BadName),
            ),
            (
                vec![(cn.clone(), universal("u"))],
                Patch::None,
                Err(BadName),
            ),
            // A string tag number in another class, or in the constructed form. The constructed
            // value holds a valid UTF8String.
            (
                vec![(cn.clone(), utf8("ctxx"))],
                Patch::Subject(b"\x0c\x04ctxx", b"\x8c\x04ctxx"),
                Err(BadName),
            ),
            (
                vec![(cn.clone(), utf8("\u{c}\u{2}ab"))],
                Patch::Subject(b"\x0c\x04\x0c\x02ab", b"\x2c\x04\x0c\x02ab"),
                Err(BadName),
            ),
            // A bad CN before the last CN.
            (
                vec![(cn.clone(), utf8("bad!")), (cn2(), utf8("last"))],
                bad_utf8,
                Err(BadName),
            ),
            // Another subject attribute: valid, bad UTF-8, or not a supported string.
            (
                vec![(cn.clone(), utf8("peer")), (org.clone(), printable)],
                Patch::None,
                Ok(Some("peer")),
            ),
            (
                vec![(cn.clone(), utf8("peer")), (org.clone(), utf8("bad!"))],
                bad_utf8,
                Err(BadName),
            ),
            (
                vec![(cn.clone(), utf8("peer")), (org, universal("u"))],
                Patch::None,
                Err(BadName),
            ),
            // The issuer name.
            (
                vec![(cn, utf8("bad!"))],
                Patch::Issuer(b"bad!", b"bad\xff"),
                Err(BadName),
            ),
        ] {
            let case = format!("{names:?} {patch:?}");
            let name = common_name(&self_signed(names, patch));
            assert_eq!(
                name.as_ref().map(Option::as_deref),
                expected.as_ref().copied(),
                "{case}"
            );
        }
    }

    /// A list with the empty name accepts a certificate without a CN, as in Go. A name that does
    /// not decode fails with an empty list too.
    #[test]
    fn a_name_that_does_not_decode_is_refused() {
        let allowed = ["".to_owned(), "bad".to_owned()];
        let no_cn = self_signed(vec![], Patch::None);
        assert!(check(&allowed, &no_cn).is_ok());
        assert!(check(&[], &no_cn).is_ok());
        let good = self_signed(cn_names(vec![utf8("bad")]), Patch::None);
        assert!(check(&allowed, &good).is_ok());
        let bad = self_signed(
            cn_names(vec![utf8("bad!")]),
            Patch::Subject(b"bad!", b"bad\xff"),
        );
        for allowed in [&allowed[..], &[]] {
            let error = check(allowed, &bad).unwrap_err().to_string();
            assert!(error.contains("BadEncoding"), "{error}");
        }
    }

    /// Without a list, the listener refuses a client certificate with a CN or another attribute
    /// that Go cannot parse. A certificate without a CN still connects.
    #[tokio::test]
    async fn the_listener_refuses_names_that_do_not_decode() {
        let pki = Pki::new();
        let (url, task) = listen(&pki.server("server")).await;
        let org = DnType::OrganizationName;
        for (names, accepted) in [
            (vec![], true),
            (vec![(org.clone(), utf8("org"))], true),
            (cn_names(vec![universal("u")]), false),
            (vec![(org, universal("u"))], false),
        ] {
            let case = format!("{names:?}");
            let (cert, key) = pki.issue_names("client", names, &[]);
            let client = peer_clients(&pki.ca, &cert, &key, &[]).unwrap().http;
            assert_eq!(get(&client, &url).await.is_ok(), accepted, "{case}");
        }
        task.abort();
    }

    /// Without a list, a peer client refuses a server certificate with a CN that Go cannot
    /// parse.
    #[tokio::test]
    async fn peer_clients_refuse_names_that_do_not_decode() {
        let pki = Pki::new();
        let (cert, key) = pki.issue("client", &["peer"], &[]);
        for (names, accepted) in [
            (cn_names(vec![utf8("peer")]), true),
            (cn_names(vec![universal("u")]), false),
        ] {
            let case = format!("{names:?}");
            let (server_cert, server_key) = pki.issue_names("server", names, &["peer.test"]);
            let options = Options {
                cert: Some(server_cert),
                key: Some(server_key),
                ca: Some(pki.ca.clone()),
                client_auth: true,
                ..Options::default()
            };
            let (url, task) = listen(&options).await;
            let uri: Uri = url.replace("https", "http").parse().unwrap();
            let clients = peer_clients(&pki.ca, &cert, &key, &[]).unwrap();
            let result = connect_tls(clients.grpc, uri, "peer.test".into()).await;
            match result {
                Ok(_) => assert!(accepted, "{case}"),
                Err(error) => {
                    assert!(!accepted, "{case}: {error}");
                    assert!(error.to_string().contains("BadEncoding"), "{case}: {error}");
                }
            }
            task.abort();
        }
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
            assert_eq!(common_name(&cert).unwrap().as_deref(), expected, "{cns:?}");
        }
    }

    /// The listener with `allowed` CNs accepts `alice` and refuses `bob` of the same CA. An
    /// empty list accepts both. The result does not depend on the order of the list.
    #[tokio::test]
    async fn the_listener_accepts_only_allowed_cns() {
        let pki = Pki::new();
        let client = |cns: &[&str]| {
            let (cert, key) = pki.issue(&cns.join("-"), cns, &[]);
            peer_clients(&pki.ca, &cert, &key, &[]).unwrap().http
        };
        let (alice, bob) = (client(&["alice"]), client(&["bob"]));
        for (allowed, bob_allowed) in [
            (vec![], true),
            (vec!["alice"], false),
            (vec!["carol", "alice"], false),
            (vec!["bob", "alice"], true),
        ] {
            let mut options = pki.server("server");
            options.allowed_cns = allowed.iter().map(|name| name.to_string()).collect();
            let (url, task) = listen(&options).await;
            assert_eq!(get(&alice, &url).await.unwrap(), "alice", "{allowed:?}");
            assert_eq!(get(&bob, &url).await.is_ok(), bob_allowed, "{allowed:?}");
            task.abort();
        }
    }

    /// The check reads the last CN, like the verified user. A certificate without a CN has the
    /// empty name, as in Go.
    #[tokio::test]
    async fn the_listener_checks_the_last_cn() {
        let pki = Pki::new();
        let mut options = pki.server("server");
        options.allowed_cns = vec!["last".into(), "".into()];
        let (url, task) = listen(&options).await;
        for (cns, user) in [
            (&["first", "last"][..], Some("last")),
            (&["last", "first"][..], None),
            (&[][..], Some("")),
        ] {
            let (cert, key) = pki.issue("client", cns, &[]);
            let client = peer_clients(&pki.ca, &cert, &key, &[]).unwrap().http;
            assert_eq!(get(&client, &url).await.ok().as_deref(), user, "{cns:?}");
        }
        task.abort();
    }

    /// A refused name fails the handshake with etcd's error text, before any request.
    #[tokio::test]
    async fn a_refused_name_fails_the_handshake() {
        let pki = Pki::new();
        let mut options = pki.server("server");
        options.allowed_cns = vec!["alice".into()];
        let config = options.server().unwrap().unwrap().last();
        let (cert, key) = pki.issue("bob", &["bob"], &[]);
        let clients = peer_clients(&pki.ca, &cert, &key, &[]).unwrap();
        let (client, server) = tokio::io::duplex(1 << 16);
        let accept = tokio_rustls::TlsAcceptor::from(config).accept(server);
        let name = rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap();
        let connect = tokio_rustls::TlsConnector::from(clients.grpc).connect(name, client);
        let (accepted, _) = tokio::join!(accept, connect);
        let error = accepted.err().unwrap().to_string();
        assert!(error.contains(super::NOT_ALLOWED), "{error}");
    }

    /// Allowed names need client certificates, which AutoTLS cannot verify.
    #[test]
    fn allowed_cns_require_client_authentication() {
        let pki = Pki::new();
        let mut options = pki.server("server");
        options.allowed_cns = vec!["alice".into()];
        options.client_auth = false;
        let error = options.server().err().unwrap().to_string();
        assert!(error.contains("require client certificate"), "{error}");
        let options = Options {
            auto_tls: std::num::NonZeroU32::new(1),
            allowed_cns: vec!["alice".into()],
            ..Options::default()
        };
        assert!(options.server().is_err());
    }

    /// A peer client with allowed CNs connects to a server certificate of the CA only when the
    /// host name matches and the last CN is allowed. One check never replaces the other.
    #[tokio::test]
    async fn peer_clients_check_the_server_cn_and_the_host_name() {
        let pki = Pki::new();
        let (cert, key) = pki.issue("client", &["peer"], &[]);
        let peer = vec!["peer".to_owned()];
        for (allowed, cns, san, accepted) in [
            (&peer, &["peer"][..], "peer.test", true),
            // A trusted certificate with a matching DNS SAN and a disallowed CN.
            (&peer, &["intruder"][..], "peer.test", false),
            (&peer, &["peer", "intruder"][..], "peer.test", false),
            (&peer, &["intruder", "peer"][..], "peer.test", true),
            // A trusted certificate with an allowed CN and a mismatched DNS SAN.
            (&peer, &["peer"][..], "other.test", false),
            (&vec![], &["intruder"][..], "peer.test", true),
            (&vec![], &["peer"][..], "other.test", false),
        ] {
            let (server_cert, server_key) = pki.issue("server", cns, &[san]);
            let options = Options {
                cert: Some(server_cert),
                key: Some(server_key),
                ca: Some(pki.ca.clone()),
                client_auth: true,
                ..Options::default()
            };
            let (url, task) = listen(&options).await;
            let uri: Uri = url.replace("https", "http").parse().unwrap();
            let clients = peer_clients(&pki.ca, &cert, &key, allowed).unwrap();
            let result = connect_tls(clients.grpc, uri, "peer.test".into()).await;
            let case = format!("{allowed:?} {cns:?} {san}");
            match result {
                Ok(_) => assert!(accepted, "{case}"),
                Err(error) => {
                    assert!(!accepted, "{case}: {error}");
                    let name_error = cns.last() != Some(&"peer") && !allowed.is_empty();
                    let text = if name_error {
                        super::NOT_ALLOWED
                    } else {
                        "not valid for name"
                    };
                    assert!(error.to_string().contains(text), "{case}: {error}");
                }
            }
            task.abort();
        }
    }

    /// The peer HTTP client checks the server CN too.
    #[tokio::test]
    async fn the_peer_http_client_checks_the_server_cn() {
        let pki = Pki::new();
        let (url, task) = listen(&pki.server("server")).await;
        let (cert, key) = pki.issue("client", &["peer"], &[]);
        for (allowed, accepted) in [("server", true), ("peer", false)] {
            let clients = peer_clients(&pki.ca, &cert, &key, &[allowed.into()]).unwrap();
            assert_eq!(
                get(&clients.http, &url).await.is_ok(),
                accepted,
                "{allowed}"
            );
        }
        task.abort();
    }

    /// The verified user of a certificate with two CNs is the last CN, as in etcd.
    #[tokio::test]
    async fn the_verified_user_is_the_last_cn() {
        let pki = Pki::new();
        let (url, task) = listen(&pki.server("server")).await;
        for (cns, user) in [(&["first", "last"][..], "last"), (&[][..], "")] {
            let (cert, key) = pki.issue("client", cns, &[]);
            let client = peer_clients(&pki.ca, &cert, &key, &[]).unwrap().http;
            assert_eq!(get(&client, &url).await.unwrap(), user, "{cns:?}");
        }
        task.abort();
    }
}
