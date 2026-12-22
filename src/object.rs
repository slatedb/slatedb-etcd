//! Bind each member to an owned namespace of an S3-compatible object store.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use slatedb::object_store::aws::AmazonS3Builder;
use slatedb::object_store::{ClientOptions, ObjectStore, ObjectStoreExt, PutMode, RetryConfig};

pub(crate) mod cluster_claim;
#[cfg(test)]
pub(crate) mod faults;
pub mod retired;

use cluster_claim::Claimed;

/// The object store of the shared state. Every cluster needs one, a single member too.
#[derive(Clone, Debug)]
pub enum Config {
    /// A client that `S3::store` makes, with the default `Pool`.
    S3(S3),
    /// The S3 layout on a client that the host made, for example with `S3::store_with` and a
    /// pool of its own. A host on the same Tokio runtime can share the client with its own
    /// requests, so the process has one pool of connections. With separate runtimes, use separate
    /// clients: a connection stalls or ends with the runtime that opened it.
    /// The member uses `S3` for its namespace and its binding, and sends every request through
    /// `store`, so `store` must reach the bucket that `S3` names.
    S3Client { s3: S3, store: Arc<dyn ObjectStore> },
    #[cfg(test)]
    Test(Arc<dyn ObjectStore>, String),
}

/// The connection pool of an S3 client. The client opens a connection for each request beyond
/// the idle ones, so the pool limits the connections that stay open, not those in use. Without a
/// limit, every connection of a burst stayed open for 90 s, the HTTP client's default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pool {
    /// The most idle connections the client keeps to the store. A connection that finishes a
    /// request beyond them closes. Keep it at or above the requests that the client sends at
    /// once in a burst: below that, each burst closes connections as its requests end and the
    /// next one opens new connections, which leaves sockets in `TIME_WAIT`.
    pub max_idle: usize,
    /// How long an idle connection stays open. The client hands out its most recently used
    /// connection first, so the connections of a steady load stay in use, and those a burst
    /// opened beyond them close this long after it.
    pub idle_timeout: Duration,
}

impl Default for Pool {
    /// 32 idle connections for 20 s.
    fn default() -> Self {
        Self {
            max_idle: 32,
            idle_timeout: Duration::from_secs(20),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3 {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub prefix: String,
    pub allow_http: bool,
}

#[derive(Clone, Debug, Default, clap::Args)]
pub struct Args {
    /// S3 bucket for state objects. The local Raft log remains required.
    #[arg(long)]
    pub s3_bucket: Option<String>,
    /// S3 region. Credentials use AWS environment variables or workload identity.
    #[arg(long, default_value = "us-east-1")]
    pub s3_region: String,
    /// S3 service endpoint. Omit this option for AWS S3.
    #[arg(long, requires = "s3_bucket")]
    pub s3_endpoint: Option<String>,
    /// Object namespace root. Each cluster and member gets a separate child prefix.
    #[arg(long, default_value = "slatedb-etcd")]
    pub s3_prefix: String,
    /// Allow HTTP to an isolated S3 test service.
    #[arg(long, requires = "s3_bucket")]
    pub s3_allow_http: bool,
}

impl Args {
    pub fn config(self) -> Result<Config> {
        let Some(bucket) = self.s3_bucket else {
            anyhow::bail!(
                "an object store is required: set --s3-bucket to a bucket of S3 or another \
                 S3-compatible store, such as RustFS"
            );
        };
        let mut config = S3 {
            bucket,
            region: self.s3_region,
            endpoint: self.s3_endpoint,
            prefix: self.s3_prefix,
            allow_http: self.s3_allow_http,
        };
        config.validate()?;
        Ok(Config::S3(config))
    }
}

impl S3 {
    pub fn validate(&mut self) -> Result<()> {
        ensure!(
            !self.bucket.is_empty()
                && self
                    .bucket
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b".-".contains(&c)),
            "invalid S3 bucket"
        );
        ensure!(
            !self.region.is_empty()
                && self
                    .region
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-'),
            "invalid S3 region"
        );
        ensure!(
            !self.prefix.is_empty()
                && self
                    .prefix
                    .split('/')
                    .all(|p| !p.is_empty() && p != "." && p != "..")
                && self
                    .prefix
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_/.".contains(&c)),
            "invalid S3 prefix"
        );
        if let Some(endpoint) = &mut self.endpoint {
            let url = reqwest::Url::parse(endpoint).context("invalid S3 endpoint")?;
            ensure!(
                (url.scheme() == "https" || (self.allow_http && url.scheme() == "http"))
                    && url.host_str().is_some()
                    && url.path() == "/"
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "S3 endpoint must be an origin URL; HTTP requires --s3-allow-http"
            );
            *endpoint = url.as_str().trim_end_matches('/').to_owned();
        }
        Ok(())
    }

    pub fn member_prefix(&self, cluster: &str, member: u64) -> String {
        format!("{}/member-{member}", self.cluster_prefix(cluster))
    }

    /// The namespace of one cluster. Shared state mode keeps its database here.
    pub fn cluster_prefix(&self, cluster: &str) -> String {
        format!(
            "{}/{}",
            self.prefix,
            hex::encode(Sha256::digest(cluster.as_bytes()))
        )
    }

    /// A client of this store with the default `Pool`.
    pub fn store(&self) -> Result<Arc<dyn ObjectStore>> {
        self.store_with(Pool::default())
    }

    /// A client of this store with `pool`.
    pub fn store_with(&self, pool: Pool) -> Result<Arc<dyn ObjectStore>> {
        Ok(Arc::new(self.builder(pool)?.build()?))
    }

    fn builder(&self, pool: Pool) -> Result<AmazonS3Builder> {
        // Read credential settings only. Endpoint and TLS policy come from validated options.
        let mut builder = AmazonS3Builder::new();
        for name in [
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_WEB_IDENTITY_TOKEN_FILE",
            "AWS_ROLE_ARN",
            "AWS_ROLE_SESSION_NAME",
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        ] {
            if let Ok(value) = std::env::var(name) {
                builder = builder.with_config(name.to_ascii_lowercase().parse()?, value);
            }
        }
        if let Some(endpoint) = &self.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        Ok(builder
            .with_bucket_name(&self.bucket)
            .with_region(&self.region)
            .with_client_options(
                ClientOptions::new()
                    .with_allow_http(self.allow_http)
                    .with_connect_timeout(Duration::from_secs(3))
                    .with_timeout(Duration::from_secs(10))
                    .with_pool_max_idle_per_host(pool.max_idle)
                    .with_pool_idle_timeout(pool.idle_timeout),
            )
            .with_retry(RetryConfig {
                max_retries: 2,
                retry_timeout: Duration::from_secs(15),
                ..Default::default()
            }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Binding {
    version: u32,
    cluster: String,
    member: u64,
    owner: String,
    s3: Option<S3>,
    /// Always `shared`. A binding of replicated state mode has no mode.
    #[serde(default)]
    mode: Option<Mode>,
    /// Shared mode: the store ID of the cluster claim at the first open. Only the local binding
    /// holds it. A member refuses a store with another ID, because that store was replaced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    store_id: Option<uuid::Uuid>,
}

/// The state mode of a binding. Shared state mode is the only one.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Shared,
}

/// The error of a data directory from replicated state mode.
const REPLICATED: &str = "replicated state mode is not supported";

/// A data directory bound to its namespace, and the checked cluster claim.
pub(crate) struct Bound {
    pub store: Arc<dyn ObjectStore>,
    /// The namespace of the cluster in `store`.
    pub root: String,
    /// The claim, with the store ID of the binding. A test store has none, so the state open
    /// makes the claim.
    pub claimed: Option<Claimed>,
}

impl Config {
    /// Bind the data directory, and claim the member namespace and the shared state. The state
    /// open reads the cluster claim again, read only, and refuses another store ID.
    pub(crate) async fn bind(
        &self,
        dir: &Path,
        cluster: &str,
        member: u64,
        request: cluster_claim::Request<'_>,
    ) -> Result<Bound> {
        let s3 = match self {
            Self::S3(s3) => {
                let mut s3 = s3.clone();
                s3.validate()?;
                s3
            }
            #[cfg(test)]
            Self::Test(store, path) => {
                return Ok(Bound {
                    store: store.clone(),
                    root: path.clone(),
                    claimed: None,
                })
            }
            Self::S3Client { s3, .. } => {
                let mut s3 = s3.clone();
                s3.validate()?;
                s3
            }
        };
        // The binding file work and its `fsync` run on the blocking pool.
        let binding = {
            let (dir, cluster, s3) = (dir.to_owned(), cluster.to_owned(), s3.clone());
            tokio::task::spawn_blocking(move || bind(&dir, &cluster, member, Some(s3))).await??
        };
        let store = self.s3_store(&s3)?;
        let prefix = s3.member_prefix(cluster, member);
        let root = s3.cluster_prefix(cluster);
        let claimed =
            claim_shared(store.as_ref(), &root, &prefix, cluster, &binding, request).await?;
        let claimed = {
            let dir = dir.to_owned();
            tokio::task::spawn_blocking(move || bind_store(&dir, binding, claimed)).await??
        };
        Ok(Bound {
            store,
            root,
            claimed: Some(claimed),
        })
    }
}

impl Config {
    /// The object store of an S3 configuration.
    pub(crate) fn s3_store(&self, s3: &S3) -> Result<Arc<dyn ObjectStore>> {
        if let Self::S3Client { store, .. } = self {
            return Ok(store.clone());
        }
        s3.store()
    }
}

/// The store ID in the local binding of a data directory.
#[cfg(test)]
pub(crate) fn bound_store_id(dir: &Path) -> Result<Option<uuid::Uuid>> {
    Ok(read_binding(dir)?.store_id)
}

/// Read the object store binding of a data directory.
#[cfg(test)]
fn read_binding(dir: &Path) -> Result<Binding> {
    let path = dir.join("object-store.json");
    ensure!(
        path.exists(),
        "the data directory has no object store binding"
    );
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

/// Write the binding of a data directory atomically.
fn write_binding(dir: &Path, binding: &Binding) -> Result<()> {
    let temporary = dir.join("object-store.json.pending");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(&serde_json::to_vec(binding)?)?;
    file.sync_all()?;
    std::fs::rename(temporary, dir.join("object-store.json"))?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Claim the member binding and the shared state before the writer opens. A start that loses any
/// claim writes no state, so the cluster that won stays usable. A start refused by an existing
/// claim writes nothing at all. A first start that loses a concurrent bootstrap to another one
/// has already claimed its member namespace, so its binding stays (#377).
async fn claim_shared(
    store: &dyn ObjectStore,
    root: &str,
    prefix: &str,
    cluster: &str,
    binding: &Binding,
    request: cluster_claim::Request<'_>,
) -> Result<Claimed> {
    // A bound data directory only reads the claim, so a replaced store stays unchanged. A joining
    // member is not an initial voter. It checks the existing cluster before it writes anything,
    // so a failed join leaves an empty namespace empty. A bootstrap checks an existing claim's
    // voters first too, so one refused there writes nothing.
    let voters = (!request.join).then_some(request.voters);
    let read = match binding.store_id {
        Some(id) => Some(cluster_claim::bound(store, root, cluster, id, voters).await?),
        None if request.join => Some(cluster_claim::joined(store, root, cluster).await?),
        None => {
            cluster_claim::check_bootstrap(store, root, cluster, request.voters).await?;
            None
        }
    };
    // A member keeps no state of its own in its namespace. Its binding records the member.
    claim(store, prefix, BINDING, binding).await?;
    if let Some(claimed) = read {
        return Ok(claimed);
    }
    cluster_claim::claim(store, root, cluster, request.quota, request.voters).await
}

/// Record the store ID of the claim in the local binding at the first open. Return the claim. A
/// bound data directory only reads a claim with its own store ID, so the claim and the binding
/// hold the same ID.
fn bind_store(dir: &Path, mut binding: Binding, claimed: Claimed) -> Result<Claimed> {
    if binding.store_id.is_none() {
        binding.store_id = Some(claimed.store_id);
        write_binding(dir, &binding)?;
    }
    Ok(claimed)
}

/// The binding of a member. It holds no state.
const BINDING: &str = "binding.json";

fn bind(dir: &Path, cluster: &str, member: u64, s3: Option<S3>) -> Result<Binding> {
    let path = dir.join("object-store.json");
    if path.exists() {
        let binding: Binding = serde_json::from_slice(&std::fs::read(&path)?)?;
        ensure!(binding.mode == Some(Mode::Shared), REPLICATED);
        ensure!(
            binding.version == 1
                && binding.cluster == cluster
                && binding.member == member
                && binding.s3 == s3,
            "object store binding differs from the data directory"
        );
        return Ok(binding);
    }
    // Local objects without a binding come from replicated state mode.
    ensure!(!dir.join("objects").exists(), REPLICATED);
    let binding = Binding {
        version: 1,
        cluster: cluster.to_owned(),
        member,
        owner: uuid::Uuid::new_v4().to_string(),
        s3,
        mode: Some(Mode::Shared),
        store_id: None,
    };
    std::fs::create_dir_all(dir)?;
    let temporary = dir.join("object-store.json.pending");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(&serde_json::to_vec(&binding)?)?;
    file.sync_all()?;
    std::fs::rename(temporary, path)?;
    File::open(dir)?.sync_all()?;
    Ok(binding)
}

async fn claim(store: &dyn ObjectStore, prefix: &str, name: &str, binding: &Binding) -> Result<()> {
    // The remote claim comes before the cluster claim, so it never holds the store ID.
    let binding = &Binding {
        store_id: None,
        ..binding.clone()
    };
    let path = format!("{prefix}/{name}").into();
    let data = serde_json::to_vec(binding)?;
    match store
        .put_opts(&path, data.into(), PutMode::Create.into())
        .await
    {
        Ok(_) => Ok(()),
        Err(slatedb::object_store::Error::AlreadyExists { .. }) => {
            let existing = store.get(&path).await?.bytes().await?;
            let owner: Binding = serde_json::from_slice(&existing)?;
            ensure!(
                owner == *binding,
                "S3 namespace belongs to another data directory"
            );
            Ok(())
        }
        Err(error) => Err(error).context("cannot claim S3 namespace"),
    }
}

/// The in-memory store of the test member in `dir`. A restart in the same directory opens the
/// same store.
#[cfg(test)]
pub(crate) fn test_store(dir: &Path) -> Arc<dyn ObjectStore> {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};
    static STORES: LazyLock<Mutex<HashMap<std::path::PathBuf, Arc<dyn ObjectStore>>>> =
        LazyLock::new(Mutex::default);
    let mut stores = STORES.lock().unwrap();
    let store = stores.entry(dir.to_owned()).or_insert_with(|| {
        Arc::new(slatedb::object_store::memory::InMemory::new()) as Arc<dyn ObjectStore>
    });
    store.clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use slatedb::object_store::memory::InMemory;

    fn s3() -> S3 {
        S3 {
            bucket: "test-bucket".into(),
            region: "us-east-1".into(),
            endpoint: Some("http://127.0.0.1:9000".into()),
            prefix: "tests".into(),
            allow_http: true,
        }
    }

    /// The client keeps at most `Pool::max_idle` idle connections, each for `Pool::idle_timeout`.
    #[test]
    fn the_client_pool_is_bounded() {
        use slatedb::object_store::aws::AmazonS3ConfigKey;
        use slatedb::object_store::ClientConfigKey;
        let pool = |b: &AmazonS3Builder| {
            let get = |k| b.get_config_value(&AmazonS3ConfigKey::Client(k)).unwrap();
            (
                get(ClientConfigKey::PoolMaxIdlePerHost),
                get(ClientConfigKey::PoolIdleTimeout),
            )
        };
        let default = s3().builder(Pool::default()).unwrap();
        assert_eq!(pool(&default), ("32".into(), "20s".into()));
        let set = s3()
            .builder(Pool {
                max_idle: 4,
                idle_timeout: Duration::from_secs(5),
            })
            .unwrap();
        assert_eq!(pool(&set), ("4".into(), "5s".into()));
        s3().store().unwrap();
    }

    #[tokio::test]
    async fn namespace_claim_survives_restart_and_rejects_another_owner() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let store = InMemory::new();
        let config = s3();
        let prefix = config.member_prefix("cluster", 1);
        let binding = bind(first.path(), "cluster", 1, Some(config.clone())).unwrap();
        claim(&store, &prefix, BINDING, &binding).await.unwrap();
        let restarted = bind(first.path(), "cluster", 1, Some(config.clone())).unwrap();
        assert_eq!(restarted, binding);
        claim(&store, &prefix, BINDING, &restarted).await.unwrap();
        let other = bind(second.path(), "cluster", 1, Some(config)).unwrap();
        assert!(claim(&store, &prefix, BINDING, &other).await.is_err());
        claim(&store, "different-prefix", BINDING, &other)
            .await
            .unwrap();
    }

    #[test]
    fn binding_rejects_backend_identity_and_namespace_changes() {
        let dir = tempfile::tempdir().unwrap();
        bind(dir.path(), "cluster", 1, Some(s3())).unwrap();
        assert!(bind(dir.path(), "cluster", 1, None).is_err());
        assert!(bind(dir.path(), "other-cluster", 1, Some(s3())).is_err());
        assert!(bind(dir.path(), "cluster", 2, Some(s3())).is_err());
        let mut changed = s3();
        changed.bucket = "other-bucket".into();
        assert!(bind(dir.path(), "cluster", 1, Some(changed)).is_err());
        // A data directory of replicated state mode gets one short refusal.
        let old = tempfile::tempdir().unwrap();
        std::fs::create_dir(old.path().join("objects")).unwrap();
        let error = bind(old.path(), "cluster", 1, Some(s3())).unwrap_err();
        assert_eq!(error.to_string(), REPLICATED);
        let replicated = tempfile::tempdir().unwrap();
        let mut binding = serde_json::to_value(read_binding(dir.path()).unwrap()).unwrap();
        binding.as_object_mut().unwrap().remove("mode");
        let path = replicated.path().join("object-store.json");
        std::fs::write(path, serde_json::to_vec(&binding).unwrap()).unwrap();
        let error = bind(replicated.path(), "cluster", 1, Some(s3())).unwrap_err();
        assert_eq!(error.to_string(), REPLICATED);
    }

    /// Run the claims of a start. Each member keeps one data directory under `dirs`.
    async fn start(store: &InMemory, dirs: &Path, member: u64, voters: &[u64]) -> Result<()> {
        let config = s3();
        let dir = dirs.join(member.to_string());
        let binding = bind(&dir, "cluster", member, Some(config.clone())).unwrap();
        let root = config.cluster_prefix("cluster");
        let prefix = config.member_prefix("cluster", member);
        let request = cluster_claim::Request {
            quota: 0,
            voters,
            join: false,
        };
        claim_shared(store, &root, &prefix, "cluster", &binding, request)
            .await
            .map(drop)
    }

    #[tokio::test]
    async fn one_cluster_namespace_has_one_set_of_initial_voters() {
        // Concurrent first starts with other voters: exactly one wins.
        let store = InMemory::new();
        let dirs = tempfile::tempdir().unwrap();
        let (a, b) = tokio::join!(
            start(&store, dirs.path(), 1, &[1]),
            start(&store, dirs.path(), 2, &[2])
        );
        assert_eq!(u8::from(a.is_ok()) + u8::from(b.is_ok()), 1, "{a:?} {b:?}");
        // The winner restarts. The loser keeps failing.
        let (winner, loser) = if a.is_ok() { (1, 2) } else { (2, 1) };
        start(&store, dirs.path(), winner, &[winner]).await.unwrap();
        assert!(start(&store, dirs.path(), loser, &[loser]).await.is_err());
        // A failed join writes nothing, so a bootstrap still succeeds.
        let dirs = tempfile::tempdir().unwrap();
        let store = InMemory::new();
        let config = s3();
        let binding = bind(&dirs.path().join("4"), "cluster", 4, Some(config.clone())).unwrap();
        let joining = cluster_claim::Request {
            quota: 0,
            voters: &[],
            join: true,
        };
        let root = config.cluster_prefix("cluster");
        let prefix = config.member_prefix("cluster", 4);
        assert!(
            claim_shared(&store, &root, &prefix, "cluster", &binding, joining)
                .await
                .is_err()
        );
        assert!(store.list(None).next().await.is_none());
        start(&store, dirs.path(), 1, &[1]).await.unwrap();
        // A shared cluster accepts its bootstrap voters in any order.
        let dirs = tempfile::tempdir().unwrap();
        let store = InMemory::new();
        start(&store, dirs.path(), 1, &[1, 2]).await.unwrap();
        start(&store, dirs.path(), 2, &[2, 1]).await.unwrap();
    }

    /// A member without a data directory that bootstraps other voters over a cluster is refused
    /// before it claims its member namespace: the refused start writes nothing.
    #[tokio::test]
    async fn a_bootstrap_over_another_cluster_writes_nothing() {
        let store = InMemory::new();
        let dirs = tempfile::tempdir().unwrap();
        start(&store, dirs.path(), 1, &[1]).await.unwrap();
        let before: Vec<_> = store
            .list(None)
            .map(|o| o.unwrap().location)
            .collect()
            .await;
        let error = start(&store, dirs.path(), 2, &[2]).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("other initial voters [1], not [2]"),
            "{error:#}"
        );
        let after: Vec<_> = store
            .list(None)
            .map(|o| o.unwrap().location)
            .collect()
            .await;
        assert_eq!(after, before);
    }

    #[test]
    fn namespace_isolates_members_and_untrusted_cluster_names() {
        let config = s3();
        assert_ne!(config.member_prefix("a", 1), config.member_prefix("a", 2));
        assert_ne!(config.member_prefix("a", 1), config.member_prefix("b", 1));
        assert!(!config.member_prefix("../../secret", 1).contains(".."));
        for endpoint in [
            "http://host",
            "https://user:secret@host",
            "https://host/path",
            "https://host?token=secret",
            "https://host#fragment",
        ] {
            let mut config = s3();
            config.allow_http = false;
            config.endpoint = Some(endpoint.into());
            assert!(config.validate().is_err());
        }
        for prefix in ["", "/absolute", "a//b", "a/../b", "a/./b", "a%2fb"] {
            let mut config = s3();
            config.prefix = prefix.into();
            assert!(config.validate().is_err());
        }
    }
}
