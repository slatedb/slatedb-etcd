#[cfg(feature = "write-profile")]
#[global_allocator]
static ALLOCATOR: slatedb_etcd::write_profile::StageAllocator =
    slatedb_etcd::write_profile::StageAllocator;

// The write profiler counts allocations through its own wrapper, so it keeps the system allocator.
#[cfg(all(
    feature = "jemalloc",
    not(feature = "write-profile"),
    target_os = "linux",
    target_env = "gnu"
))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(
    feature = "jemalloc",
    not(feature = "write-profile"),
    target_os = "linux",
    target_env = "gnu"
))]
mod malloc_conf {
    /// A C string pointer that jemalloc reads before `main`.
    #[repr(transparent)]
    struct Conf(*const std::ffi::c_char);

    // SAFETY: the pointer refers to an immutable static C string.
    unsafe impl Sync for Conf {}

    /// Default jemalloc options. `_RJEM_MALLOC_CONF` still overrides them at startup.
    ///
    /// jemalloc keeps freed dirty pages for 10 s by default. Memtable flushes and compactions
    /// free hundreds of MiB at once, so RSS stayed near the earlier peak for 10 s.
    ///
    /// Without a background thread, jemalloc purges an arena only when that arena allocates.
    /// Arenas that went idle after a flush kept their dirty pages: in put-c256, jemalloc held
    /// 100 MiB of resident pages above its active pages several seconds after the load ended.
    /// Background threads purge on a timer, and dirty pages return after 200 ms.
    /// Muzzy decay keeps the jemalloc 5.3 default of 0.
    #[export_name = "_rjem_malloc_conf"]
    static CONF: Conf =
        Conf(c"background_thread:true,dirty_decay_ms:200,muzzy_decay_ms:0".as_ptr());
}

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{ensure, Context, Result};
use clap::Parser;
use slatedb_etcd::node::{LogMemory, RaftTiming};
use slatedb_etcd::server::{Server, ServerConfig};

static LONG_VERSION: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "{}\netcd API version: {}",
        env!("CARGO_PKG_VERSION"),
        slatedb_etcd::ETCD_API_VERSION
    )
});

#[derive(Parser)]
#[group(id = "ServerArgs")]
#[command(version, long_version = LONG_VERSION.as_str(),
          about = "Experimental etcd v3 service with Raft and SlateDB")]
struct Args {
    /// Async worker count. Log writes use a separate thread.
    /// The default is the CPU count that the process may use (affinity mask and cgroup quota).
    #[arg(long)]
    runtime_workers: Option<std::num::NonZeroUsize>,
    /// Persistent member ID. Keep it with its data directory.
    #[arg(long, value_parser = parse_member_id)]
    id: u64,
    /// Human-readable member name in member lists, as etcd's flag. The default is `node-<ID>`.
    #[arg(long)]
    name: Option<String>,
    #[command(flatten)]
    object_store: slatedb_etcd::object::Args,
    /// Client listener address. Remote listeners require --allow-remote.
    #[arg(long)]
    listen: SocketAddr,
    /// Allow remote hosts with separate client and peer listeners and mutual TLS.
    #[arg(long)]
    allow_remote: bool,
    /// Separate peer listener address. Required when TLS is enabled.
    #[arg(long)]
    peer_listen: Option<SocketAddr>,
    /// Comma-separated HTTP or HTTPS listeners for Prometheus scrapes.
    #[arg(long, value_delimiter = ',')]
    listen_metrics_urls: Vec<String>,
    /// Select extensive to measure gRPC handling duration by method.
    #[arg(long, value_enum, default_value = "basic")]
    metrics: slatedb_etcd::server::MetricsLevel,
    /// Advertised client URL. Repeat as --client-peer ID=URL.
    #[arg(long = "client-peer")]
    client_peers: Vec<String>,
    /// Generate a self-signed client listener certificate.
    #[arg(long)]
    auto_tls: bool,
    /// Generate a self-signed peer listener certificate.
    #[arg(long)]
    peer_auto_tls: bool,
    /// Validity of generated certificates in years.
    #[arg(long, default_value = "1")]
    self_signed_cert_validity: std::num::NonZeroU32,
    /// Client listener certificate chain in PEM format.
    #[arg(long)]
    cert_file: Option<PathBuf>,
    /// Client listener private key in PEM format.
    #[arg(long)]
    key_file: Option<PathBuf>,
    /// Trusted CA certificates for client authentication.
    #[arg(long)]
    trusted_ca_file: Option<PathBuf>,
    /// Require verified client certificates.
    #[arg(long)]
    client_cert_auth: bool,
    /// Peer certificate chain for incoming and outgoing connections.
    #[arg(long)]
    peer_cert_file: Option<PathBuf>,
    /// Peer private key in PEM format.
    #[arg(long)]
    peer_key_file: Option<PathBuf>,
    /// Trusted peer CA certificates. Peer TLS requires mutual authentication.
    #[arg(long)]
    peer_trusted_ca_file: Option<PathBuf>,
    /// Comma-separated CNs that peer certificates must have, for incoming and outgoing peer
    /// connections. The CN is the last CN attribute, as in etcd. A repeated flag replaces the
    /// list, as in etcd.
    #[arg(long)]
    peer_cert_allowed_cn: Vec<String>,
    /// Repeat as --peer 1=127.0.0.1:7001. Include this node.
    #[arg(long = "peer", required = true)]
    peers: Vec<String>,
    /// Data directory for this member's Raft log and its binding to the object store.
    #[arg(long)]
    dir: PathBuf,
    /// Shared cluster identity. Preserve it when restarting existing data.
    #[arg(long, default_value = "slatedb-raft-poc")]
    cluster_id: String,
    /// Zero disables automatic snapshots. The checkpoint endpoint remains available.
    #[arg(long, default_value_t = 10_000)]
    snapshot_every: u64,
    /// Interval between idle Watch progress responses. Positive values have a 100 ms minimum.
    #[arg(long, alias = "experimental-watch-progress-notify-interval", default_value = "10s",
          value_parser = humantime::parse_duration)]
    watch_progress_notify_interval: std::time::Duration,
    /// Automatic snapshots also wait for this many appended log bytes. Zero uses only the entry interval.
    #[arg(long, default_value_t = slatedb_etcd::node::DEFAULT_SNAPSHOT_MIN_BYTES)]
    snapshot_min_bytes: u64,
    /// Shared mode: flush and publish a checkpoint when the oldest unflushed write is this old.
    #[arg(long, default_value = "10s", value_parser = humantime::parse_duration)]
    view_max_age: std::time::Duration,
    /// Shared mode: a read fails with a retryable error when its view is older than this.
    #[arg(long, default_value = "5m", value_parser = humantime::parse_duration)]
    view_pin_max: std::time::Duration,
    /// Shared mode: hold new client writes above this overlay size, in bytes, for up to 5 s.
    /// Apply waits above twice this size.
    #[arg(long, default_value_t = slatedb_etcd::server::DEFAULT_OVERLAY_MAX_BYTES)]
    overlay_max_bytes: u64,
    /// Shared mode: `fenced` deletes unpinned old view checkpoints, with a known race against a
    /// new leader. `off` keeps every view checkpoint, so storage grows without a bound.
    #[arg(long, value_enum, default_value = "fenced")]
    view_retention: slatedb_etcd::state::ViewRetention,
    /// Serve the trusted /debug fault controls. Test clusters only; off by default.
    #[arg(long)]
    enable_fault_controls: bool,
    /// Size of one Raft log file. Truncation frees disk space one whole file at a time.
    #[arg(long, default_value_t = slatedb_etcd::storage::DEFAULT_LOG_FILE_BYTES)]
    log_file_bytes: u64,
    /// Time (in milliseconds) of a heartbeat interval. It is also the Raft tick.
    #[arg(long, default_value_t = slatedb_etcd::node::DEFAULT_HEARTBEAT_MS)]
    heartbeat_interval: u64,
    /// Time (in milliseconds) for an election to timeout. At least five heartbeat intervals.
    #[arg(long, default_value_t = slatedb_etcd::node::DEFAULT_ELECTION_MS)]
    election_timeout: u64,
    /// Advance the election timer at start once more than one peer is active, as etcd's flag.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    initial_election_tick_advance: bool,
    /// Log entry cache budget in bytes.
    #[arg(long, default_value_t = 8 * 1024 * 1024)]
    log_cache_bytes: usize,
    /// State cache budget for SST data blocks, in bytes.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    state_block_cache_bytes: u64,
    /// State cache budget for SST indexes, filters, and stats, in bytes. Default: 1/16 of the
    /// memory limit (the container's cgroup limit, else the host memory), between 64 MiB and 4 GiB.
    #[arg(long)]
    state_meta_cache_bytes: Option<u64>,
    /// Budget for SST parts cached on local disk under `sst-cache`, in bytes. New SSTs go to the
    /// cache when they are written. Zero disables the disk cache.
    #[arg(long, default_value_t = 8 * 1024 * 1024 * 1024)]
    state_disk_cache_bytes: u64,
    /// Directory for the SST disk cache, which uses its `sst-cache` subdirectory. The default is
    /// the data directory. Another filesystem keeps cache writes away from the Raft log syncs.
    #[arg(long)]
    state_disk_cache_dir: Option<PathBuf>,
    /// Logical quota in bytes. Zero selects 2 GiB. A negative value disables the quota.
    #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
    quota_backend_bytes: i64,
    /// The largest proposal of a client request, as etcd's flag.
    #[arg(long, default_value_t = slatedb_etcd::node::DEFAULT_MAX_REQUEST_BYTES)]
    max_request_bytes: usize,
    /// Quota usage fraction that sets the early-warning gauge and log. Zero disables it.
    #[arg(long, default_value_t = slatedb_etcd::server::DEFAULT_QUOTA_WARNING_FRACTION)]
    quota_warning_fraction: f64,
    /// Automatic compaction mode: periodic keeps a duration, revision keeps a revision count.
    #[arg(long, value_enum, default_value = "periodic")]
    auto_compaction_mode: slatedb_etcd::compactor::Mode,
    /// Automatic compaction retention. Zero disables it. Periodic mode reads an integer as
    /// hours, or a duration such as 30m. Revision mode reads a revision count.
    #[arg(long, default_value = "0")]
    auto_compaction_retention: String,
    /// Token mode: simple, or jwt with RS256 public-key and private-key paths.
    #[arg(long, default_value = "simple")]
    auth_token: String,
    /// The seconds that a simple token stays good after its last use.
    #[arg(long, default_value_t = slatedb_etcd::auth::DEFAULT_SIMPLE_TOKEN_TTL)]
    auth_token_ttl: u64,
    /// Reject member changes that would violate the quorum health checks.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    strict_reconfig_check: bool,
    /// The most learners that the membership can hold, as etcd's flag. The leader's value applies.
    #[arg(long, default_value_t = slatedb_etcd::cluster::DEFAULT_MAX_LEARNERS)]
    max_learners: u32,
    /// Run as a read replica: a learner that serves reads and Watch and is never promoted. It
    /// fails the leader's write probe, so `member promote` refuses it.
    #[arg(long)]
    replica: bool,
    /// Join after MemberAdd, with a new directory and the assigned member ID.
    #[arg(long)]
    join: bool,
    /// Restore a native snapshot into a new data directory.
    #[arg(long, conflicts_with = "join")]
    restore_snapshot: Option<PathBuf>,
    /// The restored cluster replaces one whose last writes can be lost: raise the revision by
    /// this much, compact through it, and drop all leases and the keys that have one.
    #[arg(long, requires = "restore_snapshot")]
    recovery_bump_revision: Option<i64>,
    /// Leave out the keys with this prefix in a recovery. Repeat it for more prefixes.
    #[arg(long, requires = "recovery_bump_revision")]
    recovery_drop_prefix: Vec<String>,
    /// Pending log entry budget in bytes, including unapplied entries.
    #[arg(long, default_value_t = 32 * 1024 * 1024)]
    log_pending_bytes: usize,
    /// Asynchronous log read result budget in bytes.
    #[arg(long, default_value_t = 16 * 1024 * 1024)]
    log_read_bytes: usize,
    /// Compressed log term metadata budget in bytes.
    #[arg(long, default_value_t = 1024 * 1024)]
    log_term_bytes: usize,
}

/// Print the Raft snapshot record of a stopped member and the view checkpoint that it names.
#[derive(Parser)]
#[command(name = "slatedb-etcd shared-status")]
struct StatusArgs {
    /// Data directory of the stopped member.
    #[arg(long)]
    dir: PathBuf,
}

/// Write the newest checkpoint of a cluster from the object store to a native snapshot file.
///
/// It needs no member, so it works after all members lost their data directories. It changes
/// nothing in the object store.
#[derive(Parser)]
#[command(name = "slatedb-etcd export")]
struct ExportArgs {
    #[command(flatten)]
    object: slatedb_etcd::object::Args,
    /// Cluster identity of the cluster to export.
    #[arg(long)]
    cluster_id: String,
    /// The new file for the snapshot. An existing file stays, and the command fails.
    #[arg(long)]
    output: PathBuf,
}

/// Mark a cluster as replaced for good, so that none of its members leads again.
///
/// A running member sees the mark within 10 s. Wait 30 s before you take the last backup. The
/// members still answer a snapshot request. Stop them after it.
#[derive(Parser)]
#[command(name = "slatedb-etcd retire")]
struct RetireArgs {
    #[command(flatten)]
    object: slatedb_etcd::object::Args,
    /// Cluster identity of the cluster that must not serve again.
    #[arg(long)]
    cluster_id: String,
}

fn main() -> Result<()> {
    let command = std::env::args_os().nth(1);
    match command.as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("shared-status") => {
            let args = StatusArgs::parse_from(std::env::args_os().skip(1));
            let record = slatedb_etcd::status::member_record(&args.dir)?;
            println!("{}", serde_json::to_string_pretty(&record)?);
            return Ok(());
        }
        Some("export") => {
            return export(ExportArgs::parse_from(std::env::args_os().skip(1)));
        }
        Some("retire") => {
            return retire(RetireArgs::parse_from(std::env::args_os().skip(1)));
        }
        _ => {}
    }
    let args = Args::parse();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.runtime_workers.unwrap_or_else(default_workers).get())
        .enable_all()
        .build()?
        .block_on(run(args))
}

fn export(args: ExportArgs) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let store = s3(args.object)?;
    let export = slatedb_etcd::state::export::export(&store, &args.cluster_id, &args.output);
    let exported = command_runtime()?.block_on(export)?;
    println!("{}", serde_json::to_string_pretty(&exported)?);
    Ok(())
}

fn retire(args: RetireArgs) -> Result<()> {
    let store = s3(args.object)?;
    let retire = slatedb_etcd::object::retired::retire(&store, &args.cluster_id);
    if command_runtime()?.block_on(retire)? {
        println!("The cluster is retired. Wait 30 s before you take its last backup.");
    } else {
        println!("The cluster was retired before.");
    }
    Ok(())
}

/// The object store of a command that starts no member.
fn s3(args: slatedb_etcd::object::Args) -> Result<slatedb_etcd::object::S3> {
    let slatedb_etcd::object::Config::S3(store) = args.config()? else {
        anyhow::bail!("this command needs an S3 store");
    };
    Ok(store)
}

fn command_runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}

/// Linux derives this from `sched_getaffinity` and the cgroup CPU quota. Two remains the fallback.
fn default_workers() -> std::num::NonZeroUsize {
    std::thread::available_parallelism().unwrap_or(std::num::NonZeroUsize::new(2).unwrap())
}

async fn run(args: Args) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let config = ServerConfig {
        id: args.id,
        name: args.name,
        cluster_id: args.cluster_id,
        dir: args.dir,
        listen: args.listen,
        peer_listen: args.peer_listen,
        listen_metrics_urls: args.listen_metrics_urls,
        metrics: args.metrics,
        peers: parse_peers("--peer", args.peers)?,
        client_peers: parse_peers("--client-peer", args.client_peers)?,
        allow_remote: args.allow_remote,
        allow_insecure_remote: false,
        client_tls: slatedb_etcd::tls::Options {
            auto_tls: args.auto_tls.then_some(args.self_signed_cert_validity),
            cert: args.cert_file,
            key: args.key_file,
            ca: args.trusted_ca_file,
            client_auth: args.client_cert_auth,
            // etcd has no client flag. Its configuration file sets `allowed-cn`.
            allowed_cns: Vec::new(),
        },
        peer_tls: slatedb_etcd::tls::Options {
            client_auth: args.peer_cert_file.is_some(),
            auto_tls: args.peer_auto_tls.then_some(args.self_signed_cert_validity),
            cert: args.peer_cert_file,
            key: args.peer_key_file,
            ca: args.peer_trusted_ca_file,
            allowed_cns: last_list(args.peer_cert_allowed_cn),
        },
        object_store: args.object_store.config()?,
        snapshot_every: args.snapshot_every,
        watch_progress_notify_interval: args.watch_progress_notify_interval,
        snapshot_min_bytes: args.snapshot_min_bytes,
        log_file_bytes: args.log_file_bytes,
        log_memory: LogMemory {
            cache_bytes: args.log_cache_bytes,
            pending_bytes: args.log_pending_bytes,
            read_bytes: args.log_read_bytes,
            term_bytes: args.log_term_bytes,
        },
        state_cache: slatedb_etcd::state::StateCache {
            block_bytes: args.state_block_cache_bytes,
            meta_bytes: args
                .state_meta_cache_bytes
                .unwrap_or_else(slatedb_etcd::state::auto_meta_cache_bytes),
            disk_bytes: args.state_disk_cache_bytes,
        },
        state_disk_cache_dir: args.state_disk_cache_dir,
        quota_bytes: args.quota_backend_bytes,
        max_request_bytes: args.max_request_bytes,
        quota_warning_fraction: args.quota_warning_fraction,
        auto_compaction: slatedb_etcd::compactor::Retention::parse(
            args.auto_compaction_mode,
            &args.auto_compaction_retention,
        )?,
        auth_token: args.auth_token,
        auth_token_ttl: args.auth_token_ttl,
        strict_reconfiguration: args.strict_reconfig_check,
        max_learners: args.max_learners,
        replica: args.replica,
        join: args.join,
        restore_snapshot: args.restore_snapshot,
        recovery: args.recovery_bump_revision.map(|bump_revision| {
            slatedb_etcd::state::recovery::Recovery {
                bump_revision,
                drop_prefixes: args
                    .recovery_drop_prefix
                    .into_iter()
                    .map(String::into_bytes)
                    .collect(),
            }
        }),
        view_max_age: args.view_max_age,
        view_pin_max: args.view_pin_max,
        overlay_max_bytes: args.overlay_max_bytes,
        view_retention: args.view_retention,
        fault_controls: args.enable_fault_controls,
        raft_timing: RaftTiming::new(args.heartbeat_interval, args.election_timeout)?,
        initial_election_tick_advance: args.initial_election_tick_advance,
        host_services: Default::default(),
        // The CLI builds a runtime for the member alone.
        runtime: None,
    };
    let meta_cache_bytes = config.state_cache.meta_bytes;
    let mut server = Server::start(config).await?;
    tracing::info!(
        node = args.id,
        listen = %server.client_addr(),
        meta_cache_bytes,
        "Node started"
    );
    tokio::select! {
        result = server.wait() => result,
        result = tokio::signal::ctrl_c() => {
            result?;
            server.shutdown().await
        },
    }
}

fn parse_member_id(value: &str) -> std::result::Result<u64, String> {
    let hex = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"));
    let parsed = match hex {
        Some(digits) if !digits.starts_with('+') => u64::from_str_radix(digits, 16),
        _ => value.parse::<u64>(),
    };
    let id = parsed.map_err(|_| {
        format!("invalid member ID '{value}': expected decimal or 0x-prefixed hexadecimal")
    })?;
    if id == 0 {
        return Err(format!("member ID '{value}' must be nonzero"));
    }
    Ok(id)
}

fn parse_peers(flag: &str, peers: Vec<String>) -> Result<BTreeMap<u64, String>> {
    let mut result = BTreeMap::new();
    for peer in peers {
        let (id_text, address) = peer
            .split_once('=')
            .with_context(|| format!("{flag} value '{peer}' must be ID=URL"))?;
        let id = parse_member_id(id_text)
            .map_err(|error| anyhow::anyhow!("{flag} value '{peer}': {error}"))?;
        ensure!(
            result.insert(id, address.to_owned()).is_none(),
            "duplicate member ID '{id_text}' in {flag} (value '{peer}')"
        );
    }
    Ok(result)
}

/// The list of the last occurrence of a comma-separated flag. etcd's `StringsValue` splits each
/// occurrence and keeps the last (pkg/flags/strings.go).
fn last_list(occurrences: Vec<String>) -> Vec<String> {
    occurrences
        .last()
        .map(|list| list.split(',').map(str::to_owned).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::{last_list, parse_member_id, parse_peers, Args};

    #[test]
    fn a_repeated_peer_cert_allowed_cn_replaces_the_list() {
        let parse = |flags: &[&str]| {
            let mut args = vec![
                "slatedb-etcd",
                "--id",
                "1",
                "--listen",
                "127.0.0.1:7001",
                "--peer",
                "1=127.0.0.1:7001",
                "--dir",
                "data",
            ];
            for flag in flags {
                args.extend(["--peer-cert-allowed-cn", flag]);
            }
            last_list(Args::try_parse_from(args).unwrap().peer_cert_allowed_cn)
        };
        assert_eq!(parse(&[]), Vec::<String>::new());
        assert_eq!(parse(&["a,b"]), ["a", "b"]);
        assert_eq!(parse(&["a,b", "c"]), ["c"]);
        // etcd's strings.Split keeps empty names.
        assert_eq!(parse(&["a,,b"]), ["a", "", "b"]);
    }

    #[test]
    fn the_id_flag_accepts_a_hexadecimal_id() {
        let parse = |id: &str| {
            Args::try_parse_from([
                "slatedb-etcd",
                "--id",
                id,
                "--listen",
                "127.0.0.1:7001",
                "--peer",
                "16=127.0.0.1:7001",
                "--dir",
                "data",
            ])
        };
        assert_eq!(parse("0x10").unwrap().id, 16);
        assert!(parse("0").is_err());
        assert!(parse("ff").is_err());
    }

    #[test]
    fn member_ids_accept_decimal_and_prefixed_hexadecimal() {
        assert_eq!(parse_member_id("16").unwrap(), 16);
        assert_eq!(parse_member_id("+16").unwrap(), 16);
        assert_eq!(parse_member_id("0x10").unwrap(), 16);
        assert_eq!(parse_member_id("0X10").unwrap(), 16);
    }

    #[test]
    fn member_ids_accept_the_full_nonzero_u64_range() {
        for value in ["1", "0x01"] {
            assert_eq!(parse_member_id(value).unwrap(), 1);
        }
        for value in ["18446744073709551615", "0XffffFFFFffffFFFF"] {
            assert_eq!(parse_member_id(value).unwrap(), u64::MAX);
        }
        for value in ["0x0", "18446744073709551616", "0x10000000000000000"] {
            assert!(parse_member_id(value).is_err(), "{value}");
        }
    }

    #[test]
    fn hexadecimal_member_ids_require_digits_after_the_prefix() {
        for value in ["0x", "0x+10", "0X-1", "0x 1", "0xg"] {
            assert!(parse_member_id(value).is_err(), "{value}");
        }
    }

    #[test]
    fn member_ids_reject_zero_and_unprefixed_hexadecimal() {
        assert!(parse_member_id("0").unwrap_err().contains("nonzero"));
        assert!(parse_member_id("deadbeef")
            .unwrap_err()
            .contains("0x-prefixed"));
    }

    #[test]
    fn peer_maps_accept_hexadecimal_ids() {
        let peers = parse_peers(
            "--peer",
            vec![
                "1=127.0.0.1:7001".to_owned(),
                "0x10=127.0.0.1:7016".to_owned(),
            ],
        )
        .unwrap();
        assert_eq!(peers.get(&1).map(String::as_str), Some("127.0.0.1:7001"));
        assert_eq!(peers.get(&16).map(String::as_str), Some("127.0.0.1:7016"));
    }

    #[test]
    fn peer_errors_name_the_flag_and_bad_value() {
        let error = parse_peers("--peer", vec!["x=127.0.0.1:1".to_owned()])
            .unwrap_err()
            .to_string();
        assert!(error.contains("--peer"));
        assert!(error.contains("x"));
    }

    #[test]
    fn duplicate_peer_ids_name_the_flag_and_second_value() {
        let error = parse_peers(
            "--client-peer",
            vec![
                "16=http://127.0.0.1:7016".to_owned(),
                "0x10=http://127.0.0.1:8016".to_owned(),
            ],
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("--client-peer"));
        assert!(error.contains("0x10"));
    }
}
