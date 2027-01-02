# Server configuration

Run `target/release/slatedb-etcd --help` for the parser's current options.
Arguments use bytes unless a table states otherwise. Listeners and initial peers use loopback IPs
by default. `--allow-remote` permits remote IPs and DNS names with separate mutual TLS listeners.

## Identity and listeners

Use decimal member IDs or prefix hexadecimal IDs with `0x` or `0X`.
etcdctl prints member IDs in hexadecimal, so `--id 0x<ID>` accepts its output unchanged.
For `--id`, `--peer`, and `--client-peer`, `16` and `0x10` select the same member.
The valid range is 1 through 18446744073709551615.

| Flag | Meaning and default |
| --- | --- |
| `--id` | Required nonzero member ID. Keep it with its existing data directory. |
| `--name` | Member name in member lists, as in etcd; default `node-<ID>`. |
| `--listen` | Required client IP and port. |
| `--allow-remote` | Permit remote addresses with mutual client and peer TLS. |
| `--peer` | Required, repeatable `ID=IP:PORT` or `ID=URL`. Include the local member. |
| `--dir` | Required directory for the Raft log and the object store binding. |
| `--cluster-id` | Shared cluster identity; default `slatedb-raft-poc`. |
| `--peer-listen` | Separate peer bind address. TLS requires this flag. |
| `--client-peer` | Repeatable `ID=URL` client address; `--peer-listen` needs each initial member. |
| `--join` | Join an existing cluster after MemberAdd. Start with a new directory. |
| `--restore-snapshot` | Restore a native backup into a new directory; conflicts with `--join`. |
| `--recovery-bump-revision` | Raise the revision by this much in a [recovery]. |
| `--recovery-drop-prefix` | Leave out the keys with this prefix in a [recovery]. |
| `--strict-reconfig-check` | `true` by default. Requires an explicit `true` or `false` value. |
| `--max-learners` | Most learners in the membership; 1 by default, as in etcd. |
| `--replica` | Run as a learner that is never promoted: a [read replica][read-replicas]. |
| `--enable-fault-controls` | Serve the `/debug` fault controls. Off by default; tests only. |

Without a separate peer listener, the plaintext port also serves trusted diagnostic controls.
With separate listeners, the client port exposes gRPC and the peer port carries internal traffic.
Keep the original bootstrap arguments when restarting an existing directory.
The recovered member store controls the current voters and transport addresses.

## TLS and Auth

| Flag | Meaning |
| --- | --- |
| `--cert-file` | Client listener's PEM certificate chain. Requires `--key-file`. |
| `--key-file` | Client listener's PEM private key. |
| `--trusted-ca-file` | Client CA roots. Used with client certificate authentication. |
| `--client-cert-auth` | Require verified client certificates; disabled by default. |
| `--peer-cert-file` | Peer certificate chain, also used for outgoing peer identity. |
| `--peer-key-file` | Peer private key. |
| `--peer-trusted-ca-file` | Peer CA roots for mutual TLS with explicit certificates. |
| `--peer-cert-allowed-cn` | Comma-separated CNs allowed for peer certificates in both directions. |
| `--auto-tls` | Generate a self-signed certificate for the client listener. |
| `--peer-auto-tls` | Generate a self-signed certificate for the peer listener. |
| `--self-signed-cert-validity` | Set certificate validity in years. The default is one year. |
| `--auth-token` | `simple` by default; also accepts the RS256 configuration below. |
| `--auth-token-ttl` | Seconds a simple token stays good after its last use. Default: 300. |

`--peer-cert-allowed-cn` follows etcd. The peer listener refuses a client certificate with another
CN. Outgoing peer connections refuse such a server certificate, after the host name check. The CN
is the last CN attribute of the subject, as in Go. etcd has no client listener flag; an embedding
host sets `client_tls.allowed_cns`. Unlike etcd, an allowed CN list without client certificate
authentication is an error, not ignored. Client and peer certificates whose issuer or subject
names Go 1.25 cannot decode fail verification, as in Go PD, with or without a list.

AutoTLS stores each identity in `fixtures/client` or `fixtures/peer` under the data directory.
Restarts reuse the certificate and key. Explicit certificate and key files take precedence.
A client can trust its listener's `cert.pem`. Each automatic peer checks the certificate name,
validity, and signature. Each peer supplies its own trust anchor, so this mode provides encryption
without trusted cluster membership. Remote mode continues to require mutual TLS on both listeners.

```text
jwt,pub-key=/path/public.pem,priv-key=/path/private.pem,sign-method=RS256,ttl=300s
```

Auth starts disabled. Configure users and roles through the official Auth API before enabling it.
All members must use the same JWT key pair and token settings.
A simple token ends after `--auth-token-ttl` seconds without a use, or up to a fifth later. See
[administration](administration.md) for the Auth changes that end a token.
Certificate and key files reload while the member runs, like etcd. Unlike etcd, the trusted CA files
also reload. A new connection checks the files at most once per second and loads them again after a
change. Open connections keep their identity. A file that does not load keeps the previous version
and logs `cannot reload TLS files`; later checks retry it. New connections that start while a check
runs use the previous files, so the first peer connection after a rotation can fail once and retry.
Replace each file with a rename. To rotate the CA, first trust a bundle of the old and new CAs, then
switch the identities, then drop the old CA.
Keep client and peer trust roots separate. See [security](../SECURITY.md).

## Monitoring

Expose additional scrape listeners with `--listen-metrics-urls`.
The default `--metrics basic` counts gRPC calls and messages.
Select `--metrics extensive` to time calls by method.
See the [metrics guide](metrics.md) for listener security and per-member metric coverage.

## Runtime

`--runtime-workers` sets the async worker count. Zero is invalid. The default is the number of CPUs
that the process may use: the affinity mask and the cgroup CPU quota limit it, and two is the
fallback when that count is unavailable. Pin the process with `taskset` or set a cgroup quota to
reserve CPUs for other processes. Log I/O uses a separate thread. Embedded servers use the caller's
runtime. More workers can increase task handoffs. Measure the target workload before changing this
setting.

## Raft timing

| Flag | Meaning and default |
| --- | --- |
| `--heartbeat-interval` | Heartbeat interval in milliseconds, and the Raft tick; 100 by default. |
| `--election-timeout` | Election timeout in milliseconds; 1000 by default. |
| `--initial-election-tick-advance` | Advance the election timer at start; `true` by default. |

The flags follow etcd: both are positive, the election timeout is at least five heartbeat
intervals and at most 50 s, and the election timeout counts whole ticks, rounded down. Set the
heartbeat near the round-trip time between members and the election timeout to about ten
heartbeats.

Each member ticks Raft on a fixed schedule that starts at a random point within one tick. A late
tick does not move later ticks, and a member that stalls drops the ticks it missed, as with etcd's
Go ticker. Raft counts the election timeout in whole ticks. Two followers that tick at the same
instant and draw the same timeout campaign together and split the vote. The random start keeps
members that start together from ticking together.

The initial election tick advance follows etcd. A lone voter campaigns at once. A member of more
voters probes its peers for up to 5 s after its start. When more than one peer is active, it adds
the election timeout less two ticks to its election timer. Unlike etcd, the timer stops one tick
before the randomized timeout, so at least one tick remains. etcd can reach the timeout inside the
advance after normal ticks. The first campaign of a cluster that starts together then comes
after one or more ticks, not after a full timeout. A member that knows a leader, has started
an election, or joins with an empty directory does not advance. A probe marks a peer active only
for this advance, not for the reconfiguration health check. A restarted follower can hear from
a live leader in the remaining ticks. Pre-vote and check-quorum refuse its campaign if it does
not. Set `--initial-election-tick-advance=false` to wait for the full timeout, for example
when the leader heartbeats can arrive late. `/status` lists each advance in
`initial_election_tick_advances`.

Give every member the same values. The lease extension of a new leader must cover a renewal that
the old leader finished late, and each member derives both from its own flags. While members
differ, as during a rolling change, a KeepAlive answered by a slow old leader with a longer
election timeout can promise more TTL than a new leader grants.

The minimum lease TTL is etcd's: 1.5 election timeouts counted in whole ticks (the half tick is
dropped), times the heartbeat, then rounded up to whole seconds. It is never below two seconds;
etcd grants one second when its minimum is one. Leases stored with a shorter TTL, for example
under a shorter election timeout, renew for the minimum. A new leader extends each inherited
lease by one election timeout, as etcd does; a leader cancels a renewal that would finish more than
one election timeout after it asked for the renewal's ReadIndex proof. The writer handoff
aborts a transfer that Raft still holds after two election timeouts; see
[shared state](shared-state.md). ReadIndex retries stay on the 100 ms member tick.

## Watch progress

Use `--watch-progress-notify-interval` to set the interval for idle watches with progress enabled.
The default is 10 seconds. Zero selects the default. Positive values below 100 ms select 100 ms.
For example, use `--watch-progress-notify-interval=200ms` for the upstream client examples.

## Storage and log memory

| Flag | Default | Meaning |
| --- | ---: | --- |
| `--snapshot-every` | 10000 | Applied entries between checkpoint opportunities; zero disables it. |
| `--snapshot-min-bytes` | 67108864 | Log bytes needed before auto truncation; zero disables it. |
| `--log-file-bytes` | 67108864 | Log file size, at least 65536. Truncation frees whole files. |
| `--quota-backend-bytes` | 0 | Seeds the quota of a new cluster. Zero selects 2 GiB. |
| `--quota-warning-fraction` | 0.8 | Quota share that raises the early warning; zero disables it. |
| `--max-request-bytes` | 1572864 | Largest client write, as in etcd. See the note below. |
| `--auto-compaction-mode` | periodic | `periodic` keeps a duration; `revision` keeps a count. |
| `--auto-compaction-retention` | 0 | History to keep. Zero disables automatic compaction. |
| `--log-cache-bytes` | 8388608 | Cache budget for log entries. |
| `--log-pending-bytes` | 33554432 | Pending entry budget, including unapplied entries. |
| `--log-read-bytes` | 16777216 | Budget for asynchronous log read results. |
| `--log-term-bytes` | 1048576 | Budget for compressed term metadata. |
| `--state-block-cache-bytes` | 67108864 | Weight budget for cached SST data blocks. |
| `--state-meta-cache-bytes` | auto (see below) | Budget for SST indexes, filters, and stats. |
| `--state-disk-cache-bytes` | 8589934592 | Local SST disk cache budget. Zero disables it. |
| `--state-disk-cache-dir` | data directory | Directory that holds the disk cache in `sst-cache`. |

`--max-request-bytes` sets the largest proposal of a client request, as in etcd. It covers
KV, Auth, Lease, Compact, and Maintenance requests. Membership changes have no limit, as in etcd.
The member measures the etcd protobuf request with its header, as etcd does. It counts a 10-byte
request ID, so it can refuse a request up to 3 bytes smaller than etcd refuses.
Each etcd gRPC service receives messages up to this size plus 512 KiB.
A request must also fit in one 8 MiB Raft log entry. A larger request fails with
`etcdserver: request is too large` at any setting. Use the same value on every member.

The read budget must hold one maximum entry. An encoded entry cannot exceed 8 MiB.
Both state cache budgets must be positive. The block cache is 64 MiB by default. The metadata
budget defaults to 1/16 of the memory limit of the process, between 64 MiB and 4 GiB. The limit is
the memory limit of the cgroup at the root of `/sys/fs/cgroup`, else the host memory. A container
with its own cgroup namespace, the default for Docker and Kubernetes on cgroup v2, sees its own
limit there. A limit set lower in the hierarchy, such as a systemd `MemoryMax` on the service or its
slice, does not count; set `--state-meta-cache-bytes` there. The member logs the
budget at start. The metadata cache fills as SSTs are read or written, so its
memory grows with the data up to the budget. The metadata of an SST that compaction replaced stays
until the cache evicts it, so a small database with many updates can also fill the budget. SST
metadata is about 1.5-2% of SST data. A point read whose SST index is not cached reads the whole
index, about 1 MB for a 64 MiB SST, so keep the budget above the metadata: about 1.5 GiB for 10M
keys of 1 KiB. Set `--state-meta-cache-bytes` to bound it explicitly.

The disk cache is the second level of the two memory caches. It is in `sst-cache` under the data
directory, or under `--state-disk-cache-dir` when that is set: `data` for data blocks with seven
eighths of the budget, and `meta` for SST metadata with the rest, each with at most 64 files. An
entry goes to the disk when it leaves the memory, and all entries do when the member stops. So a
kill loses the part that was in memory only. Reads that miss the memory use the disk before the
object store. A flush puts the current rows of the new SST into the cache. Other rows, and rows
that a compaction wrote, come in when a read loads them. That includes the scans of an etcd
compaction, of a Watch catch-up, and of the start; without a disk cache those leave the memory to
the requests.

The budget is per member, on the volume of the cache directory. Leave space for the Raft log when
both share a volume. The files take space only as they fill. A budget of zero stops the caching, but
it does not delete the files.

The cache writes without syncing, so the kernel writes it back in bursts. On a shared disk the Raft
log syncs wait behind those bursts, which raises write tail latency, much as etcd recommends a
dedicated disk for its WAL. `--state-disk-cache-dir` puts the cache on another disk or filesystem.
Give each member its own directory. While its cache is enabled, a member locks the `sst-cache`
directory and refuses to start when another member holds it, whatever path or link names it. The
cache is only a copy of the object store, so the directory can be empty or lost at a restart. Moving
the cache does not delete the files in the old location. Versions before SlateDB 0.19 kept many
small files there; delete them after the upgrade.

An automatic checkpoint truncates the Raft log through the base index of the member.
It needs both `--snapshot-every` applied entries and `--snapshot-min-bytes` appended log bytes.
Small writes therefore keep more log between truncations, and each synced flush covers about one
L0 table. Delaying truncation keeps more log; it never removes entries early.
State recovers to its last synced flush. A restart can replay up to the larger of the two
thresholds: by default 10,000 entries or 64 MiB of log, plus the entries applied after them.
Membership changes and peer snapshot requests do not wait for the byte threshold.
An automatic truncation on the leader waits while a follower is below its base index by at most
`--snapshot-every` entries. That follower then catches up from the log, not with a snapshot. The
wait ends when the base is more than two `--snapshot-every` intervals above the last record, so a
follower near the base can still get a snapshot. A membership checkpoint does not wait.
These flags do not bound process RSS, SlateDB, state scans, or snapshot buffers.
A memtable flush caches the SST index, filters, and current-row blocks; reads cache the rest.
Compaction reads ahead 2 x 512 KiB per input SST. Each compaction job runs at most two
subcompactions, because each one buffers SST data until the object store takes it.
On Linux, jemalloc background threads return freed pages to the OS after 200 ms.
`_RJEM_MALLOC_CONF` overrides that default.
A negative quota value disables the quota. The cluster claim stores the quota at the first
start, and later flag values do not change it; see [quota](operations.md#quota).
The quota can be exceeded by one operation and does not reserve free disk space.
Native backups and `Maintenance.Snapshot` stream from a pinned checkpoint with bounded memory.
The image has no size limit, but each row has a 64 MiB limit. The overlay segments that backups
keep after a base switch count against `--overlay-max-bytes`; see
[administration](administration.md#maintenance-and-storage).
A peer snapshot names a checkpoint of the shared database, not its contents.
See [log pool accounting](architecture.md#bounded-log-pools) for admission and recovery rules.

## Automatic compaction

The two `--auto-compaction-*` flags use the names, values, and schedule of etcd v3.6.
Periodic mode reads an integer retention as hours, or a Go duration such as `30m` or `1.5h`.
It samples the revision ten times per retention period, capped at one sample per six minutes.
The first Compact waits one period. Later ones run once per period, or hourly for longer periods.
Each uses the newest sample that is at least one period old. The member checks once per 100 ms
Raft tick, so a short period can keep up to one extra tick of history.
Revision mode reads a revision count. Every five minutes it compacts to the current revision
minus that count. Like etcd, it reads a duration as its nanosecond count.
A duration is parsed like Go's `time.ParseDuration`, so each part truncates to whole nanoseconds.
A negative retention is an error. etcd accepts a negative duration but cannot use it.
An embedding host that sets `ServerConfig.auto_compaction` gets the same rules: zero disables it.

Only the leader proposes. Each Compact goes through Raft with a fixed revision, like a client
Compact without Physical. Followers keep sampling, so a new leader compacts on its own schedule.
A Compact that loses leadership fails and retries later. A revision that is already compacted
counts as done. A restart drops the samples, so the member waits one full period again.
While compacted rows are still being removed, the leader keeps sampling but proposes no new
automatic Compact. A new boundary would restart the removal step that is being read.
Compaction runs as an internal request, so Auth does not apply to it.

## S3 objects

| Flag | Default | Meaning |
| --- | --- | --- |
| `--s3-bucket` | None | Required existing S3 bucket. A start without it fails. |
| `--s3-region` | `us-east-1` | Bucket region. |
| `--s3-endpoint` | AWS endpoint | Compatible S3 origin URL. |
| `--s3-prefix` | `slatedb-etcd` | Root prefix for isolated cluster and member namespaces. |
| `--s3-allow-http` | Disabled | Permit plaintext to an isolated test object service. |

See [remote storage](remote-storage.md) for credentials, ownership, retry bounds, and recovery.
The local Raft log remains necessary. S3 does not replace quorum log durability.

## Shared state

Shared state is the only state mode. The leader writes one SlateDB for the whole cluster. Each
member reads a checkpoint of it, its base, under an in-memory overlay of the newer applied
batches.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--view-max-age` | `10s` | Age of the oldest unflushed write that starts a flush and checkpoint. |
| `--view-pin-max` | `5m` | Age after which a read view fails with a retryable error. |
| `--overlay-max-bytes` | 1073741824 | Leader admission limit of the overlay. Apply waits at 2x. |
| `--view-retention` | `fenced` | `fenced` deletes unpinned view checkpoints. `off` keeps all. |

The [shared state guide](shared-state-guide.md) gives the rules of the object store, access,
checkpoint retention, operations, and cost. The [design](shared-state.md) gives the protocol.
The writer clock follows these rules:

- The leader opens the writer when it takes the lead. The open fences the old writer. The leader
  then checks that it still leads the same term. A fence while it still leads opens the writer
  again.
- Members need synchronized clocks, for example with NTP. The writer clock follows the local
  clock and never goes below the stored writer time. A leader whose clock is behind writes at the
  stored time, and its clock runs at half speed until the local clock passes it. `/status` shows
  the lag at the writer open as `clock.behind_ms`. See [Clocks](shared-state.md#clocks).

## Environment

`RUST_LOG` selects log filters. The default is `info`.
For example, `RUST_LOG=slatedb_etcd=info,slatedb=warn` reduces storage log volume.
`PROTOC` selects the build-time protobuf compiler; it is not a server option.
Test-only environment variables appear in the [test guide](../tests/README.md).

[read-replicas]: administration.md#read-replicas

[recovery]: administration.md#recover-a-lost-cluster
