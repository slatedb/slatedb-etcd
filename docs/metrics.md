# Prometheus metrics

Scrape `GET /metrics` on the client listener. It returns Prometheus text format 0.0.4.
TLS and client certificate settings also apply to scrapes on this listener.
Each member has its own registry. Embedded members share process resource measurements.
An embedding host can give the member its registry instead. See [embedding](embedding.md).

```sh
curl --fail http://127.0.0.1:2379/metrics
```

Use `--listen-metrics-urls http://127.0.0.1:2381` for a separate scrape listener.
The option accepts comma-separated URLs. These listeners serve only the metrics route.
HTTPS uses the client certificate and trust settings. Remote binds require remote mode and mTLS.
The Rust configuration uses `ServerConfig::listen_metrics_urls`.

## Compatibility with etcd v3.6.5

The [inventory] records names, Prometheus types, label keys, and histogram buckets.
It combines real macOS member scrapes after KV, Lease, Status, and a peer failure.
Basic mode exposed 122 families in the first workload.
Extensive mode and a failed peer added four families. The combined workload found 126.
The help text of each exported family is etcd's too.
The tables below say what this service measures.
Other platforms and operations can expose additional families.

| Inventory class | Families | Behavior |
| --- | ---: | --- |
| Exported | 63 | The service measures the corresponding operations or state. |
| Pending | 20 | The service omits these families. |
| Go runtime and Go version | 30 | The service runs as a native Rust process. |
| V2 store or gRPC proxy | 10 | The service implements the v3 member API. |
| bbolt internals | 3 | SlateDB uses a different storage engine. |

On Linux the registry also includes native process statistics such as CPU, RSS, and open files.
New API operations can create additional label values. Removed members leave the peer series.
Use the inventory to check dashboards before deployment. An absent series represents missing data.

| Signal | Measurement |
| --- | --- |
| Leadership | Current leader, local role, learner state, and observed leader changes |
| Raft progress | Committed index, applied index, outstanding proposals, and proposal failures |
| ReadIndex | Read proofs lost to a leader change, and read proofs that timed out |
| WAL | Actual file write bytes, file write latency, and sync latency |
| Backend | Logical bytes, size, quota, explicit state flushes, backups, hashes, and defrag |
| MVCC | Revisions, current keys, puts, deletes, ranges, transactions, and Put bytes |
| Watch | Open streams, active watchers, and events sent |
| Lease | Grants, renewals and expiries on the leader, revocations, and granted TTL |
| gRPC | Calls, messages, status, payload bytes, client version, and optional handling time |
| Peers | Peer state, disconnects, failed sends, payload bytes, and sampled round trips |
| Members | Learner promotions on the leader, and the results of `/health` |

Monitoring can use the same queries as etcd for these signals.

```promql
etcd_server_has_leader == 0
etcd_server_proposals_committed_total - etcd_server_proposals_applied_total
histogram_quantile(0.99,
  sum by (instance, le) (rate(etcd_disk_wal_fsync_duration_seconds_bucket[5m]))
)
```

The WAL histogram uses the same bucket boundaries as etcd. It measures the required platform sync.
A sync longer than 50 ms also logs a warning with its wall-clock start time and duration.
The backend commit histogram measures explicit SlateDB flush calls. Storage engines commit at
different times. The size gauge uses the same manifest estimate and logical floor as Status.
Peer byte counters exclude transport framing. A transport receipt cannot confirm a Raft commit.
The service publishes MVCC write counters when local state publication succeeds.

The gRPC collector reads the method definitions from the compiled API descriptors.
It counts complete protobuf frames and reads final status from headers or trailers.
It predefines all standard gRPC status codes. An abandoned response body counts as canceled.

## Host gRPC services

The `grpc_server_*` families also count the gRPC services of an embedding host on the client
listener, as etcd's interceptors count the services that Go PD adds to etcd's server.
`grpc_service` and `grpc_method` come from the path of the call, such as `pdpb.PD` and
`GetMembers`. `grpc_type` comes from the method descriptors that the host gives.
Host calls also count in `etcd_server_client_requests_total` and in the client byte counters.
`grpc_server_handling_seconds` covers host methods in extensive mode, as it covers etcd methods.

A host method gets its series at its first call, and a status code gets its series when a call
ends with it. Go PD shows the same: etcd predefines the series of its own services only.
The Lock and Election methods also get their series at their first call, as in etcd.
A call to a method that the descriptors do not name is not counted.
Client version labels accept one or two digits after `3.`. Other values use `other`.
An absent version uses `unknown`.
The version gauges match the version reported by Maintenance Status.
`slatedb_etcd_logical_size_bytes` splits the in-use bytes by row kind. The `kind` label is
`current`, `history` (versions and their hash digests), `watch_journal`, or `other`.
The four values add up to `etcd_mvcc_db_total_size_in_use_in_bytes`.
`slatedb_etcd_quota_warning_bytes` is the early-warning threshold: the cluster quota times
`--quota-warning-fraction`. `slatedb_etcd_quota_warning` is one at or above it.
The member also logs one warning when usage reaches the threshold.
The log clears when usage falls below 95% of the threshold. Both gauges are absent when the
quota or the warning is off.
The quota gauge reports the effective flag value, as etcd does. A flag of zero gives 2 GiB, and a
negative flag shows its negative value when the cluster claim also disables the quota. When the
cluster quota differs from the flag, the gauge reports the cluster quota. Then zero means that
quota enforcement is off. Maintenance Status returns the configured value, as etcd does, unless
the cluster quota differs from it.

The Raft owner snapshots local state for a scrape. The HTTP task reads the manifest.
A blocking worker formats the result outside the Raft owner.
Each member permits two concurrent scrapes and returns HTTP 503 on overload or timeout.
A scrape can read one remote manifest when the member uses an object store.
If this read fails or takes more than one second, the scrape omits only the physical size gauge.

## Quota and membership gauges

Every member also exports these gauges.

| Gauge | Meaning |
| --- | --- |
| `slatedb_etcd_quota_flag_mismatch` | 1 while the member flag differs from the cluster quota |
| `slatedb_etcd_members_mismatch` | 1 after the members row differed from the row of the leader |

See [quota](operations.md#quota).
The membership gauge changes when a leader starts a term. See
[membership row](operations.md#membership-row).

`slatedb_etcd_peer_store_refusals_total` counts peer requests that this member refused because
they named another shared store, or none. Every member exports it. See the
[shared store ID](shared-state-guide.md#shared-store-id).

`slatedb_etcd_lease_renewals_cancelled_total` counts KeepAlive requests that the leader cancelled
because they would finish more than one election timeout after it asked for their ReadIndex
proof. A later renewal could outlive the deadline that the next leader gives the lease. The client
gets `Unavailable` and renews again. A rising count means that the leader waits too long for the
quorum to confirm the proof or for its own apply to reach the proven index; the count does not say
which. See
[Watch and Lease](architecture.md#watch-and-lease).

## Shared state gauges

Every member also exports these gauges. See the [shared state guide](shared-state-guide.md).

| Gauge | Meaning |
| --- | --- |
| `slatedb_etcd_shared_base_applied_index` | Raft index of the checkpoint that the member reads |
| `slatedb_etcd_shared_overlay_bytes` | Bytes of applied batches in the overlay above the base |
| `slatedb_etcd_shared_apply_paused` | 1 while apply waits above twice `--overlay-max-bytes` |
| `slatedb_etcd_shared_writer_running` | 1 while the writer database of this member is open |
| `slatedb_etcd_shared_writer_reopens` | Writer opens after a fence or a lost manifest race |
| `slatedb_etcd_shared_writer_consecutive_failures` | Writer faults in a row, other than fences |
| `slatedb_etcd_shared_writer_faults_total` | Counter of writer faults and stalls |
| `slatedb_etcd_shared_writer_pending_closes` | 1 while the close of a failed writer waits |
| `slatedb_etcd_shared_writer_aborted_closes_total` | Failed closes that a newer one aborted |
| `slatedb_etcd_shared_view_checkpoints` | `view-` checkpoints after the last publication |
| `slatedb_etcd_shared_clock_skew_milliseconds` | Local clock lag behind the writer clock |
| `slatedb_etcd_shared_backup_streams` | Native backups that stream a pinned view |
| `slatedb_etcd_shared_backup_retained_bytes` | Released overlay bytes that backups still keep |

The member sets the first nine rows on each Raft tick. The leader sets the checkpoint count
after each publication. The clock skew gauge changes at each writer open. The backup gauges
change when a backup starts or ends, and every 100 ms while one streams.

- A base index that stops while the applied index grows means that no checkpoint reaches the
  member. Check S3 access and the leader's writer.
- A clock lag that lasts means that the clock of the new leader is behind the stored writer
  time, as after a leader with a fast clock. Writes continue at the stored time. Check NTP on
  each host. See [Clocks](shared-state.md#clocks).
- Overlay bytes near `--overlay-max-bytes` mean that checkpoints are slow. New client writes then
  wait, and fail with "too many requests" after 5 s.
- Backup bytes near `--overlay-max-bytes` mean that a backup client reads slowly. New backups then
  fail, and the oldest one ends. See [backups](shared-state.md#backups).
- A growing checkpoint count means growing storage. With the default `fenced`, a member pins
  old checkpoints. With `off`, see the manual cleanup in the guide.

## Read path counters

Every member also exports these metrics. They count the reads and store calls of the whole
process, so embedded members of one process share them.

| Family | Meaning |
| --- | --- |
| `slatedb_etcd_state_cache_lookups_total` | SlateDB cache lookups, by `kind` and `result` |
| `slatedb_etcd_row_read_duration_seconds` | Storage reads of current rows by pinned point reads |
| `slatedb_etcd_shared_point_reads_total` | Shared-mode point reads by `source`: `overlay`, `base` |
| `slatedb_etcd_read_corrupt_total` | Reads that met stored data that does not decode |

Each member also exports these apply gauges.

| Gauge | Meaning |
| --- | --- |
| `slatedb_etcd_apply_held` | 1 while apply holds on an entry that met corrupt stored data |
| `slatedb_etcd_apply_held_entries` | Log entries above the entry that apply holds on |

The member sets them on each Raft tick. `/status` reports the held entry in `apply_paused`.

The `kind` label is `data`, `index`, `filter`, or `stats`. Each data, index, or filter miss is
one object store read. A low data hit ratio with a slow row read time means cold SST blocks.

## Lock and queue waits

Every member also exports these histograms. Like the read path counters, they describe the whole
process. Their buckets go from 1 µs to about 1 s, by factors of 4. The log queue histogram
has buckets from 100 µs to 1 s.

| Family | Meaning |
| --- | --- |
| `slatedb_etcd_lock_wait_duration_seconds` | Time to acquire a lock, by `lock` and `mode` |
| `slatedb_etcd_lock_hold_duration_seconds` | Time that a caller held a lock, by `lock` and `mode` |
| `slatedb_etcd_owner_queue_wait_duration_seconds` | Time of a client request in the owner queue |
| `slatedb_etcd_apply_queue_wait_duration_seconds` | Time of an apply job in the apply queue |
| `slatedb_etcd_watch_queue_wait_duration_seconds` | Time of a Watch feed job in the fan-out queue |
| `slatedb_etcd_log_queue_wait_duration_seconds` | Time of a Raft log job in the log worker queue |

| `lock` | Modes | Protects |
| --- | --- | --- |
| `overlay_rows` | `read`, `write` | The rows of one overlay segment in shared mode |
| `key_order` | `read`, `write` | The ordered current keys that count a Range with a limit |
| `forward_channels` | `read`, `write` | The cached channel to each peer for forwarded requests |

The read modes of `overlay_rows` and `forward_channels` record one in 64 acquisitions of each
thread: a scan takes the overlay lock once per row, and each forwarded request reads the channel
map. Multiply their counts by 64. A write of `forward_channels` only adds or removes a
channel. The request builds a new channel before it takes the lock.

Callers take these blocking locks on Tokio workers. A long hold blocks every worker that waits
for the lock, and in an embedded member these are the workers of the host. A hold longer than
1 ms logs a warning that names the lock, at most once per 10 s for each lock.

A Range count takes the `key_order` lock in steps of 4,096 keys. Apply adds a large batch to
the `overlay_rows` lock in steps of 1,024 rows. Each step is one hold. Between two steps the
lock goes to the threads that wait for it.

The owner queue wait covers KV, Lease, and Auth requests and Watch creates, from the queue send to
the start of their handling. The apply queue wait goes from the submit of a committed group to the
start of its apply. The Watch queue wait goes from the owner's send of a new view, an event batch, a
new subscription, or a create barrier to the start of its fan-out. A fan-out task, not the owner,
wakes the Watch streams, so a long Watch queue wait with many streams means that the fan-out falls
behind. The log queue wait goes from the owner's queueing of a Raft log job to the start of its
execution on the log worker. A log job waits for the write and fsync of the job before it, so a
long log queue wait with slow fsyncs means that the disk limits the writes. A queue wait that
grows while the hold times stay short means that the queue task does not get a worker thread.
With an embedding host, check the host's runtime.

## SlateDB metrics

The member gives SlateDB a recorder, so the SlateDB measurements reach the registry. They cover
the writer database of the leader, with its compactor and garbage collector, and the checkpoint
readers of each member. Each series has the label `db="member"`.

A family name is the SlateDB name with `_` in place of each `.`. Counter names end in `_total`.
SlateDB gauges and up-down counters become gauges. Other families have prefixes such as
`slatedb_db_`, `slatedb_db_cache_`, `slatedb_compactor_`, and `slatedb_gc_`.

| Family | Meaning |
| --- | --- |
| `slatedb_object_store_request_duration_seconds` | Time of each object store request |
| `slatedb_object_store_request_count_total` | Object store requests |
| `slatedb_object_store_error_count_total` | Object store requests that failed |

| Label | Values |
| --- | --- |
| `component` | `db` (the writer), `reader` (a checkpoint reader), `compactor`, or `gc` |
| `store_type` | `main`, or `wal` for a separate WAL store |
| `op` | `get`, `put`, or `delete` |
| `api` | The object store call, such as `get_range`, `head`, `put`, or `multipart_part` |

The request histogram has buckets from 100 µs to 10 s: 0.1, 0.25, and 0.5 ms, then the SlateDB
buckets from 1 ms to 10 s. Each try of a retried request counts as one request.

```promql
histogram_quantile(0.99, sum by (le, component, api) (
  rate(slatedb_object_store_request_duration_seconds_bucket{db="member"}[5m])
))
```

An embedding host can add the SlateDB metrics of its own databases with another `db` value. See
[embedding](embedding.md#export-host-metrics).

## Upstream alerts and dashboard

The v3.6.5 [alerts] contain 15 rules. The [dashboard] defines 16 query targets.
On Linux their metric inputs exist with extensive metrics and the matching scrape labels.
Prometheus supplies the `up` series. Its default job label must match the etcd selector.
Set the dashboard cluster variable to that job. The dashboard reads native RSS on Linux.

Use `--metrics extensive` to enable `grpc_server_handling_seconds`.
The embedded API uses `ServerConfig::metrics`. Basic mode omits this histogram.
Extensive mode times each RPC until its terminal status, including errors and canceled streams.
The gRPC latency alert requires extensive mode on both this service and etcd.

Each active peer stream samples the time from a batch that asks for a Receipt to that Receipt:
the first batch, about once a second, and after each MiB sent.
It counts sent bytes when its local queue accepts a batch.
Etcd probes peer URLs separately and observes a smoothed RTT. Compare the trends across systems.
A send failure increments the destination counter. Losing an active connection counts once.
The failure series appears after a failure. Removing the member removes its peer series.

[alerts]: https://github.com/etcd-io/etcd/blob/v3.6.5/contrib/mixin/alerts/alerts.libsonnet
[dashboard]: https://github.com/etcd-io/etcd/blob/v3.6.5/contrib/mixin/dashboards/targets.libsonnet

## Collection cost

The service resolves the method and status counters when it creates a member.
Each RPC body holds one method handle. Request and response frames share its counters.
Completed messages and terminal statuses are visible to the next scrape.
Apply adds the counts for a batch after it commits.

Each scrape takes a member snapshot. It builds the state and peer samples from that snapshot.
Concurrent scrapes can report different Raft indices. They do not overwrite each other's samples.
Removing a peer also removes its series from subsequent snapshots.

TiKV uses fixed label handles and periodically flushes Raft worker counters and histograms.
See the [TiKV Raft metrics][tikv-metrics].

[tikv-metrics]:
  https://github.com/tikv/tikv/blob/master/components/raftstore/src/store/local_metrics.rs

## Remaining coverage

The pending families include MVCC range and transaction counters, slow apply, and several
compaction and snapshot histograms. These require matching upstream operation boundaries.
The [differential tests] compare both servers with the Prometheus parser and the same etcd client.
They exercise leader changes, client TLS, Watch, Lease, physical defrag, and applied writes.

[inventory]: ../tests/compat/testdata/metrics-v3.6.5.json
[differential tests]: ../tests/compat/metrics_test.go

See the [upstream metrics guide] and [monitoring guide] for etcd's operating model.

[upstream metrics guide]: https://etcd.io/docs/v3.6/metrics/
[monitoring guide]: https://etcd.io/docs/v3.6/op-guide/monitoring/
