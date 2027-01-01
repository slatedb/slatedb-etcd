# Architecture

This document defines the storage contract and the execution model of the service.
The service separates Raft, log I/O, state apply, and pinned KV reads.
It groups ordinary Put entries and stores KV logs, history, and Watch journals as protobuf.
See [module boundaries](modules.md) for the code map and change rules.

## Purpose and scope

Build an etcd v3 compatible service with Raft commit durability and a SlateDB state machine.
Keep object writes off the normal commit path. Preserve recovery of acknowledged writes.
Validate correctness before making claims about latency, cost, or deployment readiness.

The current service has one Raft group, a configurable voter set, and up to `--max-learners`
learners, one by default.
It uses `raft-rs`, `raft-engine`, and SlateDB. It does not embed TiKV or use PD.

The CLI and Rust hosts use one `server::Server` lifecycle.
Startup binds listeners and opens storage.
Readiness confirms quorum ReadIndex and local apply.
Shutdown joins workers before releasing storage.
See [Rust embedding](embedding.md) for the API contract and client examples.
Each replica keeps its own durable Raft directory. All replicas share one SlateDB in an
S3-compatible store. Only the leader writes it. See [shared state](shared-state.md).
Remote listeners require separate client and peer ports with mutual TLS.

KV, Txn, Compact, Watch, Lease, Auth, Cluster, Lock, and Election are implemented.
Maintenance, TLS, backend quotas, and physical compaction have local integration coverage.
Native snapshots and backend hashes do not use the etcd bbolt format. Binary downgrade is
unsupported.
This service is not yet a supported replacement for etcd or a Kubernetes backend.

## Components

```mermaid
flowchart TB
    Client[etcd client] --> API[gRPC on any replica]
    API --> Leader[Leader]
    Leader <-->|Raft messages| FollowerB[Follower B]
    Leader <-->|Raft messages| FollowerC[Follower C]
    Leader --> LogA[Local raft-engine]
    FollowerB --> LogB[Local raft-engine]
    FollowerC --> LogC[Local raft-engine]
    Leader -->|writes| State[One shared SlateDB in S3]
    State -.->|checkpoints| FollowerB
    State -.->|checkpoints| FollowerC
```

Each replica runs the same components. A follower forwards operations that require the leader.
Local serializable reads and Watch use the receiving replica's applied state.
The diagnostic JSON API uses a separate keyspace from the etcd API.

| Component | Responsibility |
| --- | --- |
| gRPC service | Validate requests, forward leader requests, and manage streams |
| Raft owner | Run elections, stage Ready, send permitted messages, and track completion |
| Log worker | Persist Ready, fetch entries, publish snapshots, and reclaim files |
| raft-engine | Store log entries, terms, votes, commit position, and recovery snapshots |
| Apply owner | Execute committed entries in order and publish matching read views |
| Read executor | Evaluate bounded KV reads on pinned data and metadata |
| SlateDB | Store current values, history, event journals, leases, and the apply marker |
| Checkpoint publisher | Flush the shared SlateDB, create a `view-` checkpoint, and announce it |
| Object binding | Bind local identity to the cluster namespace in S3 |
| Test drivers | Compare etcd behavior and check recovery, histories, and schedules |

## Persistent layout

Each node stores its Raft log under `<node-dir>/raft`. The state is in the shared S3 cluster
prefix. A synced binding prevents accidental backend changes.
See [remote storage](remote-storage.md) for the namespace and claim protocol.
SlateDB uses these logical keys:

| Prefix or key | Content |
| --- | --- |
| `meta/applied` | Last applied Raft index |
| `meta/applied-term` | `(index, term)` of the last applied entry, two big-endian `u64` values |
| `meta/logical-size` | The quota counter at the index of its batch |
| `data/` | Diagnostic JSON keyspace |
| `etcd/current/` | Current values and key metadata |
| `etcd/history/` | Historical versions and tombstones |
| `etcd/revision` and `etcd/compact-revision` | MVCC progress and retained history boundary |
| `etcd/events/` | Ordered Watch events with previous values or their history revisions |
| `etcd/leases/` | Lease TTL and generation |
| `etcd/auth` | Users, roles, bcrypt hashes, tokens, and authentication revision |
| `etcd/members` | Voters, learners, addresses, and removed member IDs |
| `etcd/alarms` | Replicated capacity and corruption alarms |
| `etcd/hash/` | Canonical etcd revision records for HashKV |
| `etcd/hash-cache` | Retained compaction hashes |
| `etcd/compact-pending` | Physical compaction progress |

The full snapshot preserves these keys together. A checkpoint has one pinned apply boundary.
The `meta/applied-term` term is valid only when its index equals `meta/applied`. A different
index or a missing row means an unknown term. The next state batch stores the term again. A
checkpoint with a known term must match the Raft snapshot term. At startup, a durable Raft
snapshot at the applied index fills an unknown term in memory and must match a known term.
Logical images and native backups omit the row. Install takes the term from the Raft snapshot
metadata. A restore starts in term 1 at the copied row count plus one.

### Encoding

The log stores a protobuf envelope. KV commands contain typed requests and optional credentials.
Administrative commands use JSON inside the same envelope. The diagnostic HTTP API also uses JSON.
This avoids JSON number arrays on the common replicated KV path.
Each JSON command names its variant, for example `{"CompactStep":{"id":"..."}}`. An unknown
variant, an unknown direct field of a command, or a field with a wrong type does not decode, and
apply stops. An unknown field in a deeper request struct is ignored.
MVCC versions and Watch journals use protobuf messages. Native snapshots retain a binary envelope.
Storage format 4 rejects a format 3 data directory. There is no migration or dual decoder. The
native backup format stays 4.

## Durability and ordering contract

The service must preserve these rules:

1. Persist terms, votes, and entries before sending dependent vote or append acknowledgements.
2. Apply only the committed entries that Raft delivered through Ready. Raft delivers them only
   after the local log persists them. The commit marker can lag apply, because a commit-only
   update has no sync. At startup, a base above the marker raises it.
3. Apply a committed prefix in index order. Never apply an uncommitted entry.
4. Store each state change and the covered final apply marker in one SlateDB batch.
5. Require quorum commit and an exact state-machine result for every successful write reply.
6. Advance RawNode's applied position only after the apply owner reports completion.
7. Reclaim log entries only after a durable snapshot covers them.
   The `view-` checkpoint of the member's base is such a snapshot.
8. Never apply past a failed state read. Retry the entry or hold apply on it. Stop the node only
   when an invariant of the member fails. See [read faults](shared-state.md#read-faults).

The SlateDB sequence number equals the Raft apply index.
The etcd MVCC revision is separate. A mutating transaction advances that revision once.
Reads, lease grants, renewals, and empty deletes do not advance the KV revision.

SlateDB's native WAL is disabled. The Raft log protects committed state before flush.
This removes a separate SlateDB WAL write from the normal commit path.
It does not remove local disk writes or the need for a quorum.
A timeout or leader change can leave a request's result unknown. There is no retry deduplication.
Diagnostic `/kv` reads enter the Raft log as barriers. The etcd gRPC read path uses ReadIndex.
Raft Engine comes from upstream commit `32b68d36ca`; see [dependencies](dependencies.md).
That commit keeps a separate thread cache for each open log instance, and its explicit sync
reaches the file system even when no new write batch exists.

## Thread model

Each standalone member uses one process and one Raft group.
The main thread starts and supervises a Tokio runtime. By default it has one async worker per CPU
that the process may use. Linux limits this count by the affinity mask and the cgroup CPU quota.
`--runtime-workers` sets this count. An embedded member uses the caller's Tokio runtime.
The worker count changes only scheduling. The Raft owner and the apply task each remain one task,
so log order, apply order, and response order do not depend on it.
Each task can resume on another runtime worker after it yields.

| Work | Execution and ownership |
| --- | --- |
| Client and peer I/O | One Tokio task polls each connection and its HTTP/2 streams. |
| Raft | One task owns RawNode. It orders events, advances consensus, and dispatches work. |
| WAL | One dedicated `raft-log-io` OS thread per member writes, syncs, and reads the log. |
| Apply | One Tokio task per member fills the overlay and publishes revisions in log order. |
| KV reads | Up to four Tokio tasks read pinned views. Three budgeted scans may share them. |
| Checkpoint | The leader publisher flushes state. Blocking workers sync snapshot records. |
| Other work | Blocking workers handle password checks and metrics encoding. |

Client tasks submit events through a queue with 2,048 slots.
Peer messages and view acknowledgements have 2,048 queue slots that client requests cannot consume.
The WAL thread publishes checkpoint metadata, or a synced image file, and syncs the truncation.
It prepares incoming peer snapshots in order before reporting durable completion.
The owner sends ordered work to WAL and apply. Each worker sends its result back to the owner.
Leader replication can proceed while the WAL thread waits for the disk.
A linear read obtains a quorum proof and waits for local apply before it uses a pinned view.

`--runtime-workers` counts only async scheduler threads. Tokio can add blocking threads on demand.
The WAL thread and blocking workers mostly wait for disk I/O, so one async worker per CPU does not
oversubscribe busy cores. SlateDB flush and compaction run as tasks on the same runtime.
Raft Engine also starts a metrics thread. Actual OS thread counts depend on load and storage.
One Linux three-member write run observed 12 to 33 OS threads per member with the default settings.
The count includes waiting threads. It does not measure the number of busy CPU cores.

## Apply isolation design

The Raft owner retains RawNode, an in-memory log view, peer transport, and pending proposals.
A dedicated operating-system thread owns raft-engine and all steady-state log I/O.
One apply worker owns StateMachine and all mutations.
It executes committed batches, snapshot installation, and diagnostic queries.
Watch streams read the event feed and scan journal history on pinned views.
A stream reads the responses of a page on the view, up to 4 MiB, and releases the view before
it sends them. A slow client does not hold a pin. The next page resumes on a new view.
Independent KV read tasks use pinned data and matching applied metadata.
It also pins checkpoints. A separate task builds each pinned snapshot.

```mermaid
flowchart LR
    RPC[Client requests] --> Raft[Raft owner]
    Peers[Peer messages and ticks] <--> Raft
    Raft --> Cache[In-memory log view]
    Raft -->|Ordered jobs| IO[Log I/O thread]
    IO --> Log[Durable Raft log]
    IO -->|Durable completion| Raft
    Raft -->|Bounded work| Apply[One apply worker]
    Apply --> DB[Overlay over a base checkpoint]
    Apply -->|Completion and pinned read view| Raft
    Raft -->|Confirmed reads| Reads[Bounded read tasks]
    Reads -->|Pinned snapshot| DB
    Apply -->|Pinned view| Builder[Snapshot builder]
    Builder -->|Synced image| Raft
```

The Raft owner must not wait for a full apply queue.
It keeps the remaining committed work in the durable log and submits bounded batches.
The apply worker runs one job at a time. Up to four committed-entry jobs can be in flight: one
runs and three wait in the worker queue. Four KV read jobs can run.
It bounds queued reads and rejects excess requests with an explicit retryable error.
It also rejects new proposals when the local apply backlog reaches its admission limit.
Each entry job contains at most 64 entries with a 512 KiB byte target.
A single larger entry can exceed that byte target. Peer snapshots carry only a descriptor.
At most 64 state queries, 64 serializable KV reads, and 64 checkpoint requests can wait at the
Raft owner. Confirmed linearizable reads join the KV read queue past that limit; at most 256 of
them can wait.
New proposals are rejected at 1,024 committed but unapplied entries.
These limits bound queued work; they do not impose a total storage quota.

While apply or log I/O falls behind, the leader holds client writes before proposal. Puts,
transactions, deletes, Lease and Auth writes, and compactions share one FIFO queue. It holds up
to 8,192 writes and 32 MiB of encoded data. Membership changes fail at once instead.
A write that waits five seconds fails with `too many requests`, like etcd's apply-lag error.
A leadership change fails queued writes with `not leader` before Raft can propose them.
A cancelled client drops its queued write. Every queued-write error means it was not proposed.

Completion reports carry the applied index, revision, compaction boundary, and lease metadata.
The Raft owner uses this cached metadata for status, admission, and lease scheduling.
It never treats a submitted batch as completed work.
Client replies must remain tied to proposal IDs. A role change can invalidate a pending reply.

Serializable KV reads use a pinned applied view. They may lag the committed log prefix.
ReadIndex now serves linearizable Range requests and transactions that contain only reads.
Both transaction branches must contain only reads, including nested transactions.
Mutating transactions, Lease changes, and the diagnostic JSON API retain their log path.
The leader serves Lease KeepAlive after a ReadIndex proof and changes only its in-memory deadline.
KV reads execute outside the apply queue. Diagnostic queries receive service between apply batches.

A slow worker must delay client completion without delaying Raft heartbeats.
Worker failure or panic must terminate the node. Shutdown must stop the worker and wait for exit.
The deterministic driver executes the same worker jobs under an explicit scheduler.
The apply worker is a Tokio task. It shares CPU and disk with the rest of the process.

Status reports `apply_lag`, `apply_busy`, `apply_target`, and `queued_state_reads`.
`apply_paused` names the entry that apply waits on after a storage error, with `held`, `reason`,
`paused_ms`, and `log_alarm`. It is `null` while apply runs. `apply_held_at` keeps the held entry
until apply passes it, also after a snapshot ended the held job.
`state_write_batches` counts state storage writes since startup, including non-Put operations.

## ReadIndex protocol

The receiving replica submits a unique context through raft-rs Safe ReadIndex.
A follower sends the request through Raft to its known leader.
The context includes a process nonce and a counter, so restart cannot reuse an old context.
Pending reads share one frozen context per quorum round. Later reads wait for the next round.
Raft confirms leadership through a quorum and returns the associated committed index.
Only voter acknowledgements count toward that quorum, so the leader sends a round's heartbeats to
voters only. Each learner gets one heartbeat per tick, without a read context, and the log.
It also requires a committed entry in the leader's current term.

The owner waits for local application through that index before scheduling the state read.
Local application already requires quorum commit and durable local entries.
The read executor evaluates the entire read-only transaction against one pinned applied view.
That view includes matching revision, compaction, Auth, and Lease metadata.
Later apply and snapshot installation cannot change the selected view.
Four read jobs can run, with at most 16 point reads per job.
Up to three current key-ordered Range scans can run together with a 4 MiB row budget each.
A scan over budget, historical reads, sorted or filtered Ranges, and transactions run alone.
Wide reads start in queue order. Current point reads can pass queued wide reads.
The queue admits serializable reads while it holds fewer than 64 requests. A confirmed read
joins it once apply reaches its read index; the ReadIndex limit below bounds these reads, so a
full queue of wide reads cannot hold back a point read such as a health check.
A running point-read job has a five-second deadline.
A running wide-read job has a 60-second deadline. This avoids the retries from the start that
the old five-second cutoff caused for a large LIST. A shared scan and its exclusive rerun use
the same deadline, so a rerun that waits for the exclusive slot has less time left to execute.
Shutdown stops these jobs before closing the state database.
A read fails if it does not start to run within five seconds, whether it waits for the quorum
proof, for apply, or for an executor slot. Then clientv3 can retry it on another member. An
unconfirmed read also fails if the term, role, or leader changes first. The proof sets the
lowest applied index that the read may see. The executor pins the applied view current when
the job starts, so a write applied while the read waits can appear in its result. A confirmed
read stays linearizable whatever happens to leadership later, because the applied index only
grows. Once it runs, only the job deadline bounds it; the gRPC handler waits 70 seconds for a
read reply.
A queued read whose request failed or whose caller left does not start. A scan over budget runs
again only for the callers that still wait. The response header takes the Raft term at reply
time and the revision of the pinned view.
At most 256 ReadIndex requests can wait. These requests do not append log entries.
Unconfirmed requests retry every two Raft ticks until confirmation, cancellation, or timeout.
Retries cover lost messages and reads dropped before a new leader commits its first entry.
Read completions omit unchanged member, Auth, and Lease metadata, and do not move the apply index.

The gRPC service admits 192 linearizable KV reads at a time. Up to 8,192 more wait for admission.
A waiter that gets no slot in ten seconds fails with `Unavailable: request timed out`.
A cancelled client releases its waiting slot.
Matching wide reads can share a scan after each has a quorum proof. They use one pinned view,
the same request, and the same credentials. Each RPC owns its response before encoding it.
The gRPC KV path passes typed responses internally. Diagnostic callers retain JSON responses.

### Scan memory

A streaming scan is a current Range in key order without revision filters. It decodes at most
`limit` rows and stops at its 4 MiB row budget. Shared scans hold at most 3 x (4 MiB + one row)
of decoded rows. The exclusive read keeps the old single-read bound: its result size, up to the
logical data size. The two cases never overlap.
The response assembly keeps at most `limit` rows: key order streams them, and other sort orders
keep the best `limit` rows in a heap. A sorted Range without a limit keeps every row.
As in etcd, a sort target without a sort order or revision filters sorts only the first
`limit + 1` keys. A pinned current scan stops there because its key order holds the count;
a historical scan still reads the rest of the interval to count it.
Some sources hold more before the assembly: a journal page holds `limit + 1` rows, and a Range
after a write in the same transaction loads the whole interval into the overlay merge.
Current scans and history scans decode only the key and revision fields for counts, revision
filters, and rows that the limit drops. A value sort decodes the value of each matching row to
compare it, and keeps only the best `limit`. Other orders decode the value of a kept row alone.
`count_only` and `keys_only` reads from these scans keep no values, except that `keys_only`
keeps values for `SORT_VALUE` until the sort ends. Point reads, journal pages, the history
fallback for keys with many versions, and the write-transaction overlay decode whole rows.
These bounds limit tasks, retained views, and scan rows, not encoded response bytes, as in etcd.

The Raft owner publishes the current leader ID to the gRPC service, so a follower routes an
ordinary Put directly to that leader. The receiving member checks leadership. A forwarded
request makes at most one peer RPC. Forwarded writes use a separate admission queue.
Forwarded KV results wait for local apply through the revision in the leader response.
The follower resolves routes from its applied membership. It subscribes once per server.
A local revision counter advances after the apply worker installs the state.
A caught-up follower can return the result without another Raft owner event.
If the follower lags, the owner checks the revision again and waits for apply.
At most 64 revision waiters can wait, with a five-second timeout and client cancellation.
Lease and Compact results still use a local ReadIndex barrier.
Compaction can change state without increasing the MVCC revision.
These barriers make returned revisions available to later local STM reads.

Serializable reads still use the local applied prefix without quorum confirmation.
A local commit counter cannot replace the ReadIndex quorum exchange.

## Raft log I/O protocol

The owner stages each Ready in its memory view before calling `advance_append_async`.
This makes entries and terms readable through the synchronous Raft Storage interface.
A FIFO worker persists Ready updates, checkpoint publication, and log reclamation.
The worker reads disk statistics only for an explicit `/debug/log-stats` request.
Empty Ready jobs complete on the owner after all earlier jobs finish. They do no disk work.
Adjacent queued Ready jobs share one durable write without a batching timer.
A Ready job joins the queued Ready job before it when it is queued. Thus consecutive Ready jobs
without a snapshot use at most two queue slots behind a slow write. A Ready job with a snapshot
stays separate. A job with disk work does not join an empty job before it.
A joined job completes, sends its persisted messages, and calls `on_persist_ready` only after its
own write and all earlier jobs complete.
The batch keeps the final HardState and log suffix, including overwritten entries.
Entries, snapshots, terms, and votes require a device sync. Commit-only updates do not.
On restart, flushed state can prove commit progress that a lost commit marker did not retain.
Recovery accepts that proof only when the durable log covers the state's applied index.
Checkpoints include their commit marker in the same synced batch as the snapshot.
Checkpoints, snapshots, disk reads, and diagnostic jobs form batch boundaries.
All dependent replies remain blocked until the combined write completes.
The owner calls `on_persist_ready` only after it receives the matching completion.
It then releases the associated persisted messages and ReadIndex states.
Errors or worker panic stop the node.

Raft permits leaders to send replication messages before their own local persistence completes.
Follower vote and append acknowledgements remain behind their persistence barrier.
Ordinary stream receipt only confirms message delivery. It does not confirm Raft persistence.
Holding that receipt behind disk I/O would block the peer's subsequent heartbeat responses.
Snapshot HTTP receipt remains behind durable snapshot storage, before state installation.

The queue contains at most 64 jobs. Entries use a 16 MiB admission target.
Snapshots use a separate 64 MiB admission target and do not consume the entry allowance.
One Ready can exceed an admission target. These counters do not limit total process memory.
The owner rejects new proposals when this queue or the apply backlog reaches its admission limit.
A worker failure stops progress instead of reporting an uncertain write as durable.
Shutdown cancels queued work and injected delays. A running kernel I/O call must finish before
its thread releases the storage lock.

### Peer streams

Ordinary Raft messages share one bidirectional gRPC `Flow` stream per peer.
Each direction checks message order with a connection-local sequence number.
The receiver checks the cluster identity before accepting messages.
TLS and separate listener rules also apply to this private route.

Each `Flow` batch carries up to 256 Raft messages from the link queue. Several messages can
share a batch up to 1 MiB. A single larger message travels alone. Each encoded batch must fit
8 MiB plus 1 KiB. The receiver steps a batch in one owner event.

The sender queues up to 64 batches for the stream and holds one more. It stops taking messages
from the link queue when 16 MiB of sent data waits for a Receipt. The receiver admits up to 64
batches before the owner takes them. It also targets 16 MiB. One batch can cross either byte
target. Transport buffers and the Raft message queue use additional memory.

The receiver can deliver later batches to Raft while earlier Receipts wait for owner completion.
This lets Ready jobs share a log write. The receiver sends Receipts in order. The sender requests
one on the first batch, about once a second during traffic, after each MiB, and before a snapshot.

The oldest requested Receipt gets two seconds plus one second per 64 KiB of unconfirmed data
through that probe. A 1 MiB probe gets 18 seconds if it follows a confirmed batch. Taking a batch
ahead of the probe or receiving the previous Receipt restarts the timer. With no Receipt due, a
full stream gets the same allowance for the unconfirmed bytes through the waiting batch. The
receiver gives the owner five seconds to process each complete batch. A refused message also ends
the stream. The sender discards the old queue and reports any pending snapshot failure.
Raft retries.

After a failed stream, the sender drops its channel and the next stream dials again, as etcd's
rafthttp does. A partition can drop every packet and send no reset. On the old connection, the
first packet after the heal could come as late as the TCP retransmission backoff, which grows with
the partition. The old socket can stay open for that time, but the new connection does not wait
for it.
The Receipt deadline already allows for the bytes in flight, so a slow link that works keeps its
connection. Peer channels send no HTTP/2 PINGs: a PING reply waits behind the queued data, so a
short PING timeout would close a slow link that works. A TCP connection attempt gets two seconds.
A forwarded client request that times out also makes the next request dial again.

Snapshots retain the separate durable HTTP endpoint.
The sender waits for the Receipt of the last batch before sending a snapshot. Later messages then
continue on the stream, so a heartbeat can arrive while the snapshot is still in flight.
A stream receipt cannot confirm snapshot persistence.
Socket tests cover ordering, both admission limits, cancellation, failure, and reconnection.
A test proxy stops forwarding in both directions without a reset, then models the TCP backoff.
It also paces a link to 64 KiB/s.
DST controls Raft messages directly; it does not model HTTP/2 framing.

### Bounded log pools

Apply cannot exceed the committed entries that Raft has delivered through Ready.
A completed log write alone is insufficient when Raft has not delivered its committed entries.
This rule keeps Raft from requesting payloads that apply has already released.

The cache evicts applied entry payloads independently of checkpoints.
It pins unapplied entries because raft-rs requires synchronous reads during elections and Ready.
Compressed term runs preserve synchronous term lookup across the retained log.

| Pool | Default charge limit | Rule |
| --- | --- | --- |
| Applied history | 8 MiB | Evict the lowest cached index when full |
| Pending entries | 32 MiB | Reject new data before the pool is full |
| Disk read results | 16 MiB | Admit one fetch or one result window |
| Term metadata | 1 MiB | Charge 64 bytes for each term run; stop on exhaustion |

The `--log-*-bytes` flags in [configuration](configuration.md#storage-and-log-memory) set the
limits.

Entry charges use encoded size plus 256 bytes of structure allowance.
These are accounting limits for owned log pools, not process RSS limits.
Raft, transport, apply batches, snapshots, raft-engine indexes, and SlateDB have separate
allocations.
Admission includes unstaged Raft entries. It frees an overwritten suffix before charging its
replacement.
Data admission reserves 64 KiB for Raft control entries. An encoded entry cannot exceed 8 MiB.
Quota checks permit prefix rejection and replacements that do not grow the pending pool.
This lets a full follower report conflicts and acknowledge entries it already holds.
A node stops if a control entry or term run exceeds its hard limit.
Operators must increase the corresponding limit before restarting such a node.

A historical cache miss returns `LogTemporarilyUnavailable` only when the Raft context permits it.
The log worker fetches at most 128 entries with a 512 KiB encoded-byte target.
One larger entry can exceed that target, but it must fit the separate read quota.
A result window serves entries that cannot fit the history cache.
The owner resumes Raft with `on_entries_fetched` after completion.
Other misses retry through Raft while the single fetch slot is occupied.
Slow reads share the FIFO disk worker with writes, but do not stop Raft ticks or heartbeat handling.
The owner takes no Ready while the queue holds 64 jobs, 1024 Readys, 16 MiB of entries,
deferred messages, and read contexts, or 64 MiB of snapshots. raft-rs keeps a 56-byte record for
each Ready until `on_persist_ready`, so the Ready limit bounds that memory. Ready jobs alone do
not fill the 64 job slots. Proposals and messages make Readys, so the limit sets no time.
Heartbeats and heartbeat responses leave before each Ready, also at a limit, and a follower's
response does not wait for its write. They acknowledge no entry and no vote, as in etcd's Raft,
so a slow fsync does not make the leader's quorum check step it down. While the owner takes no
Ready, only the last queued probe for each follower stays. A member whose log worker has run one
job for 10 seconds sends no heartbeat or heartbeat response, and a leader with other voters steps
down in its term, so a member that can write takes the lead. A lone voter campaigns only once its
log is durable, as raft-rs requires of a new leader.

Each fetch carries a cache generation. Overwrite, compaction, and snapshot replacement advance it.
The owner discards results from old generations before they can enter the cache.
Raft also discards fetch callbacks from an old leader term.
A current read error stops the node. An obsolete read error releases its reservation.

Startup scans retained logs in bounded batches to rebuild terms and warm the cache.
If recovery exceeds the pending quota, startup replays committed entries in bounded apply batches.
It then loads only the remaining uncommitted tail into the pending pool.
An oversized uncommitted tail fails startup with an explicit quota error.
Startup disk reads run before the Raft event loop begins.
A member that is the only voter campaigns when the loop starts, like etcd's election tick advance.
It waits for its election timeout instead when its committed backlog leaves the pending log no
room for the term-start entries.
A member of more voters probes its peers when the loop starts. Once more than one peer is active,
it adds the election timeout less two ticks to its election timer, as etcd does. See
[configuration](configuration.md#raft-timing).
Unlike etcd, the timer stops one tick before the randomized timeout that Raft drew. In etcd, a
late peer report after normal ticks can end the timer inside the advance and start a campaign
there. Only a follower that knows no leader and has not campaigned advances. A probe counts for
this advance only, not for the reconfiguration health check. `/status` lists each advance in
`initial_election_tick_advances`.

Status separates `raft_commit_index`, the log-worker-confirmed `commit_index`, and
`applied_index`. It also reports `cached_last_log_index`, `log_busy`, `queued_log_jobs`,
`queued_log_bytes`, `queued_snapshot_bytes`, `pending_read_indexes`, and
`pending_revision_waiters`.
`log_memory` reports each pool, its limit, hits, misses, disk reads, evictions, and stale results.
The [diagnostic APIs](diagnostics.md) inject log write and read faults.
Snapshot installation waits if the memory view contains a snapshot that is not durable yet.
Entry selection pauses until that snapshot becomes durable.
Apply cannot select entries from a cache prefix that the new snapshot removed.

## State write groups

Ordinary puts share one immutable encoded value between the current row and the HashKV index.
History and Watch keep their own records. Both indexes count their full logical size for quota.

A transaction whose branches hold only ordinary puts, and whose compares each read one key, uses
the same direct path. It writes into the group batch without the general evaluator. All its puts
share one revision, and each put is the next HashKV sub-revision. Other writes use the general
evaluator. It also encodes each new value once. The current and history rows share those bytes.
The HashKV row stores their CRC and length, and the Watch journal omits the value.

## Key index

The apply owner keeps an in-memory index of every current etcd key, like etcd's `treeIndex`.
Each entry holds the create revision, modification revision, version, lease, and row length.
Startup builds it with one scan of `etcd/current/`. The scan reads several SST blocks per
request, and the ordered key set is built in bulk from the sorted rows.
Every state write updates it after the overlay accepts the batch.
Snapshot installation, compaction, deletes, transactions, and lease revocation use this path.

Put, transaction, and quota evaluation read metadata from the index.
They read the old value only for `prev_kv`, `ignore_value`, or a value or range comparison.
A Put on an existing key therefore needs no SlateDB read in the common case.
Pinned read views do not use the index.

A Watch journal Put event stores the history revision of its previous value, not the value.
That history version holds the same `KeyValue` as the replaced current row.
Compaction keeps it whenever Watch can return the previous value.
Watch with `prev_kv` reads one history row for each such event. Delete events keep inline values.
Like etcd, Watch omits `prev_kv` and logs a warning when that history version is missing.
Storage read errors still fail the Watch request.

On 64-bit hosts, each hash table slot uses 57 bytes. The table keeps 44 to 88 percent of its
slots full. A key therefore costs 65 to 130 bytes plus its own heap allocation.
One million 16-byte keys use about 150 MB. Table growth briefly holds the old and new slots.

The apply worker groups consecutive etcd KV entries within its 64-entry, 512 KiB job target.
One large entry can exceed the byte target. The pending log limit still bounds that entry.
Each request reads earlier writes from a temporary overlay and retains its own etcd revision.
The overlay merges point reads and key index lookups only.
It checks group writes first, then the key index or the small current-row cache, then SlateDB.
A request that scans current or historical rows therefore starts a new group.
Under Auth, a leased Put also starts a group. Its permission check reads the keys of the lease
from the applied key index, which does not hold the earlier writes of the group.
Quota accounting includes each successful request before it checks the next request.
The storage write includes all mutations and the last covered apply marker at one SlateDB sequence.
The owner publishes the read view after the storage write. Most replies also wait for that write.

A leader can evaluate ordinary Puts before Raft commits them, while their log write runs. The
reply waits until Raft commits the group in the same term, with the member still the leader.
Raft counts the leader only after its sync completes. So in a three-voter cluster, a commit above
the local persisted index needs both other voters to persist the entry. A stream receipt, a
learner, or a duplicate reply cannot supply a missing vote. Raft applies its current-term and
membership rules.

The worker evaluates one contiguous group against the applied state and earlier puts in the group.
The group must contain a pending client request. Each entry must belong to the current term.
A pending configuration change blocks preparation. The group fits 32 entries and 512 KiB of log
payload. Previous values and encoded mutations can use additional memory.
The owner can return these results while it holds the prepared changes in memory.
It waits for local log persistence and committed Ready delivery before it stores them.
While the prepared result is ahead of local state, new KV reads wait for local publication.
A crash discards this temporary group. The durable quorum supplies the same entries on recovery.
Early preparation accepts only ordinary puts. Transactions wait for the ordinary apply boundary.

Lease changes, Auth changes, membership, compaction steps, and empty entries end a group.
Grouping more scan requests needs an overlay that also merges scans and historical reads.

## Snapshot order and recovery

Automatic and membership checkpoints truncate the log through the member's base index. Their
Raft snapshot names the `view-` checkpoint of the base. The checkpoint is durable in S3 before
truncation. This follows etcd, where the Raft snapshot holds metadata and bbolt holds the state.

A manual checkpoint request waits for the Raft commit index observed when the request arrived.
It returns when the member's base covers that index. A leader sends the base record when Raft
requests a snapshot that local storage cannot supply. The follower opens the named checkpoint.
The snapshot holds no database image. See [shared state](shared-state.md#install).
The checkpoint job reads the base membership for the ConfState of the record. It scans no rows.
A blocking worker writes and syncs each local snapshot record under a unique temporary name.
The WAL worker renames the record and syncs its directory before it publishes the reference.
One synced WAL batch publishes its index, size, CRC32C, and metadata with log truncation.
The worker can then retire the previous file and reclaim covered WAL segments.
On restart, the worker verifies the referenced file before removing unpublished or retired files.
Restart opens a checkpoint at or above the truncation index and replays the later entries.
If state is behind the record, startup stops with an explicit error.
The record is a small descriptor, so the 64 MiB peer HTTP body limit does not bound the state.
Members use different positions in each automatic checkpoint interval. Their rank in the
configured peer list sets the position. Manual checkpoints bypass this schedule.
`durable_applied_index` in status is the last checkpoint or compaction boundary that the member
stored. `snapshot_index` is the durable log GC boundary.
SlateDB polls compaction and manifest updates every 100 ms. Slower polling caused L0 backpressure
during repeated checkpoints in [an earlier run](../results/before-background-snapshots.json).
Cloud deployments need their own polling and cost policy.

On receipt, persist the record and its WAL reference before installing the snapshot.
The worker must install it before applying later entries.
An older active batch can finish before installation, but it must not move state past the snapshot.
Status must distinguish durable snapshot receipt from completed state installation.
Raft can acknowledge durable receipt while state installation is still pending.

On restart:

1. Open raft-engine and verify the node identity.
2. Open the newest checkpoint, or the checkpoint of the Raft snapshot record, and read its
   apply marker.
3. Install a newer durable Raft snapshot if required.
4. Replay committed entries after the recovered marker.
5. Serve state only through the recovered and subsequently applied prefix.

A crash after snapshot persistence but before state installation is recoverable.
Startup repeats installation from the durable snapshot payload.
No checkpoint may truncate entries above its pinned apply index.

## MVCC storage

SlateDB stores the current value for each key and one history record for each changed revision.
History records include deletions. The revision, key changes, and Raft apply marker use one batch.
Raft log replay and full snapshots restore both current state and historical versions.
The revision is independent of the SlateDB sequence number, which tracks the Raft apply index.

Point reads use the current-key index. Current range reads scan the requested key interval.
History rows sort by user key and then by revision, because the hex key encoding keeps key order.
A historical point read uses one descending scan that ends at the requested revision.
Two historical Range kinds first try the Watch journal after their revision: a count-only Range,
and a key-ordered Range with a positive limit and no filters.
A key that no later journal event names has the same current row now as at the revision.
The Range merges those current rows with the versions at the revision of the named keys.
It stops after `limit + 1` rows. Its count starts from the current-key count of the pinned view.
Each named key then adds or removes one. The first later event of a key shows whether the key
was live at the revision: a delete removes a live key, and a Put of a live key keeps its create
revision. The count therefore reads no history. Only named keys inside the page read a version.
The journal row of a revision shares its batch, and compaction keeps rows after the boundary.
The journal scan decodes only the event keys, types, and revisions, and the Range keeps at most
`limit + 1` old values.
A page then costs about `limit` rows plus a key decode of the writes after its revision.
It does not depend on the history size.
The count also walks the in-memory key order of the interval, as a current-revision count does.
Debug builds also read the history rows and check the result against them.

The other historical Ranges read the history rows of their key interval.
These are the sorted, filtered, or unlimited Ranges that are not count-only.
A Range also falls back when the view has no key order, or when the later journal has more
events than 1024 or the current-key count of the interval, whichever is larger.
This scan reads the versions of a key up to the revision by row key and decodes only one.
It reads up to eight later versions and then seeks past the rest.
A key with more than 16 versions up to the revision reads its current row instead.
If that row is newer than the revision, one descending scan reads the version.
The cost is about one row and one seek per key in the interval.
The scan passes each live row to the same response assembly as current Ranges, so a historical
Range also keeps at most `limit` rows. It decodes a value only for a kept row or, in a value
sort, to compare it. A key read through its current row or the descending scan decodes the
whole row.
Range scans set `cache_blocks`, so repeated scans read blocks from the state block cache.
SlateDB scans otherwise bypass that cache and fetch every block from the object store.

Compact stores the boundary and a progress record with the apply marker in one SlateDB batch.
It does not advance the KV revision. Reads below the boundary return the standard
compacted-revision error at once. Reads at the boundary remain valid.

Compaction keeps the latest version at or before the boundary for each key, including tombstones.
It keeps all newer versions. Current keys and their revision metadata remain unchanged.
Restart and snapshot installation restore the boundary, the progress record, and retained history.
Raft log GC remains separate from MVCC compaction.

Physical removal runs in later `CompactStep` Raft entries. The leader proposes one step at a time
and pauses 2 ms between steps. Each step scans about 2,048 rows and writes one SlateDB batch.
A step first hashes the rows for the retained compaction hash. It then removes old history
versions and their hash records in key order, removes old Watch events, and finishes the hash.
All versions of one key change in the same step. Every replica applies the same steps at the
same indexes, so the logical size and snapshots stay deterministic.
The progress record shares each step batch with the apply marker. A restart replays lost steps
from the Raft log. A later Compact waits in the record until earlier boundaries finish.
HashKV skips rows that the pending pass will remove, so its result does not depend on progress.
Quota accounting uses the stored row lengths. Each deleted row contributes its original size once.

Apply compares the logical size with the quota of the cluster claim. Every replica reads the
same claim, so every replica applies one quota. See [quota](operations.md#quota).

The `etcd/members` row also counts toward the logical size, so every replica must store the
same bytes. The membership that a member builds from its `--peer` and `--client-peer` flags stays
in memory. The leader proposes `SeedMembers` right after its election. On a state without the
row, this entry stores the membership of the leader. Later, cluster commands change the stored
row, and a rejected command writes nothing. Raft snapshots carry the stored row and nothing
else. Each seed also carries a digest of the row of the leader. See
[membership row](operations.md#membership-row).

A physical reply requires the finished pass and a member base that covers its own Compact index.
Writes can apply while the reply waits.
These replies do not use the 5 s proposal timeout. They wait until the client disconnects.
A forwarding member also waits for a base that covers the boundary.
A repeated physical request marks the pending boundary as physical. It waits for that boundary
before it returns the compacted error.
A storage error pauses apply on the step, which then runs again. See
[read faults](shared-state.md#read-faults).
Defragment rewrites the current SST set and waits for manifest publication.
SlateDB garbage collection reclaims obsolete objects later. Pinned checkpoints can retain them.

The diagnostic JSON keyspace is separate from the etcd keyspace and does not affect etcd revisions.

## Watch and Lease

Each MVCC write stores ordered Watch events with the key changes and revision in one batch.
The [key index](#key-index) section describes how an event refers to its previous value.
A transaction keeps request order within one revision. Lease revocation deletes all attached keys
at one revision. Watch replay uses this journal after restart and snapshot installation.
Compaction removes events below the boundary. Events at the boundary remain available.
Previous values are omitted when the revision before the event is below the boundary.
A watch that needs compacted history is cancelled. Progress never passes undelivered events.

Watch runs on the receiving replica and can lag the leader. It does not provide linearizable reads.
After each apply job, the node publishes the new read view, then that job's journal rows.
The Raft owner queues them to a fan-out task in order, and does not wake the streams itself.
The fan-out task publishes the newest queued view once, then the queued batches in order.
A new stream subscribes through the same queue, so it starts after the batches queued before it.
A Watch create barrier also answers through this queue, after the batches of the Puts it waits for.
The feed is an in-memory broadcast channel with 1,024 batches.
The channel drops a batch when every stream has read it.
The batches that it still holds have at most 128 MiB of journal rows and history rows together.
This counts the encoded rows. Decoded events, and batches that a stream task has taken from the
channel, are outside this bound.
A batch with more than 4 MiB of journal rows, a batch that would pass the 128 MiB, or a snapshot
installation is incomplete.
The 128 MiB also counts the batches that wait in the fan-out queue. The owner queues a batch
that would pass it without rows, so the queue stays bounded while the fan-out task waits for a
worker.
Each stream filters feed events in memory for its synced watchers.
A watcher that starts in history, follows a feed gap, or follows an incomplete batch reads the
journal from the newest pinned view. That scan runs in the stream task, not on the apply worker.
One scan page serves all such watchers of the stream and contains at most 32 revisions.
Each delivered revision advances the watcher start revision, so the feed handoff has no duplicates.
The output channel buffers 32 responses.
A stream has no watch limit, as in etcd. Watcher state grows with the watchers of the stream; the
create queue and the output channel bound only the requests and responses in flight.
Automatic progress uses the configured progress interval, 10 seconds by default.
A stream check runs at that interval, or every second if shorter. It sends automatic progress and
rechecks token expiry.
Progress replies follow all events through their reported revision. Future watches delay progress.
The fragment option splits large responses near 1 MiB. Each encoded response must fit within 64 MiB.

Lease grants, revocations, expiry, TTL queries, and listing enter Raft.
The leader serves KeepAlive without a Raft entry or a disk write, as etcd does.
A follower returns `not leader`, and its gRPC layer forwards the request to the leader.
Each renewal waits for a ReadIndex proof from a quorum in the current term.
Renewals that arrive during one proof round share the next proof.
The leader then waits until it applies the proof index and extends its in-memory deadline.
A minority leader cannot get a proof, so it cannot acknowledge a renewal.
The leader measures expiry with a monotonic clock.

The leader proposes expiry only after the deadline passes. A renewal after the deadline fails.
It returns TTL 0, and the deadline does not move again in that term.
So an expiry proposal in one term cannot race a renewal in the same term.
An expiry proposal from an older term commits before the first entry of the current term.
A renewal waits for apply through its proof index, so it sees the result of that expiry.
Expiry also includes the lease grant generation. An old expiry cannot remove a new grant.
With Auth enabled, KeepAlive keeps its Raft path, because apply checks attached key permissions.
That entry sets a new generation, so an older expiry has no effect on the renewed lease.
Lease metadata, attached key deletion, Watch events, and the apply marker commit together.
Followers do not expire leases from their local clocks. SlateDB TTL does not control leases.

The minimum TTL is etcd's `minTTL`, 1.5 election timeouts in whole ticks rounded up to seconds,
but never below two seconds. The proposer raises a shorter grant, so apply does not depend on a
member's flags; a leader renews a shorter stored lease for the minimum. A new leader gives each
surviving lease its full granted TTL plus one election timeout from its first deadline build, as
etcd's Promote does: one second by default. A Grant or KeepAlive entry of an earlier term that it
applies later gets the same deadline, and a renewal never moves a deadline earlier. A lease granted
in the leader's own term gets its TTL, as in etcd.
Local renewals are lost on leader change. The service does not checkpoint remaining TTL.
A renewal is cancelled if it would finish more than that extension after the leader asked for its
proof; `slatedb_etcd_lease_renewals_cancelled_total` counts them.
The old leader therefore cannot promise an in-memory renewal later than the deadline the next
leader sets: the next leader wins a vote from a member that acknowledged the proof, so it takes
office after the proof request.
This order holds for a leadership transfer too, whose vote skips the leader lease of check_quorum.
A Grant, or a KeepAlive through the log when Auth is on, is acknowledged when the old leader
applies it. A cut-off old leader that applies late can acknowledge past the new deadline; etcd has
the same limit.
Repeated leader changes can extend a lease's lifetime.
Loss of quorum delays deletion until a majority can commit it. Clients must not treat TTL as a
maximum lifetime or use lease expiry alone to fence external writes.
Lease key lookup and revocation read the keys of the lease from the key index, not from a scan.
Revocation deletes each attached key, so a lease with many keys can delay the apply worker.

## Authentication and administration

The apply owner persists authentication changes in the same sequence as KV operations.
A secured proposal carries a token or a verified certificate identity.
Apply checks permissions after all earlier changes. A queued write cannot use a revoked grant.
Transactions require permission for comparisons and both branches. Lease operations check attached
keys.
A watch belongs to the user that created it, and does not end with the token. Watch streams recheck
the range permission of each watch on auth changes, before event delivery. A watch whose user lost
the permission is canceled, and the other watches of its stream go on. etcd keeps such a watch.
Password checks use blocking workers. Raft carries bcrypt hashes and issued tokens, never passwords.

Membership changes use Raft configuration entries. Only one configuration change can remain pending.
Apply validates the change again and produces either the new configuration or a no-op.
The Raft owner applies that configuration before advancing its applied index.
Each membership change triggers a checkpoint with the configuration at that snapshot's index.
A new member receives a snapshot record that names a `view-` checkpoint, not the data.
A new learner starts with an empty configuration and installs a membership snapshot before replay.
Durable membership takes precedence over startup transport addresses after recovery.
Peer updates publish the member name and client URLs through the trusted Raft transport.
A member that was added but has not started has an empty name, as in etcd.
Leader transfer returns after Raft observes the target leader, or reports a timeout.

TLS uses separate client and peer listeners. The peer listener requires a trusted client certificate
when explicit peer TLS is configured. Use separate certificate authorities for the two listeners.
Only the peer listener accepts a forwarded certificate identity.
The client listener ignores peer forwarding headers. Verified client certificate CNs map to users.
The plaintext local mode retains trusted diagnostics. It is not a hostile multi-user boundary.

Status and serializable member lists read local applied metadata during quorum loss.
HashKV and linearizable member lists use a ReadIndex barrier.
HashKV, Hash, and `/debug/value` read a pinned view of the applied state outside the apply worker.
One hash runs at a time, and it stops when its client leaves.
HashKV follows etcd revision encoding, compaction filtering, and retained compaction hash semantics.
Databases from older binaries without Watch journals or HashKV revision records are unsupported.
Quota checks use logical stored bytes. Replicated alarms stop writes until an administrator clears
them.
This quota is not a filesystem capacity limit.
The apply worker keeps a derived count of keys and values under `etcd/`.
Each batch keeps the final mutation per key and reads each old value once.
The worker updates the counter only after the overlay accepts the atomic batch.
Quota reads cost O(1). The key index supplies old current-row lengths without a read.
Append-only MVCC, Watch, and hash records skip quota lookups for keys absent before the batch.
Other changed logical keys with unknown lengths cost one point read each.
Each state batch stores the counter in `meta/logical-size`. Startup and install read it.
They scan the N logical records once when the row is absent, when its index is not the apply
marker, or when it has no count per row kind. A build with debug assertions also scans after a
matching counter and compares the two. A release build uses a matching, complete counter.
Snapshot replacement uses the same batch path.
Snapshot import accepts only the current format, version 4.
Each member caches immutable SST data in two weighted Moka caches. One holds data blocks, 64 MiB
by default. The other holds SST indexes, filters, and stats; the server sizes it from the memory
limit (see [configuration](configuration.md)). A local disk cache holds
SST parts.
Moka admits an entry only if it is more frequent than all entries it would evict together.
A shared cache full of 4 KiB blocks thus rejects every multi-MiB SST index.
These budgets are separate from Raft log memory. They have no time-based expiry.
The weight limit covers cached entries; allocator and cache overhead can add resident memory.
Tests compare the counter with a full scan after state changes, restart, and DST recovery.

Compact applies its boundary at once. Bounded Raft steps then remove obsolete rows.
A physical reply waits until the member's base covers the finished target.
The apply worker accepts later entries while the reply waits.
Defragment rewrites SSTs through the SlateDB compactor.
Both operations run on the apply worker. Slow state work cannot stop Raft heartbeats.
Compactor failures return RPC errors; they do not stop the Raft owner.
Native snapshot export includes SHA-256 and uses bounded response chunks. It streams the image
from a pinned view. Its cost grows with the live rows and the retained history.
Snapshots contain authentication, membership, alarms, leases, and revision metadata together.

## Monitoring

Each member owns a Prometheus registry. Scrapes take a short Raft sample and read the manifest
outside the Raft loop. File handles measure actual WAL I/O. The client listener counts gRPC
messages and final statuses. See the [metrics contract](metrics.md).

## Storage and deployment architecture

The cluster keeps one SlateDB in S3. The leader writes it, and every replica reads checkpoints
of it under an in-memory overlay. This stores one copy of each SST and repeats no object-store
work. Publication, fencing, retention, and deletion follow the [shared state](shared-state.md)
design. The cost is one fault domain: a lost object affects every replica.

Cross-host operation needs secure peer transport, identity checks, and operational controls.
Measurements must include the real gRPC and MVCC path, remote storage, and independent disks.
Local JSON benchmarks do not establish remote-store latency or cost.

## Limits

- Large scans do not have bounded memory yet. A Lease change that runs while a read view holds
  the lease table copies the whole table.
- Remote tests use three local guests, not independent hosts or availability zones.
- DST controls log job execution and completion through the real storage executor. It does not
  simulate partial sector writes, operating-system scheduling, or SlateDB background work.
- Mixed binary versions are outside the contract.

See the [roadmap](../ROADMAP.md) for planned work and the [test guide](../tests/README.md) for
coverage. See the [benchmark guide](benchmarks.md) for Linux CPU sampling.
