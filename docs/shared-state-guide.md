# Shared state operator guide

Shared state is the only state mode. The leader writes one SlateDB for the whole cluster in an
S3-compatible store. Each member reads a checkpoint of it, its base, under an in-memory overlay
of newer applied batches. The design is in `docs/shared-state.md`. The flags are in
[configuration](configuration.md#shared-state).

## Properties

| Property | Shared state |
| --- | --- |
| Copies of each SST in object storage | One for the cluster; members also cache SSTs locally |
| S3 writes, flushes, and compactions | The leader only |
| Raft snapshot for a new member | A checkpoint name; the member reads S3 |
| Fault domain | A lost object affects all members |
| Write access | Every voter can write the shared prefix |
| Leader change | The writer clock must stay near the voter clocks |

Every cluster needs an S3-compatible store, also a single member. A data directory of the removed
replicated state mode, or of a member-local store, is not supported. A member refuses to start on
it.

## Object layout

```text
<prefix>/<sha256(cluster-id)>/
    shared/owner.json          the cluster claim: quota, initial voters, and store ID
    shared/retired.json        the mark of a cluster that another one replaced
    shared/bootstrap.json      written once after the first checkpoint
    shared/bootstrap-op.json   the one bootstrap operation: empty, or a snapshot restore
    shared/restore-input.json  the snapshot digest, row count, membership, and writer of a restore
    shared/state/              the one SlateDB: manifest/, compacted/, checkpoints
    member-<id>/binding.json   the member identity. It holds no state.
```

Each member keeps its Raft log in its local data directory. S3 does not replace the log.
All members use the same bucket, endpoint, region, and prefix. Later starts take the quota from
the cluster claim. A member with other initial voters than the claim refuses to open the writer.

### Shared store ID

The first voter creates the cluster claim, `shared/owner.json`, with a random store ID. The other
members read the ID from the claim. A member refuses a claim with no store ID or with an ID that
is not a UUID. Each member sends the ID with its Raft traffic and view reports. A member refuses
peer traffic with another ID, or with no ID, before Raft sees it.

So a member with the correct cluster ID and voters, but another bucket or prefix, cannot join the
quorum. It cannot open the checkpoints of the other store. Both sides increment
`slatedb_etcd_peer_store_refusals_total` and log this error at most every 10 s:

```text
ERROR refused a peer on another shared store: all members must use the same bucket and prefix
local=Some("<this store ID>") peer=Some("<peer store ID>")
```

`/status` shows the ID as `shared_state.store_id`. Compare it on all members, and compare their
bucket and prefix flags. Start a member with the wrong flags again with the correct bucket and
prefix and an empty data directory, because its binding keeps the old location.

A mismatch shows only that two members use different stores. It does not show which store is in
use or who owns it. Do not delete objects under the other prefix before you verify its owner and
that no member uses it.

The ID is a property of the objects, not of the location:

- A copy of the whole cluster namespace to another prefix copies the claim and its ID. Members
  on the copy accept members on the original. Do not run both.
- A native snapshot restore into a new prefix creates a new claim. That store is independent and
  has a new ID.

A member records the ID in its local `object-store.json` at its first open. At each later start,
it refuses a store at the same location with another ID or with no claim, before it writes:

```text
the data directory belongs to shared store <recorded ID>, but the store at this location has
store ID <new ID>: the store was replaced. Use the original store, or a new data directory
```

## Credentials and access

All voters of one trusted cluster share write access.

- Give each voter read and write access to `shared/`. Any voter can become the leader and the
  writer.
- At startup each member reads the shared claims.
- Each member, also a learner, writes its own `member-<id>/binding.json` at its first start.
- A learner only reads `shared/`. Give it the voter statements before you promote it.
  Promotion fails until the learner creates and deletes a scratch object under
  `shared/state/.probe/`. Give that prefix the same write policy as the rest of `shared/state/`.
  A policy that allows writes only to `.probe/` passes the check, but the new voter cannot write
  the state.
- Scope each credential to the cluster prefix `<prefix>/<sha256(cluster-id)>/`. Do not give a
  member access to the prefixes of other clusters.
- A credential that can delete objects can delete the state of every member. Keep backups and
  recovery copies under a separate credential and a separate prefix.

An S3 policy has these statements. `<cluster>` is the cluster prefix. A unit test,
`shared_members_touch_the_keys_of_the_guide_policy`, checks the keys that members use.

| Role | Action | Resource |
| --- | --- | --- |
| All | `s3:ListBucket` | the bucket, with the condition `s3:prefix` = `<cluster>/*` |
| All | `s3:GetObject`, `s3:PutObject` | `<cluster>/member-<id>/*` |
| Voter | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` | `<cluster>/shared/*` |
| Learner | `s3:GetObject` | `<cluster>/shared/*` |

## Checkpoints and retention

The leader flushes the shared database when its oldest unflushed write reaches
`--view-max-age`, or on request. It then creates one `view-` checkpoint and announces it through
Raft. Each checkpoint pins its SSTs, so storage grows with the number of kept checkpoints.

| `--view-retention` | Behavior | Storage cost |
| --- | --- | --- |
| `fenced` (default) | Deletes old checkpoints that no member reported in 10 min | Two plus pinned |
| `off` | The leader deletes no checkpoint | Each checkpoint keeps its SSTs |

`fenced` checks the writer epoch before each deletion, and a new leader waits 10 s for member
reports first. SlateDB 0.18.1 deletes a checkpoint without its own epoch check, so a deposed
leader can still delete a checkpoint that a member of the new leader pins. That member then
rebuilds its state from a newer checkpoint, and no read returns wrong data. #81 tracks the exact
fix. Keep `off` when you cannot accept this race. With `off`, storage grows without a bound: in
#188 the bucket held 8.0 GiB after 34 minutes, against 2.9 GiB with `fenced`. Checkpoint expiry
is future work. It needs recovery after an offline period longer than the lifetime, and follower
reads across missed renewals.

Manual cleanup with `off`:

1. Stop all members.
2. On each member host, read the checkpoint of the member's Raft snapshot record:

   ```sh
   slatedb-etcd shared-status --dir <data dir>
   ```

   The command prints the record index, its term, and its `checkpoint` ID. It reads the stopped
   member, so the record cannot change after the read. `GET /status` shows the same fields as
   `record_checkpoint` and `base_checkpoint` while the member runs, but they can change before
   the stop.
3. List the `view-` checkpoints of `shared/state` with the SlateDB admin API. Keep the newest
   one and each checkpoint from step 2.
4. Delete the other `view-` checkpoints. Run the SlateDB garbage collector to delete the SSTs
   that no checkpoint pins.
5. Start the members.

`slatedb_etcd_shared_view_checkpoints` reports the number of checkpoints after each publication.

## Clocks

The writer clock follows the local clock and never goes back. A new leader whose clock is behind
the stored writer time writes at once at the stored time. Its clock then runs at half speed until
the local clock passes it, so SlateDB's timeouts still run, at twice their length. `/status`
shows the lag at the writer open as `clock.behind_ms`, and
`slatedb_etcd_shared_clock_skew_milliseconds` exports it.

Keep host clocks synchronized with NTP, also on the host of a snapshot restore. A leader with a
fast clock moves the stored time ahead for twice that lead. Until then, SlateDB's GC and
checkpoint age limits are short by the remaining lead. See [Clocks](shared-state.md#clocks).

## Memory

- The overlay holds the applied batches above the base. It holds about `--view-max-age` of
  writes, or more when S3 is slow.
- New client writes wait before proposal while the overlay is above `--overlay-max-bytes`. A
  write that waits 5 s fails with `ResourceExhausted` "etcdserver: too many requests", as in
  etcd; it was not proposed. Membership changes fail at once. Apply waits above twice that
  limit. Raft still persists and acknowledges entries.
- `--view-pin-max` is a storage deadline of each read attempt. A read that runs again keeps
  its view. A native backup has no deadline. It ends when its client takes no message for 60 s.
- Reads and backups keep the overlay segments of their views after a base switch. Reads have no
  byte limit on these. Over `--overlay-max-bytes`, the oldest of at most 4 backups is stopped.
- The leader also holds the writer memtable, and SlateDB limits it. See the
  [memory bound per member](shared-state.md#overlay) for each term.

## Operations

| Operation | Behavior |
| --- | --- |
| Put, Txn, and reads | A follower reads its own base and overlay |
| Physical Compact | Each member applies the steps. The reply waits for a covering base |
| Defragment | Runs on the leader writer. A follower forwards it to the leader |
| Manual checkpoint, `POST /checkpoint` | Returns when the member's base covers the commit index |
| Status `db_size` | Read from the shared manifest. After 250 ms, the last known size |
| HashKV and Hash | Computed from the member's view |
| Native backup | Streams the member's view. See [backups](shared-state.md#backups) |
| `--restore-snapshot` | Seeds a new shared cluster at the copied row count plus one |
| MoveLeader | Requests a checkpoint first, then transfers the lead within 3 s |
| Alarms and quota | Cluster-wide. Every member applies the same counter and quota |

Defragment flushes the writer and compacts every SST into one sorted run. The leader then
publishes a new checkpoint, also at an unchanged index, and announces it. Each member switches
its base to the newer checkpoint at the same index, so it reads the compacted run without a
further write. Old checkpoints keep their SSTs until retention or a manual cleanup deletes them.
The call returns after the leader applied the announcement of that checkpoint. If the leader
changes first, the call fails with a retryable `Unavailable` error. Run it again on the new
leader.

MoveLeader first requests a checkpoint of the applied state. It transfers the lead when the
applied base covers the applied index of the request, or 3 s after the newest pending MoveLeader
request even if the base still trails that index. The new leader then materializes the overlay
above the base. The request fails after 10 s if the target does not lead.

A manual checkpoint keeps its commit index. When apply reaches that index, the leader requests a
publication that covers it. A follower sends the request to the leader in its view report, and
repeats it while it waits. The request also survives a leader change before the new writer
opens.

To restore a native snapshot, use a new cluster prefix and empty member directories. Start each
member with `--restore-snapshot <file>`. Each member first checks its file in one pass. The image
has no size limit. Each row has the 64 MiB limit of a backup.

1. Before any writer opens, a member claims the one bootstrap operation,
   `shared/bootstrap-op.json`, as a restore with the snapshot SHA-256 digest.
2. It then creates `shared/restore-input.json` with a create-only put. The input records the
   digest, the row count, the membership row, the alarm owner, the transform rules, and the
   writer. The writer is the member that created the input. Every later attempt uses the input,
   not its own flags.
3. Only the writer writes. It writes the rows in 4 MiB batches and flushes every 64 MiB or 10 s.
   Each batch also stores its last row number and the SHA-256 of the file through that row.
4. A last batch stores the apply marker at N, the copied row count plus one, with the membership
   and the logical size. The member then publishes the checkpoint at N and writes the bootstrap
   marker with the digest.
5. The other members with the same file wait for the marker. No member takes over from a
   writer that stopped. A restart of the writer with the same file reads the file through the
   last stored row, compares the digest, and continues after that row.
6. A member without the restore flag, also a joining member, waits for the marker of a pending
   restore. If the restore already created its checkpoint, the member writes the marker and
   opens on that checkpoint. Without a restore claim, an ordinary start claims an empty
   bootstrap. A joining member never claims it. Before any claim exists, it waits up to 60 s for
   the initial members to decide, and then fails. Start it again later.
7. Once the marker exists, a start reads only the marker. It does not read the restore objects
   or open the first checkpoint again.
8. A restore into a cluster that an ordinary start or another snapshot created fails. A file
   that differs from the stored rows also fails. Use a new cluster prefix.

The restored Raft log starts at N. Endpoint status can show a higher applied index after the
election. KV responses retain the snapshot's MVCC revision until the next modifying transaction.

A member serves no request until the restore completes. A large file takes minutes to check and
to write, so give startup probes and service start timeouts that time.

If the writer stops, the other members wait without a time limit. Start the writer again with the
same file and member directory while its Raft log is empty. It continues after the last stored
row at once. The `writer` field of `shared/restore-input.json` names the writer. The waiting
members also log it. If the writer cannot start again, abandon the restore. A second process of
the writer member fences the first one. The fenced process stops and does not open again.

### Abandon a partial restore

Make these checks first:

1. Every member process of the cluster is stopped.
2. `shared/bootstrap-op.json` has `"kind":"restore"`, and its `snapshot` field names your file.
   The field is the 32-byte digest at the end of the file in hexadecimal: the SHA-256 of the
   bytes before it. `sha256sum` of the whole file gives another value. Read the digest with
   `tail -c 32 <file> | xxd -p -c 32`. An ordinary bootstrap also has no marker before its first
   checkpoint. Only this check tells the two apart.
3. `shared/bootstrap.json` is missing.

Then delete every object under `shared/` except `shared/owner.json`: the `shared/state/` database
and its `shared/state.*` objects, `shared/bootstrap-op.json`, and `shared/restore-input.json`.
Keep `shared/owner.json`, because the member directories recorded its store ID. Then start the
restore again with the same member directories. The restore can use another snapshot file. Never
delete `shared/` objects of a cluster that has a bootstrap marker: they hold the state of all
members.

## Failure modes

| Case | Result |
| --- | --- |
| The leader stops with unflushed writes | The new leader materializes them from its overlay |
| The old leader is partitioned | Its writer is fenced. It cannot change the manifest |
| S3 is slow or down | New writes wait up to 5 s at the overlay limit. Apply pauses at 2x |
| One member cannot write to S3 | The lead moves once after about 30 s (see below) |
| No member can write to S3 | Each writer retries after at most 5 s. Reads continue |
| The writer cannot use the data | The writer halts and retries after at most 5 minutes |
| A writer step hangs for 30 s | The lead moves, or the writer drops the step and opens again |
| A checkpoint open fails | The member tries again with a backoff from 100 ms to 2 s |
| An announcement is lost | The writer announces the checkpoint again with the same backoff |
| A member reads a deleted SST | The read fails and can retry. Apply rebuilds from a newer base |
| The new leader's clock is behind | The writer writes at once at the stored time |
| The leader's clock is ahead of the voters | The writer writes at its clock |
| All members restart | Each member opens the newest checkpoint and replays its log |
| A member uses another bucket or prefix | Peers refuse its traffic. It cannot join the quorum |
| The shared database is lost | All members lose state together. Restore from a backup |

When one member alone cannot write to S3, the lead moves after about 30 s (`STALL`) and client
writes wait at the overlay limit until then: this slower handoff is the price of 30 retries per
store call, which let a writer ride through a short outage of the whole store.

`/status` reports the writer health under `shared_state.writer.health`: the failures in a row,
the time since the first one, the class and text of the last error, the fault mark, and the
pending close of a failed writer. A marked member is not an automatic handoff target until it
leads again and its writer publishes. Use MoveLeader to move the lead to it before that.
`shared_state.writer.handoff` names the target of a handoff in flight and the voters that the
incident tried.

## Metrics

See [shared state gauges](metrics.md#shared-state-gauges) and the
[read path counters](metrics.md#read-path-counters).
