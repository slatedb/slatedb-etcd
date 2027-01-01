# Administration and compatibility limits

The service implements the etcd v3 administration wire API over one Raft group.
Use the official etcd v3.6.5 client or `etcdctl` for the supported operations.
It is not a supported Kubernetes backend or a binary replacement for etcd.

## Authentication

Create a root user and grant the root role before enabling authentication:

```sh
etcdctl --endpoints=http://127.0.0.1:7001 user add root
etcdctl --endpoints=http://127.0.0.1:7001 user grant-role root root
etcdctl --endpoints=http://127.0.0.1:7001 auth enable
etcdctl --endpoints=http://127.0.0.1:7001 --user=root auth status
```

Users, roles, range grants, password hashes, tokens, and auth revisions replicate through Raft.
Authentication uses random tokens by default. `--auth-token` also accepts an RS256 key pair:

```text
jwt,pub-key=/path/public.pem,priv-key=/path/private.pem,sign-method=RS256,ttl=300s
```

All nodes must use the same token configuration. The token store has a 10,000-token limit.
As in etcd, each use of a random token keeps it good for `--auth-token-ttl` seconds more, 300 by
default. A use on one member keeps the token on all members, so the end of a token is replicated.
To save writes, a use moves the end only after a fifth of the lifetime. A token without a use
therefore ends after one to 1.2 lifetimes. An RS256 token has the fixed lifetime of its `ttl`.
A new password and the deletion of a user end the tokens of that user. Disabling Auth ends all of
them. An RS256 token stays valid until it expires, but KV requests refuse it after any Auth change,
as in etcd. The official client obtains a new token when required.
TLS client authentication can use a certificate CN as the user name, including passwordless users.
Use TLS for password authentication on an untrusted transport.

## TLS listeners

Set separate client and peer ports. Repeat the peer and client addresses on each initial member.
For node 1, the relevant options are:

```sh
--listen 127.0.0.1:7001 --peer-listen 127.0.0.1:7101 \
--peer 1=https://127.0.0.1:7101 --peer 2=https://127.0.0.1:7102 \
--peer 3=https://127.0.0.1:7103 \
--client-peer 1=https://127.0.0.1:7001 --client-peer 2=https://127.0.0.1:7002 \
--client-peer 3=https://127.0.0.1:7003 \
--cert-file client-server.pem --key-file client-server-key.pem \
--trusted-ca-file client-ca.pem --client-cert-auth \
--peer-cert-file peer.pem --peer-key-file peer-key.pem --peer-trusted-ca-file peer-ca.pem
```

Certificates must contain the advertised IP address or DNS name in their SAN extension.
Peer TLS requires client certificates. Keep peer and client trust roots separate.
The peer listener carries Raft, forwarded requests, and trusted diagnostic controls.
The client listener carries only gRPC services and cannot supply a forwarded peer identity.
Remote listeners require `--allow-remote` and mutual TLS on separate ports.
See [remote storage](remote-storage.md).
Certificate, key, and CA files reload without a restart; see
[configuration](configuration.md#tls-and-auth).
`--auto-tls` and `--peer-auto-tls` generate self-signed certificates, as in etcd. See
[configuration](configuration.md#tls-and-auth).

## Member changes

MemberAdd, MemberAddAsLearner, MemberUpdate, MemberRemove, and MemberPromote use the official API.
Use a learner when replacing or adding a server. `--max-learners` sets how many learners the
membership can hold, one by default as in etcd. The leader's value applies to each add.
Unlike an etcd learner, a learner here serves linearizable reads and Watch, so extra learners
can serve reads. A joining learner gets a checkpoint name, not the database, from the
leader. It reads the checkpoint from S3 to rebuild its key index, which can fill its SST disk cache.

1. Add its peer URL with `etcdctl member add NAME --learner --peer-urls=URL`.
2. Start the new process with the returned member ID, `--join`, and the same cluster ID.
3. Supply the full current peer map, including the new member. Configure its client address as
   above.
4. Wait for snapshot installation and log catch-up. Then call `member promote ID`. In shared
   state mode, the learner must also prove write access to the shared state. The first call
   then fails with a retryable error and starts the check. Call it again after some seconds.
5. Use `move-leader ID` when the new voter should become leader.

### Read replicas

A read replica is a learner started with `--replica`. It serves reads and Watch like any learner.
While it runs with the flag, `member promote` fails with `FailedPrecondition` whatever its S3
credentials allow. A voter started with the flag stops with an error. A replica needs only read
access to the shared state.

Add each replica as a learner and start it with `--join --replica`. Each one uses a learner slot.
Set `--max-learners` on the voters to the number of replicas plus one, so that a new voter can still
join as a learner. Remove a replica with `member remove`.

What a client sees on a replica:

- Linearizable reads use ReadIndex through the leader and wait for the replica to apply that
  index, so they are as fresh as on the leader.
- Serializable reads and Watch use the replica's applied state, which can trail the leader. Its
  lag is the leader's `etcd_server_proposals_applied_total` minus the replica's.
  Serializable reads that move between replicas are not monotonic.
- Writes are forwarded to the leader. The reply waits until the replica has applied the write,
  so a later read on the same replica sees it.

Clients reach replicas through explicit endpoints: clientv3 auto-sync drops learners. One way is
a TCP load balancer or a Kubernetes Service per zone over that zone's replicas, with
`/readyz?exclude=non_learner` as the health check (plain `/readyz` fails on a learner, as in
etcd), and the clients of the zone (for example kube-apiserver
`--etcd-servers`) pointed at it.

Each replica adds leader work: its copy of the log and the messages of linearizable reads.
Measure leader CPU when adding many replicas.

MemberUpdate changes where members dial that peer. As in etcd, a working connection stays open.
Raft and forwarded requests use the new URL after that connection fails.

Keep the same bootstrap arguments when restarting an existing data directory.
The persisted membership controls voting and transport after recovery.
A removed member ID cannot rejoin. Do not reuse its old data directory for a new member.
Strict reconfiguration checks protect quorum by default. Disabling them can make a cluster
unavailable.

## Maintenance and storage

Status returns local identity, Raft progress, size estimates, quota, and alarms.
The gRPC health service checks quorum and local apply progress.
`--quota-backend-bytes` limits logical data bytes. Zero selects the default 2 GiB limit.
A negative value disables the limit. The members share the quota of the cluster claim; see
[quota](operations.md#quota). Status returns the flag, as etcd does, unless the cluster quota
differs from it.
The limit can be exceeded by one request. It does not reserve free disk space.
NOSPACE alarms reject writes; deletion and compaction can free logical space before alarm disarm.

Physical Compact waits for the MVCC deletion batch to flush to SlateDB.
Defragment rewrites the current SST set and waits for the replacement manifest.
It waits up to 30 s for the compaction and 20 s for its checkpoint. A wait that ends first returns
`Unavailable`. After a compaction timeout, the compaction goes on, and the next Defragment waits for
it. Retry until it succeeds. After a checkpoint timeout, or when the leader opens its writer again,
a retry starts a new compaction.
Only stored data that does not decode returns `DataLoss`.
Both are polling deadlines: a store call in progress at a deadline finishes first, and a poll at
the deadline can still see the job done. The server ends its own wait for the Defragment after 60 s,
and a client deadline can end the call earlier with `DeadlineExceeded`.
Neither operation promises immediate filesystem shrinkage. SlateDB retains objects needed by
checkpoints and reclaims obsolete objects through its own garbage collector.

HashKV uses etcd's CRC32C revision encoding and compaction semantics.
Databases created before the hash journal cannot return a complete HashKV result.
The deprecated Hash RPC hashes native records. Its result cannot be compared with a bbolt backend
hash.

Snapshot streams the native state image with a trailing SHA-256 digest.
Save it with `etcdctl snapshot save` or the
[native export tool](operations.md#backups-and-restoration).
The server pads the membership row with JSON spaces, so the file length passes the etcdctl check.
It includes auth, membership, alarms, leases, and MVCC metadata.
It is not an etcd bbolt backup and cannot be restored with `etcdutl`.

Restore it with `--restore-snapshot /path/native.snapshot` when starting each new member.
Use new, empty data directories, a new cluster ID, and the same new peer map on all restored
members.
The restore path verifies the checksum, replaces membership, and invalidates old auth tokens.
It retains KV revisions, compaction, leases, users, roles, and alarm types.
Each lease gets generation 1. The source generation is a Raft index of the old log.
A restart of a restored member ignores `--restore-snapshot` with the same file, after it read and
checked the file. Remove the flag to save that time. Existing directories are never replaced.
A damaged checksum stops restoration before any data directory is created.
The member pins its applied view and streams the image from it. It creates no checkpoint.
Writes continue while the stream runs and do not reach the image.
The image holds every write that the cluster acknowledged before the call. When no quorum confirms
this within 3 s, the member logs a warning and streams the state that it applied, as etcd does. So
the last member of a lost majority can still give a backup.
The server holds a few 64 KiB messages, not the image, so the image has no size limit.
Restore decodes one row at a time, so one encoded row can have at most 64 MiB.
The auth row holds all users and roles and is the row that can grow this large.
A backup checks every row before it sends the first message. It returns ResourceExhausted for a
larger row, so it never publishes an image that restore rejects.
The server reads the view twice: first to count the rows, then to send them.
The backup view is exempt from `--view-pin-max`. The stream ends with Unavailable when the client
takes no message for 60 s. The first pass does not count.
A member streams at most 4 backups. The overlay segments that they keep after a base switch
count against `--overlay-max-bytes`. So a backup of a full overlay can start.
A backup above a limit returns ResourceExhausted; retry it later. When base switches leave the
kept segments above the limit, the oldest backup ends with Unavailable.
See [backups](shared-state.md#backups).
A restore checks the file in one pass and then writes 4 MiB batches. It writes the rows once into
the shared database. The second pass must read a file with the checked digest. Only the member
that created the restore input writes the rows. The other members wait for it. If it stops, start
it again with the same file. It continues after the last stored row. The restored Raft log starts
at N, the copied row count plus one. Endpoint status can show a higher applied index after the
election. KV responses retain the snapshot's MVCC revision until the next modifying transaction.
A member serves no request until its restore completes, so give startup probes and service start
timeouts that time.
See [the shared restore](shared-state-guide.md#operations).

### Recover a lost cluster

Use this when a majority of the members lost their data for good. A backup of the last member, or
an older one, does not have the last writes that the cluster acknowledged. A plain restore is then
not safe: clients can hold revisions that the new cluster gives to other writes, and an owner key
can name a client that gave its ownership up in a lost write.

1. Mark the old cluster as replaced:

   ```sh
   slatedb-etcd retire --s3-bucket <bucket> --s3-prefix <prefix> --cluster-id <old cluster ID>
   ```

   Every member reads the mark when it starts and then every 10 s. A marked member never leads, so
   the old cluster accepts no write, also when lost members come back later. A member that cannot
   read the object store does not see the mark.

   Wait 30 s. Then check that `/status` of every member that answers has `"retired": true`. A slow
   store can delay the mark by some more seconds. Go on only when each member has it.

   Did you mark the wrong cluster? Delete the object `shared/retired.json` under its prefix and
   restart all its members. Never do that once a new cluster has served clients.
2. Get a backup with the highest applied index that you can find:
   - Save one from each member that still answers, with `etcdctl snapshot save`. A member without
     a quorum gives its own state, also after a restart. Endpoint status shows its applied index.
   - Export the newest checkpoint from the object store. This works when every data directory is
     lost. The checkpoint misses the writes after the last publication. While clients write, the
     leader publishes at least every `--view-max-age`, 10 s by default:

     ```sh
     slatedb-etcd export --s3-bucket <bucket> --s3-prefix <prefix> --cluster-id <old cluster ID> \
       --output old-cluster.snapshot
     ```

     The command prints the `applied` index, the `revision`, and the time of the checkpoint. It
     changes no object, and it also works while the old cluster runs. `skipped` names newer
     checkpoints whose objects are gone, so the file misses more writes than usual.
3. Stop all members of the old cluster. A member that cannot read the mark can still serve.
4. Start the members of the new cluster as for a restore, and add `--recovery-bump-revision
   1000000000` on each. The number must be higher than the count of writes that can be lost.

The new cluster then differs from the backup in these points:

- The revision is higher by that number, and the cluster is compacted through it. A read or a
  watch from an older revision gets "required revision has been compacted" and must start again.
- It has no lease and no key that had one. Clients see an expired lease and create a new one.
  This follows the lease of each key in the backup. A key that lost its lease in a lost write is
  also gone.
- It has no key with a prefix that `--recovery-drop-prefix` names. Repeat the flag for more
  prefixes, with the same list on each member.

All other keys keep their value and their revisions. A new cluster removes their older versions in
the background. A member with other recovery flags than the first one refuses to start. The flags
have no effect after the first start. `--recovery-bump-revision` needs `--restore-snapshot`, so
remove them together.

Downgrade authenticates the administrator and accepts no target version: VALIDATE and ENABLE fail
with "invalid downgrade target version", also for 3.5. CANCEL has nothing to cancel and succeeds.
The SlateDB format cannot run an older etcd binary. No rolling binary downgrade is claimed.
Status advertises the compatible etcd API version, not a shared on-disk format.
