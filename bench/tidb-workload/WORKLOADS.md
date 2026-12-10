# etcd workloads of TiDB and PD

This file lists the etcd requests that TiDB and PD send, with rates and payload sizes. The load
tool copies each pattern. TiDB paths are in `pingcap/tidb` master `77d801c00b`. PD paths are in
`tikv/pd` `v8.5.8`, the PD release that embeds etcd `v3.5.15`, unless they name `master`.

TiDB uses the etcd server that PD embeds. All TiDB servers and the PD leader share it.

## Summary per TiDB server

| Pattern | Requests | Rate per TiDB server | Payload |
| --- | --- | --- | --- |
| Leases | 10 sessions, each one lease with a keepalive at TTL/3 | 0.42 keepalives/s | - |
| Owner elections | 5 `concurrency.Election` campaigns, 1 watch each | at start and failover | 36 B key value |
| Server info | 1 leased Put at start and restart | at start | ~500 B JSON |
| Topology | 1 Put without lease, 1 leased Put | 2 per 30 s | ~210 B JSON, 19 B |
| Min start TS | 1 leased Put | 1 per 30 s | 19 B |
| Server ID | create-if-absent Txn, then leased Put | 1 per 5 min | 36 B |
| Status claim | create-if-absent Txn with Else(Get) | at start | 36 B |
| Schema version watch | 1 watch on the global key | 1 event per DDL step | 1-10 B |
| Server state watch | 1 watch on one key | rare events | small |
| DDL ack (MDL) | Get, then ModRevision-guarded Put | 2 per DDL step | 1-10 B |

Idle steady state is about 0.42 keepalives and 0.1 writes per second per TiDB server. With
500 servers, this is about 210 keepalives/s, 50 writes/s, 5,000 leases, 5,500 keys, and
3,500 watches. A DDL step costs 2N+3 requests and about 3N watch events for N servers.

## TiDB sessions and leases

Each session is `concurrency.NewSession` (`pkg/util/etcd.go:78`), so its client sends a
keepalive every TTL/3 on one shared stream.

| Session | TTL | Source |
| --- | --- | --- |
| 5 owner managers: DDL, stats, bindinfo, autoid, TTL job | 60 s | `pkg/owner/manager.go:266` |
| Schema version syncer | 90 s | `pkg/ddl/schemaver/syncer.go:237`, `pkg/ddl/util/util.go:75` |
| Server info syncer | 90 s | `pkg/domain/serverinfo/syncer.go:151` |
| Server state syncer | 90 s | `pkg/ddl/serverstate/syncer.go:118` |
| Topology | 45 s | `pkg/domain/serverinfo/syncer.go:444`, `info.go:38` |
| Server ID | 12 h | `pkg/domain/domain.go:2756,2818` |

Keepalives per server: 5/20 + 3/30 + 1/15 = 0.42 per second.

## Owner election

`pkg/owner/manager.go` runs one loop for each owner key:

- `Campaign` (`:407`) is `concurrency.Election.Campaign`: a Txn that creates
  `<key>/<lease hex>` if absent, then a Get with `WithLastCreate` and `WithMaxCreateRev`, and a
  watch on the previous candidate until it is deleted. Every non-owner keeps one such watch.
- `getOwnerInfo` (`:468-494`) reads the first-created key with `WithFirstCreate`.
- `watchOwner` (`:621-650`) watches the exact owner key from the read revision + 1 until a
  DELETE, the end of the session, or the end of the context.
- `SetOwnerOpValue` (`:560-597`) is a Txn with `ModRevision(ownerKey) == modRev` that writes the
  new value with the same lease. It runs during upgrades.
- `ResignOwner` (`:305`) calls `Election.Resign`. Shutdown revokes the session lease
  (`:427-438`).
- `AcquireDistributedLock` (`:665-710`) makes a new session and locks a `concurrency.Mutex`. The
  bootstrap lock uses a 10 s TTL (`pkg/session/bootstrap.go:215`); DDL ingest uses another
  (`pkg/ddl/ingest/backend.go:252`).

Owner keys: `/tidb/ddl/fg/owner` (`pkg/ddl/util/util.go:58`), `/tidb/stats/owner`
(`pkg/statistics/handle/handle.go:45`), `/tidb/bindinfo/owner`
(`pkg/bindinfo/binding_handle.go:30`), `tidb/autoid/leader` (`pkg/autoid_service/autoid.go:48`),
and `/tidb/ttl_job_manager/leader` (`pkg/ttl/ttlworker/job_manager.go:51`). Log backup adds one
more when it is enabled (`br/pkg/streamhelper/advancer_daemon.go:62`).

## Schema version sync

`pkg/ddl/schemaver/syncer.go`:

- `Init` (`:229-247`): a Txn that creates `/tidb/ddl/global_schema_version` only if its
  `CreateRevision` is 0, then a session, a watch on the global key, and a leased Put of
  `/tidb/ddl/all_schema_versions/<id>`. Every TiDB server runs the Txn, so all but the first
  fail the compare. The tool counts these as `cmp_fail`, not as errors.
- The owner writes the new version with a plain Put (`:333`, called from
  `pkg/ddl/job_worker.go:1174`).
- Each server reloads on the watch event (`pkg/infoschema/issyncer/syncer.go:322`).
- With metadata lock (MDL), the default since v6.3, the server acks with
  `PutKVToEtcdMono` to `/tidb/ddl/all_schema_by_job_versions/<job>/<id>` (`:315`,
  `pkg/infoschema/issyncer/syncer.go:286`). That is a Get, then a Txn with
  `ModRevision == prev`, without a lease (`pkg/ddl/util/util.go:323-366`).
- The MDL owner lists the job prefix, then watches it from the next revision with
  `WithRequireLeader` (`:498-545`). After an error, for example a compaction, it waits 1 s
  (`:492`) and lists again. To wait for a version, it lists `/tidb/server/info` (`:470`) and
  waits up to 1 s for the watch to show every server at the version (`:405-466`). It then
  deletes the job prefix (`pkg/ddl/job_scheduler.go:738`).
- Without MDL, the server writes its leased self key, and the owner sleeps 50 ms and polls the
  `/tidb/ddl/all_schema_versions` prefix every 20 ms (`:351-406`).

Each DDL job makes one to five schema version steps. Fast DDL can run many jobs at once with
different job IDs. The tool runs one step per job at a fixed rate, with concurrent jobs.

## Server discovery

`pkg/domain/serverinfo/syncer.go`:

- Server info: a leased Put of `/tidb/server/info/<id>` (`:202`), about 500 bytes of JSON.
  `GetAllServerInfo` is a prefix Get (`:293`). DDL, MDL, and other code call it.
- Status claim (`status_endpoint_claim.go:192-236`): a Txn with `CreateRevision(key) == 0` that
  puts the server ID under the lease, with `Else(Get)`. When the lease changes for the same ID, a
  second Txn checks the value and the `ModRevision`. The key is
  `/tidb/server/status_addr/<host:port>` (`:38`).
- Topology: `/topology/tidb/<ip:port>/info` without a lease (`:470`) and `.../ttl` with the
  topology lease (`:488`), stored again every 30 s (`:553`).
- Min start TS: a leased Put of `/tidb/server/minstartts/<id>` every 30 s (`:405`,
  `pkg/domain/infosync/info.go:620-626`).
- Server ID: Grant 12 h, a create-if-absent Txn on `/tidb/server_id/<n>`, then a leased Put
  every 5 minutes (`pkg/domain/domain.go:2745-2758,2862-2866,2948-2978`).

## PD leader

| Pattern | Requests | Rate | Source |
| --- | --- | --- | --- |
| Leader lease | Grant 5 s, Txn create-if-absent with lease | at campaign | `pkg/election/leadership.go:166-205` |
| Lease keepalive | `KeepAliveOnce`, a new stream each time | every 1.67 s | `pkg/election/lease.go` keepAliveWorker |
| Leader watch | 1 watch on the leader key | - | `pkg/election/leadership.go:254` |
| TSO window | Get leader, Get timestamp, Txn comparing both values, Put | every 3-5 s | `pkg/storage/endpoint/tso.go` |
| Min resolved TS | Put | every 1 s | `server/cluster/cluster.go:2476-2497`, `config.go:215` |
| ID allocator | Txn comparing leader and old end, Put new end | per 1,000 IDs | master `pkg/id/id.go:159-215` |

The TSO save interval equals the leader lease: 5 s in v8.5.8 (`server/config/config.go:178,230`).
Earlier releases used 3 s. The tool uses 3 s. PD master also reads the leader key in the TSO
Txn (master `pkg/storage/endpoint/tso.go:71-117`); the tool does that too. Region metadata goes
to the local region storage, not to etcd.

## What the tool does not copy

- TiKV, TiFlash, TiCDC, and BR traffic, for example service GC safe points.
- The reload of the schema from TiKV. The tool acks on the watch event at once.
- The 50 ms MDL check tick (`pkg/infoschema/issyncer/syncer.go:53`). The tool acks without it.
- PD heartbeat 500 ms and election 3 s Raft settings. The tool ran both servers with defaults.
