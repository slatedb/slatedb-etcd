# slatedb-etcd

**An etcd v3 compatible server that keeps one copy of its state in S3.**
Existing etcd clients work without change. A new follower gets a checkpoint name from the leader
and reads the database from S3. The server is written in Rust with `raft-rs`, `raft-engine`,
and SlateDB.

> [!WARNING]
> **Early development.** APIs, flags, and on-disk, S3, and backup formats can change in any
> release without a migration path. Do not use it for data that you cannot rebuild.

```mermaid
flowchart LR
    client["etcd clients<br/>(etcdctl, Go client, Kubernetes)"]
    subgraph cluster["slatedb-etcd cluster"]
        leader["Leader<br/>Raft log on local disk"]
        f1["Follower<br/>Raft log on local disk"]
        f2["Follower<br/>Raft log on local disk"]
    end
    s3[("S3-compatible store<br/>one SlateDB for the cluster")]
    client -- "etcd v3 gRPC" --> leader
    client -- "etcd v3 gRPC" --> f1
    leader -- "Raft entries" --> f1
    leader -- "Raft entries" --> f2
    leader -- "writes SSTs and checkpoints" --> s3
    f1 -. "reads checkpoints" .-> s3
    f2 -. "reads checkpoints" .-> s3
```

A write commits when a quorum of members makes it durable in their local Raft logs. It does not
wait for an S3 upload. The leader writes the state to S3 in the background. Each member reads a
checkpoint of that state, under an in-memory overlay of newer writes.

## Why use it

| Task | etcd | slatedb-etcd |
| --- | --- | --- |
| Size storage | A bbolt database on each member's disk | One shared copy of state in S3 |
| Free quota after NOSPACE | Compact, defragment each member, disarm | Delete, compact, disarm |
| Recover a follower | Stream a snapshot from the leader | Open a shared checkpoint in S3 |
| Embed a member | The Go embed package | The Rust API on your Tokio runtime |

etcd counts unused pages of its database file toward the quota. Defragmentation blocks the member
while it runs. slatedb-etcd counts logical bytes, so it needs no defragmentation. Delete keys and
compact until usage is below quota, then disarm the alarm to resume writes.
See [administration](docs/administration.md#maintenance-and-storage).

## Try it in five minutes

You need Docker with Compose. This starts three members and a [RustFS][rustfs] object store:

```sh
git clone https://github.com/slatedb/slatedb-etcd.git
cd slatedb-etcd
docker compose up -d --wait
docker compose exec member-1 etcdctl endpoint health
docker compose exec member-1 etcdctl put hello world
docker compose exec member-2 etcdctl get hello
```

Compose pulls the `ghcr.io/slatedb/slatedb-etcd:main` image. If it cannot, it builds the image
from source, which takes about ten minutes. Stop one member and the cluster still serves writes:

```sh
docker compose stop member-3
docker compose exec member-1 etcdctl put still working
docker compose start member-3
docker compose exec member-3 etcdctl get still
```

The image runs as user and group 10001. Older images ran as root, so the member volumes of an
older demo belong to root. On the new image, these members fail with `Permission denied`.
Get the new image with `docker compose pull`, or `docker compose build` for a local build.
Then give the member volumes to user 10001. The members share the network of the `rustfs`
container, so start it first; this also works after `docker compose down` kept the volumes. The
RustFS volume needs no change.

```sh
docker compose stop member-1 member-2 member-3
docker compose up -d --wait rustfs
for member in member-1 member-2 member-3; do
  docker compose run --rm --no-deps --user 0 --entrypoint chown "$member" -R 10001:10001 /data
done
docker compose up -d --wait
```

A bind mount at `/data` needs the same owner. To discard the demo data instead, run
`docker compose down -v`, then `docker compose up -d --wait`.

Remove the cluster and its data with `docker compose down -v`.
The demo has no TLS or authentication and runs on one host.

### Troubleshooting

List the demo containers, including those that stopped. Check the logs for the member that restarts.

```sh
docker compose ps --all
docker compose logs member-1
```

If you remove the RustFS volume but keep a member volume, that member reports
`the store was replaced` at startup. To start fresh, reset the demo volumes together.
The first command deletes all member and RustFS data in the demo.

```sh
docker compose down -v
docker compose up -d --wait
```

The storage format can change between builds of the `main` image. If a new image cannot
read the old demo volumes after a pull, use the same reset.

To pin the member image, set `SLATEDB_ETCD_IMAGE` to a published tag.
For example, use `sha-c82532d` for commit `c82532d`.

```sh
SLATEDB_ETCD_IMAGE=ghcr.io/slatedb/slatedb-etcd:sha-c82532d docker compose up -d --wait
```

To build the member image from your local checkout, run this command.

```sh
docker compose up -d --wait --build
```

[rustfs]: https://github.com/rustfs/rustfs

### Run Kubernetes on it

The `kubernetes` profile starts [k3s][k3s] with the three members as its datastore:

```sh
docker compose --profile kubernetes up -d
docker compose exec k3s kubectl get nodes
```

`kubectl` runs inside the k3s container, so the demo opens no host port.

See [Kubernetes status](#kubernetes) for what we test and what is missing.

[k3s]: https://k3s.io

### Monitor it with Prometheus

The `metrics` profile starts Prometheus and scrapes all three members every five seconds:

```sh
docker compose --profile metrics up -d
```

Open <http://127.0.0.1:9090> and query `etcd_server_has_leader`.
The result has one series for each member. Stop the profile with `docker compose down`.
See [Prometheus metrics](docs/metrics.md) for the available signals and example queries.

## Build from source

The [quick start](docs/getting-started.md) has the prerequisites, the RustFS fixture, and one-
and three-member clusters. In short, with Rust 1.91.1, a C/C++ toolchain, and `protoc`:

```sh
scripts/cargo.sh build --locked --release
python3 scripts/rustfs_fixture.py --env-file tmp/rustfs.env   # keep this terminal open
```

In a second terminal:

```sh
. tmp/rustfs.env
target/release/slatedb-etcd \
  --id 1 --listen 127.0.0.1:7001 --peer 1=127.0.0.1:7001 \
  --dir tmp/demo/node-1 --cluster-id demo \
  --s3-bucket "$SLATEDB_S3_TEST_BUCKET" \
  --s3-endpoint "$SLATEDB_S3_TEST_ENDPOINT" --s3-allow-http
```

Every cluster needs an S3-compatible store, also a single member. Use AWS S3 or another
S3-compatible service in place of RustFS. See [remote storage](docs/remote-storage.md).

## Status

### What works

| Area | Implemented behavior |
| --- | --- |
| KV and Txn | Binary data, MVCC, historical reads, nested transactions, and Safe ReadIndex |
| Watch and Lease | Durable event replay, progress, fragments, keepalive, expiry, and recovery |
| Lock and Election | The `v3lockpb.Lock` and `v3electionpb.Election` services of etcd |
| Auth | Users, roles, range grants, bcrypt passwords, simple tokens, and RS256 JWT |
| Cluster | Learner join, catch-up, promotion, member changes, and leader transfer |
| Maintenance | Status, health, HashKV, alarms, native backups, restore, and defragmentation |
| Transport | Client TLS, peer TLS, mutual authentication, and certificate identity |
| Storage | One shared SlateDB in S3, written by the leader; local SST disk cache |
| Embedding | Rust configuration, startup, quorum readiness, shutdown, and gRPC clients |

### Known limits

- Native backups differ from etcd bbolt snapshots. Use the native restore flag, not `etcdutl`.
- Binary Downgrade returns Unimplemented. Lease remaining TTL is not checkpointed.
- Large scans do not have a memory limit yet. Native backups stream with bounded memory, and
  each row has a 64 MiB limit.
- A lost S3 object affects every member, because the members share one copy of the state.
- Tests ran on one host and on three local virtual machines, not on independent physical hosts.

See [compatibility results and limits](COMPATIBILITY.md) before you choose a workload.

### Kubernetes

Kubernetes is not a supported backend yet. The compose profile runs k3s on slatedb-etcd for
evaluation. Full CI runs 108 original Kubernetes storage cases against both slatedb-etcd and
etcd. On a two-node k3s cluster, all 424 Kubernetes v1.34.1 conformance tests pass. See
[Kubernetes results](results/kubernetes/README.md) for the setup and the limits.

### Performance

We compared it with etcd v3.6.5 on one 4-core Linux host, with RustFS on the same disk.
49 of 60 cases reach 95% of etcd throughput or more. Small reads and writes run at 1.0x to 1.8x.
The weak cases:

| Case | slatedb-etcd / etcd |
| --- | --- |
| Random reads of 1M keys | 0.40x to 0.45x |
| Puts of 4 KiB to 64 KiB values | 0.47x to 0.63x |
| Puts of 64 KiB values | 10% of requests rejected: "too many pending requests" |
| Watch catch-up | 0.71x to 0.75x |
| Linearizable reads, three members, one client | 0.75x |

The full report and its method are in [etcd comparison](results/performance/etcd-comparison.md).
Real S3 adds latency that this local test does not measure.

## How we test

- The unchanged official Go client and 387 imported etcd v3.6.5 cases run against the service.
- Process fault histories go through the etcd model, Knossos, and Elle.
- A deterministic simulation controls message delivery, Raft time, and log and apply completion.
- CI also runs formatting, Clippy, fuzzing, and secret and link checks on each pull request.

See [test commands](tests/README.md) and the [upstream audit](tests/upstream/README.md).

## Contribute

We welcome contributions. Start with [CONTRIBUTING.md](CONTRIBUTING.md), then pick an issue
labelled [good first issue][gfi] or [help wanted][hw]. The [roadmap](ROADMAP.md) lists the larger
work. Ask questions in [Discussions][discussions].

[gfi]: https://github.com/slatedb/slatedb-etcd/labels/good%20first%20issue
[hw]: https://github.com/slatedb/slatedb-etcd/labels/help%20wanted
[discussions]: https://github.com/slatedb/slatedb-etcd/discussions

## Documentation

- [Quick start](docs/getting-started.md) and [documentation index](docs/README.md)
- [Architecture](docs/architecture.md) and [shared state design](docs/shared-state.md)
- [Configuration](docs/configuration.md), [administration](docs/administration.md), and
  [operations](docs/operations.md)
- [Rust embedding](docs/embedding.md) and [benchmarks](docs/benchmarks.md)
- [Security](SECURITY.md): trust boundaries and private issue reporting

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for upstream attribution.
Protocol definitions and imported tests come from etcd v3.6.5.
