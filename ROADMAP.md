# Roadmap

This list gives the direction of the project. It is not a schedule.
Each item links to an issue when one exists. Comment on the issue before you start large work.
The [architecture](docs/architecture.md#limits) lists the current limits.

## Now: easy to try and to trust

- Container image, release binaries, and a `docker compose` demo.
- Kubernetes: run k3s and kube-apiserver on slatedb-etcd, and close the gaps that their tests
  find. See [Kubernetes results](results/kubernetes/README.md).
- Large-value Put throughput: 4 KiB to 64 KiB values run at 0.47x to 0.63x of etcd. 64 KiB Puts
  wait while a base switch frees the overlay, and fail with "too many requests" after 5 s.

## Next: production limits

- Bound the memory of large scans.
- Checkpoint the remaining lease TTL.
- Fence checkpoint deletion against a new leader (#81).
- Measure storage over a long run with retention (#100).
- Count pinned segments and the writer memtable in the overlay memory budget (#105).
- Measure on real S3 and independent hosts: latency, request cost, and failure domains.

## Later: scale and simulation

- Move the reader overlay and checkpoint pins into SlateDB (#84).
- Remove the remaining data-size and cluster-size limits (#66).
- Run the shared writer clock check and deletes in the simulation (#151, #145).
- Wider fault injection: disk exhaustion, corruption, and clock changes.

## Not planned

- etcd v2 API and the etcd WAL and bbolt file formats.
- Binary compatibility with `etcdutl` backups.
