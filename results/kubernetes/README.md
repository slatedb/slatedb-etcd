# Kubernetes results

Kubernetes is not a supported backend yet. This page records what we tested and the result.

## k3s on the Docker Compose demo

On 2026-11-29, the `kubernetes` Compose profile started k3s v1.34.1+k3s1 on a
three-member cluster at `5e41fe3`, on macOS arm64 with Colima.

- The node became Ready. CoreDNS, the local-path provisioner, and metrics-server started.
- A three-replica nginx Deployment rolled out, and its Service answered HTTP requests.
- k3s stored its objects under `/registry` in slatedb-etcd.

## Kubernetes conformance on two-node k3s

On 2026-12-21, all 424 `[Conformance]` specs of Kubernetes v1.34.1 passed on a two-node k3s cluster
that stores in slatedb-etcd. We ran the suite twice, each time on a new cluster. No spec failed in
either run, and we did not retry a spec.

| Ginkgo processes | Without `[Serial]` | Time | `[Serial]` | Time | Total time |
| --- | --- | --- | --- | --- | --- |
| 4 | 395 of 395 pass | 23 min 40 s | 29 of 29 pass | 17 min 20 s | 41 min 30 s |
| 12 | 395 of 395 pass | 14 min 0 s | 29 of 29 pass | 17 min 20 s | 31 min 50 s |

The specs without `[Serial]` ran in parallel, and then the `[Serial]` specs ran one at a time. The
names in the JUnit files equal the 424 names in `conformance.yaml` of Kubernetes v1.34.1. No spec
was missing, and none ran twice.

- Server: commit `4956a34`, image `ghcr.io/slatedb/slatedb-etcd:sha-4956a34`, digest
  `sha256:3681668dbded375f0d72d33b488bc1c51d25e8d812ec166e52ec2ffba0eac04b`.
- Datastore: three members and RustFS 1.0.6, over loopback without TLS.
- Kubernetes: k3s v1.34.1+k3s1 with one server and one agent. Both nodes accept pods and have no
  taints. Each node has its own network namespace.
- Tests: Sonobuoy v0.57.5, `e2e` plugin only.
- Host: one macOS arm64 machine. All containers share one Colima VM with 8 CPUs and 16 GB.

More processes give little more speed. One parallel spec waits for a compaction and took 9 to
10 min, and the `[Serial]` part took 17 min in both runs.

Run it again with kubectl and Sonobuoy in `PATH`:

```sh
export SLATEDB_ETCD_IMAGE=ghcr.io/slatedb/slatedb-etcd:sha-4956a34
python3 scripts/check-kubernetes-conformance.py up --output tmp/conformance
python3 scripts/check-kubernetes-conformance.py run --output tmp/conformance
python3 scripts/check-kubernetes-conformance.py down --output tmp/conformance
```

### Earlier run on one node

On 2026-11-29, Sonobuoy v0.57.5 ran the same 424 specs one at a time on the one-node k3s demo
above. The run took 1 h 44 min. 422 specs passed and 2 failed:

- `Conformance Tests should have at least two untainted nodes`
- `Daemon set should rollback without unnecessary restarts`

Both need a second node. On 2026-12-21 we ran them at `4956a34` with two nodes, and both passed. We
then removed the agent and ran them again. Both failed at once, because they require at least two
nodes.

We did not run the conformance suite on k3s with etcd.

## Kubernetes storage tests

`tests/downstream/storage_test.go` runs every exported test function of the Kubernetes storage
test package (`k8s.io/apiserver` v0.34.1 `pkg/storage/testing`), against slatedb-etcd and
against etcd v3.6.5. Full CI runs them on each push to main, daily, and on pull requests with the
`ci:full` label. The local command is `python3 scripts/check-compat.py --suite downstream`.

| Store under test | Cases | slatedb-etcd | etcd |
| --- | --- | --- | --- |
| etcd3 store | 55 | 55 pass | 55 pass |
| Watch cache over the etcd3 store | 53 | 53 pass | 53 pass |

Three full runs gave the same result. Upstream skips eight `RunTestList` subtests for the watch
cache on both backends. The cacher `WatchFromZero` case is left out, because its compaction
helper changes unexported fields.

## Kubernetes integration tests

[integration.md](integration.md) runs 53 original integration packages of Kubernetes v1.34.1
against slatedb-etcd and etcd v3.6.5. kube-apiserver runs in each test process.

| Backend | Top-level pass | Fail | Skip |
| --- | --- | --- | --- |
| etcd v3.6.5 | 527 | 2 | 4 |
| slatedb-etcd at 5e41fe3 | 523 | 6 | 4 |

In this run, at 5e41fe3, 5 top-level tests (6 leaf cases) failed only on slatedb-etcd. It rejected a
request of 1.5 MiB to 2 MiB with a gRPC `OutOfRange` error, and kube-apiserver did not retry the
write. #225 returns etcd's `InvalidArgument` "etcdserver: request is too large". Seven tests ran
again at beaa1ab: these 5, plus the KMS and tracing tests. The 5 passed on both backends. In the
main run, one KMS timing test failed only on etcd, and passed on a second run. The tracing test
failed on both.

## Open work

- Run kind and kubeadm with an external slatedb-etcd cluster.
