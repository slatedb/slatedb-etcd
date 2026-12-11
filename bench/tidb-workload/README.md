# tidb-workload

`tidb-workload` sends the etcd traffic of N TiDB servers and one PD leader to an etcd v3
endpoint. It uses the official Go client `go.etcd.io/etcd/client/v3` v3.5.15, the version that
TiDB and PD use. [WORKLOADS.md](WORKLOADS.md) lists each request pattern with its TiDB or PD
source line.

Use it to compare slatedb-etcd with Go etcd on the requests that a TiDB cluster sends.

## Build

```sh
cd bench/tidb-workload
go build -o tidb-workload .
```

## Run

```sh
./tidb-workload -endpoints 127.0.0.1:2379 -scenario steady -instances 100 -out steady.json
```

`-endpoints` takes a comma-separated list. `-pids` takes the server process IDs; on Linux the
tool then samples their CPU and RSS from `/proc` once per second. `-seed` makes the instance IDs,
addresses, timer phases, keys, and values the same in each run. The tool deletes `/tidb/`,
`tidb/`, `/topology/`, `/pd/`, and `/bench/` at start and after each case. Do not point it at a
cluster that holds real data.

## Scenarios

| Scenario | What it does | Main flags |
| --- | --- | --- |
| `steady` | N TiDB servers with all sessions, elections, watches, and periodic writes, and one PD leader. A probe Get runs every 100 ms. | `-instances`, `-steady-duration` |
| `ddl` | The DDL owner writes the global schema version at a fixed rate. Every server acks through the MDL path or the leased self key. The tool measures the time until the owner sees all N acks. A compaction runs every 10 s. After the window, the job watcher is forced to start at a compacted revision and must rebuild. | `-ddl-instances`, `-ddl-rates`, `-sync-modes`, `-ddl-duration` |
| `failover` | The DDL owner revokes its lease, resigns, or stops its keepalive. The tool measures the time to a new owner and the time until every server observes it. | `-failover-modes`, `-failover-iters`, `-failover-ttl` |
| `churn` | Servers join and leave at a rate. A share of them crash with a short TTL; the tool checks that their keys expire on time. | `-churn-rates`, `-churn-life`, `-churn-crash-frac` |
| `raw` | Put, CAS Txn, Get, 100-key range, and watch fan-out with 1 KiB values at each concurrency. | `-raw-ops`, `-raw-conc`, `-raw-duration` |
| `mutex` | K clients take one `concurrency.Mutex` with a new session for each lock, as `AcquireDistributedLock` does. | `-mutex-clients`, `-mutex-hold` |
| `leasecheck` | Revokes 200 sessions and checks that no lease stays alive. | - |

`-scenario` also takes a comma-separated list.

## Output

The tool prints one line per case with the headline metrics, then one line per operation type.
`-out` writes a JSON report with these parts for each case:

- `window`: per-operation count, ops/s, p50, p95, p99, max, and errors by class. A failed compare
  in a Txn is `cmp_fail`, not an error: several TiDB Txns expect it.
- `dists`: derived times, for example `schema_sync`, `global_watch_lag`, `failover_elected`,
  `failover_observed_all`, and `crash_key_expiry`.
- `counters`: keepalive responses, lost leases, missed watch events, and other checks.
- `setup` and `teardown`: the same data for the start and the stop of the fleet. The teardown
  also counts the leases that remain after every session was revoked.
- `proc`: average, p95, and peak CPU (100 = one core) and peak RSS of the `-pids` processes.
- `anomalies`: lost leases, missed or reordered watch events, schema syncs that time out, leases
  that expire early or late, leaked keys, mutex overlap, and compaction that the server did not
  report.

## Benchmark scripts

`scripts/` runs the comparison on one Linux host:

- `cluster.sh` starts RustFS, then a 1- or 3-member cluster of Go etcd or slatedb-etcd with an
  8 GiB quota, on CPUs `0,4,1,5`. The client ports are 24379, 24389, and 24399 for etcd and 27001
  to 27003 for slatedb-etcd. These ports are below the Linux ephemeral port range, so a client
  socket cannot hold them. The script checks that each member is alive after 2 s.
- `run-matrix.sh RESULTS_DIR` starts a new cluster for each case and server, runs the cases
  three times with the server order swapped in each repetition, and stores the reports and the
  server logs. The tool runs on CPUs `2,6,3,7`. If a start fails, the script tries again up to
  3 times. It skips the runs that have a report, so you can start it again after a stop.
- `cpumon.py LOG` writes the CPU use of the tool, the servers, RustFS, and other processes on the
  host every 2 s. Processes of other users have the label `other-<comm>`.
- `foreign.py LOG wait LIMIT` waits until the CPU use of other processes is below `LIMIT` cores.
  `foreign.py LOG avg START END` gives the average for a time range. If `CPUMON_LOG` is set,
  `run-matrix.sh` uses these scripts: it waits before each case, and it moves a run to
  `invalid/` if the foreign load during the run is more than `FOREIGN_LIMIT` cores (default 1.5).
- `aggregate.py RESULTS_DIR` prints the median and range tables, the anomalies, the request
  errors, the stress counters, and the leases that stay after the teardown.

## Limits

- One process simulates all servers. Each simulated server has its own client connection.
- The tool acks a schema version as soon as the watch event arrives. TiDB first reloads the
  schema from TiKV and waits for its MDL check tick.
- The tool does not send TiKV, TiCDC, or BR traffic to etcd.
