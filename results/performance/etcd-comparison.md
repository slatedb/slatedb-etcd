# etcd comparison with the SST disk cache

This report compares etcd v3.6.5 with `slatedb-etcd` `main` at `3f85637`, which added the local
SST disk cache (#202). It repeats the 60 cases of the earlier comparison, run before the cache on
`2f1fb8f`, on the same host and harness. `etcd-comparison.tsv` has the same per-case results and
the `benchmark` arguments of each case.

## Summary

- **Overall:** 49 of 60 cases reach 95% of etcd throughput or more. Before the cache, 47 did.
  All 330 runs of the 60 cases completed. One case had request errors: see `put-v65536` below.
- **Random reads of 1M keys:** `big-get-l`, `big-get-s`, and `big-get-cold` went from 0.05x to
  0.07x of etcd, to 0.40x to 0.45x (about 15k to 19k ops/s, against 37k to 42k). Gets now read
  SST blocks from the local disk, not from the object store.
- **Watch catch-up:** 0.71x to 0.75x of etcd, up from 0.31x to 0.52x. `big-scan-1000` went from
  0.93x to 1.08x.
- **Block cache size:** a 512 MiB block cache raises `big-get-l` to about 24.6k ops/s (0.67x).
  1 GiB gives about 10% more (27.0k on average, two runs each). The `big-get-cold` ranges of
  512 MiB and 1 GiB overlap. Without the disk cache, a 1 GiB block cache reaches only 3.4k to
  5.2k ops/s.
- **Regression in `big-put`:** 0.98x of etcd, down from 1.27x. Device writes per Put rose from
  3.0 KB to 5.2 KB, and server CPU per Put by 31%. The cache writes a copy of each new SST from
  flushes and compactions. `put-v4096` also lost 20% of its earlier throughput.
- **Large-value Puts:** `put-v4096`, `put-v16384`, `put-v65536`, and `put-v4096-snap100k` stay at
  0.47x to 0.63x of etcd. The cause is not known yet.
- **Request errors in `put-v65536`:** `slatedb-etcd` rejected 4,630 of 45,000 Puts (10.29%) with
  `Unavailable: too many pending requests`: 0, 2,898, and 1,732 in the three runs. etcd rejected
  none.
- **Other cases:** small reads and writes stay at 1.0x to 1.8x of etcd. `r3-off-rl-1x1`, three
  members with one client doing linearizable reads, stays at 0.75x.

## Method

- Host: Intel Core i7-6700K, 4 cores and 8 threads, 30 GiB RAM, one SATA SSD, Linux. The CPU
  governor was `performance` during the run. The run took about 2.5 hours on 2026-11-29.
- Servers ran on CPUs `0,4,1,5`. The etcd v3.6.5 `benchmark` tool ran on CPUs `2,6,3,7`, with
  the `range-rand` and `watch-catchup` commands added for these cases.
- etcd ran with `--quota-backend-bytes 8589934592`, and with `--snapshot-count` in the `snap-*`
  cases. `slatedb-etcd` ran a release build of `3f85637` with the same quota and default flags,
  in shared mode. `--snapshot-every` replaced `--snapshot-count`.
- S3: one RustFS 1.0.6 server from `scripts/rustfs_fixture.py`, unpinned on the same host, with
  its data on the same SSD. Each cluster used a new prefix. These are not numbers for a real S3
  service, but they include the object store round trips.
- Each case started new servers with empty data. Most cases ran three times and some twice. The
  tables show medians. "Ratio" is `slatedb-etcd` ops/s divided by etcd ops/s. "Before cache" is
  the same ratio on `2f1fb8f`.
- RSS is the peak resident set size of the server processes during the load.
- The 354 harness runs are the 330 runs of the 60 cases and 24 `slatedb-etcd` runs of a worker
  sweep that this report does not show.
- `compact-latency` times one compaction, then runs a single range request. Its ops/s are of
  that one range, not of the compaction. The compaction took 9.32 ms on etcd and 8.73 ms on
  `slatedb-etcd` (medians).
- Rate-limited cases (`rate-put-*`, `long-put*`) are capped at the target rate. Their p99
  latency matters more than the throughput.
- The harness is a local script on the benchmark host and is not in this repository. The TSV
  has the `benchmark` arguments of every case.

## Block cache sweep

`big-get-l` and `big-get-cold` with `--state-block-cache-bytes` and `--state-disk-cache-bytes`
set on the same binary. Two runs each. etcd did 36.5k (`big-get-l`) and 42.3k (`big-get-cold`).

| Block cache | Disk cache | big-get-l ops/s | big-get-cold ops/s | Peak RSS MiB |
| --- | --- | ---: | ---: | ---: |
| 64 MiB (default) | 8 GiB (default) | 14,688 | 19,117 | 650 to 780 |
| 256 MiB | 8 GiB | 18,074 to 18,124 | 24,046 to 24,343 | 710 to 1,070 |
| 512 MiB | 8 GiB | 24,591 to 24,672 | 24,024 to 25,234 | 780 to 1,320 |
| 1 GiB | 8 GiB | 25,561 to 28,455 | 23,929 to 25,208 | 770 to 1,440 |
| 1 GiB | off | 4,583 to 5,004 | 3,367 to 5,176 | 670 to 1,240 |

The default row is the median of the main run.

## All cases

Throughput:

| Case | Group | etcd ops/s | slatedb-etcd ops/s | Ratio | Before cache |
| --- | --- | ---: | ---: | ---: | ---: |
| off-w-1x1 | official | 3,551 | 3,717 | 1.05 | 1.03 |
| off-w-100x1000 | official | 46,671 | 81,902 | 1.75 | 1.79 |
| off-rl-1x1 | official | 6,842 | 7,513 | 1.10 | 1.12 |
| off-rl-100x1000 | official | 72,979 | 110,933 | 1.52 | 1.47 |
| off-rs-1x1 | official | 7,843 | 9,795 | 1.25 | 1.24 |
| off-rs-100x1000 | official | 79,018 | 121,587 | 1.54 | 1.54 |
| put-c1 | conc | 3,496 | 3,595 | 1.03 | 1.03 |
| get-l-c1 | conc | 5,951 | 7,052 | 1.19 | 1.18 |
| put-c16 | conc | 17,882 | 21,182 | 1.18 | 1.20 |
| get-l-c16 | conc | 31,047 | 45,021 | 1.45 | 1.45 |
| put-c64 | conc | 23,182 | 26,696 | 1.15 | 1.16 |
| get-l-c64 | conc | 34,522 | 50,945 | 1.48 | 1.47 |
| put-c256 | conc | 31,124 | 45,734 | 1.47 | 1.47 |
| get-l-c256 | conc | 41,982 | 76,097 | 1.81 | 1.83 |
| put-c1000 | conc | 42,858 | 62,860 | 1.47 | 1.49 |
| get-l-c1000 | conc | 53,432 | 96,730 | 1.81 | 1.82 |
| put-v256 | value | 32,710 | 47,822 | 1.46 | 1.45 |
| put-v1024 | value | 27,782 | 33,103 | 1.19 | 1.20 |
| put-v4096 | value | 16,072 | 9,455 | 0.59 | 0.65 |
| put-v16384 | value | 6,909 | 3,234 | 0.47 | 0.43 |
| put-v65536 | value | 1,827 | 966 | 0.53 | 0.54 |
| mix-r0.125-v256 | mixed | 10,832 | 41,019 | 3.79 | 3.73 |
| mix-r0.125-v4096 | mixed | 6,876 | 10,323 | 1.50 | 1.43 |
| mix-r1-v256 | mixed | 4,637 | 29,770 | 6.42 | 6.56 |
| mix-r1-v4096 | mixed | 2,772 | 5,494 | 1.98 | 2.03 |
| mix-r8-v256 | mixed | 3,628 | 25,142 | 6.93 | 6.77 |
| mix-r8-v4096 | mixed | 1,958 | 3,858 | 1.97 | 1.95 |
| txn-put-ops1 | txn | 29,557 | 46,935 | 1.59 | 1.59 |
| txn-put-ops8 | txn | 12,218 | 14,433 | 1.18 | 1.21 |
| lease-keepalive | lease | 66,218 | 74,908 | 1.13 | 1.15 |
| watch-latency | watch | 215,143 | 215,555 | 1.00 | 1.00 |
| watch-mem-10000 | watch | 19,470 | 19,423 | 1.00 | 1.06 |
| watch-mem-100000 | watch | 163,483 | 156,396 | 0.96 | 1.05 |
| watch-mem-1000000 | watch | 186,612 | 172,361 | 0.92 | 0.86 |
| watch-catchup-v256 | watch | 12 | 9 | 0.71 | 0.52 |
| watch-catchup-v4096 | watch | 34 | 25 | 0.75 | 0.31 |
| big-get-l | large | 36,540 | 14,688 | 0.40 | 0.05 |
| big-get-s | large | 40,827 | 18,454 | 0.45 | 0.07 |
| big-get-cold | large | 42,260 | 19,117 | 0.45 | 0.06 |
| big-scan-1000 | large | 8,483 | 9,173 | 1.08 | 0.93 |
| big-put | large | 25,086 | 24,493 | 0.98 | 1.27 |
| long-put-compact | long | 5,000 | 4,768 | 0.95 | 0.99 |
| rate-put-2000 | rate | 2,000 | 2,000 | 1.00 | 1.00 |
| rate-put-5000 | rate | 5,000 | 4,988 | 1.00 | 1.00 |
| rate-put-10000 | rate | 10,000 | 9,863 | 0.99 | 0.99 |
| snap-1000 | tuning | 30,544 | 45,896 | 1.50 | 1.50 |
| snap-10000 | tuning | 30,989 | 45,876 | 1.48 | 1.48 |
| snap-100000 | tuning | 30,980 | 46,070 | 1.49 | 1.47 |
| r3-off-w-1x1 | three | 2,103 | 2,360 | 1.12 | 1.13 |
| r3-off-w-100x1000-leader | three | 25,276 | 43,241 | 1.71 | 1.73 |
| r3-off-w-100x1000-all | three | 34,621 | 42,837 | 1.24 | 1.28 |
| r3-off-rl-1x1 | three | 3,417 | 2,553 | 0.75 | 0.77 |
| r3-off-rl-100x1000 | three | 58,686 | 62,678 | 1.07 | 1.09 |
| r3-off-rs-1x1 | three | 6,884 | 9,077 | 1.32 | 1.30 |
| r3-off-rs-100x1000 | three | 63,266 | 66,486 | 1.05 | 1.04 |
| r3-put-c16 | three | 9,002 | 10,660 | 1.18 | 1.20 |
| r3-put-c256 | three | 20,503 | 25,506 | 1.24 | 1.30 |
| long-put | long2 | 5,000 | 4,782 | 0.96 | 0.99 |
| compact-latency | long2 | 652 | 679 | 1.04 | 0.94 |
| put-v4096-snap100k | long2 | 17,067 | 10,667 | 0.63 | 0.58 |

Latency and peak memory:

| Case | etcd p99 ms | slatedb-etcd p99 ms | etcd RSS MiB | slatedb-etcd RSS MiB |
| --- | ---: | ---: | ---: | ---: |
| off-w-1x1 | 0.54 | 0.48 | 42 | 82 |
| off-w-100x1000 | 39.29 | 23.97 | 87 | 307 |
| off-rl-1x1 | 0.31 | 0.29 | 36 | 31 |
| off-rl-100x1000 | 36.41 | 20.42 | 58 | 49 |
| off-rs-1x1 | 0.29 | 0.26 | 36 | 31 |
| off-rs-100x1000 | 35.90 | 17.64 | 57 | 39 |
| put-c1 | 0.55 | 0.50 | 45 | 88 |
| get-l-c1 | 0.35 | 0.30 | 125 | 347 |
| put-c16 | 3.55 | 1.66 | 55 | 153 |
| get-l-c16 | 1.39 | 1.07 | 135 | 361 |
| put-c64 | 8.70 | 7.85 | 77 | 430 |
| get-l-c64 | 9.64 | 3.30 | 127 | 369 |
| put-c256 | 18.51 | 13.28 | 86 | 441 |
| get-l-c256 | 20.45 | 8.13 | 132 | 374 |
| put-c1000 | 42.65 | 30.94 | 109 | 450 |
| get-l-c1000 | 42.06 | 25.83 | 146 | 386 |
| put-v256 | 15.91 | 12.57 | 72 | 414 |
| put-v1024 | 27.20 | 28.90 | 94 | 514 |
| put-v4096 | 117.26 | 207.81 | 186 | 527 |
| put-v16384 | 157.71 | 418.73 | 375 | 951 |
| put-v65536 | 263.05 | 840.56 | 1,021 | 1,210 |
| mix-r0.125-v256 |  |  | 86 | 250 |
| mix-r0.125-v4096 |  |  | 189 | 503 |
| mix-r1-v256 |  |  | 92 | 181 |
| mix-r1-v4096 |  |  | 223 | 386 |
| mix-r8-v256 |  |  | 98 | 109 |
| mix-r8-v4096 |  |  | 243 | 289 |
| txn-put-ops1 | 18.03 | 11.91 | 77 | 220 |
| txn-put-ops8 | 42.77 | 34.57 | 155 | 587 |
| lease-keepalive | 9.95 | 6.97 | 56 | 43 |
| watch-latency | 6.34 | 9.62 | 60 | 56 |
| watch-mem-10000 | 0.00 | 0.00 | 59 | 55 |
| watch-mem-100000 | 0.00 | 0.00 | 158 | 146 |
| watch-mem-1000000 | 3,606.73 | 0.00 | 1,721 | 612 |
| watch-catchup-v256 | 8,027.49 | 11,229.65 | 155 | 268 |
| watch-catchup-v4096 |  |  | 579 | 248 |
| big-get-l | 26.08 | 31.10 | 984 | 760 |
| big-get-s | 19.27 | 34.70 | 968 | 781 |
| big-get-cold | 18.55 | 32.90 | 938 | 647 |
| big-scan-1000 | 32.46 | 12.57 | 614 | 874 |
| big-put | 37.46 | 67.69 | 593 | 869 |
| long-put-compact | 3.56 | 122.90 | 304 | 904 |
| rate-put-2000 | 0.96 | 0.80 | 82 | 252 |
| rate-put-5000 | 1.72 | 5.39 | 99 | 524 |
| rate-put-10000 | 8.26 | 20.77 | 113 | 570 |
| snap-1000 | 17.85 | 13.51 | 86 | 437 |
| snap-10000 | 18.64 | 12.98 | 87 | 441 |
| snap-100000 | 18.52 | 12.50 | 85 | 437 |
| r3-off-w-1x1 | 0.85 | 0.67 | 162 | 212 |
| r3-off-w-100x1000-leader | 65.91 | 36.57 | 219 | 774 |
| r3-off-w-100x1000-all | 54.02 | 50.12 | 233 | 787 |
| r3-off-rl-1x1 | 0.51 | 0.61 | 131 | 87 |
| r3-off-rl-100x1000 | 32.64 | 31.80 | 165 | 102 |
| r3-off-rs-1x1 | 0.35 | 0.31 | 113 | 87 |
| r3-off-rs-100x1000 | 31.24 | 30.03 | 164 | 93 |
| r3-put-c16 | 5.73 | 3.50 | 194 | 408 |
| r3-put-c256 | 27.82 | 24.38 | 284 | 1,029 |
| long-put | 1.87 | 107.44 | 333 | 672 |
| compact-latency |  |  | 116 | 307 |
| put-v4096-snap100k | 107.73 | 149.91 | 182 | 560 |

`put-v65536` had 10.29% failed requests on `slatedb-etcd`; see the summary. Empty latency cells
are cases where the tool reports no per-request latency. The `watch-mem-*` and `watch-catchup-*`
rows show the rate that the tool reports for those commands. The `compact-latency` row is the
range after the compaction; see the method.

