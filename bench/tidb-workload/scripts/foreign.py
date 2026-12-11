#!/usr/bin/env python3
"""Report the CPU of processes that are not part of the benchmark, from the cpumon.py log.

    foreign.py LOG wait THRESHOLD_CORES   blocks until the last 20 s stay below the threshold
    foreign.py LOG avg HH:MM:SS HH:MM:SS  prints the mean foreign cores in the interval
"""
import sys
import time

MINE = ("etcd", "slatedb-etcd", "tidb-workload", "rustfs")


def rows(path):
    out = []
    for line in open(path):
        p = line.split()
        if len(p) < 2 or not p[1].startswith("host_busy="):
            continue
        busy = float(p[1].split("=")[1].rstrip("%"))
        d = {}
        for x in p[2:]:
            k, v = x.split("=")
            d[k] = float(v.rstrip("%"))
        out.append((p[0], (busy * 8 - sum(d.get(k, 0) for k in MINE)) / 100))
    return out


def main():
    path, mode = sys.argv[1], sys.argv[2]
    if mode == "wait":
        limit = float(sys.argv[3])
        while True:
            r = rows(path)[-10:]
            if r and max(f for _, f in r) < limit:
                return
            time.sleep(10)
    a, b = sys.argv[3], sys.argv[4]
    if a <= b:
        v = [f for t, f in rows(path) if a <= t <= b]
    else:  # the interval crosses midnight
        v = [f for t, f in rows(path) if t >= a or t <= b]
    print(f"{sum(v) / len(v):.2f}" if v else "nan")


main()
