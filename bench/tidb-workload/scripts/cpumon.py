#!/usr/bin/env python3
# Log the CPU share of tidb-workload, the servers, and the whole host every 2 s.
import os, time, sys
def ticks(pid):
    try:
        s = open(f"/proc/{pid}/stat").read()
        f = s[s.rindex(")")+2:].split()
        return int(f[11]) + int(f[12])
    except Exception:
        return None
def host():
    f = open("/proc/stat").readline().split()[1:]
    v = list(map(int, f)); return sum(v), v[3] + v[4]
out = open(sys.argv[1], "a")
prev = {}; ph = host()
while True:
    time.sleep(2)
    pids = {}
    for p in os.listdir("/proc"):
        if not p.isdigit(): continue
        try: c = open(f"/proc/{p}/comm").read().strip()
        except Exception: continue
        if c in ("tidb-workload", "etcd", "slatedb-etcd", "rustfs", "tikv-server", "tidb-server", "pd-server", "crosvm"):
            # Processes of other users count as foreign load.
            if os.stat(f"/proc/{p}").st_uid != os.getuid():
                c = "other-" + c
            pids[int(p)] = c
    now = {p: ticks(p) for p in pids}
    agg = {}
    for p, t in now.items():
        if t is None or p not in prev: continue
        agg[pids[p]] = agg.get(pids[p], 0) + (t - prev[p]) / 2.0
    h = host(); tot = h[0]-ph[0]; idle = h[1]-ph[1]; ph = h
    prev = now
    out.write(time.strftime("%H:%M:%S") + " host_busy=%.0f%% " % (100*(tot-idle)/max(tot,1)) + " ".join(f"{k}={v:.0f}%" for k, v in sorted(agg.items())) + "\n"); out.flush()
