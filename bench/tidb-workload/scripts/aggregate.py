#!/usr/bin/env python3
"""Summarize tidb-workload JSON reports into Markdown tables.

    aggregate.py RESULTS_DIR > summary.md

Each report file is named SERVER-MEMBERSm-CASE-rREP.json, as run-matrix.sh writes it. Each cell
shows the median over the repetitions and the range in brackets. "Ratio" is slatedb-etcd divided
by etcd, so above 1 means more ops/s, or more latency, CPU, or memory.
"""

import collections
import json
import pathlib
import re
import statistics
import sys

# Window counters that show stress on sessions and schema sync.
HEALTH = ("keepalive_late", "lease_lost", "session_restart", "owner_session_refresh",
          "sync_timeout", "mdl_wait_round_timeout", "jobs_skipped_backpressure",
          "rewatch_global_ver", "observe_restart", "campaign_err_deadline")

NAME = re.compile(r"^(etcd|slatedb)-(\d)m-(.+)-r(\d+)\.json$")

# (group prefix, [(headline key, label, kind)]). kind "hi" means higher is better.
TABLES = [
    ("steady", [("total_ops_s", "ops/s", "hi"), ("keepalive_resp_s", "keepalive/s", "hi"),
                ("probe_p50_ms", "probe p50 ms", "lo"), ("probe_p99_ms", "probe p99 ms", "lo"),
                ("instance_startup_p99_ms", "start p99 ms", "lo"),
                ("fleet_startup_p50_ms", "fleet start ms", "lo"),
                ("server_cpu_pct", "CPU %", "lo"), ("server_rss_mib", "RSS MiB", "lo"),
                ("errors", "errors", "lo")]),
    ("ddl", [("jobs_per_s", "steps/s", "hi"), ("sync_p50_ms", "sync p50 ms", "lo"),
             ("sync_p99_ms", "sync p99 ms", "lo"), ("sync_max_ms", "sync max ms", "lo"),
             ("watch_lag_p50_ms", "watch lag p50", "lo"), ("watch_lag_p99_ms", "watch lag p99", "lo"),
             ("ack_cas_p99_ms", "ack CAS p99", "lo"), ("global_put_p99_ms", "global put p99", "lo"),
             ("skipped", "skipped", "lo"), ("server_cpu_pct", "CPU %", "lo"),
             ("server_rss_mib", "RSS MiB", "lo"), ("errors", "errors", "lo")]),
    ("failover", [("elected_p50_ms", "elected p50 ms", "lo"), ("elected_max_ms", "elected max ms", "lo"),
                  ("observed_all_p50_ms", "all observe p50 ms", "lo"),
                  ("observed_all_max_ms", "all observe max ms", "lo"),
                  ("server_cpu_pct", "CPU %", "lo"), ("errors", "errors", "lo")]),
    ("churn", [("join_ops_s", "joins/s", "hi"), ("join_p50_ms", "join p50 ms", "lo"),
               ("join_p99_ms", "join p99 ms", "lo"), ("leave_p99_ms", "leave p99 ms", "lo"),
               ("grant_p99_ms", "grant p99 ms", "lo"), ("revoke_p99_ms", "revoke p99 ms", "lo"),
               ("expiry_p50_ms", "crash expiry p50", "lo"), ("expiry_max_ms", "crash expiry max", "lo"),
               ("probe_p99_ms", "probe p99 ms", "lo"), ("server_cpu_pct", "CPU %", "lo"),
               ("errors", "errors", "lo")]),
    ("raw", [("op_ops_s", "ops/s", "hi"), ("op_p50_ms", "p50 ms", "lo"), ("op_p99_ms", "p99 ms", "lo"),
             ("put_ops_s", "put ops/s", "hi"), ("delivered_events_s", "events/s", "hi"),
             ("lag_p50_ms", "lag p50 ms", "lo"), ("lag_p99_ms", "lag p99 ms", "lo"),
             ("server_cpu_pct", "CPU %", "lo"), ("server_rss_mib", "RSS MiB", "lo"),
             ("errors", "errors", "lo")]),
    ("mutex", [("lock_ops_s", "locks/s", "hi"), ("lock_p50_ms", "lock p50 ms", "lo"),
               ("lock_p99_ms", "lock p99 ms", "lo"), ("cycle_p99_ms", "cycle p99 ms", "lo"),
               ("server_cpu_pct", "CPU %", "lo"), ("errors", "errors", "lo")]),
]


def fmt(v):
    if v is None:
        return "-"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    if abs(v) >= 100:
        return f"{v:.0f}"
    if abs(v) >= 10:
        return f"{v:.1f}"
    return f"{v:.2f}"


def cell(vals):
    if not vals:
        return "-", None
    med = statistics.median(vals)
    if len(vals) == 1 or min(vals) == max(vals):
        return fmt(med), med
    return f"{fmt(med)} [{fmt(min(vals))}-{fmt(max(vals))}]", med


def main():
    root = pathlib.Path(sys.argv[1])
    data = collections.defaultdict(lambda: collections.defaultdict(list))  # (m, case) -> server -> [case]
    anomalies = []
    errors = collections.Counter()
    teardown = collections.defaultdict(list)
    health = collections.defaultdict(list)
    for p in sorted(root.glob("*.json")):
        mt = NAME.match(p.name)
        if not mt:
            continue
        server, members, _, rep = mt.groups()
        rep_data = json.loads(p.read_text())
        for f in rep_data.get("failures") or []:
            anomalies.append(f"{p.name}: FAILED {f}")
        for c in rep_data.get("cases", []):
            data[(members, c["case"])][server].append(c)
            for a in c.get("anomalies") or []:
                # Tool versions before the fix flagged this check after a failed Compact.
                if a.startswith("compaction_not_reported") and (c.get("checks") or {}).get("compact_error"):
                    continue
                if a.startswith("only ") and "after compaction" in a:
                    # Older tool versions stored this check note as an anomaly.
                    continue
                anomalies.append(f"{server} {members}m {c['case']} r{rep}: {a}")
            ch = c.get("checks") or {}
            # Older tool versions lost this anomaly when the post-compaction check also failed.
            if (str(ch.get("watch_compact_revision")) == "0" and not ch.get("compact_error")
                    and not any(a.startswith("compaction_not_reported") for a in c.get("anomalies") or [])):
                anomalies.append(f"{server} {members}m {c['case']} r{rep}: compaction_not_reported:"
                                 " watch from a compacted revision returned compact_rev=0")
            for ph in ("setup", "window", "teardown"):
                w = c.get(ph) or {}
                for op, s in (w.get("ops") or {}).items():
                    for cls, n in (s.get("errors") or {}).items():
                        # The teardown cancels the loops of the stopping servers on purpose.
                        if ph == "teardown" and "canceled" in cls:
                            continue
                        errors[(server, members, c["case"], ph, op, cls)] += n
            wc = (c.get("window") or {}).get("counters") or {}
            for k in HEALTH:
                if wc.get(k):
                    health[(server, members, c["case"], k)].append(wc[k])
            td = (c.get("teardown") or {}).get("counters") or {}
            teardown[(server, members, c["case"])].append(td.get("leases_after_teardown", 0))
    out = []
    for prefix, cols in TABLES:
        keys = sorted(k for k in data if k[1].startswith(prefix))
        if not keys:
            continue
        for members in sorted({k[0] for k in keys}):
            rows = [k for k in keys if k[0] == members]
            present = [c for c in cols if any(c[0] in x["headline"] for k in rows
                                               for s in data[k].values() for x in s)]
            out.append(f"\n### {prefix}, {members} member{'s' if members != '1' else ''}\n")
            out.append("| Case | Metric | etcd | slatedb-etcd | Ratio |")
            out.append("| --- | --- | ---: | ---: | ---: |")
            for k in rows:
                for key, label, kind in present:
                    e = [x["headline"][key] for x in data[k].get("etcd", []) if key in x["headline"]]
                    s = [x["headline"][key] for x in data[k].get("slatedb", []) if key in x["headline"]]
                    if not e and not s:
                        continue
                    ec, em = cell(e)
                    sc, sm = cell(s)
                    ratio = "-"
                    if em and sm is not None and em != 0:
                        ratio = f"{sm / em:.2f}"
                    out.append(f"| {k[1]} | {label} | {ec} | {sc} | {ratio} |")
    out.append("\n### Anomalies\n")
    out.extend(f"- {a}" for a in anomalies) if anomalies else out.append("None.")
    out.append("\n### Request errors (all phases)\n")
    if errors:
        out.append("| Server | Members | Case | Phase | Op | Class | Count |")
        out.append("| --- | --- | --- | --- | --- | --- | ---: |")
        for (s, m, c, ph, op, cls), n in sorted(errors.items()):
            out.append(f"| {s} | {m} | {c} | {ph} | {op} | {cls} | {n} |")
    else:
        out.append("None.")
    out.append("\n### Stress counters in the window (values per run)\n")
    if health:
        out.append("| Server | Members | Case | Counter | Per run |")
        out.append("| --- | --- | --- | --- | --- |")
        for (s, m, c, k), v in sorted(health.items()):
            out.append(f"| {s} | {m} | {c} | {k} | {v} |")
    else:
        out.append("None.")
    out.append("\n### Leases left after a graceful teardown\n")
    out.append("Crash cases leave the 12 h server ID lease of each crashed server. Other cases must be 0.\n")
    out.append("| Server | Members | Case | Per run |")
    out.append("| --- | --- | --- | --- |")
    for (s, m, c), v in sorted(teardown.items()):
        if any(v):
            out.append(f"| {s} | {m} | {c} | {v} |")
    print("\n".join(out))


if __name__ == "__main__":
    main()
