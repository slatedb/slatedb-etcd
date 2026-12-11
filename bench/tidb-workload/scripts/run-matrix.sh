#!/usr/bin/env bash
# Run every case against both servers, interleaved, REPS times, on one host. Each line of CASES
# gets a new cluster with empty data.
#
#   run-matrix.sh RESULTS_DIR
#
# Environment: REPS (3), MEMBERS ("1 3"), TOOL (tidb-workload binary), TOOL_CPUS (CPUs of the
# load tool), COMMON (flags for every case), ONLY (regular expression of case names to run).
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
OUT=${1:?results dir}
REPS=${REPS:-3}
MEMBERS=${MEMBERS:-"1 3"}
TOOL=${TOOL:-$HOME/se-bench/bin/tidb-workload}
TOOL_CPUS=${TOOL_CPUS:-2,6,3,7}
BENCH=${BENCH:-$HOME/se-bench}
COMMON=${COMMON:-"-steady-duration 45s -ddl-duration 15s -churn-duration 20s -failover-iters 8 -raw-duration 6s -raw-warmup 2s"}
ONLY=${ONLY:-.}
CPUMON_LOG=${CPUMON_LOG:-}
FOREIGN_LIMIT=${FOREIGN_LIMIT:-1.5}
mkdir -p "$OUT"

# name|flags
CASES=$(cat <<'EOF'
steady-n10|-scenario steady -instances 10
steady-n100|-scenario steady -instances 100
steady-n500|-scenario steady -instances 500
ddl-mdl-n100-r10|-scenario ddl -ddl-instances 100 -ddl-rates 10
ddl-mdl-n100-r50|-scenario ddl -ddl-instances 100 -ddl-rates 50
ddl-mdl-n100-r200|-scenario ddl -ddl-instances 100 -ddl-rates 200
ddl-mdl-n500-r10|-scenario ddl -ddl-instances 500 -ddl-rates 10
ddl-mdl-n500-r50|-scenario ddl -ddl-instances 500 -ddl-rates 50
ddl-mdl-n500-r200|-scenario ddl -ddl-instances 500 -ddl-rates 200
ddl-poll-n100-r50|-scenario ddl -sync-modes poll -ddl-instances 100 -ddl-rates 50
failover-revoke|-scenario failover -failover-modes revoke
failover-resign|-scenario failover -failover-modes resign
failover-expire|-scenario failover -failover-modes expire
churn-r2|-scenario churn -churn-rates 2
churn-r10|-scenario churn -churn-rates 10
churn-r50|-scenario churn -churn-rates 50
raw|-scenario raw
mutex|-scenario mutex
EOF
)

log() { echo "$(date '+%F %T') $*" | tee -a "$OUT/run.log"; }

for pass in 1 2 3; do
for rep in $(seq 1 "$REPS"); do
  # Alternate the server order in each repetition.
  if ((rep % 2 == 1)); then servers="etcd slatedb"; else servers="slatedb etcd"; fi
  for members in $MEMBERS; do
    while IFS='|' read -r name flags; do
      [[ $name =~ $ONLY ]] || continue
      for server in $servers; do
        run="$server-${members}m-$name-r$rep"
        if [[ -s $OUT/$run.json ]] && grep -q '"finished": "2' "$OUT/$run.json"; then
          continue
        fi
        # Wait while other users load the host. cpumon.py writes the log that foreign.py reads.
        if [[ -n $CPUMON_LOG ]]; then
          timeout 3600 python3 "$HERE/foreign.py" "$CPUMON_LOG" wait "$FOREIGN_LIMIT" || true
        fi
        log "start $run"
        t_start=$(date +%T)
        ok=0
        for _ in 1 2 3; do
          if "$HERE/cluster.sh" start "$server" "$members" "$run-$(date +%s)" >>"$OUT/run.log" 2>&1; then
            ok=1
            break
          fi
          log "cluster start failed for $run; retry"
          "$HERE/cluster.sh" stop
          sleep 5
        done
        if ((ok == 0)); then
          log "skip $run: cluster does not start"
          continue
        fi
        sleep 1
        eps=$(cat "$BENCH/state/endpoints")
        pids=$(cat "$BENCH/state/pids")
        set +e
        # shellcheck disable=SC2086
        taskset -c "$TOOL_CPUS" "$TOOL" -endpoints "$eps" -pids "$pids" \
          -label "$server-${members}m" -seed "$rep" -out "$OUT/$run.json" $COMMON $flags \
          >"$OUT/$run.txt" 2>&1
        rc=$?
        set -e
        foreign=nan
        if [[ -n $CPUMON_LOG ]]; then
          foreign=$(python3 "$HERE/foreign.py" "$CPUMON_LOG" avg "$t_start" "$(date +%T)")
        fi
        log "end $run rc=$rc load=$(cut -d' ' -f1-3 /proc/loadavg) foreign_cores=$foreign"
        # A run with heavy foreign load is moved aside; the next pass repeats it.
        if [[ $foreign != nan ]] && python3 -c "import sys; sys.exit(0 if float('$foreign') > float('$FOREIGN_LIMIT') else 1)"; then
          mkdir -p "$OUT/invalid"
          mv "$OUT/$run".* "$OUT/invalid/" 2>/dev/null || true
          log "invalid $run: foreign load $foreign cores"
        fi
        for f in "$BENCH"/logs/"$run"-*-m*.log; do
          if [[ -s $f ]]; then gzip -c "$f" >"$OUT/logs-$(basename "$f").gz"; fi
          rm -f "$f"
        done
        "$HERE/cluster.sh" stop
      done
    done <<<"$CASES"
  done
done
done
log "matrix done"
