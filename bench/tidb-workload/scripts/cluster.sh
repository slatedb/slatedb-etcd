#!/usr/bin/env bash
# Start and stop one local test cluster of Go etcd or slatedb-etcd.
#
#   cluster.sh rustfs-start | rustfs-stop
#   cluster.sh start <etcd|slatedb> <members> <run-name>
#   cluster.sh stop
#
# BENCH (default ~/se-bench) holds bin/etcd, bin/rustfs, the slatedb-etcd binary, data, and state.
# After start, $BENCH/state/endpoints and $BENCH/state/pids hold comma-separated values.
set -euo pipefail

BENCH=${BENCH:-$HOME/se-bench}
BIN=$BENCH/bin
SLATEDB_BIN=${SLATEDB_BIN:-$BENCH/slatedb-etcd/target/release/slatedb-etcd}
DATA=$BENCH/data
STATE=$BENCH/state
LOGS=$BENCH/logs
SERVER_CPUS=${SERVER_CPUS:-0,4,1,5}
QUOTA=8589934592
# Ports stay below the Linux ephemeral range (32768-60999), so that client connections of the
# load tool cannot hold them.
S3_ADDR=${S3_ADDR:-127.0.0.1:39000}
S3_BUCKET=slatedb-bench
mkdir -p "$DATA" "$STATE" "$LOGS"
ulimit -n 65536

s3_env() {
  # shellcheck disable=SC1091
  . "$STATE/rustfs.env"
}

case "${1:-}" in
rustfs-start)
  if [[ ! -f $STATE/rustfs.env ]]; then
    printf 'export AWS_ACCESS_KEY_ID=%s\nexport AWS_SECRET_ACCESS_KEY=%s\n' \
      "$(openssl rand -hex 12)" "$(openssl rand -hex 32)" >"$STATE/rustfs.env"
    chmod 600 "$STATE/rustfs.env"
  fi
  s3_env
  mkdir -p "$BENCH/rustfs-data"
  RUSTFS_ACCESS_KEY=$AWS_ACCESS_KEY_ID RUSTFS_SECRET_KEY=$AWS_SECRET_ACCESS_KEY \
    RUSTFS_CONSOLE_ENABLE=false nohup "$BIN/rustfs" server --address "$S3_ADDR" \
    "$BENCH/rustfs-data" >"$LOGS/rustfs.log" 2>&1 &
  echo $! >"$STATE/rustfs.pid"
  # Create the bucket with the signed request helper of the repository fixture.
  for _ in $(seq 1 60); do
    if python3 - "$BENCH/slatedb-etcd/scripts" <<EOF 2>/dev/null; then break; fi
import sys, urllib.error
sys.path.insert(0, sys.argv[1])
from rustfs_fixture import create_bucket
try:
    create_bucket("http://$S3_ADDR", "$S3_BUCKET", "$AWS_ACCESS_KEY_ID", "$AWS_SECRET_ACCESS_KEY")
except urllib.error.HTTPError as e:
    if e.code != 409:
        raise
EOF
    sleep 1
  done
  echo "rustfs pid $(cat "$STATE/rustfs.pid") at $S3_ADDR bucket $S3_BUCKET"
  ;;
rustfs-stop)
  if [[ -f $STATE/rustfs.pid ]]; then
    kill "$(cat "$STATE/rustfs.pid")" 2>/dev/null || true
    rm -f "$STATE/rustfs.pid"
  fi
  ;;
start)
  kind=$2 members=$3 run=$4
  pids=() eps=()
  if [[ $kind == etcd ]]; then
    ic=""
    for i in $(seq 1 "$members"); do
      ic+="${ic:+,}m$i=http://127.0.0.1:$((24380 + 10 * (i - 1)))"
    done
    for i in $(seq 1 "$members"); do
      cp=$((24379 + 10 * (i - 1))) pp=$((24380 + 10 * (i - 1)))
      rm -rf "$DATA/etcd-m$i"
      taskset -c "$SERVER_CPUS" "$BIN/etcd" --name "m$i" --data-dir "$DATA/etcd-m$i" \
        --listen-client-urls "http://127.0.0.1:$cp" --advertise-client-urls "http://127.0.0.1:$cp" \
        --listen-peer-urls "http://127.0.0.1:$pp" --initial-advertise-peer-urls "http://127.0.0.1:$pp" \
        --initial-cluster "$ic" --initial-cluster-state new --initial-cluster-token "$run" \
        --quota-backend-bytes "$QUOTA" --log-level warn \
        >"$LOGS/$run-m$i.log" 2>&1 &
      pids+=($!) eps+=("127.0.0.1:$cp")
    done
  elif [[ $kind == slatedb ]]; then
    s3_env
    peers=()
    for i in $(seq 1 "$members"); do peers+=(--peer "$i=127.0.0.1:$((27000 + i))"); done
    for i in $(seq 1 "$members"); do
      rm -rf "$DATA/sle-m$i"
      RUST_LOG=${RUST_LOG:-warn} taskset -c "$SERVER_CPUS" "$SLATEDB_BIN" --id "$i" \
        --listen "127.0.0.1:$((27000 + i))" "${peers[@]}" --dir "$DATA/sle-m$i" \
        --cluster-id "$run" --s3-bucket "$S3_BUCKET" --s3-endpoint "http://$S3_ADDR" \
        --s3-allow-http --s3-prefix "$run" --quota-backend-bytes "$QUOTA" \
        >"$LOGS/$run-m$i.log" 2>&1 &
      pids+=($!) eps+=("127.0.0.1:$((27000 + i))")
    done
  else
    echo "unknown kind $kind" >&2
    exit 2
  fi
  (IFS=,; echo "${pids[*]}") >"$STATE/pids"
  sleep 2
  for p in "${pids[@]}"; do
    if ! kill -0 "$p" 2>/dev/null; then
      echo "member pid $p exited at start; see $LOGS/$run-m*.log" >&2
      exit 1
    fi
  done
  (IFS=,; echo "${eps[*]}") >"$STATE/endpoints"
  echo "$kind" >"$STATE/kind"
  echo "started $kind x$members pids $(cat "$STATE/pids") endpoints $(cat "$STATE/endpoints")"
  ;;
stop)
  if [[ -f $STATE/pids ]]; then
    IFS=, read -ra pids <"$STATE/pids"
    for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
    for _ in $(seq 1 100); do
      alive=0
      for p in "${pids[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
      [[ $alive == 0 ]] && break
      sleep 0.1
    done
    for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null || true; done
    rm -f "$STATE/pids" "$STATE/endpoints"
  fi
  rm -rf "$DATA"/etcd-m* "$DATA"/sle-m*
  ;;
*)
  echo "usage: $0 rustfs-start|rustfs-stop|start KIND MEMBERS RUN|stop" >&2
  exit 2
  ;;
esac
