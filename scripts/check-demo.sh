#!/bin/sh
# Run the "Try it in five minutes" steps of README.md against a published image.
# Usage: SLATEDB_ETCD_IMAGE=ghcr.io/slatedb/slatedb-etcd:<tag> scripts/check-demo.sh
# The script never builds the image, so it fails if the image cannot be pulled.
# It uses its own Compose project, and it removes only that project and its data when it ends.
set -eu

cd "$(dirname "$0")/.."
project="slatedb-etcd-demo-check-$$"

compose() {
    docker compose --project-name "$project" "$@"
}

cleanup() {
    status=$?
    if [ "$status" -ne 0 ]; then
        compose ps -a || true
        compose logs --no-color --tail 100 || true
    fi
    compose down -v
    exit "$status"
}
trap cleanup EXIT

# Run etcdctl in member N against the endpoint of member N only.
ctl() {
    member=$1
    shift
    compose exec -T -e "ETCDCTL_ENDPOINTS=127.0.0.1:$((2377 + 2 * member))" "member-$member" \
        etcdctl "$@"
}

# Wait up to 120 s until a command succeeds.
until_ok() {
    deadline=$(($(date +%s) + 120))
    until "$@" >/dev/null 2>&1; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            echo "timed out: $*" >&2
            return 1
        fi
        sleep 2
    done
}

# Require that member N reads one value for a key.
get() {
    value=$(ctl "$1" get --print-value-only "$2")
    if [ "$value" != "$3" ]; then
        echo "member-$1: $2 is '$value', expected '$3'" >&2
        return 1
    fi
}

compose up -d --no-build --wait --wait-timeout 120
ctl 1 put hello world
for n in 1 2 3; do
    ctl "$n" endpoint health
done
get 2 hello world

# Members 1 and 2 elect a leader if member 3 led, so retry the write until then.
compose stop member-3
until_ok ctl 1 put still working
compose start member-3
until_ok get 3 still working
echo "The README demo works with ${SLATEDB_ETCD_IMAGE:-the default image}."
