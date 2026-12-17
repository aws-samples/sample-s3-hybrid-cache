#!/usr/bin/env bash
# Pulls, builds and starts the local test environment (compose.yaml), waits for it, then creates and tags its buckets
# (make-bucket.py). Needs docker with the Compose plugin, curl, python3 and the AWS CLI.
#
#   export LOCAL_S3_ACCESS_KEY=<local test value> LOCAL_S3_SECRET_KEY=<local test value>
#   bash local/up.sh [--no-build]
#
# Every port it publishes is bound to 127.0.0.1. down.sh stops it and removes what it created.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD=--build
case "${1:-}" in
    "") ;;
    --no-build) BUILD="" ;;
    *) echo "usage: up.sh [--no-build]" >&2; exit 2 ;;
esac
for v in LOCAL_S3_ACCESS_KEY LOCAL_S3_SECRET_KEY; do
    [[ -n "${!v:-}" ]] || { echo "up.sh: set ${v} to a local test value first" >&2; exit 2; }
done
# The proxy runs as the caller, so the suite can read and write what it puts in these bind mounts. Creating them
# here, rather than letting docker create them, keeps them owned by the caller.
export LOCAL_UID LOCAL_GID
LOCAL_UID="$(id -u)"; LOCAL_GID="$(id -g)"
mkdir -p "${HERE}/cache" "${HERE}/logs" "${HERE}/state"
docker compose -f "${HERE}/compose.yaml" up -d ${BUILD}
wait_for() {
    local what="$1" url="$2" i
    for (( i = 0; i < 120; i++ )); do
        curl -s -o /dev/null --noproxy '*' --max-time 2 "$url" && { echo "up.sh: ${what} answers at ${url}"; return 0; }
        sleep 1
    done
    echo "up.sh: ${what} did not answer at ${url} within 120 s; see: docker compose -f ${HERE}/compose.yaml logs" >&2
    return 1
}
wait_for "RustFS origin" http://127.0.0.1:9000/health
wait_for "S3 stand-in" http://127.0.0.1:9100/health
wait_for "proxy health" http://127.0.0.1:8080/health
python3 "${HERE}/make-bucket.py"
