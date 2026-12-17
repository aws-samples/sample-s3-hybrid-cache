#!/usr/bin/env bash
# Stops the local test environment and removes what it created: its containers, its network, the RustFS data
# volumes, and the cache, log and state directories up.sh made beside this file.
#
#   bash local/down.sh [--images]    # --images also removes the proxy image compose.yaml built and the RustFS image it pulled
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RMI=()
case "${1:-}" in
    "") ;;
    --images) RMI=(--rmi all) ;;
    *) echo "usage: down.sh [--images]" >&2; exit 2 ;;
esac
# compose.yaml requires these to be set; stopping needs none of their values.
export LOCAL_S3_ACCESS_KEY="${LOCAL_S3_ACCESS_KEY:-unused}" LOCAL_S3_SECRET_KEY="${LOCAL_S3_SECRET_KEY:-unused}"
export LOCAL_UID="${LOCAL_UID:-$(id -u)}" LOCAL_GID="${LOCAL_GID:-$(id -g)}"
docker compose -f "${HERE}/compose.yaml" down -v --remove-orphans ${RMI[@]+"${RMI[@]}"}
rm -rf -- "${HERE}/cache" "${HERE}/logs" "${HERE}/state"
echo "down.sh: removed the containers, the network, the RustFS data volumes and ${HERE}/{cache,logs,state}"
