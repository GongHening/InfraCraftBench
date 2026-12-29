#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Node lifecycle: deploy.sh build | start | stop | status
# start/stop/status act on the current node; OSPREY_ROLE=controller|worker and
# OSPREY_NODE_ID select the components (see task/interfaces/deploy.md).
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
case "${1:-}" in
  build) exec bash "$root/build.sh" ;;
  start|stop|status) exec python3 "$root/codebase/deploy/node.py" "$1" ;;
  *) echo "usage: deploy.sh build|start|stop|status" >&2; exit 2 ;;
esac
