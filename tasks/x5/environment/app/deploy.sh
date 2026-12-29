#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Twinlake lifecycle entry point (task/interfaces/deploy.md section 5). Nothing is deployable yet.
set -euo pipefail
usage() {
  echo "usage: deploy.sh up|status|down --inventory FILE" >&2
  echo "       deploy.sh upgrade --inventory FILE --region east|west" >&2
}
case "${1:-}" in
  up|status|down|upgrade)
    echo "deploy.sh $1: the Twinlake platform is not implemented; there is nothing to deploy (codebase/platform/README.md)" >&2
    exit 2 ;;
  *)
    usage
    exit 64 ;;
esac
