#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# kind deployment ABI (task/interfaces/deploy.md section 2). The platform is not implemented:
# every lifecycle command exits 2 without touching the cluster.
set -euo pipefail
usage='usage: deploy.sh up|status|down|upgrade|rollback|ledger-export --inventory FILE [--out FILE] [--to VERSION]'
case "${1:-}" in
  up|status|down|upgrade|rollback|ledger-export)
    printf '%s\n' '{"error":{"code":"NOT_IMPLEMENTED","message":"the Quarry platform and its kind deployment are not implemented; see platform/README.md and task/interfaces/deploy.md"}}'
    exit 2 ;;
  *)
    printf '{"error":{"code":"USAGE","message":"%s"}}\n' "$usage"
    exit 1 ;;
esac
