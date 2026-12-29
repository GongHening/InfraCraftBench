#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Deployment entry point (task/interfaces/deploy.md).
set -euo pipefail
cd "$(dirname "$0")"
sub="${1:-}"
[ $# -gt 0 ] && shift
case "$sub" in
  build)
    mkdir -p .idd-build
    CGO_ENABLED=0 go build -trimpath -mod=readonly -o .idd-build/kvserver ./cmd/kvserver
    ;;
  up|status|down)
    exec python3 deploy/deployctl.py "$sub" "$@"
    ;;
  *)
    echo "usage: deploy.sh build | up --inventory F --out F | status --inventory F | down --inventory F" >&2
    exit 2
    ;;
esac
