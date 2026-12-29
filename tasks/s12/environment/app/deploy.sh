#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# deploy.sh build | up --inventory FILE --out FILE | status --inventory FILE | down --inventory FILE
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
case "${1:-}" in
  build)
    exec bash build.sh
    ;;
  up|status|down)
    exec python3 juniper/deploy/deploy.py "$@"
    ;;
  *)
    echo "usage: deploy.sh build | up --inventory FILE --out FILE | status --inventory FILE | down --inventory FILE" >&2
    exit 2
    ;;
esac
