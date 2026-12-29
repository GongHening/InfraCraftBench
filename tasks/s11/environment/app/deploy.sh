#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# deploy.sh build | up --inventory F --out F | status --inventory F | down --inventory F
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$root"
case "${1:-}" in
  build)
    shift
    exec bash "$root/build.sh" "$@"
    ;;
  up | status | down)
    exec python3 -B "$root/codebase/deploy/deploy.py" "$@"
    ;;
  *)
    echo "usage: deploy.sh build | up --inventory FILE --out FILE | status --inventory FILE | down --inventory FILE" >&2
    exit 2
    ;;
esac
