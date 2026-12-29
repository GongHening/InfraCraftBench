#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
case "${1:-}" in
  build)
    mkdir -p "$root/bin"
    (cd "$root/codebase/controller" && GOTOOLCHAIN=local GOPROXY=off go build -trimpath -o "$root/bin/train-manager" .)
    g++ -std=c++17 -O2 -pthread "$root/codebase/io/main.cpp" -lcurl -o "$root/bin/checkpoint-io"
    ;;
  start|status|stop) exec python3 "$root/codebase/node.py" "$1" ;;
  *) echo 'usage: deploy.sh build|start|status|stop' >&2; exit 2 ;;
esac
