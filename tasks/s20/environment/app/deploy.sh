#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# deploy.sh {up|down|start-worker|stop-worker|start-coord|status} --inventory FILE [...]
# Contract: task/interfaces/deploy.md. Requires a prior ./build.sh.
set -euo pipefail
root="$(cd -- "$(dirname -- "$0")" && pwd)"
if [ "$#" -lt 1 ]; then
  echo "usage: deploy.sh {up|down|start-worker|stop-worker|start-coord|status} --inventory FILE" >&2
  exit 2
fi
for binary in "$root/build/bin/wren-coord" "$root/build/bin/wren-worker"; do
  if [ ! -x "$binary" ]; then
    echo "deploy.sh: $binary missing; run ./build.sh first" >&2
    exit 1
  fi
done
exec python3 "$root/deploy/launch.py" "$@"
