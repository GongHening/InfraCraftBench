#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
if [[ ${1:-} == --local ]]; then
  shift
  exec python3 scripts/local_cluster.py start "$@"
fi
exec "$base_dir/bin/harborstone" "$@"
