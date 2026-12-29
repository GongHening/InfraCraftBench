#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# deploy.sh --inventory FILE --process ID   run one inventory process in the foreground
# deploy.sh --local --state-dir DIR         start all 20 processes on loopback
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ ${1:-} == --local ]]; then
  shift
  exec python3 "$base_dir/scripts/local_cluster.py" start "$@"
fi
export LATTICE_LIB="${LATTICE_LIB:-$base_dir/lib/liblattice.so}"
exec python3 "$base_dir/scripts/launch.py" "$@"
