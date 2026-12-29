#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
state_dir=""
while (($#)); do
  case "$1" in
    --state-dir) state_dir=$2; shift 2 ;;
    *) printf 'stop.sh: unknown option %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ -n "$state_dir" ]] || { printf 'stop.sh: --state-dir is required\n' >&2; exit 2; }
exec python3 "$base_dir/scripts/local_cluster.py" down --state-dir "$state_dir"
