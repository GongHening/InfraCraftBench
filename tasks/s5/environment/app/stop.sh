#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
state=""
while (($#)); do
  case "$1" in
    --state-dir) state=$2; shift 2 ;;
    *) printf 'unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ -n $state ]] || { printf 'usage: stop.sh --state-dir DIR\n' >&2; exit 2; }
exec python3 "$root/scripts/local_cluster.py" --state-dir "$state" --stop
