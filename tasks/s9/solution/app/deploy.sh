#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# deploy.sh --inventory FILE --role origin|controller|node [--node ID]
# deploy.sh --local --inventory FILE --state-dir DIR
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
inventory=""
role=""
node=""
state_dir=""
local_mode=0
while (($#)); do
  case "$1" in
    --inventory) inventory=$2; shift 2 ;;
    --role) role=$2; shift 2 ;;
    --node) node=$2; shift 2 ;;
    --state-dir) state_dir=$2; shift 2 ;;
    --local) local_mode=1; shift ;;
    *) printf 'deploy.sh: unknown option %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ -n "$inventory" ]] || { printf 'deploy.sh: --inventory is required\n' >&2; exit 2; }
if ((local_mode)); then
  [[ -n "$state_dir" ]] || { printf 'deploy.sh: --local needs --state-dir\n' >&2; exit 2; }
  exec python3 "$base_dir/scripts/local_cluster.py" up --inventory "$inventory" --state-dir "$state_dir" --base "$base_dir"
fi
case "$role" in
  origin|controller) exec "$base_dir/bin/bramble-$role" --inventory "$inventory" ;;
  node) exec "$base_dir/bin/brambled" --inventory "$inventory" --node "$node" ;;
  *) printf 'invalid role %s\n' "$role" >&2; exit 2 ;;
esac
