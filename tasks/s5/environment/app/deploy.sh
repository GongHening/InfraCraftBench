#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# deploy.sh --inventory FILE --node ID          run one node in the foreground
# deploy.sh --local --state-dir DIR [...]       development cluster (see task/interfaces/deploy.md)
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ ${1:-} == --local ]]; then
  shift
  exec python3 "$root/scripts/local_cluster.py" "$@"
fi
inventory=""
node=""
while (($#)); do
  case "$1" in
    --inventory) inventory=$2; shift 2 ;;
    --node) node=$2; shift 2 ;;
    *) printf 'unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done
if [[ -z $inventory || -z $node ]]; then
  printf 'usage: deploy.sh --inventory FILE --node ID | --local --state-dir DIR [--overrides FILE] [--restart NODE]\n' >&2
  exit 2
fi
role=$(python3 -c 'import json, sys
inv = json.load(open(sys.argv[1]))
print(next((n["role"] for n in inv["nodes"] if n["id"] == sys.argv[2]), ""))' "$inventory" "$node")
case "$role" in
  chunk) exec "$root/bin/tidechunk" --inventory "$inventory" --node "$node" ;;
  meta|witness) exec "$root/bin/tidemeta" --inventory "$inventory" --node "$node" ;;
  *) printf 'node %s has no runnable role in %s\n' "$node" "$inventory" >&2; exit 2 ;;
esac
