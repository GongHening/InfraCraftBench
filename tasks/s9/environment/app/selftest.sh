#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# selftest.sh --out JUNIT.xml [--endpoints DIR/endpoints.json --inventory FILE]
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
endpoints=""
inventory=""
junit=""
while (($#)); do
  case "$1" in
    --endpoints) endpoints=$2; shift 2 ;;
    --inventory) inventory=$2; shift 2 ;;
    --out) junit=$2; shift 2 ;;
    *) printf 'selftest.sh: unknown option %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ -n "$junit" ]] || { printf 'selftest.sh: --out is required\n' >&2; exit 2; }
if [[ -z "$endpoints" ]]; then
  work=$(mktemp -d -t bramble-selftest.XXXXXXXX)
  cleanup() {
    "$base_dir/stop.sh" --state-dir "$work/state" || true
    rm -rf "$work"
  }
  trap cleanup EXIT
  inventory=$(python3 "$base_dir/scripts/local_cluster.py" make-inventory --dir "$work" --base-port "${BRAMBLE_SELFTEST_PORT:-17000}")
  "$base_dir/deploy.sh" --local --inventory "$inventory" --state-dir "$work/state"
  endpoints=$work/state/endpoints.json
fi
[[ -n "$inventory" ]] || { printf 'selftest.sh: --inventory is required with --endpoints\n' >&2; exit 2; }
PYTHONDONTWRITEBYTECODE=1 python3 "$base_dir/tests/public_test.py" --endpoints "$endpoints" --inventory "$inventory" --out "$junit"
