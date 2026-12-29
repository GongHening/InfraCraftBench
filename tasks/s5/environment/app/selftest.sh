#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
endpoints=""
junit=""
while (($#)); do
  case "$1" in
    --endpoints) endpoints=$2; shift 2 ;;
    --out) junit=$2; shift 2 ;;
    *) printf 'unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ -n $junit ]] || { printf '%s\n' '--out JUNIT is required' >&2; exit 2; }
if [[ -z $endpoints ]]; then
  state=$(mktemp -d -t tidewater-selftest.XXXXXXXX)
  trap '"$root/stop.sh" --state-dir "$state" >/dev/null 2>&1 || true' EXIT
  "$root/deploy.sh" --local --state-dir "$state"
  endpoints=$state/endpoints.json
fi
python3 "$root/tests/public_test.py" --endpoints "$endpoints" --out "$junit"
