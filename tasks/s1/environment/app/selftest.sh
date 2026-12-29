#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
endpoint_file=""
junit_file=""
while (($#)); do
  case "$1" in
    --endpoints) endpoint_file=$2; shift 2 ;;
    --out) junit_file=$2; shift 2 ;;
    *) printf 'unknown option: %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ -n "$junit_file" ]] || { printf '%s\n' '--out JUNIT required' >&2; exit 2; }
if [[ -z "$endpoint_file" ]]; then
  state_dir=$(mktemp -d -t harborstone-selftest.XXXXXXXX)
  trap '"$base_dir/stop.sh" --state-dir "$state_dir"' EXIT
  "$base_dir/deploy.sh" --local --state-dir "$state_dir"
  endpoint_file=$state_dir/endpoints.json
fi
python3 "$base_dir/tests/public_test.py" --endpoints "$endpoint_file" --out "$junit_file"
