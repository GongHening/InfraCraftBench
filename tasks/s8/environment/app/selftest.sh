#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# selftest.sh [--inventory FILE] --out JUNIT.xml [--unit]
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
inventory=""
junit=""
unit=0
while (($#)); do
  case "$1" in
    --inventory) inventory=$2; shift 2 ;;
    --out) junit=$2; shift 2 ;;
    --unit) unit=1; shift ;;
    *) printf 'selftest.sh: unknown option %s\n' "$1" >&2; exit 2 ;;
  esac
done
[[ -n "$junit" ]] || { printf '%s\n' 'selftest.sh: --out JUNIT.xml is required' >&2; exit 2; }
if ((unit)); then
  cargo test --manifest-path "$base_dir/kv/Cargo.toml" --offline --quiet
  (cd "$base_dir/meta" && GOPROXY=off GOFLAGS=-mod=mod go test ./...)
fi
if [[ -z "$inventory" ]]; then
  state_dir=$(mktemp -d -t lattice-selftest.XXXXXXXX)
  trap '"$base_dir/stop.sh" --state-dir "$state_dir" >/dev/null 2>&1 || true' EXIT
  "$base_dir/deploy.sh" --local --state-dir "$state_dir" >/dev/null
  inventory=$state_dir/inventory.json
fi
export LATTICE_LIB="${LATTICE_LIB:-$base_dir/lib/liblattice.so}"
python3 "$base_dir/tests/public_test.py" --inventory "$inventory" --out "$junit"
