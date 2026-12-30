#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
python3 "$root/codebase/tests/test_store.py"
: "${TRAIN_API_URL:?selftest requires a provisioned real workload cluster}"
exec python3 "$root/codebase/tests/public_smoke.py" --api "$TRAIN_API_URL"
