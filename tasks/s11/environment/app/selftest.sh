#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Regression suite against a running deployment:
#   ./selftest.sh --endpoints ENDPOINTS.json --inventory INVENTORY.json --out RESULT.xml
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec python3 -B "$root/codebase/tests/selftest.py" "$@"
