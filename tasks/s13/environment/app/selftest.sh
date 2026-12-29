#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Public regression tests: stdlib unit tests plus API checks against a running deployment.
# Usage: selftest.sh --endpoints FILE --out JUNIT.xml   (a regression aid, not the evaluator)
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec python3 "$base_dir/tests/public_test.py" "$@"
