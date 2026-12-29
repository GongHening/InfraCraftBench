#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Black-box self-test (task/interfaces/selftest.md).
#   ./selftest.sh --endpoints FILE --out DIR [--time-limit SEC]
set -euo pipefail
cd "$(dirname "$0")"
exec python3 selftest/run.py "$@"
