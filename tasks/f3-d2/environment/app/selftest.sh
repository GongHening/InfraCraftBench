#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
cd "$(dirname "$0")"
python3 task/public_tests/check_contract.py
printf '%s\n' 'Static authoring checks completed; behavioral self-tests are unimplemented.' >&2
exit 2
