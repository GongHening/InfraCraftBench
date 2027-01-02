#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Behavioural self-test of the reference platform; nonzero on any failure.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$root/codebase"
PYTHONPATH="$root/codebase" exec /opt/infracraftbench/torch-venv/bin/python -B -m trainplat.selftest
