#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
cd -- "$(dirname -- "$0")"
exec python3 support/standalone_deploy.py "$@"
