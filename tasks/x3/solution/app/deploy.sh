#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# X3 deployment lifecycle (task/interfaces/deploy.md): deploy.sh up|status|down.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "$root/codebase/platform/deploy.py" "$@"
