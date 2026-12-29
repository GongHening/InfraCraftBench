#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
if [[ ${1:-} == build ]]; then
  exec bash build.sh
fi
exec python3 task/codebase/scripts/deploy.py "$@"
