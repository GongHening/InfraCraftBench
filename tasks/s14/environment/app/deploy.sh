#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# deploy.sh build | up --inventory FILE --out FILE | status --inventory FILE | down --inventory FILE
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
if [[ ${1:-} == build ]]; then
  exec bash build.sh
fi
if [[ ! -x .lf-build/bin/lf-gateway || ! -x .lf-build/bin/lf-engine ]]; then
  echo "deploy: run ./build.sh first" >&2
  exit 2
fi
exec python3 lanternfish/deploy/deploy.py "$@"
