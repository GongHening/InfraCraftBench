#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Public self-tests: ./selftest.sh [--out JUNIT.xml] [--endpoints ENDPOINTS.json]
# Run ./build.sh first; --endpoints adds the end-to-end smoke test against a deployment.
set -euo pipefail
root="$(cd -- "$(dirname -- "$0")" && pwd)"
python="${HERON_PYTHON:-}"
if [[ -z "$python" ]]; then
  if [[ -x /opt/infracraftbench/torch-venv/bin/python ]]; then
    python=/opt/infracraftbench/torch-venv/bin/python
  else
    python=python3
  fi
fi
exec "$python" "$root/tests/run_selftest.py" "$@"
