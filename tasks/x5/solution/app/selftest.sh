#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Self-tests. Usage: selftest.sh --out DIR [--endpoints FILE] [--inventory FILE]
# Writes the JUnit XML of the contract tests to DIR/junit.xml. Exits 0 only if every test passes.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT=""
ENDPOINTS=""
INVENTORY=""
while [ $# -gt 0 ]; do
  case "$1" in
    --out) OUT="$2"; shift 2 ;;
    --endpoints) ENDPOINTS="$2"; shift 2 ;;
    --inventory) INVENTORY="$2"; shift 2 ;;
    *) echo "usage: selftest.sh --out DIR [--endpoints FILE] [--inventory FILE]" >&2; exit 64 ;;
  esac
done
if [ -z "$OUT" ]; then
  echo "selftest.sh: --out is required" >&2
  exit 64
fi
mkdir -p "$OUT"
status=0
python3 -B "$ROOT/tests/junit_runner.py" --junit "$OUT/junit.xml" || status=1
if command -v go >/dev/null 2>&1; then
  (cd "$ROOT/codebase/drctl" && GOPROXY=off GOTOOLCHAIN=local go test ./...) || status=1
fi
if command -v node >/dev/null 2>&1 && [ -f "$ROOT/.twl-build/ts/wire.test.js" ]; then
  node "$ROOT/.twl-build/ts/wire.test.js" || status=1
fi
if [ "$status" -ne 0 ]; then
  echo "selftest.sh: contract tests failed" >&2
  exit 1
fi
echo "selftest.sh: tests passed (endpoints: ${ENDPOINTS:-none}, inventory: ${INVENTORY:-none})" >&2
