#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Public self-tests. Writes JUnit XML to --junit PATH (default ./selftest-junit.xml).
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
junit="${SELFTEST_JUNIT:-$PWD/selftest-junit.xml}"
while [ $# -gt 0 ]; do
  case "$1" in
    --junit) junit="$2"; shift 2 ;;
    *) echo "usage: selftest.sh [--junit PATH]" >&2; exit 2 ;;
  esac
done
exec python3 -B "$root/codebase/tests/run_tests.py" --junit "$junit"
