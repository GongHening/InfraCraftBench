#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Public self-test entrypoint: selftest.sh [--endpoints FILE] --out DIR (writes DIR/junit.xml).
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
out=""
endpoints=""
while [ $# -gt 0 ]; do
  case "$1" in
    --out) out="${2:?}"; shift 2 ;;
    --endpoints) endpoints="${2:?}"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 64 ;;
  esac
done
if [ -z "$out" ]; then echo "usage: selftest.sh [--endpoints FILE] --out DIR" >&2; exit 64; fi
mkdir -p "$out"
python3 -B "$root/tests/run_tests.py" --junit "$out/junit.xml"
if [ -n "$endpoints" ]; then
  python3 -B "$root/codebase/platform/selftest.py" "$endpoints" "$out/junit.xml"
fi
