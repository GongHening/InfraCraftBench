#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Public self-test entrypoint: selftest.sh [--endpoints FILE] --out DIR (writes DIR/junit.xml).
# The starter only tests the supplied components; platform behavior tests do not exist yet.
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
  echo "platform behavioral self-tests against $endpoints are not implemented" >&2
else
  echo "component tests passed; platform behavioral self-tests are not implemented" >&2
fi
exit 2
