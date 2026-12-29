#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# selftest.sh --endpoints FILE --credentials FILE --out DIR   (task/interfaces/deploy.md section 2)
# Runs the library tests and the public smoke probe against a deployment and writes DIR/junit.xml.
# Without a deployment only the library tests run and the script exits 2 (platform not implemented).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
endpoints="" credentials="" out=""
while [ $# -gt 0 ]; do
  case "$1" in
    --endpoints) endpoints="${2:-}"; shift 2 ;;
    --credentials) credentials="${2:-}"; shift 2 ;;
    --out) out="${2:-}"; shift 2 ;;
    *) echo "usage: selftest.sh --endpoints FILE --credentials FILE --out DIR" >&2; exit 64 ;;
  esac
done
[ -n "$out" ] || { echo "selftest.sh: --out DIR is required" >&2; exit 64; }
mkdir -p "$out"
args=(--junit "$out/junit.xml" --root "$here")
if [ -n "$endpoints" ] && [ -f "$endpoints" ] && [ -n "$credentials" ] && [ -f "$credentials" ]; then
  args+=(--endpoints "$endpoints" --credentials "$credentials")
fi
set +e
python3 "$here/tools/public_probe.py" "${args[@]}"
status=$?
set -e
if [ ${#args[@]} -eq 4 ]; then
  echo "selftest.sh: no deployment given; platform tests are not implemented (deploy.sh up exits 2)" >&2
  exit 2
fi
exit "$status"
