#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# selftest.sh [--endpoints FILE] [--junit OUT.xml]
# Runs the Rust, Go and Python unit suites and, with --endpoints, live smoke
# tests against a deployment. Writes JUnit XML (default build/selftest.xml).
set -uo pipefail
root="$(cd -- "$(dirname -- "$0")" && pwd)"
exec python3 "$root/tests/run_tests.py" --root "$root" "$@"
