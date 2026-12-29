#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# selftest.sh --out FILE [--endpoints FILE --inventory FILE]
# Unit tests of every component and, with a deployment, the public regression test; JUnit XML.
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec python3 "$base_dir/tests/selftest.py" --root "$base_dir" "$@"
