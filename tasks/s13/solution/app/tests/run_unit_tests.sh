#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Developer unit tests for every component (needs the build toolchains; not part of selftest.sh).
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$base_dir"
(cd router && GOPROXY=off CGO_ENABLED=0 go test ./...)
CARGO_NET_OFFLINE=true cargo test --manifest-path engine/Cargo.toml --offline --locked --target-dir "${TMPDIR:-/tmp}/halyard-engine-test"
for suite in unit controller; do
  PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s "tests/$suite" -t "tests/$suite" -v
done
