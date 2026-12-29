#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Developer unit tests (no device needed): Rust JSON/KV logic, Go gateway, Python control plane.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root/codebase"
(cd gateway && GOPROXY=off GOFLAGS=-buildvcs=false go test ./...)
(cd control && python3 -B -m unittest discover -s tests -q)
cargo test --manifest-path engine/Cargo.toml --offline --locked --target-dir "$root/.fennel-build/target-test"
