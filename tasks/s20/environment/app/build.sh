#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of the Rust worker and Go coordinator into build/bin.
set -euo pipefail
root="$(cd -- "$(dirname -- "$0")" && pwd)"
mkdir -p "$root/build/bin"
(
  cd "$root/worker"
  CARGO_NET_OFFLINE=true cargo build --release --offline
  install -m 0755 target/release/wren-worker "$root/build/bin/wren-worker"
)
(
  cd "$root/coord"
  GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOFLAGS=-mod=mod go build -trimpath -o "$root/build/bin/wren-coord" ./cmd/wren-coord
)
chmod 0755 "$root/bin/wren-trainer" "$root/tools/wrenctl"
echo "built: $(ls "$root/build/bin" | tr '\n' ' ')"
