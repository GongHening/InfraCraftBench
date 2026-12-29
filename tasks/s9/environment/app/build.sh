#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of every Bramble component. Fetches nothing.
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
for tool in go cargo cc python3; do
  command -v "$tool" >/dev/null || { printf 'build.sh: %s is not installed\n' "$tool" >&2; exit 2; }
done
mkdir -p bin lib
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOFLAGS=-mod=mod CGO_ENABLED=0
go build -trimpath -o bin/bramble-origin ./cmd/bramble-origin
go build -trimpath -o bin/bramble-controller ./cmd/bramble-controller
cargo build --manifest-path daemon/Cargo.toml --release --locked --offline
cp daemon/target/release/brambled bin/brambled
cc -std=c99 -O2 -fPIC -shared -Wall -Wextra -o lib/libbramble_native.so native/bramble_native.c
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$base_dir/loader" python3 -c 'import bramble_loader'
printf 'build.sh: ok\n'
