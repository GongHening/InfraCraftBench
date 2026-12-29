#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
command -v cargo >/dev/null
command -v go >/dev/null
command -v javac >/dev/null
pkg-config --exists rocksdb
mkdir -p bin sdk/java/classes
cargo build --manifest-path engine/Cargo.toml --release --locked --offline
CC="${CC:-cc}" CGO_ENABLED=1 GOPROXY=off GOSUMDB=off go build -trimpath -o bin/harborstone ./cmd/s1
javac -encoding UTF-8 -d sdk/java/classes sdk/java/Json.java sdk/java/S1Client.java sdk/java/SdkTestee.java
