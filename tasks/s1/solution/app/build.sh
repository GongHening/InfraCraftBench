#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
command -v cargo >/dev/null
command -v go >/dev/null
command -v javac >/dev/null
mkdir -p bin sdk/java/classes
cargo build --manifest-path engine/Cargo.toml --release --locked --offline
CC="${CC:-cc}" CGO_ENABLED=1 GOPROXY=off GOSUMDB=off go build -trimpath -o bin/harborstone-server ./cmd/s1
javac -encoding UTF-8 -d sdk/java/classes sdk/java/Json.java sdk/java/S1Client.java sdk/java/SdkTestee.java

"${CC:-cc}" -std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared -pthread -o bin/disk_io.so native/disk_io.c
cat > bin/harborstone <<'RUN'
#!/bin/sh
set -eu
binary_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
export LD_PRELOAD="$binary_dir/disk_io.so${LD_PRELOAD:+:$LD_PRELOAD}"
exec "$binary_dir/harborstone-server" "$@"
RUN
chmod +x bin/harborstone
