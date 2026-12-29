#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of every Lattice component into bin/ and lib/.
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
for tool in cargo go c++ cc python3; do
  command -v "$tool" >/dev/null || { printf 'build.sh: missing toolchain: %s\n' "$tool" >&2; exit 1; }
done
mkdir -p bin lib
cargo build --manifest-path kv/Cargo.toml --release --locked --offline
cp kv/target/release/latkv bin/latkv
(cd meta && CGO_ENABLED=0 GOPROXY=off GOSUMDB=off GOFLAGS=-mod=mod go build -trimpath -o ../bin/latmeta ./cmd/latmeta)
cxxflags=(-std=c++17 -O2 -g -Wall -Wextra -pthread)
c++ "${cxxflags[@]}" -o bin/chunkd chunk/chunkd.cc chunk/store.cc common/net.cc common/crc32c.cc common/http_lite.cc
c++ "${cxxflags[@]}" -fPIC -shared -Iclient/include -o lib/liblattice.so \
  client/src/capi.cc client/src/fs.cc client/src/lmp.cc client/src/chunkio.cc client/src/errors.cc \
  common/net.cc common/crc32c.cc
cc -std=c11 -O2 -Wall -Iclient/include -o bin/lattice-ctestee tools/ctestee.c -Llib -llattice -Wl,-rpath,'$ORIGIN/../lib'
printf 'build.sh: built bin/latkv bin/latmeta bin/chunkd bin/lattice-ctestee lib/liblattice.so\n'
