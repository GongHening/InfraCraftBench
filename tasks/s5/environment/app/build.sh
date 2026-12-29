#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of every Tidewater component. Uses only preinstalled toolchains.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$root"
for tool in go make c++ javac java python3; do
  command -v "$tool" >/dev/null 2>&1 || { printf 'missing toolchain: %s\n' "$tool" >&2; exit 1; }
done
mkdir -p bin build/java
(cd meta && GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOFLAGS=-mod=readonly CGO_ENABLED=0 \
  go build -trimpath -o ../bin/tidemeta ./cmd/tidemeta)
make -C chunkserver CXX=c++ OUT=../bin
mapfile -t java_sources < <(find sdk/java/src -name '*.java' | sort)
javac -encoding UTF-8 --release 17 -d build/java "${java_sources[@]}"
chmod +x tidectl deploy.sh selftest.sh stop.sh sdk/python/sdk-testee sdk/java/sdk-testee
printf 'build complete\n'
