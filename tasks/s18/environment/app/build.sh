#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of the Osprey native components into ./bin.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
mkdir -p "$root/bin"
export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off
(
  cd "$root/codebase/controller"
  go build -trimpath -o "$root/bin/ospreyd" ./cmd/ospreyd
  go build -trimpath -o "$root/bin/ospreyctl" ./cmd/ospreyctl
)
make -C "$root/codebase/ckptd" OUT="$root/codebase/ckptd/build" all
cp "$root/codebase/ckptd/build/ckptd" "$root/bin/ckptd"
echo "built: $(ls "$root/bin" | tr '\n' ' ')"
