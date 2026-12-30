#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of the Osprey native components into ./bin.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off
mkdir -p "$root/bin"
cd "$root/codebase/controller"
go build -trimpath -o "$root/bin/" ./cmd/...
echo "built: $(ls "$root/bin" | tr '\n' ' ')"
