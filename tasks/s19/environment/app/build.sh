#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of heron-controller, heron-agent, heronctl, heron-watchdog and its tests.
set -euo pipefail
root="$(cd -- "$(dirname -- "$0")" && pwd)"
out="$root/build/bin"
mkdir -p "$out"

export GOFLAGS="${GOFLAGS:--mod=mod}" GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local CGO_ENABLED=0
export GOCACHE="${GOCACHE:-$root/build/go-cache}"
(cd "$root/codebase/controller" && go build -trimpath -o "$out/" ./cmd/heron-controller ./cmd/heron-agent ./cmd/heronctl)

cxx="${CXX:-g++}"
flags=(-std=c++17 -O2 -Wall -Wextra -pthread -I"$root/codebase/watchdog/src")
sources=()
for name in config beacon monitor reporter; do
  sources+=("$root/codebase/watchdog/src/$name.cpp")
done
"$cxx" "${flags[@]}" -o "$out/heron-watchdog" "${sources[@]}" "$root/codebase/watchdog/src/main.cpp"
"$cxx" "${flags[@]}" -o "$out/watchdog-test" "${sources[@]}" "$root/codebase/watchdog/tests/watchdog_test.cpp"

# The trainer runs from source under the frozen interpreter; check it parses.
python3 - "$root/codebase/trainer" <<'PY'
import ast
import pathlib
import sys

for path in sorted(pathlib.Path(sys.argv[1]).rglob("*.py")):
    ast.parse(path.read_text(), filename=str(path))
PY
echo "build complete: $(ls "$out" | tr '\n' ' ')"
