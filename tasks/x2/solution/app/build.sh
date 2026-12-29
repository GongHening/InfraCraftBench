#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build (task/interfaces/deploy.md section 1): build.sh [--target all|sdk|images|context]
set -euo pipefail
cd "$(dirname "$0")"
root="$PWD"
out="$root/.quarry-build"
target=all
fail() { printf '{"error":{"code":"%s","message":"%s"}}\n' "$1" "$2"; exit "${3:-1}"; }
while [ $# -gt 0 ]; do
  case "$1" in
    --target) [ $# -ge 2 ] || fail USAGE "--target needs a value"; target="$2"; shift 2 ;;
    *) fail USAGE "usage: build.sh [--target all|sdk|images|context]" ;;
  esac
done
case "$target" in all|sdk|images|context) ;; *) fail USAGE "unknown target $target" ;; esac
export GOFLAGS="${GOFLAGS:--mod=mod}" GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOWORK=off CGO_ENABLED="${CGO_ENABLED:-1}"
# cgo would otherwise look for gcc; the toolchain contract provides cc.
export CC="${CC:-cc}"

build_sdk() {
  mkdir -p "$out/lib" "$out/sdk/python" "$out/sdk/typescript" "$out/sdk/go" "$out/clients"
  make -C hng/c OUT="$out/hng" >&2
  cp "$out/hng/libhng.so" "$out/lib/libhng.so"
  "$out/hng/hng_golden" hng/vectors/golden-v1.tsv hng/vectors/golden-v2.tsv >&2
  cp sdk/python/sdk_testee.py clients/python/quarry_client.py "$out/sdk/python/"
  printf '#!/bin/sh\nexec python3 "$(dirname "$0")/sdk_testee.py" "$@"\n' > "$out/sdk/python/sdk-testee"
  tsc -p clients/typescript/tsconfig.json --outDir "$out/clients/typescript" >&2
  tsc -p sdk/typescript/tsconfig.json --outDir "$out/sdk/typescript/build" >&2
  printf '#!/bin/sh\nexec node "$(dirname "$0")/build/testee.js" "$@"\n' > "$out/sdk/typescript/sdk-testee"
  (cd clients/go && go build ./...) >&2
  (cd sdk/go && go build -o "$out/sdk/go/sdk-testee" ./cmd/sdk-testee) >&2
  chmod 0755 "$out/sdk/python/sdk-testee" "$out/sdk/typescript/sdk-testee" "$out/sdk/go/sdk-testee"
}

write_manifest() {
  python3 - "$out" <<'PY'
import hashlib, json, os, sys
root = sys.argv[1]
artifacts = {}
for directory, _, files in os.walk(root):
    for name in files:
        path = os.path.join(directory, name)
        relative = os.path.relpath(path, root)
        if relative != "manifest.json":
            with open(path, "rb") as stream:
                artifacts[relative] = hashlib.sha256(stream.read()).hexdigest()
with open(os.path.join(root, "manifest.json"), "w") as stream:
    json.dump({"schema": "quarry-build-v1", "artifacts": dict(sorted(artifacts.items()))}, stream, indent=2)
PY
}

if [ "$target" = all ] || [ "$target" = sdk ]; then
  build_sdk
  write_manifest
fi
if [ "$target" = all ] || [ "$target" = images ] || [ "$target" = context ]; then
  mkdir -p "$out/images" "$out/image/lib"
  make -C hng/c OUT="$out/hng" >&2
  make -C vendor/simaccel/client BUILD="$out/device-client" >&2
  make -C vendor/simaccel/simtok BUILD="$out/tokenizer" >&2
  cp -r platform "$out/image/"
  cp hng/python/hng.py vendor/simaccel/client/python/simaccel.py vendor/simaccel/simtok/python/simtok.py "$out/image/platform/"
  cp "$out/hng/libhng.so" "$out/device-client/libsimaccel.so" "$out/tokenizer/libsimtok.so" "$out/image/lib/"
  cp task/interfaces/errors.json task/interfaces/prompt-templates.json vendor/simaccel/simtok/vocab/simtok-v0.merges "$out/image/"
  if [ "$target" = context ]; then
    write_manifest
    exit 0
  fi
  for version in 1 2; do
    tag="quarry/services:v$version"
    docker build --network=none --pull=false --build-arg "VERSION=$version" --tag "$tag" -f platform/Dockerfile "$out/image" >&2
    docker save --output "$out/images/quarry-v$version.tar" "$tag"
  done
  write_manifest
fi
