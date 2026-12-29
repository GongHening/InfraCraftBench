#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline SDK and CLI build: OUT/<language>/sdk-testee for python, go and javascript, plus OUT/cli/rlpostctl.
set -euo pipefail
here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
out="${1:?usage: codebase/sdk/build.sh ABSOLUTE_OUT_DIR}"
mkdir -p "$out/python" "$out/go" "$out/javascript" "$out/cli"
cp "$here/python/rlpost_sdk.py" "$out/python/"
cp "$here/python/testee.py" "$out/python/sdk-testee"
cp "$here/js/client.mjs" "$here/js/testee.mjs" "$here/js/package.json" "$out/javascript/"
printf '#!/bin/sh\nexec node "$(dirname "$0")/testee.mjs" "$@"\n' > "$out/javascript/sdk-testee"
(cd "$here/go" && GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off CGO_ENABLED=0 go build -trimpath -o "$out/go/sdk-testee" .)
cp "$here/python/rlpost_sdk.py" "$out/cli/"
cp "$here/../cli/rlpostctl.py" "$out/cli/rlpostctl"
chmod 0755 "$out/python/sdk-testee" "$out/javascript/sdk-testee" "$out/go/sdk-testee" "$out/cli/rlpostctl"
