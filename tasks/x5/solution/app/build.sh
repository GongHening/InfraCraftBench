#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of the Twinlake participant artifacts (task/interfaces/deploy.md section 5).
#   build.sh --clients-only   SDK testees and drctl, no container engine
#   build.sh                  additionally package the regional platform image
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="$ROOT/.twl-build"
mode=full
case "${1:-}" in
  --clients-only) mode=clients ;;
  "") ;;
  *) echo "usage: build.sh [--clients-only]" >&2; exit 64 ;;
esac

export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOFLAGS=-mod=mod
export GOCACHE="${GOCACHE:-$OUT/go-cache}"
export npm_config_offline=true
mkdir -p "$OUT/bin" "$OUT/sdk/python" "$OUT/sdk/typescript" "$OUT/ts"

# Python SDK testee: a copy of the package plus a launcher (standard library only).
rm -rf "$OUT/sdk/python/lib"
mkdir -p "$OUT/sdk/python/lib"
cp -R "$ROOT/codebase/sdk/python/twinlake" "$OUT/sdk/python/lib/"
cp "$ROOT/codebase/sdk/python/testee.py" "$OUT/sdk/python/lib/"
find "$OUT/sdk/python/lib" -name __pycache__ -prune -exec rm -rf {} +
python3 -B -c 'import ast,pathlib,sys; [ast.parse(p.read_text(), str(p)) for p in pathlib.Path(sys.argv[1]).rglob("*.py")]' \
  "$OUT/sdk/python/lib"
cat > "$OUT/sdk/python/sdk-testee" <<'LAUNCH'
#!/usr/bin/env bash
exec python3 -I -B "$(dirname "$0")/lib/testee.py" "$@"
LAUNCH
chmod 0755 "$OUT/sdk/python/sdk-testee"

# TypeScript SDK testee: compiled with the preinstalled tsc, run with node (no npm packages).
tsc -p "$ROOT/codebase/sdk/typescript" --outDir "$OUT/ts"
cat > "$OUT/sdk/typescript/sdk-testee" <<'LAUNCH'
#!/usr/bin/env bash
exec node "$(dirname "$0")/../../ts/testee.js" "$@"
LAUNCH
chmod 0755 "$OUT/sdk/typescript/sdk-testee"

# Operator CLI.
(cd "$ROOT/codebase/drctl" && go build -trimpath -o "$OUT/bin/drctl" .)

if [ "$mode" = clients ]; then
  echo "build.sh: clients built in $OUT" >&2
  exit 0
fi
engine=${TWL_CONTAINER_ENGINE:-docker}
base=${TWL_PLATFORM_BASE_IMAGE:-infracraftbench-platform:offline}
"$engine" image inspect "$base" >/dev/null
mkdir -p "$OUT/images"
image=twl-platform:dev
"$engine" build --network=none --pull=false --build-arg "PLATFORM_BASE=$base" \
  --file "$ROOT/deploy/Platform.Dockerfile" --tag "$image" "$ROOT/codebase/platform"
"$engine" image save --output "$OUT/images/platform.tar" "$image"
python3 - "$OUT/images" "$image" <<'MANIFEST'
from hashlib import file_digest
import json
from pathlib import Path
import sys
images, tag = Path(sys.argv[1]), sys.argv[2]
with (images / "platform.tar").open("rb") as stream:
    checksum = file_digest(stream, "sha256").hexdigest()
(images / "manifest.json").write_text(json.dumps({"images": [
    {"name": tag, "file": "platform.tar", "sha256": checksum}
]}) + "\n")
MANIFEST
