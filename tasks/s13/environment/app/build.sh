#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of every Halyard component into .halyard-build/ (task/interfaces/deploy.md Section 4).
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
out="$base_dir/.halyard-build"
lib_dir="${INFRACRAFTBENCH_LIB_DIR:-/opt/infracraftbench/lib}"

for tool in go cargo rustc cc ar node tsc python3; do
  command -v "$tool" >/dev/null 2>&1 || { echo "build: missing toolchain: $tool" >&2; exit 3; }
done
for lib in "$lib_dir/libsimaccel.so" "$lib_dir/libsimtok.so"; do
  test -r "$lib" || { echo "build: missing shared library: $lib" >&2; exit 3; }
done

rm -rf "$out"
mkdir -p "$out/bin" "$out/lib/python" "$out/services/billing" "$out/services/controller" \
         "$out/sdk/python" "$out/sdk/typescript" "$out/catalog" "$out/deploy"
export GOCACHE="${GOCACHE:-$out/go-cache}" GOPROXY=off GOSUMDB=off GOFLAGS=-mod=readonly CGO_ENABLED=0
export CARGO_NET_OFFLINE=true INFRACRAFTBENCH_LIB_DIR="$lib_dir"

# Router (Go, standard library only).
(cd router && go build -trimpath -o "$out/bin/halyard-router" ./cmd/halyard-router)

# Engine (Rust, no crates; links libsimaccel/libsimtok through native/bridge.c).
cargo build --manifest-path engine/Cargo.toml --release --locked --offline --target-dir "$out/cargo-target"
cp "$out/cargo-target/release/halyard-engine" "$out/bin/halyard-engine"

# TypeScript SDK (Node built-ins only).
tsc -p sdk/typescript/tsconfig.json --outDir "$out/sdk/typescript/dist"

# Python services and SDK (standard library only).
cp -R sdk/python/halyard "$out/lib/python/halyard"
cp billing/*.py "$out/services/billing/"
cp controller/*.py "$out/services/controller/"
cp deploy/node_engine.py "$out/deploy/node_engine.py"
cp task/interfaces/release-catalog.json "$out/catalog/release-catalog.json"
find "$out" -name __pycache__ -prune -exec rm -rf {} +

wrapper() {  # wrapper PATH COMMAND...
  local path=$1
  shift
  printf '#!/usr/bin/env bash\nset -euo pipefail\nhere=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)\n%s\n' "$*" > "$path"
  chmod +x "$path"
}
wrapper "$out/bin/halyard-billing" 'export HALYARD_SDK_PATH="$here/../lib/python"; exec python3 "$here/../services/billing/service.py" "$@"'
wrapper "$out/bin/halyard-ledger-export" 'exec python3 "$here/../services/billing/export.py" "$@"'
wrapper "$out/bin/halyard-controller" 'exec python3 "$here/../services/controller/server.py" "$@"'
wrapper "$out/sdk/python/sdk-testee" 'export PYTHONPATH="$here/../../lib/python"; exec python3 -m halyard.testee "$@"'
wrapper "$out/sdk/python/sdk-load" 'export PYTHONPATH="$here/../../lib/python"; exec python3 -m halyard.load "$@"'
wrapper "$out/sdk/typescript/sdk-testee" 'exec node "$here/dist/driver.js" "$@"'
wrapper "$out/sdk/typescript/sdk-load" 'exec node "$here/dist/load.js" "$@"'
echo "build: artifacts in $out"
