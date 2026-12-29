#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of every Fennel component into .fennel-build/ (interfaces/deploy.md Section 2).
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$root"
out="$root/.fennel-build"
lib_dir=${FENNEL_INFRACRAFTBENCH_LIB:-/opt/infracraftbench/lib}

for tool in cargo rustc cc ar go node tsc python3; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "build: required tool '$tool' is not installed (toolchains.lock.json)" >&2
    exit 3
  fi
done
for file in "$lib_dir/libsimaccel.so" "$lib_dir/libsimtok.so"; do
  if [[ ! -r $file ]]; then
    echo "build: shared library $file is missing" >&2
    exit 3
  fi
done

rm -rf "$out/bin" "$out/sdk" "$out/control" "$out/deploy"
mkdir -p "$out/bin" "$out/sdk/python" "$out/sdk/typescript" "$out/control" "$out/deploy"

echo "build: engine (Rust + C bridge)"
CARGO_NET_OFFLINE=true FENNEL_INFRACRAFTBENCH_LIB="$lib_dir" cargo build \
  --manifest-path codebase/engine/Cargo.toml --release --locked --offline --target-dir "$out/target"
install -m 0755 "$out/target/release/fennel-engine" "$out/bin/fennel-engine"

echo "build: gateway (Go)"
(
  cd codebase/gateway
  GOPROXY=off GOSUMDB=off GOFLAGS=-buildvcs=false CGO_ENABLED=0 GOCACHE=${GOCACHE:-$out/go-cache} \
    go build -trimpath -o "$out/bin/fennel-gateway" ./cmd/fennel-gateway
)

echo "build: control plane and node launcher (Python)"
cp -R codebase/control/fennel_control "$out/control/"
cp codebase/deploy/node_launch.py "$out/deploy/node_launch.py"
cat > "$out/bin/fennel-control" <<'LAUNCH'
#!/usr/bin/env bash
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
export PYTHONPATH="$here/../control"
export FENNEL_STATE_DIR=${FENNEL_STATE_DIR:-${IDD_DATA_DIR:-/tmp}/fennel-control}
exec python3 -B -m fennel_control
LAUNCH
cat > "$out/bin/fennel-node" <<'LAUNCH'
#!/usr/bin/env bash
set -euo pipefail
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec python3 -B "$here/../deploy/node_launch.py"
LAUNCH

echo "build: SDKs"
cp -R codebase/sdk/python/fennel "$out/sdk/python/"
cat > "$out/sdk/python/sdk-testee" <<'LAUNCH'
#!/usr/bin/env bash
set -euo pipefail
exec python3 -B "$(dirname -- "$0")/fennel/testee.py"
LAUNCH
tsc -p codebase/sdk/typescript/tsconfig.json --outDir "$out/sdk/typescript/dist"
cat > "$out/sdk/typescript/sdk-testee" <<'LAUNCH'
#!/usr/bin/env bash
set -euo pipefail
exec node "$(dirname -- "$0")/dist/testee.js"
LAUNCH

chmod 0755 "$out/bin/fennel-control" "$out/bin/fennel-node" "$out/sdk/python/sdk-testee" "$out/sdk/typescript/sdk-testee"
find "$out" -name __pycache__ -prune -exec rm -rf {} +
echo "build: done"
