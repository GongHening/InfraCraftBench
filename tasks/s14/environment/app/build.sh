#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of every Lanternfish component into .lf-build/ (task/interfaces/deploy.md §1).
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"

for tool in go cargo rustc cc ar node tsc python3; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "build: required toolchain '$tool' is not installed (see toolchains.lock.json)" >&2
    exit 3
  fi
done
for path in /opt/infracraftbench/lib/libsimaccel.so /opt/infracraftbench/lib/libsimtok.so /opt/infracraftbench/share/simtok-v0.merges; do
  if [[ ! -r $path ]]; then
    echo "build: missing $path" >&2
    exit 3
  fi
done

out=.lf-build
rm -rf "$out/bin" "$out/services" "$out/sdk"
mkdir -p "$out/bin" "$out/services/control" "$out/services/billing" "$out/sdk/python" "$out/sdk/typescript"

export GOPROXY=off GOSUMDB=off CGO_ENABLED=0 CARGO_NET_OFFLINE=true

echo "build: gateway (Go)"
(cd lanternfish/gateway && go build -trimpath -o "$base_dir/$out/bin/lf-gateway" .)

echo "build: engine (Rust + C bridge)"
cargo build --manifest-path lanternfish/engine/Cargo.toml --release --locked --offline \
  --target-dir "$base_dir/$out/cargo-target"
cp "$out/cargo-target/release/lf-engine" "$out/bin/lf-engine"

echo "build: TypeScript SDK"
tsc -p lanternfish/sdk/typescript/tsconfig.json --outDir "$out/sdk/typescript"

echo "build: Python services and SDK"
cp lanternfish/control/keyd.py lanternfish/control/store.py "$out/services/control/"
cp lanternfish/billing/service.py lanternfish/billing/rating.py lanternfish/billing/ledger.py \
  lanternfish/billing/export.py "$out/services/billing/"
cp lanternfish/sdk/python/lanternfish.py lanternfish/sdk/python/testee.py "$out/sdk/python/"
python3 -m py_compile "$out"/services/control/*.py "$out"/services/billing/*.py "$out"/sdk/python/*.py

cat > "$out/bin/ledger-export" <<'WRAPPER'
#!/usr/bin/env bash
set -euo pipefail
exec python3 "$(dirname -- "$0")/../services/billing/export.py" "$@"
WRAPPER
cat > "$out/sdk/python/sdk-testee" <<'WRAPPER'
#!/usr/bin/env bash
set -euo pipefail
exec python3 "$(dirname -- "$0")/testee.py" "$@"
WRAPPER
cat > "$out/sdk/typescript/sdk-testee" <<'WRAPPER'
#!/usr/bin/env bash
set -euo pipefail
exec node "$(dirname -- "$0")/src/testee.js" "$@"
WRAPPER
chmod +x "$out/bin/ledger-export" "$out/sdk/python/sdk-testee" "$out/sdk/typescript/sdk-testee"
echo "build: done"
