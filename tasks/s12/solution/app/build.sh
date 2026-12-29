#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Offline build of every Juniper component into .idd-build/ (toolchains: toolchains.lock.json).
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"

for tool in cargo cc ar go javac jar java python3; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "build: required tool '$tool' is not installed" >&2
    exit 2
  fi
done
export JUNIPER_RUNTIME_DIR="${JUNIPER_RUNTIME_DIR:-/opt/infracraftbench}"
for file in "$JUNIPER_RUNTIME_DIR/lib/libsimaccel.so" "$JUNIPER_RUNTIME_DIR/lib/libsimtok.so" \
  "$JUNIPER_RUNTIME_DIR/share/simtok-v0.merges"; do
  if [[ ! -r $file ]]; then
    echo "build: $file is missing" >&2
    exit 2
  fi
done

out="$base_dir/.idd-build"
rm -rf "$out/bin" "$out/services" "$out/sdk" "$out/java-classes"
mkdir -p "$out/bin" "$out/services/registry" "$out/services/deploy" "$out/sdk/python" "$out/sdk/java"
export GOCACHE="${GOCACHE:-$out/go-cache}"

# Engine: Rust with the C bridge, linked against the evaluator-provisioned runtime.
CARGO_NET_OFFLINE=true cargo build --manifest-path juniper/engine/Cargo.toml --release --locked --offline \
  --target-dir "$out/rust-target"
install -m 0755 "$out/rust-target/release/juniper-engine" "$out/bin/engine"

# Router: Go, standard library only.
(cd juniper/router && GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off CGO_ENABLED=0 go build -trimpath -o "$out/bin/router" .)

# Registry, syncer and node launcher: Python standard library.
cp juniper/registry/*.py juniper/registry/seed.json "$out/services/registry/"
cp juniper/deploy/node_engine.py "$out/services/deploy/"

# Python SDK.
cp -R juniper/sdk/python/juniper "$out/sdk/python/"
cp juniper/sdk/python/testee.py juniper/sdk/python/load.py "$out/sdk/python/"

# Java SDK and its offline self-test.
classes="$out/java-classes"
mkdir -p "$classes/main" "$classes/test"
mapfile -t main_sources < <(find juniper/sdk/java/src -name '*.java' | sort)
mapfile -t test_sources < <(find juniper/sdk/java/test -name '*.java' | sort)
javac --release 21 -encoding UTF-8 -d "$classes/main" "${main_sources[@]}"
jar --create --file "$out/sdk/java/juniper-sdk.jar" -C "$classes/main" .
javac --release 21 -encoding UTF-8 -cp "$classes/main" -d "$classes/test" "${test_sources[@]}"
jar --create --file "$out/sdk/java/juniper-sdk-tests.jar" -C "$classes/test" .

wrapper() {
  local path=$1
  local command=$2
  {
    printf '#!/usr/bin/env bash\nset -euo pipefail\n'
    printf 'here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)\n'
    printf 'exec %s "$@"\n' "$command"
  } > "$path"
  chmod 0755 "$path"
}
wrapper "$out/sdk/python/sdk-testee" 'python3 "$here/testee.py"'
wrapper "$out/sdk/python/sdk-load" 'python3 "$here/load.py"'
wrapper "$out/sdk/java/sdk-testee" 'java -cp "$here/juniper-sdk.jar" io.juniper.testee.Testee'
wrapper "$out/sdk/java/sdk-load" 'java -cp "$here/juniper-sdk.jar" io.juniper.testee.Load'
echo "build: artifacts in $out"
