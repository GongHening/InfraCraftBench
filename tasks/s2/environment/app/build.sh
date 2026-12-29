#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$base_dir"
for binary in cargo cc ar go node tsc python3; do command -v "$binary" >/dev/null; done
test -r /opt/infracraftbench/lib/libsimaccel.so
test -r /opt/infracraftbench/lib/libsimtok.so
test -r /opt/infracraftbench/share/simtok-v0.merges
mkdir -p .idd-build/bin .idd-build/sdk/python .idd-build/sdk/typescript .idd-build/services
CARGO_NET_OFFLINE=true cargo build --manifest-path task/codebase/engine/Cargo.toml --target-dir "$base_dir/.idd-build/rust-target" --release --locked --offline
cp .idd-build/rust-target/release/cinder-engine .idd-build/bin/engine
GOPROXY=off GOSUMDB=off CGO_ENABLED=0 go -C task/codebase/gateway build -trimpath -o "$base_dir/.idd-build/bin/gateway" .
tsc --target es2022 --module commonjs --strict --lib es2022,dom --outDir .idd-build/sdk/typescript task/codebase/sdk/typescript/client.ts task/codebase/sdk/typescript/driver.ts task/codebase/sdk/typescript/load.ts
cp task/codebase/sdk/python/cinder.py task/codebase/sdk/python/driver.py task/codebase/sdk/python/load.py .idd-build/sdk/python/
cp task/codebase/billing/service.py .idd-build/services/billing.py
cp task/codebase/billing/export.py .idd-build/services/export.py
cp task/codebase/scripts/node.py .idd-build/services/node.py
cat > .idd-build/sdk/python/sdk-testee <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exec python3 "$(dirname -- "$0")/driver.py" "$@"
EOF
cat > .idd-build/sdk/typescript/sdk-testee <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exec node "$(dirname -- "$0")/driver.js" "$@"
EOF
cat > .idd-build/bin/ledger-export <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exec python3 "$(dirname -- "$0")/../services/export.py" "$@"
EOF
chmod +x .idd-build/sdk/{python,typescript}/sdk-testee
chmod +x .idd-build/bin/ledger-export
for language in python typescript; do
  if [[ $language == python ]]; then runtime=python3; script=load.py; else runtime=node; script=load.js; fi
  printf '#!/usr/bin/env bash\nset -euo pipefail\nexec %s "$(dirname -- "$0")/%s" "$@"\n' "$runtime" "$script" > ".idd-build/sdk/$language/sdk-load"
  chmod +x ".idd-build/sdk/$language/sdk-load"
done
