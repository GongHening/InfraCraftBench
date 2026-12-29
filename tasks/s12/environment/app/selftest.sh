#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# selftest.sh --endpoints FILE --out FILE.xml   regression tests against a running deployment
# selftest.sh --offline --out FILE.xml          unit tests (Python always; Go, Rust and Java when installed)
set -euo pipefail
base_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
offline=0
for argument in "$@"; do
  if [[ $argument == --offline ]]; then
    offline=1
  fi
done
status=0
python3 "$base_dir/juniper/tests/public_test.py" "$@" || status=$?
if (( offline )); then
  if command -v go >/dev/null 2>&1; then
    (cd "$base_dir/juniper/router" && GOTOOLCHAIN=local GOPROXY=off go test ./...) || status=1
  fi
  if command -v cargo >/dev/null 2>&1 && [[ -r /opt/infracraftbench/lib/libsimaccel.so ]]; then
    (cd "$base_dir/juniper/engine" && cargo test --offline --locked --target-dir "$base_dir/.idd-build/rust-target") || status=1
  fi
  if command -v java >/dev/null 2>&1 && [[ -r $base_dir/.idd-build/sdk/java/juniper-sdk-tests.jar ]]; then
    java -cp "$base_dir/.idd-build/sdk/java/juniper-sdk.jar:$base_dir/.idd-build/sdk/java/juniper-sdk-tests.jar" \
      io.juniper.client.SelfTest || status=1
  fi
fi
exit "$status"
