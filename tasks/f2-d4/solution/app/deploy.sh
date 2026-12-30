#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Deployment entry point of the F2 Go reference (task/interfaces/deploy.md): build | up | status | down.
set -euo pipefail
cd "$(dirname "$0")"
sub="${1:-}"
[ $# -gt 0 ] && shift
case "$sub" in
  build)
    [ $# -eq 0 ] || { echo "deploy.sh build takes no options" >&2; exit 2; }
    opt="${F2REF_OPT:-/opt/infracraftbench}"          # F2REF_OPT only for host-side developer builds
    for f in "$opt/lib/libsimtok.so" "$opt/share/simtok-v0.merges"; do
      [ -f "$f" ] || { echo "deploy.sh build: $f is missing (shared components, deploy.md section 2)" >&2; exit 1; }
    done
    command -v go >/dev/null || { echo "deploy.sh build: no go toolchain on PATH" >&2; exit 1; }
    rm -rf .idd-build && mkdir -p .idd-build/bin .idd-build/lib .idd-build/share
    cp "$opt/lib/libsimtok.so" .idd-build/lib/
    cp "$opt/share/simtok-v0.merges" .idd-build/share/
    tmp="${TMPDIR:-/tmp}"
    export GOTOOLCHAIN=local GOWORK=off GOPROXY=off GOSUMDB=off GOCACHE="${GOCACHE:-$tmp/f2ref-gocache}"
    export CGO_ENABLED=1 CGO_CFLAGS="-O2" CGO_LDFLAGS="-L$opt/lib -Wl,-rpath,\$ORIGIN/../lib"
    # The adapter stages vendor/ from the pinned asset before the offline build.
    go build -trimpath -mod=vendor -buildvcs=false -o .idd-build/bin/ ./cmd/f2ref-gateway ./cmd/f2ref-worker
    ;;
  up|status|down) exec python3 -B deploy/deployctl.py "$sub" "$@" ;;
  *) echo "usage: deploy.sh build | up --inventory F --out F | status --inventory F | down --inventory F" >&2; exit 2 ;;
esac
