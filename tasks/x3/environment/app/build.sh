#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# X3 offline build entrypoint (task/interfaces/deploy.md).
#   build.sh sdk --out DIR   builds DIR/<language>/sdk-testee and DIR/cli/rlpostctl (works in the starter)
#   build.sh all --out DIR   builds everything the deployment mounts as --app-dir (NOT IMPLEMENTED)
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
mode="${1:-}"
if [ $# -gt 0 ]; then shift; fi
out=""
while [ $# -gt 0 ]; do
  case "$1" in
    --out) out="${2:?--out requires a directory}"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 64 ;;
  esac
done
if [ -z "$out" ]; then echo "usage: build.sh sdk|all --out DIR" >&2; exit 64; fi
mkdir -p "$out"
out="$(cd -- "$out" && pwd)"
case "$mode" in
  sdk)
    bash "$root/codebase/sdk/build.sh" "$out" ;;
  all)
    bash "$root/codebase/sdk/build.sh" "$out/sdk"
    echo "X3 platform build is not implemented: no controller, buffer, rlrt runtime, trainer/rollout" \
         "integration or kind manifests exist yet (see codebase/platform/README.md)" >&2
    exit 2 ;;
  *)
    echo "usage: build.sh sdk|all --out DIR" >&2; exit 64 ;;
esac
