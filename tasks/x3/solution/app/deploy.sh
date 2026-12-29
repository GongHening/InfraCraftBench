#!/usr/bin/env bash
# X3 deployment lifecycle.
set -euo pipefail
root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "$root/codebase/platform/deploy.py" "$@"
