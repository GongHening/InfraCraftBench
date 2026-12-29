#!/usr/bin/env bash
# Public tests (a small, non-representative subset of the hidden tests).
#   ./run.sh --endpoints FILE
# Needs python3 (standard library only). The concurrency check also needs
# idload and idcheck on PATH; it is skipped if they are missing.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
exec python3 "$here/run_public.py" "$@"
