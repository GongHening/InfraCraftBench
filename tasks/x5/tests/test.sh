#!/usr/bin/env bash
set -euo pipefail
umask 077
export PYTHONDONTWRITEBYTECODE=1
exec python3 -B "$(dirname "$0")/regional.py" "$@"
