#!/usr/bin/env bash
set -euo pipefail

profile_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
assets="$(printenv CB_S3_ASSETS || true)"
if [[ -z "$assets" ]]; then
    echo 'CB_S3_ASSETS must point to the verified offline S3 runtime and corpus directory' >&2
    exit 3
fi
if [[ "$(id -u)" -eq 0 ]]; then
    exec python3 -B "$profile_dir/evaluate.py" --assets "$assets" "$@"
fi
if ! sudo -n true; then
    echo 'S3 needs root: run as root or allow sudo without a password' >&2
    exit 3
fi
docker="$(printenv CB_DOCKER || echo docker)"
run_id="$(printenv CB_SINGLE_HOST_RUN || true)"
exec sudo -n env "CB_DOCKER=$docker" "CB_SINGLE_HOST_RUN=$run_id" \
    python3 -B "$profile_dir/evaluate.py" --assets "$assets" "$@"
