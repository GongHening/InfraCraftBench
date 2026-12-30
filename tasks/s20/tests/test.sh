#!/usr/bin/env bash
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
export CB_SINGLE_HOST_RUN="${CB_SINGLE_HOST_RUN:-s20-manual-$(date +%s)-$$}"
# -B: no bytecode caches. The modules are imported from the task directory, which a run must not change.
if [[ $(id -u) -eq 0 ]]; then
    exec python3 -B "$here/single_host.py" "$@"
fi
exec sudo -n env \
    CB_SINGLE_HOST_RUN="$CB_SINGLE_HOST_RUN" \
    DOCKER_HOST="${DOCKER_HOST:-unix:///var/run/docker.sock}" \
    CB_GRADE_TIMEOUT_S="${CB_GRADE_TIMEOUT_S:-}" \
    CB_S20_BOOTSTRAP_CASES="${CB_S20_BOOTSTRAP_CASES:-}" \
    python3 -B "$here/single_host.py" "$@"
