#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# X3 kind deployment lifecycle (task/interfaces/deploy.md). NOT IMPLEMENTED in the starter.
set -euo pipefail
case "${1:-}" in
  up|down|status)
    echo "X3 deploy lifecycle '$1' is not implemented; the platform does not exist yet (task/interfaces/deploy.md)" >&2
    exit 2 ;;
  *)
    echo "usage: deploy.sh up --inventory FILE --kubeconfig FILE --app-dir DIR | status --kubeconfig FILE |" \
         "down --kubeconfig FILE [--purge]" >&2
    exit 64 ;;
esac
