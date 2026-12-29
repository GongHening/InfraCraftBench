#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
set -euo pipefail
case "${1:-}" in
  build|start|status|stop)
    printf '%s\n' 'F3-D3 platform deployment is not implemented.' >&2
    exit 2
    ;;
  *) printf '%s\n' 'usage: ./deploy.sh {build|start|status|stop}' >&2; exit 2 ;;
esac
