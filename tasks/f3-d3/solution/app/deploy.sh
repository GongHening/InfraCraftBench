#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# F3-D3 reference platform: build, and start, status and stop of the runner and its supervisor on one node.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)

case "${1:-}" in
  build)
    # Pure Python: nothing to compile. Check that every source parses with the node's interpreter.
    python3 -B - "$root/codebase" <<'PY'
import ast, pathlib, sys
root = pathlib.Path(sys.argv[1])
for path in [*root.glob("trainplat/*.py"), root / "idtrain.py", root / "trainctl", root / "platform/main.py"]:
    ast.parse(path.read_text(), str(path))
PY
    ;;
  start|status|stop)
    cd "$root/codebase"
    exec python3 -B -m trainplat.deploy "$1"
    ;;
  *) printf '%s\n' 'usage: ./deploy.sh {build|start|status|stop}' >&2; exit 2 ;;
esac
