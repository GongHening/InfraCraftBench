#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# F3-D2 reference platform: build, start, status and stop of the runner and its supervisor.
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
    # The runtime pins PyYAML in the frozen environment used by the job parser.
    exec /opt/infracraftbench/torch-venv/bin/python -B -m trainplat.deploy "$1"
    ;;
  *) printf '%s\n' 'usage: ./deploy.sh {build|start|status|stop}' >&2; exit 2 ;;
esac
