#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# F3-D3 node deployment.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
data=${IDD_DATA_DIR:-/data}
run="$data/run"

alive() { [[ -n "${1:-}" && -r /proc/$1/stat ]] && [[ $(cut -d' ' -f3 "/proc/$1/stat") != Z ]] && kill -0 "$1" 2>/dev/null; }
pid_of() { cat "$run/$1.pid" 2>/dev/null || true; }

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
  start)
    mkdir -p "$run" "${IDD_CKPT_ROOT:-/shared/ckpt}" "$data/jobs" "$data/state"
    if ! alive "$(pid_of supervisor)"; then
      rm -f "$run/endpoints.json"
      cd "$root/codebase"
      PYTHONPATH="$root/codebase" setsid python3 -B -m trainplat.supervisor </dev/null >>"$run/supervisor.log" 2>&1 &
    fi
    for _ in $(seq 1 300); do
      if "$0" status >/dev/null 2>&1; then exit 0; fi
      sleep 0.1
    done
    echo "runner did not become ready" >&2
    exit 1
    ;;
  status)
    python3 -B - "$run" <<'PY'
import json, os, pathlib, sys, urllib.request
run = pathlib.Path(sys.argv[1])
def pid(name):
    try:
        value = int((run / (name + ".pid")).read_text())
        os.kill(value, 0)
        return value
    except (OSError, ValueError):
        return None
try:
    endpoints = json.loads((run / "endpoints.json").read_text())
    with urllib.request.urlopen(endpoints["api_url"] + "/readyz", timeout=3) as response:
        ready = json.load(response) == {"ok": True}
    runner = endpoints["runner_pid"]
    os.kill(runner, 0)
except (OSError, ValueError, KeyError):
    endpoints, ready, runner = {}, False, pid("runner")
print(json.dumps({"ready": ready, "api_url": endpoints.get("api_url"), "runner_pid": runner,
                  "supervisor_pid": pid("supervisor"), "node_id": os.environ["IDD_NODE_ID"], "role": os.environ["IDD_NODE_ROLE"]}))
sys.exit(0 if ready else 1)
PY
    ;;
  stop)
    supervisor=$(pid_of supervisor)
    runner=$(pid_of runner)
    alive "$supervisor" && kill -TERM "$supervisor" 2>/dev/null || true
    for _ in $(seq 1 100); do
      alive "$supervisor" || alive "$runner" || break
      sleep 0.1
    done
    alive "$supervisor" && kill -KILL "$supervisor" 2>/dev/null || true
    alive "$runner" && kill -KILL "$runner" 2>/dev/null || true
    rm -f "$run/supervisor.pid" "$run/runner.pid" "$run/endpoints.json"
    ;;
  *) printf '%s\n' 'usage: ./deploy.sh {build|start|status|stop}' >&2; exit 2 ;;
esac
