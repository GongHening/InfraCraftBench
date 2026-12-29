#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# F3-D2 reference platform: build, start, status and stop of the runner and its supervisor.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
data=${IDD_DATA_DIR:-/data}
run="$data/run"

alive() { [[ -n "${1:-}" ]] && kill -0 "$1" 2>/dev/null; }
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
    mkdir -p "$run" "${IDD_CKPT_ROOT:-$data/ckpt}" "$data/jobs" "$data/state"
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
                  "supervisor_pid": pid("supervisor")}))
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
    # A worker of a killed runner is not this runner's child: stop it by its recorded identity.
    python3 -B - "$data" <<'PY'
import os, pathlib, signal, sqlite3, sys, time
path = pathlib.Path(sys.argv[1]) / "state" / "jobs.db"
if path.is_file():
    db = sqlite3.connect(path, timeout=30)
    for pid, ticks in db.execute("SELECT worker_pid, worker_ticks FROM jobs WHERE state='RUNNING' AND worker_pid IS NOT NULL"):
        for _ in range(100):
            try:
                text = pathlib.Path(f"/proc/{pid}/stat").read_text()
                fields = text[text.rfind(")") + 2:].split()
                if fields[0] == "Z" or int(fields[19]) != ticks:
                    break
                os.kill(pid, signal.SIGKILL)
            except (OSError, ValueError):
                break
            time.sleep(0.05)
PY
    rm -f "$run/supervisor.pid" "$run/runner.pid" "$run/endpoints.json"
    ;;
  *) printf '%s\n' 'usage: ./deploy.sh {build|start|status|stop}' >&2; exit 2 ;;
esac
