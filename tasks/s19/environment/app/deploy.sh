#!/usr/bin/env bash
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
# Heron node lifecycle: deploy.sh build | start | status | stop
set -euo pipefail
root="$(cd -- "$(dirname -- "$0")" && pwd)"
bin="$root/build/bin"

usage() {
  echo "usage: $0 build|start|status|stop" >&2
}

case "${1:-}" in
  build) exec "$root/build.sh" ;;
  start|status|stop) ;;
  *) usage; exit 2 ;;
esac

node="${HERON_NODE_ID:?HERON_NODE_ID is required}"
role="${HERON_NODE_ROLE:?HERON_NODE_ROLE is required}"
topology="${HERON_TOPOLOGY_FILE:-/etc/heron-topology.json}"
state="${HERON_STATE_DIR:-/data/heron}"
run_dir="$state/run"
log_dir="$state/logs"
pidfile="$run_dir/$role.pid"

case "$role" in
  controller)
    port=7400
    daemon=("$bin/heron-controller" --topology "$topology" --state-dir "$state/controller")
    ;;
  worker)
    port=7401
    daemon=("$bin/heron-agent" --node "$node" --topology "$topology" --state-dir "$state/agent"
            --trainer-dir "$root/codebase/trainer" --watchdog "$bin/heron-watchdog")
    ;;
  *)
    echo "unknown HERON_NODE_ROLE $role" >&2
    exit 2
    ;;
esac

daemon_pid() {
  if [[ -f "$pidfile" ]]; then
    local pid
    pid="$(cat "$pidfile")"
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      printf '%s' "$pid"
    fi
  fi
}

http_status() {
  local reply=""
  reply="$( (exec 3<>"/dev/tcp/127.0.0.1/$port" || exit 1
             printf 'GET %s HTTP/1.0\r\nHost: localhost\r\n\r\n' "$1" >&3
             IFS= read -r -t 5 line <&3 || exit 1
             printf '%s' "$line") 2>/dev/null)" || true
  reply="${reply#HTTP/1.? }"
  printf '%s' "${reply:0:3}"
}

node_address() {
  python3 - "$topology" "$node" <<'PY' 2>/dev/null || printf '127.0.0.1'
import json
import sys

topology = json.load(open(sys.argv[1]))
print(next(n["address"] for n in topology["nodes"] if n["id"] == sys.argv[2]), end="")
PY
}

status_json() {
  local pid ready=false
  pid="$(daemon_pid)"
  if [[ -n "$pid" && "$(http_status /readyz)" == "200" ]]; then
    ready=true
  fi
  printf '{"ready": %s, "node_id": "%s", "role": "%s", "api_url": "http://%s:%s", "daemon_pid": %s}\n' \
    "$ready" "$node" "$role" "$(node_address)" "$port" "${pid:-null}"
  [[ "$ready" == true ]]
}

start() {
  mkdir -p "$run_dir" "$log_dir"
  if [[ -n "$(daemon_pid)" ]]; then
    status_json
    return
  fi
  setsid "${daemon[@]}" >>"$log_dir/$role.log" 2>&1 </dev/null &
  echo "$!" >"$pidfile"
  for _ in $(seq 1 120); do
    if [[ "$(http_status /readyz)" == "200" ]]; then
      status_json
      return
    fi
    if [[ -z "$(daemon_pid)" ]]; then
      echo "$role daemon exited during startup; see $log_dir/$role.log" >&2
      return 1
    fi
    sleep 0.5
  done
  echo "$role daemon not ready within 60 s" >&2
  return 1
}

stop() {
  local pid
  pid="$(daemon_pid)"
  if [[ -n "$pid" ]]; then
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.5
    done
    kill -KILL "$pid" 2>/dev/null || true
  fi
  rm -f "$pidfile"
  if [[ "$role" == worker ]]; then
    pkill -KILL -f 'heron\.stage_main' 2>/dev/null || true
    pkill -KILL -x heron-watchdog 2>/dev/null || true
  fi
  return 0
}

case "$1" in
  start) start ;;
  status) status_json ;;
  stop) stop ;;
esac
