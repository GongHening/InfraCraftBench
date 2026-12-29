"""Invoke the participant deploy CLI and public selftest in the deployer container."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from capture import auth, exchange, mapping

APP = "/app"
INVENTORY = Path("/inventory.json")
# Services by node and name, as deploy.md Section 3 fixes them.
SERVICES = (("edge", "router"), ("edge", "controller"), ("edge", "billing"),
            *((f"r{i}", "engine") for i in range(1, 5)))
STATUS_S, DOWN_S = 20, 150  # deploy.md allows 10 s and 120 s. The rest covers a loaded host.


def command(argv, timeout, out, err):
    """Exit status of a participant command, 124 when it does not end in time."""
    process = subprocess.Popen(["bash", *argv], cwd=APP, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                               start_new_session=True)
    try:
        return process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        return 124


def text(path):
    """An XML or JSON file the submission wrote, or None."""
    return path.read_text(errors="replace") if path.is_file() else None


def up(root, log, limit):
    endpoints, junit, status = root / "endpoints.json", root / "selftest.xml", root / "status.txt"
    result = dict(started_ms=time.time_ns() / 1e6, ready_ms=None, selftest_exit_code=None, status=None)
    result["exit_code"] = command(["deploy.sh", "up", "--inventory", INVENTORY, "--out", endpoints], limit, log, log)
    if result["exit_code"] == 0:
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            if all(exchange(f"http://r{i}:8100/readyz", timeout=1)[0] == 200 for i in range(1, 5)):
                result["ready_ms"] = time.time_ns() / 1e6
                break
            time.sleep(.25)
        with status.open("wb") as out:
            code = command(["deploy.sh", "status", "--inventory", INVENTORY], STATUS_S, out, log)
        result["status"] = dict(exit_code=code, output=text(status))
        result["selftest_exit_code"] = command(["selftest.sh", "--endpoints", endpoints, "--out", junit], 600, log, log)
    return dict(result, endpoints=mapping(text(endpoints) or "") or {}, selftest_xml=text(junit))


def down(log):
    code = command(["deploy.sh", "down", "--inventory", INVENTORY], DOWN_S, log, log)
    nodes = {node["name"]: node for node in json.loads(INVENTORY.read_text())["nodes"]}
    states = {}
    for node, name in SERVICES:
        for _ in range(3):
            answer, _, raw = exchange(f"{nodes[node]['agent_url']}/v1/services/{name}",
                                      headers=auth(nodes[node]["agent_token"]), timeout=30)
            if answer:
                break
        states[f"{node}/{name}"] = (mapping(raw) or {}).get("state") if answer == 200 else f"agent answered {answer}"
    return dict(exit_code=code, states=states)


def main():
    with tempfile.TemporaryDirectory(prefix="s13-deploy-") as directory:
        root = Path(directory)
        with (root / "deploy.log").open("w+", errors="replace") as log:
            result = down(log) if sys.argv[1] == "down" else up(root, log, 65 if "--bootstrap-probe" in sys.argv else 900)
            log.seek(0)
            sys.stderr.write(log.read())
        print(json.dumps(result))


if __name__ == "__main__":
    main()
