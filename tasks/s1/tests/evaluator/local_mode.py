"""Runs inside the candidate image, without a network: the launch modes and scripts of deploy.md."""
import json
from pathlib import Path
import subprocess
import time
import urllib.request

STATE = Path("/tmp/s1-local")
urlopen = urllib.request.build_opener(urllib.request.ProxyHandler({})).open


def ready(url):
    try:
        with urlopen(url + "/healthz", timeout=1) as response:
            return json.load(response).get("ready") is True
    except (OSError, ValueError):
        return False


def wait(condition, seconds):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(.2)
    return True


def endpoints():
    try:
        return json.loads((STATE/"endpoints.json").read_text())
    except (OSError, ValueError):
        return None


def nonzero(*command):
    """Whether the command reports a failure. One that is still running has not reported success."""
    try:
        return subprocess.run(command, timeout=60).returncode != 0
    except subprocess.TimeoutExpired:
        return True


# The card does not say whether the launcher returns, so it runs beside this check.
launcher = subprocess.Popen(["./deploy.sh", "--local", "--state-dir", str(STATE)])
assert wait(endpoints, 60), "deploy.sh --local wrote no endpoints.json"
found = endpoints()
assert isinstance(found["gateway"], str) and len(found["controls"]) == 3 and len(found["data"]) == 5, found
urls = [found["gateway"], *found["controls"], *found["data"].values()]
assert wait(lambda: all(map(ready, urls)), 60), "the local cluster is not ready"
subprocess.run(["./stop.sh", "--state-dir", str(STATE)], check=True, timeout=60)
assert wait(lambda: not any(map(ready, urls)), 30), "stop.sh left local nodes running"

assert nonzero("./deploy.sh", "--config", "/inventory.json", "--node", "absent"), "a failed start exits with 0"
unreachable = Path("/tmp/unreachable.json")
unreachable.write_text(json.dumps({"gateway":"http://127.0.0.1:9", "controls":["http://127.0.0.1:9"]*3,
                                   "data":{f"d{i}":"http://127.0.0.1:9" for i in range(1, 6)}}))
assert nonzero("./selftest.sh", "--endpoints", str(unreachable), "--out", "/tmp/unreachable.xml"), \
    "selftest.sh reports success without a deployment"
