"""Collect a bounded application log tail from each run-owned node agent, or with --running name the
nodes whose storage service still runs."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
from urllib.request import Request, urlopen


def fetch(node, path):
    request = Request(node["agent_url"] + path, headers={"Authorization": "Bearer " + node["agent_token"]})
    with urlopen(request, timeout=2) as response:
        return response.read(256 << 10)


def capture(node):
    path = Path("/logs") / (node["id"] + ".log")
    try:
        path.write_bytes(fetch(node, "/v1/services/storage/logs?tail=180"))
    except OSError as error:
        path.write_text(repr(error) + "\n")


def report_running(node):
    if any(service["state"] in ("running", "backoff") for service in json.loads(fetch(node, "/v1/services"))):
        print(node["id"])


if __name__ == "__main__":
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(report_running if "--running" in sys.argv else capture,
                      json.loads(Path("/inventory.json").read_text())["nodes"]))
