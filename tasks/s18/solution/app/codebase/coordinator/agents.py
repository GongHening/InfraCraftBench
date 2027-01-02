# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Requests to the node agents. All of them can be repeated, so a dead agent only costs the time to replace it."""
from concurrent.futures import ThreadPoolExecutor, wait
from http.client import HTTPException
import json
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

# How long a request is repeated, in seconds. An agent that died is back well before.
PATIENCE = 20


def call(worker, endpoint, order=None, timeout=5):
    raw = None if order is None else json.dumps(order).encode()
    url = f"http://{worker['address']}:{worker['agent_port']}/v1/{endpoint}"
    try:
        with urlopen(Request(url, raw, {"Content-Type": "application/json"}), timeout=timeout) as response:
            return json.load(response)
    except HTTPException as error:
        raise ConnectionError(f"the agent ended while it answered: {error!r}") from error


def healthy_count(workers):
    """Probe idle and occupied agents concurrently within the job API's five-second response budget."""
    def responsive(worker):
        try:
            return isinstance(call(worker, "processes", timeout=1), list)
        except (OSError, ValueError):
            return False

    if not workers:
        return 0
    pool = ThreadPoolExecutor(max_workers=len(workers))
    try:
        answered, _ = wait([pool.submit(responsive, worker) for worker in workers], timeout=2)
        return sum(reply.result() for reply in answered)
    finally:
        pool.shutdown(wait=False, cancel_futures=True)


def launch(worker, order):
    """Start a rank. Returns None, or why it does not run."""
    deadline = time.monotonic() + PATIENCE
    while True:
        try:
            call(worker, "launch", order)
            return None
        except HTTPError as error:
            return f"{worker['id']} did not launch the rank: {error.read().decode(errors='replace').strip()}"
        except OSError as error:
            if time.monotonic() > deadline:
                return f"{worker['id']} is out of reach: {error}"
        time.sleep(0.2)


def stop(worker, order):
    """Ask the rank to stop at its next step boundary. Returns whether the agent accepted."""
    try:
        call(worker, "stop", order)
    except OSError:
        return False
    return True


def kill(worker, order):
    """Kill the rank of an attempt. Returns whether the agent confirmed that none is left and none will start."""
    try:
        call(worker, "kill", order, timeout=15)
    except OSError:
        return False
    return True


def running(worker, attempt_id):
    """The ranks of an attempt that the agent lists, none if it does not answer."""
    try:
        rows = call(worker, "processes", timeout=2)
    except OSError:
        return []
    return [row["rank"] for row in rows if row["attempt_id"] == attempt_id]
