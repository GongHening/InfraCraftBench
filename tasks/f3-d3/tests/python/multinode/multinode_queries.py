"""Public F3-D3 query and restart observations for a quiescent job."""
from __future__ import annotations

import json
import os
from pathlib import Path
import select
import signal
import time
from urllib.parse import quote, urlencode

from .multinode_observe import identity
from .multinode_probe import DEPLOY, TRAINCTL, SubmissionFailure, decode_json, http

# Reading one query to its end may not use up the time of the whole run.
PAGING_SECONDS = 300

PAGES = {
    "metrics": ("from_step", "next_step", 0),
    "events": ("after_seq", "next_seq", -1),
    "logs": ("after_offset", "next_offset", -1),
}


def page_all(node, job, kind):
    option, continuation, cursor = PAGES[kind]
    rows = []
    seen = set()
    limit_order = (1, 7, 13)
    deadline = time.monotonic() + PAGING_SECONDS
    while cursor not in seen and time.monotonic() < deadline:
        seen.add(cursor)
        result = node.command(TRAINCTL, kind, job, "--json",
                              "--" + option.replace("_", "-"), str(cursor),
                              "--limit", str(limit_order[len(rows) % len(limit_order)]))
        if result["exit_code"] != 0:
            raise SubmissionFailure(f"{kind} page could not be collected at cursor {cursor}")
        body = decode_json(result["stdout"])
        rows.append({"request_cursor": cursor, "body": body, "command": result})
        cursor = body[continuation]
        if cursor is None:
            return rows
    raise SubmissionFailure(f"{kind} did not reach its terminal page")


def http_all(origin, root, kind):
    option, continuation, cursor = PAGES[kind]
    rows = []
    seen = set()
    deadline = time.monotonic() + PAGING_SECONDS
    while cursor not in seen and time.monotonic() < deadline:
        seen.add(cursor)
        query = urlencode({option: cursor, "limit": 1000})
        status, body = http(origin, "GET", f"{root}/{kind}?{query}")
        if status != 200:
            raise SubmissionFailure(f"public {kind} query failed with HTTP {status}")
        rows.extend(body["items"])
        cursor = body[continuation]
        if cursor is None:
            return rows
    raise SubmissionFailure(f"public {kind} cursor did not terminate")


def query_snapshot(controller, origin, job, *, pairs=True):
    root = "/api/v1/jobs/" + quote(job, safe="")
    result = {}
    code, metrics = http(origin, "GET", "/metrics")
    if code != 200 or not isinstance(metrics, str):
        raise SubmissionFailure("Prometheus exposition could not be collected")
    result["prometheus"] = metrics
    for kind in PAGES:
        result[kind] = http_all(origin, root, kind)
    if not pairs:
        return result

    result["read_pairs"] = []
    for kind in ("status", "logs", "metrics", "checkpoints", "events"):
        path = root if kind == "status" else root + "/" + kind
        if kind in PAGES:
            option, _, initial = PAGES[kind]
            query = {option: initial, "limit": 1000}
            cli_options = [arg for key, value in query.items()
                           for arg in ("--" + key.replace("_", "-"), str(value))]
            path += "?" + urlencode(query)
        else:
            cli_options = []
        command = controller.command(TRAINCTL, kind, job, "--json", *cli_options)
        status, body = http(origin, "GET", path)
        result["read_pairs"].append({**command, "command": kind, "http_status": status, "http_body": body})
    return result


def _host_pid(node, local_pid):
    if type(local_pid) is not int or local_pid <= 0:
        raise RuntimeError("invalid authoritative controller PID")
    matches = []
    for pid in node.pids():
        try:
            status = Path(f"/proc/{pid}/status").read_text()
        except (FileNotFoundError, ProcessLookupError):
            # A short docker exec helper can exit between the listing, the open and the read.
            continue
        namespaces = next(line for line in status.splitlines() if line.startswith("NSpid:"))
        if int(namespaces.split()[-1]) == local_pid:
            matches.append(pid)
    if len(matches) != 1:
        raise RuntimeError("authoritative controller daemon PID was not found in its cgroup")
    return matches[0]


def _wait_for_replacement(controller, old, timeout):
    # A supervisor may answer status successfully while the runner is down.
    # Bind a PID only after the deployment reports readiness.
    deadline = time.monotonic() + timeout
    polls = []
    while (remaining := deadline - time.monotonic()) > 0:
        status = controller.command(DEPLOY, "status", timeout=min(5, remaining))
        polls.append(status)
        if status["exit_code"] == 0:
            body = json.loads(status["stdout"])
            if body["ready"] is True:
                replacement = _host_pid(controller, body["runner_pid"])
                if replacement == old:
                    raise SubmissionFailure("diagnostic restart retained the old process ID")
                if time.monotonic() <= deadline:
                    return replacement, polls
                break
            if body["ready"] is not False:
                raise SubmissionFailure("invalid controller readiness after diagnostic restart")
        time.sleep(min(.1, max(0, deadline - time.monotonic())))
    raise SubmissionFailure("controller did not become ready after diagnostic restart")


def restart_controller(controller, origin, job, timeout=30):
    """Kill the actual controller daemon and read its replacement's durable state."""
    before = controller.command(DEPLOY, "status", timeout=5)
    if before["exit_code"] != 0:
        raise SubmissionFailure("controller was unavailable before diagnostic restart")
    old = _host_pid(controller, json.loads(before["stdout"])["runner_pid"])
    start_ticks = identity(old)
    fd = os.pidfd_open(old)
    try:
        if identity(old) != start_ticks:
            raise RuntimeError("controller PID changed while arming diagnostic restart")
        at_ns = time.monotonic_ns()
        signal.pidfd_send_signal(fd, signal.SIGKILL)
        poll = select.poll()
        poll.register(fd, select.POLLIN)
        if not poll.poll(timeout * 1000):
            raise RuntimeError("controller did not exit after diagnostic SIGKILL")
        end_ns = time.monotonic_ns()
    finally:
        os.close(fd)
    replacement, polls = _wait_for_replacement(controller, old, timeout)
    return {"old_pid": old, "pid_start_ticks": start_ticks, "new_pid": replacement,
            "kill_ns": at_ns, "exit_ns": end_ns, "status_command": polls[-1], "status_polls": polls,
            **query_snapshot(controller, origin, job, pairs=False)}
