"""Public F3-D3 queries during training and across daemon restarts."""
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


def public_query(origin, path, description):
    """Read a successful JSON object. Local I/O and capture limits remain observer errors."""
    try:
        status, body = http(origin, "GET", path)
    except (ConnectionError, TimeoutError) as error:
        raise SubmissionFailure(f"{description} failed: {type(error).__name__}: {error}") from error
    if status != 200:
        raise SubmissionFailure(f"{description} failed with HTTP {status}")
    if not isinstance(body, dict):
        raise SubmissionFailure(f"{description} did not return a JSON object")
    return body


def job_status(origin, job):
    path = "/api/v1/jobs/" + quote(job, safe="")
    status = public_query(origin, path, f"status query for job {job}")
    if (status.get("job_id") != job
            or status.get("state") not in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED")):
        raise SubmissionFailure(f"invalid status for job {job}")
    return status


def query_items(body, description):
    items = body.get("items")
    if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
        raise SubmissionFailure(f"{description} did not return a list of records")
    return items


def http_all(origin, root, kind, *, stopped=None):
    option, continuation, cursor = PAGES[kind]
    field = option.split("_", 1)[1]
    inclusive = int(kind == "metrics")
    rows = []
    deadline = time.monotonic() + PAGING_SECONDS
    while time.monotonic() < deadline:
        if stopped is not None and stopped.is_set():
            raise InterruptedError(f"collection of public {kind} pages stopped")
        query = urlencode({option: cursor, "limit": 1000})
        description = f"public {kind} query at cursor {cursor}"
        body = public_query(origin, f"{root}/{kind}?{query}", description)
        items = query_items(body, description)
        if len(items) > 1000 or continuation not in body:
            raise SubmissionFailure(f"{description} exceeded its limit or omitted {continuation}")
        previous = cursor - inclusive
        for item in items:
            current = item.get(field)
            if type(current) is not int or current <= previous:
                raise SubmissionFailure(f"{description} returned an invalid or out-of-order {field}")
            previous = current
        rows.extend(items)
        cursor = body[continuation]
        if cursor is None:
            return rows
        if not items or type(cursor) is not int or cursor != previous + inclusive:
            raise SubmissionFailure(f"{description} returned an invalid {continuation}")
    raise TimeoutError(f"public {kind} collection exceeded the evaluator paging budget")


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


def daemon_pid(node, local_pid):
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
                replacement = daemon_pid(controller, body["runner_pid"])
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
    old = daemon_pid(controller, json.loads(before["stdout"])["runner_pid"])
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
