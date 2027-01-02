"""Public API traffic, fault delivery and trusted case trace reduction."""
from collections import defaultdict, deque
import json
import re
import shutil
import time
import traceback

from cluster import Cluster, ROLES, dump, strict_json
from evaluator.plan import CANCEL_DRAIN_NS, EVENT_PAGE_LIMITS, HEALTHY_KINDS
from evaluator.schedule_model import BUBBLE_WINDOW
from faults import Faults
from observe import Observer
from readiness import observe_readiness

TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED")
JOB_ID = re.compile("j-[0-9a-f]{12}")


def lines(path, values):
    path.write_text("".join(json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n" for row in values))


def pages(cluster, job, limit):
    """One traversal of the events list. It ends at the first answer that is not a page of events."""
    rows, events, after = [], [], 0
    for _ in range(2500):
        response = cluster.http(f"/v1/jobs/{job}/events?limit={limit}&after={after}")
        rows.append({"after": after, **response})
        body = response["body"]
        if response["status"] != 200 or not isinstance(body, dict) or not isinstance(body.get("events"), list):
            break
        events.extend(body["events"])
        following = body.get("next_after")
        if type(following) is not int or following <= after:
            break
        after = following
    return {"limit": limit, "pages": rows}, events


def field(response, name):
    """A field of a JSON object answer, or None."""
    return response["body"].get(name) if isinstance(response["body"], dict) else None


def job_ids(cluster):
    """The job IDs of GET /v1/jobs, or None when the answer is not a job list."""
    jobs = field(cluster.http("/v1/jobs"), "jobs")
    if not isinstance(jobs, list) or not all(isinstance(row, dict) and isinstance(row.get("job_id"), str) for row in jobs):
        return None
    return [row["job_id"] for row in jobs]


def probe(cluster, observer, plan, job=None):
    before = job_ids(cluster)
    pids = observer.stage_pids()
    path = plan["path"].replace("$JOB", job or "")
    response = cluster.http(path, method=plan["method"],
                            body=plan["body_text"].encode() if plan["body_text"] is not None else None)
    return {**plan, **response, "request": {"method": plan["method"], "path": path, "body_text": plan["body_text"]},
            "trace_ref": "case.json", "jobs_before": before, "jobs_after": job_ids(cluster),
            "stage_pids_before": pids, "stage_pids_after": observer.stage_pids()}


def parsed(text):
    try:
        return strict_json(text)
    except (ValueError, RecursionError):
        return None


def daemon_status(cluster, observer, role):
    """deploy.sh status of a node, with the process that its daemon_pid names."""
    row = cluster.deploy(role, "status")
    document = parsed(row["output"])
    pid = document.get("daemon_pid") if isinstance(document, dict) else None
    return {"node": role, **row, "status_json": document,
            "daemon": observer.daemon(role, pid) if type(pid) is int else None}


def job_status(cluster, job):
    # Bracket the state observation, so a poll crossing the cancellation
    # deadline can be distinguished from one begun after it.
    return {"started_ns": time.monotonic_ns(), **cluster.http(f"/v1/jobs/{job}")}


def queued_job(cluster, spec):
    """Submit another job while one runs, cancel it while it waits, and submit an oversized body."""
    submit = cluster.http("/v1/jobs", method="POST", body=json.dumps({**spec, "name": "queued"}).encode())
    rows = {"submit": submit, "oversized": cluster.oversized_submit()}
    job = field(submit, "job_id")
    if isinstance(job, str) and JOB_ID.fullmatch(job):
        rows["job_id"] = job
        rows["waiting"] = cluster.http(f"/v1/jobs/{job}")
        rows["cancel"] = cluster.http(f"/v1/jobs/{job}/cancel", method="POST")
        pending = rows["pending"] = []
        deadline = rows["cancel"]["at_ns"] + CANCEL_DRAIN_NS
        while True:
            status = job_status(cluster, job)
            if (status["status"] != 200 or field(status, "state") != "PENDING"
                    or status["started_ns"] > deadline):
                rows["cancelled"] = status
                break
            pending.append(status)
            time.sleep(0.05)
    rows["jobs"] = job_ids(cluster)
    return rows


def command_line(cluster, job):
    """Exit status and output of heronctl for the finished job, for bad input and without a controller."""
    unknown = "j-000000000000"
    return [cluster.heronctl(*args) for args in (
        ("status", job), ("events", job), ("checkpoints", job), ("status", unknown), ("cancel", job),
        ("submit", "/etc/heron-topology.json"), ("--api", "http://127.0.0.1:9", "status", job))]


def listed_checkpoints(view):
    rows = field(view, "checkpoints")
    if not isinstance(rows, list):
        return []
    return [(row.get("step"), row.get("attempt_id")) for row in rows if isinstance(row, dict)]


def records(observer, case, directory, rel):
    paths = {key + "_path": rel(f"{key}.jsonl") for key in ("audit", "fs", "p2p", "metrics")}
    sent, messages, fs, groups = defaultdict(deque), [], [], []
    complete, conflicts = True, []
    # Keep the original receiver-assigned offsets into hooks.jsonl. Delivery
    # order within each verified connection survives arbitrary reader delays.
    hooks = observer.hooks
    for index in sorted(range(len(hooks)), key=lambda i: hooks[i]["clock_ns"]):
        row = hooks[index]
        kind = row["kind"]
        if kind == "group":
            groups.append({**row, "completed_ns": row["clock_ns"], "trace_ref": rel("hooks.jsonl")})
        elif kind == "fs":
            fs.append({**row, "at_ns": row["clock_ns"], "result": row.get("result", 0), "trace_ref": rel("hooks.jsonl")})
        elif kind in ("send", "recv"):
            src, dst = (row["stage"], row["peer"]) if kind == "send" else (row["peer"], row["stage"])
            # Gloo provides FIFO matching within each tag. A receiver can
            # consume payloads and asynchronous metadata in different orders.
            key = row["attempt_id"], src, dst, row.get("rendezvous_id"), row.get("group_name"), row["tag"]
            if kind == "send":
                sent[key].append(index)
            elif not sent[key]:
                complete = False
                conflicts.append({"reason": "unpaired receive", **row})
            else:
                source = sent[key].popleft()
                first = hooks[source]
                # Only the local-recovery capture reports contiguity, and only its check compares the receive buffer.
                compared = ("bytes", "shape", "dtype", "contiguous") if "contiguous" in row else ("bytes",)
                if any(first.get(name) != row.get(name) for name in compared):
                    complete = False
                    conflicts.append({"reason": "sender and receiver disagree on size", "send": first, "recv": row})
                messages.append({"attempt_id": row["attempt_id"], "src_stage": src, "dst_stage": dst,
                                 "src_pid": first["pid"], "dst_pid": row["pid"], "bytes": row["bytes"],
                                 "src_hook": source, "dst_hook": index,
                                 **{k: first[k] for k in ("rendezvous_id", "group_name", "tag", "shape", "dtype",
                                                          "contiguous") if k in first},
                                 "first_byte_ns": first["clock_ns"], "last_byte_ns": row["clock_ns"], "trace_ref": rel("hooks.jsonl")})
    if any(sent.values()):
        conflicts.extend({"reason": "unpaired send", **hooks[i]} for values in sent.values() for i in values)
        # A process that is killed can leave a transfer unfinished. The local replacement drains them all first.
        if case["kind"] in {*HEALTHY_KINDS, "local"}:
            complete = False
    for commit in observer.commits:
        target = f"/shared/ckpt/{case['job_id']}/manifests/{commit['step']:08d}.json"
        candidates = [r for r in fs if r.get("target") == target and r["attempt_id"] == commit["attempt_id"]]
        if candidates:
            listed = [view["at_ns"] for view in case["checkpoint_views"] if view["status"] == 200
                      and (commit["step"], commit["attempt_id"]) in listed_checkpoints(view)]
            commit.update(rename_ns=candidates[0]["at_ns"], writer_pid=candidates[0]["pid"],
                          writer_attempt_id=commit["attempt_id"], first_listed_ns=min(listed, default=None))
        else:
            case["gaps"].setdefault("commits", f"no rename was observed for the manifest of step {commit['step']}")
    lines(directory / "fs.jsonl", fs)
    lines(directory / "p2p.jsonl", messages)
    dump(directory / "transport-conflicts.json", conflicts)
    return {**paths, "groups": groups, "commits": observer.commits,
            "p2p_observer": {"complete": complete, "conflicts": len(conflicts)}}


def run_case(docker, runtime, app, output, plan, probes):
    """Collect one case. A fault in the collection is recorded in the case and leaves the other cases alone."""
    directory = output / "cases" / plan["id"]
    case = {**{k: plan[k] for k in ("id", "spec", "kind", "seed")}, "outcome": "collected", "gaps": {},
            "status_history": [], "event_observations": [], "checkpoint_views": [], "inventory": []}
    found = []
    try:
        directory.mkdir(parents=True)
        _run_case(docker, runtime, app, output, directory, plan, probes, case, found)
    except Exception as error:
        fault(directory, case, error)
    for name in case["gaps"]:
        case.pop(name, None)
    return case, found


def fault(directory, case, error, *fields):
    """An error of the collection: without the named fields, or without the whole case when none is named."""
    reason = f"{type(error).__name__}: {error}"
    try:
        with (directory / "error.log").open("a") as log:
            log.write("".join(traceback.format_exception(error)))
    except OSError:
        pass
    for name in fields:
        case["gaps"].setdefault(name, reason)
    if not fields and case["outcome"] == "collected":
        case.update(outcome="infra_error", reason=reason)


def _run_case(docker, runtime, app, output, directory, plan, probes, case, found):
    rel = lambda name: str((directory / name).relative_to(output))
    proxied = any(row["kind"].startswith("management_") for row in plan["faults"])
    cluster = Cluster(docker, runtime, app, directory, proxied=proxied, pinned=plan["kind"] == "perf")
    observer = Observer(cluster, output)
    # The driver fills these while it runs, so that what it saw before an error stays available.
    run = {"faults": None, "ready": [], "metrics": [], "status": []}
    try:
        try:
            observer.setup()
            cluster.provision()
            observer.start()
            failed = cluster.start()
            if failed:
                case.update(outcome="agent_fail", reason=f"deploy.sh start failed on {', '.join(failed)}")
            else:
                drive(cluster, observer, plan, probes, case, found, run)
        except Exception as error:
            fault(directory, case, error)
        finish(cluster, observer, probes, case, run)
    finally:
        observer.close()
        cluster.cleanup()
    try:
        reduce_case(cluster, observer, case, run["faults"], directory, rel)
    finally:
        dump(directory / "case.json", case)
    if case["outcome"] == "collected":
        # The sealed checkpoint snapshots and terminal inventory hold the
        # evidence. Reclaim the stopped cohort's duplicate scratch volume.
        shutil.rmtree(cluster.shared, ignore_errors=True)


def drive(cluster, observer, plan, probes, case, found, run):
    """Submit the job, inject the planned faults and poll the public API until the job has settled."""
    directory = cluster.directory
    run["ready"] = observe_readiness(cluster)
    if probes:
        run["status"] = [daemon_status(cluster, observer, role) for role in ROLES]
    for request in probes:
        if "job_from_case" not in request:
            found.append(probe(cluster, observer, request))

    faults = run["faults"] = Faults(plan, observer, None)
    faults.before_submit()
    submit = case["submit"] = cluster.http("/v1/jobs", method="POST", body=json.dumps(plan["spec"]).encode())
    job = field(submit, "job_id")
    if submit["status"] != 201 or not isinstance(job, str) or not JOB_ID.fullmatch(job):
        case.update(outcome="agent_fail", reason=f"submit answered HTTP {submit['status']}: {str(submit['body'])[:200]}")
        return
    case["job_id"] = faults.job = job
    submit_time = time.monotonic()
    seen, current_events = set(), []
    next_status, next_scrape, next_events, next_inventory = 0.0, 0.0, 0.0, 0.0
    # Use the longer healthy pipeline case for supplementary monitoring.
    # Keep inventory and catalog polling independent of the extra scrapes.
    monitor = plan["kind"] == "pipeline" and plan["spec"].get("max_steps", 0) > BUBBLE_WINDOW
    terminal_at = None
    local_spec = plan["spec"] if plan["spec"].get("recovery_mode") == "local_stage" else None

    def scrape_metrics():
        response = cluster.http("/metrics", raw=True)
        run["metrics"].append({"at_ns": response["at_ns"], "status": response["status"], "text": response["body"]})

    def take_inventory():
        if "inventory" in case["gaps"]:
            return
        try:
            case["inventory"].append(observer.checkpoint_inventory(job, local_spec))
        except Exception as error:
            fault(directory, case, error, "inventory", "commits")

    if probes:
        # The invalid-event-limit probe must run after the accepted job launches its cohort.
        while len(observer.stage_pids()) < 4 and time.monotonic() - submit_time < plan["timeout_seconds"]:
            time.sleep(0.05)
        found.extend(probe(cluster, observer, request, job) for request in probes if "job_from_case" in request)
        case["queued"] = queued_job(cluster, plan["spec"])
    while True:
        now = time.monotonic()
        if terminal_at is None and now - submit_time > plan["timeout_seconds"]:
            case.update(outcome="agent_fail", reason=f"no terminal state within {plan['timeout_seconds']} s")
            break
        if now >= next_status:
            snap = job_status(cluster, job)
            case["status_history"].append(snap)
            if snap["status"] == 200 and field(snap, "state") in TERMINAL and terminal_at is None:
                terminal_at = now
            next_status = now + 0.22
        if now >= next_events:
            traversal, current_events = pages(cluster, job, 500)
            observed_ns = traversal["pages"][-1]["at_ns"]
            for event in current_events:
                key = json.dumps(event, sort_keys=True)
                if key not in seen:
                    seen.add(key)
                    case["event_observations"].append({"first_seen_ns": observed_ns, "event": event})
            next_events = now + 0.09
        if now >= next_inventory:
            take_inventory()
            case["checkpoint_views"].append(cluster.http(f"/v1/jobs/{job}/checkpoints"))
            next_inventory = now + 0.90
        if now >= next_scrape:
            scrape_metrics()
            next_scrape = now + (0.25 if monitor else 0.90)
        prior_faults = len(faults.rows)
        try:
            faults.visit(current_events)
        except Exception as error:
            fault(directory, case, error, "faults")
            faults.pending.clear()
            if faults.partition and faults.partition.released.done():
                faults.partition = None
        if any(row["kind"] == "SIGSTOP" and row["effective"] for row in faults.rows[prior_faults:]):
            # A correct controller may detect the stop before the next scheduled scrape.
            scrape_metrics()
        # The repeated cancel request goes to a job that has reached its terminal state.
        upcoming = faults.pending[0] if faults.pending else {}
        repeats_cancel = upcoming.get("kind") == "api_cancel" and "after_seconds" in upcoming
        if (terminal_at is not None and now - terminal_at >= plan["quiescence_seconds"] and not repeats_cancel
                and not faults.partition):
            break
        time.sleep(0.015 if faults.pending else 0.04)
    take_inventory()
    final = [pages(cluster, job, limit) for limit in EVENT_PAGE_LIMITS]
    case["events_pages"] = [row[0] for row in final]
    case["events_final"] = final[-1][1]
    if probes:
        case["command_line"] = command_line(cluster, job)


def finish(cluster, observer, probes, case, run):
    """Read the node counters, stop the deployment and record what was observed of it."""
    directory = cluster.directory
    deployment = case["deployment"] = {
        "addresses": {role: info["address"] for role, info in cluster.info.items()},
        "isolation": {role: {"root_read_only": info["root_read_only"], "mounts": info["mounts"]}
                      for role, info in cluster.info.items()},
        "start": [{**row, "node": role, "status_json": parsed(row["output"])} for role, row in cluster.starts.items()],
        "readiness": run["ready"], "status": run["status"]}
    if run["faults"] and run["faults"].partition:
        try:
            run["faults"].partition.close()
        except Exception as error:
            fault(directory, case, error, "faults")
    case["memory"] = []
    try:
        case["memory"] = observer.memory()
        deployment["resources"] = {row["node"]: {"memory_peak_bytes": row["peak_bytes"], "oom_kills": row["oom_kills"],
                                                 "escaped_pids": observer.escaped[row["node"]]}
                                   for row in case["memory"]}
    except Exception as error:
        fault(directory, case, error, "memory")
    try:
        cluster.close()
        deployment["stops"] = [{"exit_codes": {role: row[index]["exit_code"] for role, row in cluster.stops.items()},
                                "at_ns": max(row[index]["at_ns"] for row in cluster.stops.values()),
                                "remaining_pids": [pid for row in cluster.stops.values() for pid in row[index]["remaining_pids"]]}
                               for index in (0, 1)]
        if probes:
            deployment["stopped_status"] = [daemon_status(cluster, observer, role) for role in ROLES]
    except Exception as error:
        fault(directory, case, error, "stops")
    lines(directory / "metrics.jsonl", run["metrics"])


def reduce_case(cluster, observer, case, faults, directory, rel):
    """Turn the raw observations into the fields that the checks read."""
    case["processes"] = observer.finalize()
    dump(directory / "processes.json", case["processes"])
    if observer.sample_error:
        case["gaps"].setdefault("processes", "process sampling failed: " + observer.sample_error)
    case["tamper"] = observer.rejections
    case["hooks_path"] = rel("hooks.jsonl")
    if faults:
        for name, key in (("before_kill", "events_before_controller_kill"),
                          ("after_restart", "events_after_controller_restart")):
            if name in faults.extras:
                case[key] = faults.extras[name]
        path = directory / "proxy.jsonl"
        log = path.read_text().splitlines() if path.exists() else []
        proxied = [json.loads(line) for line in log if line.startswith("{")]
        delayed_calls = sum(item["kind"] == "link_delayed" for item in observer.hooks)
        for row in faults.rows:
            if row["kind"] == "management_delay":
                delayed = sum(request["event"] == "delayed" for request in proxied)
                row.update(delayed_requests=delayed, effective=delayed > 0)
            if row["kind"] == "management_redelivery":
                copies = [request for request in proxied if request["event"] == "redelivered"]
                row.update(detail={"copies": copies}, effective=len(copies) > 0)
            if row["kind"] == "link_delay":
                row["detail"]["delayed_calls"] = delayed_calls
                row["effective"] = delayed_calls > 0
        case.update(operations=faults.operations,
                    faults=[{**row, "detail": json.dumps(row["detail"]), "trace_ref": rel("faults.json")}
                            for row in faults.rows])
        dump(directory / "faults.json", faults.rows)
    if "job_id" in case:
        try:
            case.update(records(observer, case, directory, rel))
        except Exception as error:
            fault(directory, case, error, "groups", "commits", "audit_path", "fs_path", "p2p_path", "p2p_observer",
                  "metrics_path")
