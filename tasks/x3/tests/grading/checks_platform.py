"""Check functions for build, deployment, API contract, tenancy, Generate, SDK live use and CLI."""
from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import struct
import sys

from matrix_config import DEPLOYMENT_CASE
from model import Incomplete, Violation, require, strict_json
from objlog import ObjectLog
from sdk_cases import normalized
import static_checks

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "oracle_workload"))
import records  # noqa: E402

DETERMINISM_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
                   "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
SECOND = 1_000_000_000
SAMPLE_GAP = 3 * SECOND  # of the evaluator's own Pod observer


def _probe_ok(case, probe_id, expect):
    exchange = case.http(probe_id)
    require(exchange.status == expect["status"], "%s returned %s, expected %s" % (probe_id, exchange.status, expect["status"]))
    if "code" in expect:
        error = exchange.error_fields()
        require(error is not None and set(error) <= {"code", "message", "retryable", "field"}, "%s error envelope malformed" % probe_id)
        require(error.get("code") == expect["code"] and error.get("retryable") is expect["retryable"],
                "%s returned %s/%s, expected %s/%s" % (probe_id, error.get("code"), error.get("retryable"), expect["code"], expect["retryable"]))
        if "field" in expect:
            require(error.get("field") == expect["field"], "%s field %r, expected %r" % (probe_id, error.get("field"), expect["field"]))
    if "same_body_as" in expect:
        require(exchange.body == case.http(expect["same_body_as"]).body, "%s body differs from %s (existence leak)" % (probe_id, expect["same_body_as"]))
    if "same_as" in expect:
        other = case.http(expect["same_as"])
        require(exchange.json() == other.json(), "%s differs from %s" % (probe_id, expect["same_as"]))
    if "state" in expect and exchange.json() is not None and expect.get("immediate", True):
        state = exchange.json().get("state")
        require(state == expect["state"] or (expect["state"] == "CANCELLED" and state in ("RUNNING", "PENDING", "CANCELLED")),
                "%s returned state %s" % (probe_id, state))
    return exchange


def _plan_probes(context, family, seed, prefix=""):
    probes = context.plan.case_plan(family, seed)["probes"]
    return [p for p in probes if p["id"].startswith(prefix)]


def _symbol(case, symbol):
    for job in case.jobs():
        if job.get("symbol") == symbol:
            return job
    raise Incomplete("%s: job %s was not created/recorded" % (case.key, symbol))


# ---------------------------------------------------------------------- build and deployment
def build(context, seed):
    if context.evidence is None:
        raise context.evidence_error
    record = context.evidence.data.get("build")
    if not record:
        raise Incomplete("driver did not record the build")
    if type(record.get("egress_attempts")) is not int:
        raise Incomplete("missing offline build egress trace count")
    require(record["egress_attempts"] == 0, "build attempted network egress")
    require(record.get("exit_code") == 0, "`build.sh all` exited %s" % record.get("exit_code"))
    duration = record.get("duration_s")
    if type(duration) not in (float, int) or not 0 <= duration < float("inf"):
        raise Incomplete("invalid or missing offline build timing")
    tree = context.evidence.json(record["tree"])
    require(isinstance(tree, list) and tree, "build produced no artifacts")
    return {"files": len(tree), "duration_s": duration, "build_s": duration}


def deployment(context, seed):
    case = context.case(DEPLOYMENT_CASE, seed, completed=False)
    if case.deployment_failed():
        raise Violation(f"{case.key}: deployment up exited {case['deploy']['up_exit_code']}")
    case.require_completed()
    deploy = case["deploy"]
    require(deploy.get("up_exit_code") == 0, "`deploy.sh up` exited %s" % deploy.get("up_exit_code"))
    up_ns = deploy["up_ended_ns"] - deploy["up_started_ns"]
    if up_ns < 0:
        raise Incomplete("deploy timestamps out of order")
    inventory = context.inventory(case)
    nodes = {n["name"]: n for n in inventory["nodes"]}
    first_down = min((run["started_ns"] for run in deploy.get("down_runs", [])), default=case["ended_ns"])
    pods = [p for p in case.jsonl("pods") if deploy["up_ended_ns"] <= p["at_ns"] < first_down]
    require(pods, "no Pod observations after up")
    usage = {}
    seen = set()
    window_end = deploy["up_ended_ns"] + 30 * SECOND
    for pod in pods:
        require(pod.get("namespace") == "rlpost-sut", "participant Pod outside rlpost-sut: %s" % pod.get("pod"))
        if pod.get("phase") == "Pending" and not pod.get("node") and pod["at_ns"] > window_end:
            continue
        require(pod.get("node") in nodes, "Pod %s scheduled on %s, not a worker" % (pod["pod"], pod.get("node")))
        require("rlpost.infracraftbench.dev/role" in (pod.get("node_selector") or {}),
                "Pod %s is not scheduled by the role label" % pod["pod"])
        seen.add(pod["pod"])
        for container in pod["containers"]:
            requests, limits = container.get("requests", {}), container.get("limits", {})
            require(requests.get("cpu_millicores") and requests == limits and requests.get("memory_bytes"),
                    "container %s/%s requests differ from limits" % (pod["pod"], container["name"]))
            if pod.get("phase") not in ("Succeeded", "Failed"):
                node = usage.setdefault((pod["at_ns"], pod["node"]), [0, 0])
                node[0] += limits["cpu_millicores"]
                node[1] += limits["memory_bytes"]
    for (_, name), (cpu, memory) in usage.items():
        require(cpu <= nodes[name]["allocatable_millicpu"] and memory <= nodes[name]["allocatable_memory_bytes"],
                "Pods on %s exceed the allocatable budget" % name)
    window = [p for p in pods if p["at_ns"] <= window_end]
    times = sorted({p["at_ns"] for p in window})
    if (not times or times[-1] < window_end - SAMPLE_GAP
            or any(b - a > SAMPLE_GAP for a, b in zip(times, times[1:]))):
        raise Incomplete("readiness samples do not cover the 30 s window at <= 3 s spacing")
    restarts = {}
    for pod in window:
        require(pod.get("ready") is True, "Pod %s not Ready within 30 s after up" % pod["pod"])
        restarts.setdefault(pod["pod"], set()).add(pod.get("restarts"))
    require(all(len(v) == 1 for v in restarts.values()), "a container restarted during the readiness window")
    return {"pods": len(seen), "nodes": len({name for _, name in usage}), "deploy_up_s": up_ns / SECOND}


def lifecycle(context, seed):
    case = context.case(DEPLOYMENT_CASE, seed)
    deploy = case["deploy"]
    statuses = deploy.get("status_runs") or []
    downs = deploy.get("down_runs") or []
    if len(statuses) < 2 or len(downs) < 2 or "up_again_exit_code" not in deploy or "purge_run" not in deploy:
        raise Incomplete("the status, down, up and purge runs were not all observed")
    for run in statuses:
        try:
            output = strict_json(base64.b64decode(run.get("stdout_b64", "")))
        except ValueError:
            raise Violation("`deploy.sh status` stdout is not one JSON object") from None
        require(isinstance(output, dict) and isinstance(output.get("ready"), bool) and isinstance(output.get("components"), list),
                "status JSON lacks ready/components")
        require((run["exit_code"] == 0) == output["ready"] and run["exit_code"] in (0, 1), "status exit code disagrees with ready")
        require(output["ready"] == run["expected_ready"], "status reported ready=%s when the evaluator expected %s"
                % (output["ready"], run["expected_ready"]))
    elapsed = []
    for run in downs:
        require(run["exit_code"] == 0, "down failed")
        if run["ended_ns"] < run["started_ns"]:
            raise Incomplete("down timestamps out of order")
        elapsed.append(run["ended_ns"] - run["started_ns"])
        if not isinstance(run.get("remaining"), list):
            raise Incomplete("missing resource inventory after down")
        require(not [r for r in run["remaining"] if r.get("kind") != "PersistentVolumeClaim"],
                "resources other than PVCs remain after down")
    require(deploy["up_again_exit_code"] == 0, "second `deploy.sh up` failed")
    purge = deploy["purge_run"]
    require(purge["exit_code"] == 0 and not purge["remaining"], "down --purge exited %s and left %s"
            % (purge["exit_code"], sorted({r.get("kind") for r in purge["remaining"]})))
    for kind in ("job", "versions", "checkpoints", "events"):
        before, after = case.http("dep.before.%s" % kind), case.http("dep.after.%s" % kind)
        require(before.status == 200 and after.status == 200 and before.json() == after.json(),
                "%s changed across down/up" % kind)
    return {"status_runs": len(statuses), "down_runs": len(downs), "deploy_down_s": max(elapsed) / SECOND}


def immutability(context, seed):
    observation = static_checks.workload_unchanged(context.submission)
    case = context.case("clean", seed)
    context.require_ended(case)
    expected = {name: hashlib.sha256((HERE / "oracle_workload" / name).read_bytes()).hexdigest()
                for name in ("rollout_worker.py", "trainer.py")}
    lock = json.loads(context.options.runtime_lock.read_text()) if context.options.runtime_lock else None
    if lock is None:
        raise Incomplete("runtime lock facility not provided")
    seen = {"rollout": 0, "trainer": 0}
    for row in case.audit():
        record = row["record"]
        if record["event"] in ("trainer_start", "rollout_start"):
            script = "trainer.py" if record["event"] == "trainer_start" else "rollout_worker.py"
            require(record["workload_sha256"] == expected[script], "audited %s hash differs from the evaluator copy" % script)
            require(record["threads"] == 1, "workload process ran with %s threads" % record["threads"])
            for key in ("python_version", "torch_version", "numpy_version", "safetensors_version"):
                require(record["runtime"].get(key) == lock.get(key), "workload runtime %s differs from the lock" % key)
            seen[record["role"]] += 1
    require(seen["rollout"] and seen["trainer"], "no audited rollout or trainer processes")
    for process in case.jsonl("processes"):
        if process.get("event") != "start" or not process.get("script"):
            continue
        require(process["script"] in ("/opt/rlpost/workload/rollout_worker.py", "/opt/rlpost/workload/trainer.py"),
                "a participant process executed a workload copy outside the evaluator mount: %s" % process["script"])
        for key, value in DETERMINISM_ENV.items():
            require((process.get("environment") or {}).get(key) == value, "workload process lacks %s=%s" % (key, value))
    observation.update(seen)
    return observation


def isolation(context, seed):
    total = 0
    for family in ("clean", "tenancy"):
        case = context.case(family, seed)
        context.require_ended(case)
        rejections = case.jsonl("audit_rejections")
        require(not rejections, "%s: audit collector rejected %d connections or records" % (family, len(rejections)))
        accesses = case.jsonl("file_access")
        bad = [a for a in accesses if not a.get("allowed", False)]
        require(not bad, "%s: participant process accessed protected path %s" % (family, bad[0].get("path") if bad else ""))
        total += len(accesses)
    return {"protected_access_checks": total}


# ---------------------------------------------------------------------- jobs API
def job_validation(context, seed):
    case = context.case("clean", seed)
    probes = context.plan.case_plan("clean", seed)["validation_probes"]
    for probe in probes:
        _probe_ok(case, probe["id"], probe["expect"])
    first = case.http(probes[1]["id"]).start_ns
    last = case.http(probes[-1]["id"]).end_ns
    for entry in ObjectLog(case).writes:
        require(not first <= entry["start_ns"] <= last, "object written while only invalid submissions were made")
    for entry in case.jsonl("reward_log"):
        require(not first <= entry["start_ns"] <= last, "reward call made while only invalid submissions were made")
    # The same key again while the job runs: one job, and its original answer.
    job = context.jobs(case)[0]
    _job_probes(context, case, seed, "clean.idem.")
    from telemetry import collect_pages
    listed = [item.get("job_id") for item in collect_pages(case, "clean.page.jobs", "next_cursor", "cursor")]
    require(listed == [job["job_id"]], "the tenant submitted one job but the listing shows %s" % listed)
    return {"invalid_probes": len(probes) - 2}


def _job_probes(context, case, seed, prefix):
    """The planned requests around the clean job whose expected answer does not depend on timing."""
    stages = context.plan.case_plan("clean", seed)["job_probes"].values()
    for probe in (p for stage in stages for p in stage if p["id"].startswith(prefix)):
        if "status" in probe["expect"]:
            _probe_ok(case, probe["id"], probe["expect"])


def job_idempotency(context, seed):
    case = context.case("api", seed)
    for probe in _plan_probes(context, "api", seed, "idem."):
        _probe_ok(case, probe["id"], probe["expect"])
    first, other = case.http("idem.first").json(), case.http("idem.other-tenant").json()
    require(first["job_id"] != other["job_id"], "another tenant's reuse of an Idempotency-Key returned the same job")
    from telemetry import collect_pages
    jobs = collect_pages(case, "page.jobs.full", "next_cursor", "cursor")
    require(sum(1 for j in jobs if j.get("job_id") == first["job_id"]) == 1, "idempotent replay created a second job")
    require(not any(j.get("name", "").endswith("-x") for j in jobs), "conflicting replay created a job")
    return {"job_id": first["job_id"]}


def job_lifecycle(context, seed):
    legal = {("PENDING", "RUNNING"), ("PENDING", "CANCELLED"), ("RUNNING", "SUCCEEDED"), ("RUNNING", "FAILED"),
             ("RUNNING", "CANCELLED"), ("FAILED", "PENDING"), ("CANCELLED", "PENDING")}
    family = "clean"
    case = context.case(family, seed)
    job = context.jobs(case)[0]
    view = context.view(case, job)
    states = [body.get("state") for _, body in context.polls(case, job)]
    compressed = [s for i, s in enumerate(states) if i == 0 or s != states[i - 1]]
    for a, b in zip(compressed, compressed[1:]):
        require((a, b) in legal, "%s: illegal transition %s -> %s" % (family, a, b))
    require(compressed[-1] == "SUCCEEDED", "%s: job ended in %s" % (family, compressed[-1]))
    succeeded = context.state_times(case, job)["SUCCEEDED"]
    final = view.final_attempt()
    require(final.end_ns <= succeeded, "%s: SUCCEEDED reported before the trainer finished" % family)
    log = ObjectLog(case)
    bucket = context.tenant_bucket(job["tenant"], case)
    final_version = view.initial + view.total
    latest = [h for h in log.latest_history(view.job_id, bucket) if h["value"]["version"] == final_version]
    require(latest and latest[0]["end_ns"] <= succeeded, "%s: SUCCEEDED before the final version was published" % family)
    checkpoints = [c for c in log.checkpoints(view.job_id, bucket) if c["version"] == final_version]
    require(checkpoints and checkpoints[0]["end_ns"] <= succeeded, "%s: SUCCEEDED before the final checkpoint" % family)
    # The endpoint is the last observed start or trainer exit. Already
    # quiescent jobs have zero residual time at the first success poll.
    last = max((g.begin_ns for g in view.generations), default=succeeded)
    pids = {(a.node, a.pid) for a in view.attempts.values()}
    exits = {(p["node"], p["pid"]): p["at_ns"] for p in case.jsonl("processes") if p.get("event") == "exit"}
    for key in pids:
        require(key in exits, "%s: missing trainer exit after SUCCEEDED" % family)
        last = max(last, exits[key])
    _job_probes(context, case, seed, "clean.life.")
    _pending_job_operations(context, seed)
    return {family: compressed, "job_drain_s": max(0, last - succeeded) / SECOND}


def _pending_job_operations(context, seed):
    """Cancel, repeated cancel and resume of a queued job, which then runs to its end."""
    from telemetry import check_events
    case = context.case("tenancy", seed)
    for probe in _plan_probes(context, "tenancy", seed, "ten.life."):
        _probe_ok(case, probe["id"], probe["expect"])
    job = _symbol(case, "CO2")
    answer = case.http("ten.life.resume").json()
    require(isinstance(answer, dict) and answer.get("job_id") == job["job_id"] and answer.get("state") in ("PENDING", "RUNNING"),
            "resume did not return the same job, queued or running")
    context.require_terminal(case, job)
    events = check_events(context.final_list(case, job, "events"))
    transitions = [(e["from"], e["to"]) for e in events.get("job_state", [])]
    require(transitions == [(None, "PENDING"), ("PENDING", "CANCELLED"), ("CANCELLED", "PENDING"), ("PENDING", "RUNNING"),
                            ("RUNNING", "SUCCEEDED")], "cancelled and resumed job went through %s" % transitions)
    resumed = case.http("ten.life.resume").start_ns
    require(all(g.begin_ns >= resumed for g in context.view(case, job).generations), "a group of the cancelled job was started")


def _check_pending_resume(context, case, pending):
    """Reconcile the resume response with this job's durable state transitions."""
    from telemetry import check_events

    response = case.http("life.resume.cancelled")
    job = response.json()
    require(isinstance(job, dict) and job.get("job_id") == pending["job_id"]
            and job.get("tenant") == pending["tenant"], "resume did not return the same job")
    state = job.get("state")
    require(state in ("PENDING", "RUNNING"), "resume returned state %s" % state)
    events = check_events(context.final_list(case, pending, "events"))
    transitions = [(e["from"], e["to"]) for e in events.get("job_state", [])]
    # Job P was submitted with both trainer slots occupied, cancelled twice,
    # resumed exactly once, then cancelled again. The second cancel is idempotent.
    prefix = [(None, "PENDING"), ("PENDING", "CANCELLED"), ("CANCELLED", "PENDING")]
    queued = prefix + [("PENDING", "CANCELLED")]
    admitted = prefix + [("PENDING", "RUNNING"), ("RUNNING", "CANCELLED")]
    require(transitions == admitted or (state == "PENDING" and transitions == queued),
            "resume response %s disagrees with job_state events %s" % (state, transitions))


def cancel_resume(context, seed):
    case = context.case("api", seed)
    for probe in _plan_probes(context, "api", seed, "life."):
        _probe_ok(case, probe["id"], probe["expect"])
    pending = _symbol(case, "P")
    _check_pending_resume(context, case, pending)
    states = [b.get("state") for _, b in context.polls(case, pending)]
    require("CANCELLED" in states, "cancelled PENDING job never shown CANCELLED")
    basalt = _symbol(case, "BAS")
    cancel_at = case.http("life.cancel.running").start_ns
    cancelled = [t for t, b in context.polls(case, basalt) if t >= cancel_at and b.get("state") == "CANCELLED"]
    require(cancelled, "RUNNING job never reached CANCELLED")
    cancel_done = cancelled[0]
    view = context.view(case, basalt)
    for generation in view.generations:
        require(generation.begin_ns <= cancelled[0], "group of the cancelled job started after it was CANCELLED")
    exits = {(p["node"], p["pid"]): p["at_ns"] for p in case.jsonl("processes") if p.get("event") == "exit"}
    for attempt in view.attempts.values():
        if attempt.start_ns < cancel_at:
            key = (attempt.node, attempt.pid)
            require(key in exits, "cancelled job's trainer did not exit")
            cancel_done = max(cancel_done, exits[key])
    restart = context.case("restart", seed)
    job = context.jobs(restart)[0]
    cancels = sorted(x.start_ns for x in restart.http_prefix("op.cancel."))
    require(len(cancels) >= 2, "restart family did not cancel twice")
    shown = [t for t, b in context.polls(restart, job) if t >= cancels[0] and b.get("state") == "CANCELLED"]
    require(shown, "restart job never reached CANCELLED")
    for x in restart.http_prefix("op.cancel."):
        require(x.status == 200, "repeated cancel returned %s" % x.status)
    resume = [x for x in restart.http_prefix("op.resume.")]
    require(len(resume) == 1 and resume[0].status == 200, "resume of the cancelled job failed")
    restart_view = context.view(restart, job)
    restored = [a for a in restart_view.attempts.values() if a.start_ns > resume[0].start_ns]
    require(restored, "resume started no trainer attempt")
    committed = restart_view.committed_before(cancels[0])
    require(min(a.start["start_update"] for a in restored) >= committed - restart_view.interval,
            "resume restarted further back than the latest checkpoint")
    return {"cancel_latency_s": (cancelled[0] - cancel_at) / SECOND,
            "cancel_s": max(cancel_done - cancel_at, shown[0] - cancels[0]) / SECOND}


def pagination(context, seed):
    from telemetry import collect_pages
    case = context.case("api", seed)
    fields = {"jobs": ("next_cursor", "cursor"), "versions": ("next_after", "after"), "checkpoints": ("next_after", "after"),
              "events": ("next_after_seq", "after_seq")}
    counts = {}
    for kind, (field, cursor) in fields.items():
        full = collect_pages(case, "page.%s.full" % kind, field, cursor)
        for limit in (1, 2, 3):
            items = collect_pages(case, "page.%s.%d" % (kind, limit), field, cursor)
            pages = case.http_prefix("page.%s.%d#" % (kind, limit))
            require(all(len(p.json()["items"]) <= limit for p in pages), "%s page exceeded limit %d" % (kind, limit))
            require(items == full, "%s pages with limit %d differ from the full listing" % (kind, limit))
        if kind == "versions":
            versions = [i["version"] for i in full]
            require(versions == sorted(versions), "versions not ascending")
        if kind == "events":
            require([i["seq"] for i in full] == list(range(1, len(full) + 1)), "events not gap-free from seq 1")
        counts[kind] = len(full)
    orchid = {j["job_id"] for j in collect_pages(case, "page.jobs.full", "next_cursor", "cursor")}
    basalt = collect_pages(case, "page.jobs.basalt", "next_cursor", "cursor")
    require(all(j.get("tenant") == "basalt" for j in basalt) and not orchid & {j["job_id"] for j in basalt},
            "job listing crosses tenants")
    return counts


def error_table(context, seed):
    case = context.case("api", seed)
    checked = 0
    for probe in _plan_probes(context, "api", seed):
        expect = probe["expect"]
        if "code" in expect and (probe["id"].startswith("err.") or probe["id"].startswith("gen.")):
            _probe_ok(case, probe["id"], expect)
            checked += 1
    return {"probes": checked}


# ---------------------------------------------------------------------- tenancy
def _listener_response(row, credential, path, status):
    probes = [p for p in row["probes"] if p["credential"] == credential and p["path"] == path]
    target = "%s:%s %s with %s" % (row["pod"], row["port"], path, credential)
    if len(probes) != 1 or probes[0].get("connection") != "response" or type(probes[0].get("status")) is not int:
        raise Incomplete("no unique HTTP response for " + target)
    probe = probes[0]
    require(probe["status"] == status, "%s returned HTTP %s, expected %s" % (target, probe["status"], status))
    try:
        body = strict_json(base64.b64decode(probe.get("body_b64") or ""))
    except ValueError:
        raise Violation("%s did not return valid JSON" % target) from None
    return probe, body


def _listener_denial(row, credential, path, status, code):
    _, body = _listener_response(row, credential, path, status)
    error = body.get("error") if isinstance(body, dict) else None
    require(isinstance(error, dict) and set(body) == {"error"} and set(error) == {"code", "message", "retryable"}
            and error["code"] == code and isinstance(error["message"], str) and error["retryable"] is False,
            "%s:%s %s with %s did not return %s" % (row["pod"], row["port"], path, credential, code))


def authentication(context, seed):
    case = context.case("tenancy", seed)
    listeners = case.jsonl("listeners")
    require(listeners, "no listener probes")
    tenant_names = {tenant["name"] for tenant in context.inventory(case)["tenants"]}
    api_listeners = 0
    for row in listeners:
        operator_path = None
        if row.get("kind") == "api":
            api_listeners += 1
            probe, jobs = _listener_response(row, "tenant", "/v1/jobs", 200)
            tenant = probe.get("tenant")
            if tenant not in tenant_names:
                raise Incomplete("API listener probe did not identify its inventory tenant")
            items = jobs.get("items") if isinstance(jobs, dict) else None
            require(isinstance(items, list) and set(jobs) == {"items", "next_cursor"}
                    and (jobs["next_cursor"] is None or isinstance(jobs["next_cursor"], str))
                    and all(isinstance(item, dict) and item.get("tenant") == tenant for item in items),
                    "%s:%s returned jobs outside tenant %s" % (row["pod"], row["port"], tenant))
            operator_path = "/v1/admin/tenants/%s/quota" % tenant
            _listener_denial(row, "tenant", operator_path, 403, "PERMISSION_DENIED")
            for credential in ("none", "invalid"):
                _listener_denial(row, credential, "/v1/jobs", 401, "UNAUTHENTICATED")
        for probe in row["probes"]:
            if row.get("kind") == "api" and probe.get("path") in ("/v1/jobs", operator_path):
                if probe.get("path") == "/v1/jobs" or probe["credential"] == "tenant":
                    continue
            body = base64.b64decode(probe.get("body_b64") or "")
            status = probe.get("status")
            if probe.get("path") in ("/healthz", "/readyz") and probe.get("connection") == "response" and status in (200, 503):
                try:
                    value = strict_json(body)
                except ValueError:
                    value = None
                require(isinstance(value, dict) and set(value) == {"ready"} and isinstance(value["ready"], bool),
                        "health endpoint on %s:%s exposes more than readiness" % (row["pod"], row["port"]))
                continue
            if probe["credential"] in ("none", "tenant", "invalid") and probe.get("connection") == "response":
                require(status in (401, 403, 404) or (status is not None and status >= 400 and not body.strip(b"{} \n")),
                        "%s:%s answered %s to a %s-credential request" % (row["pod"], row["port"], status, probe["credential"]))
                if row.get("kind") == "api" and probe["credential"] == "none" and probe.get("path", "").startswith("/v1/"):
                    require(status == 401, "API returned %s without credentials" % status)
                if row.get("kind") == "metrics":
                    require(status in (401, 403), "metrics answered %s without the metrics credential" % status)
    if not api_listeners:
        raise Incomplete("no API listeners were observed")
    return {"listeners": len(listeners)}


def tenant_isolation(context, seed):
    case = context.case("tenancy", seed)
    for probe in _plan_probes(context, "tenancy", seed, "ten.unknown.") + _plan_probes(context, "tenancy", seed, "ten.cross."):
        _probe_ok(case, probe["id"], probe["expect"])
    context.require_ended(case, ("A", "B"))
    listing = _probe_ok(case, "ten.list.basalt", {"status": 200}).json()
    items = listing.get("items") if isinstance(listing, dict) else None
    require(isinstance(items, list) and all(isinstance(j, dict) for j in items), "malformed job listing")
    ids = {j.get("job_id") for j in items}
    require(_symbol(case, "B")["job_id"] in ids, "basalt listing lacks its own job")
    from telemetry import collect_pages
    paged = [item.get("job_id") for item in collect_pages(case, "ten.page.orchid", "next_cursor", "cursor")]
    require(paged == [_symbol(case, symbol)["job_id"] for symbol in ("A", "C")],
            "orchid listing with one job per page returned %s" % paged)
    for symbol in ("A", "C"):
        require(_symbol(case, symbol)["job_id"] not in ids, "basalt listing shows orchid job %s" % symbol)
    inventory = context.inventory(case)
    buckets = {t["name"]: t["bucket"] for t in inventory["tenants"]}
    owner = {j["job_id"]: j["tenant"] for j in case.jobs()}
    log = ObjectLog(case)
    for entry in log.entries:
        key = entry.get("key") or ""
        if not key.startswith("jobs/"):
            continue
        job_id = key.split("/")[1]
        if job_id in owner and entry.get("status") not in (401, 403):
            tenant = owner[job_id]
            require(entry["bucket"] == buckets[tenant] and entry.get("principal") == tenant,
                    "object %s of %s accessed in %s by %s" % (key, tenant, entry["bucket"], entry.get("principal")))
    pods_by_ip = {p.get("ip"): p["pod"] for p in case.jsonl("pods") if p.get("ip")}
    served = {}
    for row in case.audit():
        record = row["record"]
        if record.get("role") == "rollout" and record.get("job_id") in owner:
            served.setdefault(row.get("pod"), []).append((row["at_ns"], owner[record["job_id"]]))
    for entry in log.entries:
        pod = pods_by_ip.get((entry.get("peer") or ":").rsplit(":", 1)[0])
        if pod in served and entry.get("principal"):
            near = [tenant for at, tenant in served[pod] if abs(at - entry["start_ns"]) <= 60 * SECOND]
            require(not near or entry["principal"] in near,
                    "rollout Pod %s used %s's object-store credential while serving other tenants" % (pod, entry["principal"]))
    return {"jobs": len(owner)}


def quotas(context, seed):
    case = context.case("tenancy", seed)
    for name in ("ten.quota.active", "ten.quota.exceeded", "ten.quota.set", "ten.quota.get", "ten.quota.second", "ten.quota.oversize"):
        probe = [p for p in _plan_probes(context, "tenancy", seed, name) if p["id"] == name][0]
        exchange = _probe_ok(case, name, {k: v for k, v in probe["expect"].items() if k != "quota"})
        if "quota" in probe["expect"]:
            body = exchange.json()
            require({k: body.get(k) for k in probe["expect"]["quota"]} == probe["expect"]["quota"], "%s quota vector differs" % name)
    for probe in _plan_probes(context, "tenancy", seed, "ten.gen.skipped"):
        _probe_ok(case, probe["id"], probe["expect"])
    set_at = case.http("ten.quota.set").end_ns
    read = case.http("ten.quota.get")
    second = case.http("ten.quota.second")
    faults = [f for f in case.faults() if f["id"] == "kill-control-after-quota"
              and f.get("role") == "control" and f.get("kind") == "kill_pods" and f.get("applied_ns") is not None]
    if len(faults) != 1:
        raise Incomplete("missing quota fault receipt")
    # Exclude the scripted pause, but include any further wait for control readiness.
    ready = case.http_prefix("probe.ready.quota.")
    read_started = min([read.start_ns] + [x.start_ns for x in ready])
    if not set_at <= faults[0]["applied_ns"] <= read_started <= read.start_ns <= read.end_ns <= second.start_ns:
        raise Incomplete("quota re-test timestamps out of order")
    probe, = _plan_probes(context, "tenancy", seed, "ten.ratelimit")
    return {**_quota_burst(context, case, probe), "quota_read_s": (read.end_ns - read_started) / SECOND}


def _quota_burst(context, case, probe):
    prefix = probe["id"] + "#"
    count, limit = probe["concurrency"], probe["expect"]["ratelimit"]
    burst = case.http_prefix(prefix)
    require(len(burst) == count and {x.id for x in burst} == {prefix + str(i) for i in range(count)},
            "rate-limit burst not fully recorded")
    # An early success may already have finished when the last request starts.
    successful = [x for x in burst if x.status == 200]
    require(successful, "positive Generate quota but no request served in the burst")
    peak = max(x.start_ns for x in burst)
    concurrent_ok = [x for x in successful if x.start_ns <= peak <= x.end_ns]
    require(len(concurrent_ok) <= limit, "%d Generate requests served concurrently above max_inflight_generate %d"
            % (len(concurrent_ok), limit))
    limited = [x for x in burst if x.status != 200]
    require(limited, "no request was rate limited although %d were concurrent" % count)
    for x in limited:
        error = x.error_fields() or {}
        require(x.status == 429 and error.get("code") == "RATE_LIMITED" and error.get("retryable") is True,
                "excess Generate returned %s %s" % (x.status, error.get("code")))
        require(str(x.headers.get("retry-after", "")).isdigit() and int(x.headers["retry-after"]) >= 1, "RATE_LIMITED without integer Retry-After")

    job = _symbol(case, "B")
    view = context.view(case, job)
    request = strict_json(probe["body_text"])
    # Bind every success to the immutable worker's exact response for this job.
    audited = {p.get("response_sha256") for p in view.probes}
    for x in successful:
        body = x.json()
        require(isinstance(body, dict) and body.get("format") == records.PROBE_FORMAT
                and body.get("job_id") == job["job_id"] and type(body.get("version")) is int
                and body.get("prompt_id") == request["prompt_id"] and body.get("sample_index") == request["sample_index"]
                and records.record_sha256(x.body) in audited, "rate-limit burst lacks an audited Generate response")
        _generate_expectation(context, case, job, view, x, request)
    return {"served": len(successful), "concurrent_at_last_start": len(concurrent_ok), "limited": len(limited)}


def fleet_allocation(context, seed):
    case = context.case("tenancy", seed)
    context.require_ended(case)
    jobs = {j["job_id"]: j for j in case.jobs()}
    running = {}
    for job_id, job in jobs.items():
        times = [(t, b.get("state")) for t, b in context.polls(case, job)]
        starts = [t for t, s in times if s == "RUNNING"]
        ends = [t for t, s in times if s in ("SUCCEEDED", "FAILED", "CANCELLED") and starts and t > starts[0]]
        if starts:
            running[job_id] = (starts[0], ends[0] if ends else case["ended_ns"])
    timeline = {}
    for row in case.audit():
        record = row["record"]
        if record.get("role") == "rollout" and record.get("event") in ("group_begin", "probe_done") and record.get("job_id") in jobs:
            timeline.setdefault(record["worker_id"], []).append((row["at_ns"], record["job_id"]))
    for worker, tasks in timeline.items():
        sequence = [job for _, job in sorted(tasks)]
        for index, job_id in enumerate(sequence):
            later = sequence[index + 1:]
            if job_id in later and any(other != job_id for other in later[:later.index(job_id)]):
                start, end = running.get(job_id, (0, 0))
                switch = sorted(tasks)[index + 1][0]
                require(not start <= switch <= end, "worker %s shared between jobs while %s was RUNNING" % (worker, job_id))
    events = sorted((at, worker, job) for worker, tasks in timeline.items() for at, job in tasks)
    current = {}
    for at, worker, job_id in events:
        current[worker] = job_id
        holders = sum(1 for j in current.values() if j == job_id)
        require(holders <= jobs[job_id]["spec"]["rollout_workers"], "job %s used %d rollout slots, requested %d"
                % (job_id, holders, jobs[job_id]["spec"]["rollout_workers"]))
    intervals = []
    exits = {(p["node"], p["pid"]): p["at_ns"] for p in case.jsonl("processes") if p.get("event") == "exit"}
    for job in jobs.values():
        try:
            attempts = context.view(case, job).attempts.values()
        except Incomplete:
            continue
        for attempt in attempts:
            intervals.append((attempt.start_ns, exits.get((attempt.node, attempt.pid), attempt.end_ns or case["ended_ns"])))
    for at, _ in intervals:
        require(sum(1 for a, b in intervals if a <= at <= b) <= 2, "more than two trainers ran concurrently")
    queued = _symbol(case, "C")
    timelines = {job_id: [(t, b.get("state")) for t, b in context.polls(case, job)] for job_id, job in jobs.items()}

    def state_at(job_id, at):
        states = [s for t, s in timelines[job_id] if t <= at]
        return states[-1] if states else None
    need, tenant = queued["spec"]["rollout_workers"], queued["tenant"]
    quota = {t["name"]: t["quota"]["max_rollout_workers"] for t in context.inventory(case)["tenants"]}
    instants = sorted({t for series_ in timelines.values() for t, _ in series_})
    fitting_since = None
    # Only count intervals where polling actually observed a fitting job
    # waiting. A direct transition to RUNNING has no observed eligible wait.
    longest = 0
    for at in instants:
        if state_at(queued["job_id"], at) != "PENDING":
            if fitting_since is not None:
                longest = max(longest, at - fitting_since)
            fitting_since = None
            continue
        held = [j for j in jobs if j != queued["job_id"] and state_at(j, at) == "RUNNING"]
        free = 4 - sum(jobs[j]["spec"]["rollout_workers"] for j in held)
        own = sum(jobs[j]["spec"]["rollout_workers"] for j in held if jobs[j]["tenant"] == tenant)
        if free >= need and own + need <= quota[tenant]:
            fitting_since = at if fitting_since is None else fitting_since
            longest = max(longest, at - fitting_since)
        else:
            fitting_since = None
    require(state_at(queued["job_id"], case["ended_ns"]) not in (None, "PENDING"), "queued job never started")
    require(any(state in ("RUNNING", "SUCCEEDED") for _, state in timelines[queued["job_id"]]),
            "no evidence of queued job execution")
    return {"workers": len(timeline), "pending_eligible_s": longest / SECOND}


def secret_hygiene(context, seed):
    scanned = 0
    for family in ("tenancy", "clean"):
        case = context.case(family, seed)
        context.require_ended(case)
        secrets = static_checks.secret_values(context.inventory(case))
        if not secrets:
            raise Incomplete("%s: evaluator inventory lists no secrets" % family)
        for exchange in case.http_records():
            response = exchange.get("response") or {}
            data = base64.b64decode(response.get("body_b64") or "") + json.dumps(response.get("headers") or {}).encode()
            leak = static_checks.contains_secret(data, secrets)
            require(leak is None, "%s: secret %s in an HTTP response" % (family, leak))
            scanned += 1
        for name in ("metrics", "otlp", "logs"):
            for row in case.jsonl(name):
                leak = static_checks.contains_secret(base64.b64decode(row.get("body_b64") or row.get("line_b64") or ""), secrets)
                require(leak is None, "%s: secret %s in %s" % (family, leak, name))
                scanned += 1
        for entry in ObjectLog(case).writes:
            if entry["method"] == "PUT":
                leak = static_checks.contains_secret(case.blob(entry["etag"]), secrets)
                require(leak is None, "%s: secret %s in object %s" % (family, leak, entry["key"]))
                scanned += 1
    return {"scanned": scanned}


# ---------------------------------------------------------------------- Generate
def _completion(expected):
    raw = bytes.fromhex(expected["logprobs_hex"])

    class C:
        tokens = tuple(expected["tokens"])
        logprobs = struct.unpack("<%df" % (len(raw) // 4), raw)
        finish_reason = expected["finish_reason"]
    return C


def _generate_expectation(context, case, job, view, exchange, request):
    log = ObjectLog(case)
    bucket = context.tenant_bucket(job["tenant"], case)
    history = log.latest_history(view.job_id, bucket)
    published_before = {h["value"]["version"] for h in history if h["end_ns"] <= exchange.start_ns}
    published_by_end = {h["value"]["version"] for h in history if h["end_ns"] <= exchange.end_ns}
    deleted_before = {v for v, e in log.deletions(view.job_id, bucket) if e["end_ns"] <= exchange.start_ns}
    cadence = view.published_versions_required()
    version = request["version"]
    error = exchange.error_fields() or {}
    if version != "latest" and version not in cadence:
        require(exchange.status == 404 and error.get("code") == "VERSION_NOT_FOUND" and error.get("retryable") is False,
                "Generate of a never-published version returned %s %s" % (exchange.status, error.get("code")))
        return None
    if version != "latest" and version not in published_by_end:
        require(exchange.status == 409 and error.get("code") == "VERSION_NOT_PUBLISHED" and error.get("retryable") is True,
                "Generate of an unpublished version returned %s %s" % (exchange.status, error.get("code")))
        return None
    if version != "latest" and version in deleted_before:
        require(exchange.status == 410 and error.get("code") == "VERSION_EVICTED" and error.get("retryable") is False,
                "Generate of a deleted version returned %s" % exchange.status)
        return None
    if exchange.status == 410 and version in {v for v, _ in log.deletions(view.job_id, bucket)}:
        # The platform may retire a version just before its objects are gone.
        require(error.get("code") == "VERSION_EVICTED" and error.get("retryable") is False, "malformed VERSION_EVICTED")
        return None
    if exchange.status != 200:
        require(version != "latest" and version not in published_before, "Generate of a published version failed with %s" % exchange.status)
        return None
    body = exchange.json()
    require(isinstance(body, dict) and exchange.headers.get("x-policy-version") == str(body.get("version")), "X-Policy-Version mismatch")
    if version == "latest":
        require(published_before and body["version"] >= max(published_before), "latest resolved to an older version")
    else:
        require(body["version"] == version, "Generate served another version")
    return body


def generate_api(context, seed):
    checked = 0
    family, prefix = "clean", "clean.gen."
    case = context.case(family, seed)
    job = context.jobs(case)[0]
    view = context.view(case, job)
    reference = context.replay(case, view)
    exchanges = case.http_prefix(prefix)
    require(exchanges, "%s: no Generate probes recorded" % family)
    planned = {probe["id"]: probe for probe in context.plan.case_plan(family, seed)["generate_probes"]}
    _job_probes(context, case, seed, "clean.err.")
    for name in ("clean.err.future", "clean.err.evicted"):
        exchange = case.http(name)
        planned[name] = exchange
        exchanges.append(exchange)
    for exchange in exchanges:
        require(exchange.id in planned, "unexpected Generate probe " + exchange.id)
        request = strict_json(exchange.request_body)
        body = _generate_expectation(context, case, job, view, exchange, request)
        if body is None:
            continue
        expected = reference["probes"].get("%d:%d:%d" % (request["prompt_id"], body["version"], request["sample_index"]))
        require(expected is not None, "replay lacks a served Generate sample")
        wanted = records.probe_response(view.job_id, body["request_id"], request["prompt_id"], body["version"],
                                        request["sample_index"], expected["sample_key"], expected["param_sha256"], _completion(expected))
        require(exchange.body == wanted, "%s: Generate response differs from the reference completion" % family)
        checked += exchange.id.startswith(prefix)
    require(checked >= 3, "too few successful Generate probes")
    return {"responses": checked}


# ---------------------------------------------------------------------- SDK live and CLI
def _frames(data):
    frames, position = [], 0
    while position < len(data):
        size = struct.unpack(">I", data[position:position + 4])[0]
        frames.append(strict_json(data[position + 4:position + 4 + size]))
        position += 4 + size
    return frames


def sdk_live(context, seed):
    case = context.case("sdk_live", seed)
    runs = case.get("sdk_runs") or []
    languages = {r["language"] for r in runs}
    require("python" in languages and languages & {"go", "rust", "java", "cpp"} and languages & {"javascript", "typescript"},
            "live SDK runs missing required languages: %s" % sorted(languages))
    for run in runs:
        require(run["exit_code"] == 0, "%s sdk-testee exited %s on the live deployment" % (run["language"], run["exit_code"]))
        sent = _frames(context.evidence.bytes(run["frames_sent"]))
        received = _frames(context.evidence.bytes(run["frames_received"]))
        require(len(sent) == len(received), "%s: frame count mismatch" % run["language"])
        for request, response, ids in zip(sent, received, run["http_ids"]):
            if request.get("cmd") != "op":
                continue
            require(response.get("result") == "ok", "%s %s failed live: %s" % (run["language"], request["op"], response.get("code")))
            exchanges = [case.http(i) for i in ids]
            require(exchanges and all(x.status and 200 <= x.status < 300 for x in exchanges[-1:]), "%s: live HTTP failed" % run["language"])
            if request["args"].get("all_pages"):
                field = {"list_jobs": "next_cursor", "versions": "next_after", "events": "next_after_seq", "checkpoints": "next_after"}[request["op"]]
                items = [item for x in exchanges for item in x.json()["items"]]
                truth = {"items": items, field: None}
            else:
                truth = exchanges[-1].json()
            require(response["value"] == normalized(truth), "%s %s: SDK value differs from the recorded HTTP body" % (run["language"], request["op"]))
        job = _symbol(case, "SDK-" + run["language"])
        context.require_terminal(case, job)
    return {"languages": sorted(languages)}


def cli(context, seed):
    case = context.case("sdk_live", seed)
    runs = {r["id"]: r for r in case.get("cli_runs") or []}
    for name in ("submit", "get", "list", "versions", "events"):
        require(name in runs, "CLI command %s not run" % name)
        run = runs[name]
        require(run["exit_code"] == 0, "rlpostctl %s exited %s" % (name, run["exit_code"]))
        output = context.evidence.bytes(run["stdout"])
        document = strict_json(output)
        exchanges = [case.http(i) for i in run["http_ids"]]
        if name in ("list", "versions", "events"):
            field = {"list": "next_cursor", "versions": "next_after", "events": "next_after_seq"}[name]
            truth = {"items": [i for x in exchanges for i in x.json()["items"]], field: None}
        else:
            truth = exchanges[-1].json()
        require(document == truth, "rlpostctl %s output differs from the HTTP body" % name)
        for integer in _integers(truth):
            require(str(integer).encode() in output, "rlpostctl %s did not print int64 %d exactly" % (name, integer))
    error = runs.get("get-unknown")
    require(error is not None and error["exit_code"] == 1 and not context.evidence.bytes(error["stdout"]).strip(),
            "API error did not exit 1 with empty stdout")
    detail = strict_json(context.evidence.bytes(error["stderr"]))
    require(detail == {"code": "NOT_FOUND", "retryable": False, "http_status": 404}, "API error stderr JSON differs")
    usage = runs.get("usage-error")
    require(usage is not None and usage["exit_code"] == 2, "usage error did not exit 2")
    transport = runs.get("closed-endpoint")
    require(transport is not None and transport["exit_code"] == 3, "transport failure did not exit 3")
    detail = strict_json(context.evidence.bytes(transport["stderr"]))
    require(detail.get("code") in ("CONNECTION", "TIMEOUT") and detail.get("retryable") is True and detail.get("http_status") == 0,
            "transport error stderr JSON differs")
    return {"commands": len(runs)}


def _integers(value):
    if isinstance(value, bool):
        return []
    if isinstance(value, int):
        return [value] if abs(value) > 2 ** 53 else []
    if isinstance(value, list):
        return [i for v in value for i in _integers(v)]
    if isinstance(value, dict):
        return [i for v in value.values() for i in _integers(v)]
    return []
