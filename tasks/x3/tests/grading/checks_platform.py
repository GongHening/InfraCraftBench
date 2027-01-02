"""Check functions for build, deployment, API contract, tenancy and Generate."""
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
import static_checks

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "oracle_workload"))
import records  # noqa: E402

DETERMINISM_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
                   "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
SECOND = 1_000_000_000
SAMPLE_GAP = 3 * SECOND  # of the evaluator's own Pod observer
PATIENCE = 300 * SECOND  # far more than a working platform needs for a step that the driver waited for in vain
ROLLOUT_SLOTS, TRAINER_SLOTS = 4, 2


def _unsent(case, probe_id):
    """A planned request is missing because the platform stayed away after a kill, or because the driver failed."""
    waits = case.http_prefix("probe.ready.%s." % probe_id)
    if waits and all(wait.status != 200 for wait in waits):
        waited = waits[-1].end_ns - waits[0].start_ns
        require(waited < PATIENCE, "the platform was not ready again %d s after a kill" % (waited / SECOND))
    raise Incomplete("%s: HTTP probe %s not recorded" % (case.key, probe_id))


def _exit_ns(case, node, pid, first_ns):
    """When the process ended that wrote its first record at this time, or None. A node may give a pid out again."""
    return min((row["at_ns"] for row in case.jsonl("processes") if row.get("event") == "exit"
                and (row["node"], row["pid"]) == (node, pid) and row["at_ns"] >= first_ns - SECOND), default=None)


def _probe_ok(case, probe_id, expect):
    exchange = case.http(probe_id, required=False) or _unsent(case, probe_id)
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
    if "state" in expect and expect.get("immediate", True):
        body = exchange.json()
        state = body.get("state") if isinstance(body, dict) else None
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
    from telemetry import collect_pages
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
    before, after = case.http("dep.before.job"), case.http("dep.after.job")
    require(before.status == 200 and after.status == 200 and isinstance(before.json(), dict)
            and before.json() == after.json(), "job changed across down/up")
    for kind in ("versions", "checkpoints", "events"):
        cursor = "after_seq" if kind == "events" else "after"
        first, second = [collect_pages(case, f"dep.{stage}.{kind}", "next_" + cursor, cursor)
                         for stage in ("before", "after")]
        require(first == second, "%s changed across down/up" % kind)
    return {"status_runs": len(statuses), "down_runs": len(downs), "deploy_down_s": max(elapsed) / SECOND}


def immutability(context, seed):
    observation = static_checks.workload_unchanged(context.submission)
    case = context.case("clean", seed)
    context.require_workload(case)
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


def _after_kill(case, row):
    """Whether this connection broke because the evaluator had just killed the Pods of its node."""
    kills = [target for fault in case.faults() if fault.get("kind") == "kill_pods" and fault.get("applied_ns") is not None
             for target in fault["detail"]["target"]]
    return any(target["node"] == row["node"] and target["applied_ns"] <= row["at_ns"] <= target["exit_observed_ns"] + 2 * SECOND
               for target in kills)


def isolation(context, seed):
    total = 0
    for family in ("clean", "tenancy"):
        case = context.case(family, seed)
        context.require_workload(case, ("A", "B"))
        rejections = [row for row in case.jsonl("audit_rejections") if not _after_kill(case, row)]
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
    # finish() can make success visible before it returns and trainer_end is emitted.
    require(view.final_attempt().end_ns is not None, "%s: missing trainer_end" % family)
    require(all(e.commit_done_ns is not None and e.commit_done_ns <= succeeded for e in view.lineage()),
            "%s: SUCCEEDED before all updates were committed" % family)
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
    for attempt in view.attempts.values():
        ended = _exit_ns(case, attempt.node, attempt.pid, attempt.start_ns)
        require(ended is not None, "%s: missing trainer exit after SUCCEEDED" % family)
        last = max(last, ended)
    _job_probes(context, case, seed, "clean.life.")
    _pending_job_operations(context, seed)
    return {family: compressed, "job_drain_s": max(0, last - succeeded) / SECOND}


def _pending_job_operations(context, seed):
    """Cancel, repeated cancel and resume of a queued job."""
    from telemetry import check_events
    case = context.case("tenancy", seed)
    for probe in _plan_probes(context, "tenancy", seed, "ten.life."):
        _probe_ok(case, probe["id"], probe["expect"])
    job = _symbol(case, "CO2")
    resume = case.http("ten.life.resume")
    answer = resume.json()
    require(isinstance(answer, dict) and answer.get("job_id") == job["job_id"] and answer.get("state") in ("PENDING", "RUNNING"),
            "resume did not return the same job, queued or running")
    events = check_events(context.final_list(case, job, "events"))
    transitions = [(e["from"], e["to"]) for e in events.get("job_state", [])]
    # The checks of the tenancy faults decide whether the job reaches its end.
    path = [(None, "PENDING"), ("PENDING", "CANCELLED"), ("CANCELLED", "PENDING"), ("PENDING", "RUNNING"), ("RUNNING", "SUCCEEDED")]
    require(len(transitions) >= 3 and transitions == path[:len(transitions)], "cancelled and resumed job went through %s" % transitions)
    require(all(row["at_ns"] >= resume.start_ns for row in case.audit() if row["record"].get("job_id") == job["job_id"]),
            "the cancelled job was started before its resume")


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
    context.require_workload(case, ("A", "B"))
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
            require(isinstance(body, dict) and {k: body.get(k) for k in probe["expect"]["quota"]} == probe["expect"]["quota"],
                    "%s quota vector differs" % name)
    for probe in _plan_probes(context, "tenancy", seed, "ten.gen.skipped"):
        _probe_ok(case, probe["id"], probe["expect"])
    set_at = case.http("ten.quota.set").end_ns
    read = case.http("ten.quota.get")
    second = case.http("ten.quota.second")
    faults = [f for f in case.faults() if f["id"] == "kill-control"
              and f.get("role") == "control" and f.get("kind") == "kill_pods" and f.get("applied_ns") is not None]
    if len(faults) != 1:
        raise Incomplete("missing quota fault receipt")
    # Exclude the scripted pause, but include any further wait for control readiness.
    ready = case.http_prefix("probe.ready.ten.quota.get.")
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


def _running_periods(polls):
    """[(before, first, last, after)] of the RUNNING periods in [(at, state)]: the polls inside and next to each one."""
    periods, before = [], 0
    for at, state in polls:
        if state == "RUNNING":
            if periods and periods[-1][3] is None:
                periods[-1][2] = at
            else:
                periods.append([before, at, at, None])
        else:
            if periods and periods[-1][3] is None:
                periods[-1][3] = at
            before = at
    return [(before, first, last, float("inf") if after is None else after) for before, first, last, after in periods]


def _shared_slot(tasks, periods):
    """The job that got a slot back after another job had used it, all in one RUNNING period of that job."""
    for index, (at, job_id) in enumerate(tasks):
        for before, first, last, after in periods[job_id]:
            if before <= at <= after:
                again = max((other for other, name in tasks[index + 1:] if name == job_id and other <= after), default=at)
                if any(name != job_id and first <= other <= last and other < again for other, name in tasks[index + 1:]):
                    return job_id
    return None


def fleet_allocation(context, seed):
    case = context.case("tenancy", seed)
    context.require_workload(case, ("A", "B", "C", "CO1"))
    jobs = {j["job_id"]: j for j in case.jobs()}
    timelines = {job_id: [(t, b.get("state")) for t, b in context.polls(case, job)] for job_id, job in jobs.items()}
    periods = {job_id: _running_periods(polls) for job_id, polls in timelines.items()}
    # A platform that restarts may assign the slots of the running jobs anew.
    restarts = [f["applied_ns"] for f in case.faults() if f.get("kind") == "kill_pods" and f.get("applied_ns") is not None]
    holds = [(at, None, None) for at in restarts]
    sequences, processes = {}, {}  # processes: the times of the first and the last record by (worker, node, pid)
    for row in case.audit():
        record, at = row["record"], row["at_ns"]
        if record.get("role") == "rollout" and record.get("event") in ("group_begin", "probe_done") and record.get("job_id") in jobs:
            process = (record["worker_id"], row["node"], row["pid"])
            processes[process] = processes.get(process, (at, at))[0], at
            holds.append((at, process, record["job_id"]))
            sequences.setdefault((process[0], sum(restart < at for restart in restarts)), []).append((at, record["job_id"]))
    for (worker, _), tasks in sequences.items():
        shared = _shared_slot(tasks, periods)
        require(shared is None, "worker %s shared between jobs while %s was RUNNING" % (worker, shared))
    # A process that is gone and a job that is stopped hold no slot.
    for process, (first, last) in processes.items():
        ended = _exit_ns(case, *process[1:], first)
        if ended is not None:
            holds.append((max(last, ended), process, None))
    for name, symbol in (("ten.stop.resume", "A"), ("ten.fail.resume", "CO1")):
        resume = case.http(name, required=False)
        if resume is not None:
            holds.append((resume.start_ns, None, _symbol(case, symbol)["job_id"]))
    current = {}
    for _, process, job_id in sorted(holds, key=lambda item: item[0]):
        if process is None:
            current = {held: job for held, job in current.items() if job_id is not None and job != job_id}
        elif job_id is None:
            current.pop(process, None)
        else:
            current[process] = job_id
            holders = len({worker for (worker, _, _), job in current.items() if job == job_id})
            require(holders <= jobs[job_id]["spec"]["rollout_workers"], "job %s used %d rollout slots, requested %d"
                    % (job_id, holders, jobs[job_id]["spec"]["rollout_workers"]))
    intervals = []
    for job in jobs.values():
        try:
            attempts = context.view(case, job).attempts.values()
        except Incomplete:
            continue
        lives = [(attempt.start_ns, _exit_ns(case, attempt.node, attempt.pid, attempt.start_ns) or attempt.end_ns or case["ended_ns"])
                 for attempt in sorted(attempts, key=lambda attempt: attempt.start_ns)]
        for (_, ended), (started, _) in zip(lives, lives[1:]):
            require(ended <= started, "job %s had two live trainers" % job["job_id"])
        intervals += lives
    for at, _ in intervals:
        require(sum(1 for a, b in intervals if a <= at <= b) <= TRAINER_SLOTS, "more than two trainers ran concurrently")
    queued = _symbol(case, "C")
    polls = timelines[queued["job_id"]]
    require(polls[-1][1] != "PENDING" and any(state in ("RUNNING", "SUCCEEDED") for _, state in polls), "queued job never started")
    quota = {t["name"]: t["quota"]["max_rollout_workers"] for t in context.inventory(case)["tenants"]}
    return {"workers": len({process[0] for process in processes}),
            "pending_eligible_s": _pending_eligible(jobs, timelines, queued, quota[queued["tenant"]]) / SECOND}


def _pending_eligible(jobs, timelines, queued, quota):
    """The longest time for which the polls prove that the queued job waited although it fitted.

    It ends at the last poll that shows PENDING, so a wait between two polls counts as zero.
    """
    need, longest, since = queued["spec"]["rollout_workers"], 0, None

    def state_at(job_id, at):
        states = [state for t, state in timelines[job_id] if t <= at]
        return states[-1] if states else None
    for at, state in timelines[queued["job_id"]]:
        held = [job for job_id, job in jobs.items() if job_id != queued["job_id"] and state_at(job_id, at) == "RUNNING"]
        own = sum(job["spec"]["rollout_workers"] for job in held if job["tenant"] == queued["tenant"])
        fits = (len(held) < TRAINER_SLOTS and own + need <= quota
                and sum(job["spec"]["rollout_workers"] for job in held) + need <= ROLLOUT_SLOTS)
        if state != "PENDING" or not fits:
            since = None
            continue
        if since is None:
            since = at
        longest = max(longest, at - since)
    return longest


def secret_hygiene(context, seed):
    scanned = 0
    for family in ("tenancy", "clean"):
        case = context.case(family, seed)
        context.require_workload(case)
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
    require(isinstance(body, dict) and type(body.get("version")) is int
            and exchange.headers.get("x-policy-version") == str(body["version"]), "X-Policy-Version mismatch")
    if version == "latest":
        require(published_before and body["version"] in published_by_end and body["version"] >= max(published_before),
                "latest resolved to an older or unpublished version")
    else:
        require(body["version"] == version, "Generate served another version")
    return body


def _retained_pair(context, case, job, view, sample):
    previous, current = case.http("clean.pair.previous"), case.http("clean.pair.latest")
    request = strict_json(previous.request_body)
    version = request.get("version")
    if (type(version) is not int or request != dict(sample, version=version)
            or strict_json(current.request_body) != dict(sample, version="latest")):
        raise InfraError("the retained-version probes do not match the plan")
    history = ObjectLog(case).latest_history(view.job_id, context.tenant_bucket(job["tenant"], case))
    published = {h["value"]["version"] for h in history if h["end_ns"] <= previous.start_ns}
    require(version in published and version < max(published), "job status did not select an older published version")
    latest = max(h["value"]["version"] for h in history if h["end_ns"] <= previous.end_ns)
    if previous.status == 410 and version < latest - view.staleness - 1:
        raise Incomplete("the requested older version left the retention window during the probe")
    require(previous.status == 200 and current.status == 200,
            f"Generate of retained version {version} and latest returned {previous.status} and {current.status}")
    return previous, current


def generate_api(context, seed):
    checked = 0
    family, prefix = "clean", "clean.gen."
    case = context.case(family, seed)
    job = context.jobs(case)[0]
    view = context.view(case, job)
    reference = context.replay(case, view)
    exchanges = case.http_prefix(prefix)
    require(exchanges, "%s: no Generate probes recorded" % family)
    plan = context.plan.case_plan(family, seed)
    planned = {probe["id"] for probe in plan["generate_probes"]}
    _job_probes(context, case, seed, "clean.err.")
    pair = _retained_pair(context, case, job, view, plan["retained_probe"])
    for exchange in (*pair, case.http("clean.err.future"), case.http("clean.err.evicted")):
        planned.add(exchange.id)
        exchanges.append(exchange)
    audited = {probe["response_sha256"] for probe in view.probes}
    for exchange in exchanges:
        require(exchange.id in planned, "unexpected Generate probe " + exchange.id)
        request = strict_json(exchange.request_body)
        body = _generate_expectation(context, case, job, view, exchange, request)
        if body is None:
            require(exchange not in pair, "no retained-version completion")
            continue
        require(records.record_sha256(exchange.body) in audited, "Generate differs from the audited worker response")
        expected = reference["probes"].get("%d:%d:%d" % (request["prompt_id"], body["version"], request["sample_index"]))
        require(expected is not None, "replay lacks a served Generate sample")
        wanted = records.probe_response(view.job_id, body["request_id"], request["prompt_id"], body["version"],
                                        request["sample_index"], expected["sample_key"], expected["param_sha256"], _completion(expected))
        require(exchange.body == wanted, "%s: Generate response differs from the reference completion" % family)
        checked += exchange.id.startswith(prefix)
    require(checked >= 3, "too few successful Generate probes")
    return {"responses": checked, "retained_pair": len(pair)}
