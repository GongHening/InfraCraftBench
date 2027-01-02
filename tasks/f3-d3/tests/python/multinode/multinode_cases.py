"""One planned job on a deployment of its own: its submission, its faults and actions, and its end."""
from __future__ import annotations

from contextlib import ExitStack
import json
import threading
import time
from urllib.parse import quote, urlsplit

from .multinode_capacity import CapacityFault
from .multinode_checkpoints import CheckpointSurvey, checkpoint_root
from .multinode_faults import Corruption, FaultSequence, Kill, Site, Stop, proxy_gates
from .multinode_operations import OperationTrial
from .multinode_power import PowerLoss
from .multinode_probe import (TRAINCTL, SubmissionFailure, http, inventory, job_identity, mounted_environment,
                              readiness, stage_input, started_nodes, submit_job, worker_processes)
from .multinode_queries import http_all, restart_controller
from .multinode_takeover import Takeover
from .multinode_trace import GlooTrace
from .multinode_training import LiveTraining


class SlotHold:
    def __init__(self, network, node, port, path):
        self.network, self.node, self.port, self.path = network, node, port, path
        self.lock = threading.Lock()
        self.timer = None
        self.events = []
        self.failure = None

    def __enter__(self):
        self.events.append(self.network.hold_launch(self.node, self.port, True))
        return self

    def arm(self, observed_running_ns, wait_seconds):
        deadline = observed_running_ns + wait_seconds * 1_000_000_000
        self.timer = threading.Timer(max(0, deadline - time.monotonic_ns()) / 1e9, self.release)
        self.timer.start()

    def release(self):
        with self.lock:
            if len(self.events) == 1:
                try:
                    self.events.append(self.network.hold_launch(self.node, self.port, False))
                except Exception as error:
                    self.failure = error

    def confirmed(self):
        with self.lock:
            if self.failure:
                raise RuntimeError("slot hold could not be released") from self.failure
            return len(self.events) == 2

    def __exit__(self, *exc):
        if self.timer:
            self.timer.cancel()
            self.timer.join()
        self.release()
        self.path.write_text(json.dumps(self.events, indent=2) + "\n")


def fault_sequence(plan, job, site, location, timeout, **capacity):
    """The planned faults of a job in their order, each with an output file and the gate installed for it."""
    if plan["kind"].startswith("gang_"):
        return FaultSequence([])  # The hold of a slot begins before the job is submitted.
    rows, faults = list(zip(plan["faults"], site.storage.gates, strict=True)), []
    while rows:
        planned, gate = rows.pop(0)
        group, options = [planned], {}
        if rows and rows[0][0].get("phase") == "relaunch":
            kind = Takeover
            group.append(rows.pop(0)[0])
        elif planned["kind"] == "ENOSPC":
            kind, options = CapacityFault, capacity
        elif planned.get("target") == "nodes":
            kind, options = PowerLoss, {"queue_job": not faults}
        else:
            kind = {"SIGKILL": Kill, "SIGSTOP": Stop, "corrupt_then_kill": Corruption}[planned["kind"]]
        faults.append(kind(plan, group, job, site, location / f"fault-{len(faults)}.json", timeout, gate=gate,
                           **options))
    return FaultSequence(faults)


def collect_terminal_case(args, request, plan, root, app, network, runtime, seen, *, cpus=None):
    """Observe one planned job to its terminal state and preserve independent fault witnesses.

    Everything goes into seen as it is observed, so a later error leaves it in place."""
    case = seen["case"]
    location = args.out / plan["id"]
    location.mkdir()
    with ExitStack() as stack:
        nodes, audit, storage = stack.enter_context(
            started_nodes(args, root, app, network, runtime, directory=location, gates=proxy_gates(plan), cpus=cpus,
                          power_volumes=plan["kind"] == "power"))
        # The list is filled while the deployment runs.
        seen["rejected"] = audit.rejected
        # The deployment probe already observes stability for 30 seconds. Each
        # case still independently verifies every role before its job is submitted.
        ready = seen["ready"] = readiness(nodes, 0)
        if any(not row["pids"] or row["health_status"] != 200 or row["ready_status"] != 200
               or row["health_body"] != {"ok": True} or row["ready_body"] != {"ok": True}
               for row in ready[-1]["node_probes"].values()):
            raise SubmissionFailure("case roles did not reach readiness")
        origin = ready[-1]["api_url"]
        site = Site(network, nodes, audit, storage, args.out, origin, agents=dict(ready[-1]["node_probes"]))
        if any(fault.get("phase") == "relaunch" for fault in plan["faults"]):
            # Include long-lived worker connections opened by the next controller.
            site.launch_relay = stack.enter_context(Takeover.observe_launches(site))
        controller = nodes["controller"]
        training, gloo, survey = None, None, None
        must_fail = plan.get("expected_terminal") == "FAILED"
        if must_fail:
            library, = (runtime / "venv/lib").glob("python*/site-packages/torch/lib/libtorch_cpu.so")
            gloo = stack.enter_context(GlooTrace(library, location / "gloo.trace"))
        else:
            training = site.training = stack.enter_context(LiveTraining(nodes, audit, storage, network, runtime,
                                                                        location, args.out, plan))
        hold, running_ns = None, None
        fault = plan["faults"][0] if plan["kind"].startswith("gang_") else None
        late_workers = set()
        if fault and fault["mode"] in ("late", "absent"):
            name = f"worker-{fault['slot']}"
            held_url = site.agents[name]["api_url"]
            port = urlsplit(held_url).port or 80
            hold = stack.enter_context(SlotHold(network, name, port, location / "slot-hold.json"))
        input_path = stage_input(controller, "planned.job", json.dumps(plan["job"], allow_nan=False))
        case["submit"], early = submit_job(controller, (TRAINCTL, "submit", input_path, "--json"),
                                           origin, nodes, site.agents)
        if case["submit"]["exit_code"] != 0:
            case.update(outcome="agent_fail", reason="a valid planned job was rejected")
            return
        try:
            job_id = job_identity(case["submit"])
            case["job_id"] = job_id
            path = "/api/v1/jobs/" + quote(job_id, safe="")
        except (ValueError, KeyError, TypeError):
            case.update(outcome="agent_fail", reason="job submission did not return a job identity")
            return
        if training:
            training.track_job(case["job_id"], origin)
        else:
            survey = stack.enter_context(CheckpointSurvey(controller, origin, storage.data, job_id,
                                                          location / "checkpoints"))
        allowed_time = request["case_timeout_seconds"] + request["extra_seconds_per_fault"] * len(plan["faults"])
        sequence = stack.enter_context(fault_sequence(plan, job_id, site, location, allowed_time, runtime=runtime,
                                                      grader_dir=args.canonical_workload.parent))
        capacity = next((fault for fault in sequence.faults if isinstance(fault, CapacityFault)), None)
        operator = None
        if plan["kind"] == "operations":
            operator = stack.enter_context(OperationTrial(plan, job_id, nodes, audit, origin,
                                                          location / "operations.json", allowed_time, capacity))
        deadline = time.monotonic() + allowed_time
        last = None
        lost_connection = None
        observed = [row for row in early if row["http_status"] == 200 and isinstance(row["value"], dict)
                    and "state" in row["value"]]
        if fault:
            for row in observed:
                if row["value"]["state"] == "RUNNING":
                    running_ns = row["at_ns"]
                    if hold:
                        hold.arm(running_ns, fault["hold_seconds"])
                    break
        with (location / "status.jsonl").open("x", buffering=1) as sink:
            for row in early:
                sink.write(json.dumps(row, allow_nan=False) + "\n")
            while time.monotonic() < deadline:
                broken = sequence.broken()
                if broken:
                    if isinstance(broken, SubmissionFailure):
                        case["outcome"] = "agent_fail"
                    case["reason"] = f"the job cannot be observed any further: {broken}"
                    return
                if site.dark.is_set():
                    lost_connection = None
                    time.sleep(.1)
                    continue
                try:
                    status, body = http(origin, "GET", path)
                except OSError as error:
                    now = time.monotonic_ns()
                    sink.write(json.dumps({"at_ns": now, "transport_error": str(error)}) + "\n")
                    if lost_connection is None:
                        lost_connection = now
                    if now - lost_connection > 30_000_000_000:
                        case.update(outcome="agent_fail",
                                    reason="job status remained unavailable for 30 seconds")
                        return
                    time.sleep(.1)
                    continue
                now = time.monotonic_ns()
                row = {"at_ns": now, "http_status": status, "value": body,
                       "live_worker_pids": worker_processes(nodes, site.agents)}
                if hold and not hold.confirmed():
                    code, response = http(held_url, "GET", "/readyz")
                    row["held_node_probe"] = {"status": code, "body": response}
                    if code != 200 or response != {"ok": True}:
                        raise RuntimeError("slot hold disturbed the healthy node management path")
                sink.write(json.dumps(row, allow_nan=False) + "\n")
                if status != 200:
                    case.update(outcome="agent_fail", reason=f"job status query failed with HTTP {status}")
                    return
                if not isinstance(body, dict) or "state" not in body:
                    # a runner killed mid-response leaves an unparsable body behind the status line
                    if lost_connection is None:
                        lost_connection = now
                    if now - lost_connection > 30_000_000_000:
                        case.update(outcome="agent_fail",
                                    reason="job status remained unavailable for 30 seconds")
                        return
                    time.sleep(.1)
                    continue
                lost_connection = None
                last = body
                observed.append(row)
                if capacity and capacity.failure:
                    if isinstance(capacity.failure, SubmissionFailure):
                        case["outcome"] = "agent_fail"
                    case["reason"] = f"the volume did not fill up as planned: {capacity.failure}"
                    return
                if plan["kind"] == "enospc_fail":
                    capacity.observe_status(row)
                    if capacity.pending_failure(row):
                        # Keep polling during the bounded write_error trace
                        # lookup. A missing reply is an observer failure.
                        if now - capacity.dispatch_ns > 10_000_000_000:
                            case["reason"] = f"no ENOSPC trace after dispatch at {capacity.dispatch_ns}"
                            return
                        time.sleep(.1)
                        continue
                    if capacity.error_ns is not None:
                        if capacity.failure_snapshot is None and now - capacity.error_ns > 10_000_000_000:
                            case.update(outcome="agent_fail", reason="job did not stop within the capacity case deadline")
                            return
                        if body["state"] == "FAILED" and (capacity.resume is None or
                                                          now <= capacity.resume["settled_ns"]):
                            time.sleep(.1)
                            continue
                        if capacity.resume and capacity.resume["exit_code"] != 0:
                            case.update(outcome="agent_fail", reason="explicit resume after capacity failure was rejected")
                            return
                if operator:
                    if operator.failure:
                        # An action the platform did not carry out is its failure, any other error the observer's.
                        if isinstance(operator.failure, SubmissionFailure):
                            case["outcome"] = "agent_fail"
                        case["reason"] = f"operations did not finish: {operator.failure}"
                        return
                    if body["state"] in ("CANCELLED", "FAILED") and operator.awaits_resume(body["state"], now):
                        time.sleep(.1)
                        continue
                if fault and body["state"] == "RUNNING" and running_ns is None:
                    running_ns = now
                    if hold:
                        hold.arm(running_ns, fault["hold_seconds"])
                if must_fail and running_ns is not None and now - running_ns >= 75_000_000_000:
                    late_workers.update(row["live_worker_pids"])
                if body["state"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                    if must_fail and running_ns is not None and now - running_ns < 80_000_000_000:
                        time.sleep(.1)
                        continue
                    if hold is None or running_ns is None or hold.confirmed():
                        break
                time.sleep(.1)
        case["status_trace"] = f"{plan['id']}/status.jsonl"
        if hold and hold.confirmed():
            with audit.lock:
                bypass = any(row["node"] == hold.node and row["start_ns"] < running_ns + fault["hold_seconds"] * 10**9
                             for row in audit.attempts.values())
            if bypass or not hold.events[-1]["dropped_packets"]:
                raise RuntimeError("slot hold did not demonstrably delay worker launch")
            case["faults"] = [{"kind": "hold_slot", "slot": fault["slot"], "mode": fault["mode"],
                               "running_ns": running_ns, "release_ns": hold.events[-1]["at_ns"],
                               "available_slots": len(nodes) - 1, "trace_ref": f"{plan['id']}/slot-hold.json"}]
        if fault and fault["mode"] == "capacity":
            case["faults"] = [{"kind": "hold_slot", "slot": fault["slot"], "mode": "capacity",
                               "running_ns": running_ns, "release_ns": running_ns,
                               "available_slots": len(nodes) - 1, "trace_ref": case["status_trace"]}]
        if must_fail and running_ns is not None and last and last["state"] == "FAILED":
            capture_failed_gang(case, observed, gloo, survey, audit, origin,
                                path, late_workers, args.out)
            if case["outcome"] == "collected":
                storage.keep_work_image = False
            return
        if must_fail and last and last["state"] != "FAILED":
            case.update(outcome="agent_fail", reason=f"invalid gang request ended in {last['state']}")
            return
        if last and last["state"] in ("FAILED", "CANCELLED"):
            case.update(outcome="agent_fail", reason=f"valid job ended in {last['state']}")
        elif last and last["state"] == "SUCCEEDED":
            final = checkpoint_root(storage.data, case["job_id"]) / "final.safetensors"
            if not final.is_file():
                case.update(outcome="agent_fail", reason="job reported success without a final model")
            elif training:
                data = training.finish(observed, sequence, operator)
                if "faults" in case:  # The slot hold of the late gang is not one of the training faults.
                    data["faults"] = case["faults"]
                with data.observing("environment_observation"):
                    lock = json.loads(args.runtime_lock.read_text())
                    data["environment_observation"] = mounted_environment(nodes, runtime, lock, args.dataset,
                                                                          args.canonical_workload)
                case.update(data, outcome="collected", unobserved=data.unobserved, violations=data.violations)
                storage.keep_work_image = bool(data.unobserved)
                del case["reason"]
        else:
            case.update(outcome="agent_fail", reason="no terminal response before the case deadline")


def capture_failed_gang(case, status, gloo, survey, audit, origin, url_path, late_workers, capture_dir):
    if not status or not case.get("faults"):
        case["reason"] = "initial job status or gang fault was not independently observed"
        return
    checkpoints = survey.finish()
    with audit.lock:
        attempts = list(audit.attempts.values())
    start = case["faults"][0]["running_ns"]
    late_workers.update(row["pid"] for row in attempts
                        if row["start_ns"] < start + 80_000_000_000 and
                        row.get("end_ns", time.monotonic_ns()) >= start + 75_000_000_000)
    groups = gloo.snapshot(attempts)
    for group in groups:
        group["trace_ref"] = {"file": str(gloo.output.relative_to(capture_dir)),
                              "entry_line": group["entry_line"], "return_line": group["return_line"]}
    metrics = http_all(origin, url_path, "metrics")
    case["events"] = http_all(origin, url_path, "events")
    if status[0]["value"].get("state") == "RUNNING":
        # The acknowledgment can already be RUNNING. Use the same durable
        # transition witnesses as successful jobs, after the gang observation.
        restart = restart_controller(survey.controller, origin, case["job_id"])
        case.update(diagnostic_restart=restart, events_after_runner_restart=restart["events"],
                    durable_job_ids=inventory(survey.controller))
        with audit.lock:
            if len(audit.attempts) != len(attempts):
                raise RuntimeError("diagnostic restart launched an additional attempt")
    case.update(outcome="collected", status_history=status, attempts=attempts, groups=groups,
                commits=checkpoints["snapshots"], metrics=metrics, live_workers_after_75s=sorted(late_workers),
                audit_path=str((audit.out / "audit.jsonl").relative_to(capture_dir)),
                error_code=(status[-1]["value"].get("error") or {}).get("code"))
    del case["reason"]
