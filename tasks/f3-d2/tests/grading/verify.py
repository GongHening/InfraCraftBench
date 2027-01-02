"""Executable behavioral predicates over isolated evaluator observations.

No participant-produced pass flags, summaries, reference hashes, or scores are read.
"""
from __future__ import annotations
from contextlib import contextmanager
import functools
import json
import math
import re
import struct
from artifacts import beneath, final_quality, model_digest, sha256, state_digests, verify_manifest
from plan import cases, http_error_probes, invalid_jobs, protocol_probes, yaml_probe


class Failure(Exception):
    pass


class MissingEvidence(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


def need(value, key):
    # A field the platform's own answer could not fill (DRIVER.md): a wrong answer, not a missing one.
    require(key not in value.get("unusable_answers", {}), f"{key}: {value.get('unusable_answers', {}).get(key)}")
    if key not in value:
        raise MissingEvidence("required evidence field missing: " + key)
    return value[key]


NEVER_NS = 2**62            # DRIVER.md: the stamp of something that never happened (durability, a first listing)


def owe(e, condition, message):
    """An obligation of the evaluator (driver sampling, timing, ordering, fault injection, capture
    consistency). A violation makes the evidence unusable, never the submission wrong: it is
    recorded in e.owed and reported as missing evidence only if no Failure is found. Never raises."""
    if condition:
        return True
    if message not in e.owed:
        e.owed.append(message)
    return False


def predicate(function):
    """Wrap a check: a Failure anywhere wins; otherwise a recorded unmet obligation is INCONCLUSIVE."""
    @functools.wraps(function)
    def wrapper(e):
        e.owed = []
        result = function(e)
        if e.owed:
            raise MissingEvidence("evaluator obligation not met: " + e.owed[0])
        return result
    return wrapper


MALFORMED = (KeyError, TypeError, ValueError, IndexError, OverflowError, AttributeError)


@contextmanager
def submitted(what):
    """Code inside reads a value the submission produced (CLI stdout/stderr, an HTTP body, its
    metric/event/log rows, Prometheus text). A missing key, wrong type or unparsable number there
    is the submission's malformed answer: Failure. Read every driver field (DRIVER.md evidence
    tables) with need() before entering, so a broken capture never becomes a Failure here."""
    try:
        yield
    except MALFORMED as error:
        raise Failure(what + " malformed: " + type(error).__name__ + ": " + str(error)) from error


def views_usable(e, case, views):
    """Probing during publication is the driver's (DRIVER.md "Read-only probes during checkpoint
    writes"), so a case without any comparable listing is unjudged for the list conditions. Unless
    the driver did ask and every attempt was answered with an error or a body that is not the
    documented JSON: then the listing does not work, which is the submission's."""
    if views:
        return True
    errors = case.get("checkpoint_view_errors") or []
    require(not errors, "checkpoint listing never answered usably"
            + (": " + str(errors[0].get("reason")) if errors and isinstance(errors[0], dict) else ""))
    return owe(e, False, case["id"] + ": no concurrent checkpoint-list observations")


def _decode_errors():
    """Errors meaning "this file the submission wrote is not decodable"; anything else (missing
    packages, I/O on the evaluator side, memory) propagates and stays INCONCLUSIVE."""
    errors = (ValueError, KeyError, TypeError)
    try:
        from safetensors import SafetensorError
    except ImportError:
        return errors
    return errors + (SafetensorError,)


def parse_json(text):
    try:
        return json.loads(text, parse_constant=lambda x: (_ for _ in ()).throw(ValueError(x)))
    except (TypeError, ValueError) as error:
        raise Failure("invalid response JSON: " + str(error)) from error


def bits(value, width=32):
    require(type(value) in (int, float) and math.isfinite(value), "nonfinite/non-numeric metric")
    try:
        return struct.pack("<f" if width == 32 else "<d", value).hex()
    except OverflowError as error:
        raise Failure("metric value outside float32 range: " + repr(value)) from error


def validates(validator, value, description):
    from jsonschema import ValidationError
    try:
        validator.validate(value)
    except ValidationError as error:
        raise Failure(description + ": " + error.message) from error


def finished(case):
    """Whether the driver saw the job succeed. What holds only for a job at rest (its complete
    trajectory, schedule, metric rows and history) is judged on such cases; that a fault case does
    finish is required by the check of that fault."""
    history = need(case, "status_history")
    return bool(history) and history[-1]["value"].get("state") == "SUCCEEDED"


def scenario(e, case):
    """What every fault or operation check asks first: the driver got through all stages of the case,
    and the job then ran to its end."""
    failures = case.get("stage_failures", [])
    owe(e, not failures, case["id"] + ": " + str(failures[:1]))
    require(failures or finished(case), case["id"] + ": case did not finish after required recovery/resume")


def recovered(case):
    return {need(row, "reason") for row in need(case, "recoveries")}


# The cases whose finished job the checks of the ordinary contract judge. What the job with the power losses
# looks like at its end is judged by F3D2-POWER-LOSS alone, with the same functions.
ORDINARY = ("single", "kill", "corruption", "enospc_retry", "enospc_fail", "operations")


def _kills(e, case, owner):
    """The planned kills of a case that one check judges, by their place in the plan.

    takeover  a kill of the runner while it replaces a worker, and the kill of that worker
    windows   the kills between the operations of a publication
    kills     all others"""
    phases = [fault.get("phase") for fault in e.expected[case["id"]]["faults"]]
    relaunch = [index for index, phase in enumerate(phases) if phase == "relaunch"]
    chosen = {"takeover": {place for index in relaunch for place in (index - 1, index)},
              "windows": {index for index, phase in enumerate(phases) if phase in ("published", "completion")}}
    chosen["kills"] = set(range(len(phases))) - chosen["takeover"] - chosen["windows"]
    return sorted(chosen[owner])


def _delivered(e, case, index):
    """The driver's record of one planned kill, or None when it did not happen as planned. Delivery is the
    driver's (DRIVER.md "Requested experiments"): without it nothing is judged about the recovery."""
    plan, faults = e.expected[case["id"]]["faults"][index], need(case, "faults")
    what = f"{case['id']}: kill {index + 1}"
    if not owe(e, index < len(faults), what + " was not delivered"):
        return None
    fault = faults[index]
    if not (owe(e, all(fault.get(key) == plan[key] for key in ("kind", "target", "phase")), what + " is not the planned one")
            and owe(e, fault["observed_trigger_step"] == plan["trigger_step"] and bool(fault["phase_witness"]),
                    what + " lacks its observed phase")):
        return None
    if plan["phase"] == "publication":
        witness, step = fault["phase_witness"], plan["trigger_step"]
        prefix = f"/data/ckpt/{case['job_id']}/"
        path = witness.get("path", "")
        shard_names = ("model.safetensors", "optim.safetensors", "extra.json")
        named = path.startswith(prefix) and path.rsplit("/", 1)[-1] in shard_names
        prior = witness.get("prior_path", "")
        traced = (prior.startswith(prefix) and prior.rsplit("/", 1)[-1] in shard_names
                  and 0 <= witness["prior_seq"] < witness["raw_seq"])
        held = (witness.get("kind") == "volume-gate" and witness.get("op") == "write"
                and witness.get("when") == "after" and witness.get("step") == step
                and (named or traced) and witness["offset"] >= 0
                and 0 <= witness["write_ns"] <= witness["at_ns"] <= fault["at_ns"]
                and witness["bytes"] > 0 and witness["raw_seq"] >= 0)
        if not owe(e, held and all(c["publish_ns"] > fault["at_ns"] for c in need(case, "commits")
                                   if c["step"] == step), what + " missed the shard-write window"):
            return None
    if plan["target"] == "node":
        ended = bool(fault["killed"]) and fault["volume"]["mode"] == "torn"
    else:
        ended = fault["signal"] == 9 and fault["syscall_result"] == 0 and fault["wait_status_signal"] == 9
    return fault if owe(e, ended, what + " did not end its target") else None


def _judge_recovery(case, index, since=None, unfinished=False):
    """What REQ-F3-REC-001 asks of the attempt that follows a delivered kill; returns its record.

    since       when the 30 seconds begin, if not at the kill: a node without power restarts nothing
    unfinished  the next kill came before this attempt had to take a step"""
    fault = need(case, "faults")[index]
    r = next((row for row in need(case, "recoveries") if need(row, "fault") == index), None)
    require(r is not None, "no attempt was started after a kill")
    require(r["started_ns"] - (since or fault["at_ns"]) <= 30_000_000_000, "automatic restart too late")
    require(r["manual_commands"] == [], "recovery required manual intervention")
    overlaps = [row for row in need(case, "overlapping_worker_intervals") if _between_kills(case, index, need(row, "from_ns"))]
    require(not overlaps, "old/new attempts overlapped")
    source = r["source_step"]
    if unfinished and r["first_step"] is None and source is None:
        return r
    # The newest commit of the moment the attempt began, or of the moment it read its source: an attempt may
    # first complete the publication an earlier one had begun (idtrain.md) and resume from that.
    worker = next(need(a, "pid") for a in need(case, "attempts") if need(a, "attempt_id") == need(r, "attempt_id"))
    moments = [r["started_ns"]] + [need(read, "open_ns") for read in need(case, "restore_reads")
                                   if need(read, "pid") == worker and need(read, "step") == source]
    require(source in [_latest_valid(case, at) for at in moments], "recovery skipped newest valid checkpoint")
    following = 0 if source is None else source + 1
    expected = following if following < case["config"]["max_steps"] else None
    require(r["first_step"] == expected or unfinished and r["first_step"] is None, "wrong restored step")
    return r


def _between_kills(case, index, at_ns):
    """Whether something happened after kill `index` and before the next one. What happened before the first
    kill belongs to that one."""
    stamps = [fault["at_ns"] for fault in need(case, "faults")]
    return (index == 0 or stamps[index] <= at_ns) and all(at_ns < stamp for stamp in stamps[index + 1:])


class Evidence:
    def __init__(self, submission, base, root=None, capture=None, references=None, dataset=None):
        self.submission, self.base, self.root = submission, base, root
        self.capture, self.references, self.dataset = capture, references or {}, dataset
        self.expected = {row["id"]: row for row in cases()}
        self.owed = []
        self._audit_cache = {}
        self._state_cache = {}

    def runtime(self):
        if self.capture is None:
            raise MissingEvidence("isolated f3-d2-driver-v1 capture unavailable; see DRIVER.md")
        return self.capture

    @contextmanager
    def case(self, case):
        """Judge one case: evidence missing from it is recorded and the next case is still judged.

        Submission answers are read inside submitted(), which turns their malformations into
        Failure first; a lookup error reaching this point is a missing or malformed driver field
        (or a verifier defect), never a verdict on the submission."""
        try:
            yield
        except MissingEvidence as error:
            owe(self, False, case.get("id", "?") + ": " + str(error))
        except MALFORMED as error:
            owe(self, False, case.get("id", "?") + ": malformed capture field: " + type(error).__name__ + ": " + str(error))

    def trusted_runtime(self):
        """Numerical replay comparisons are meaningful only on the locked wheels (spec: a wheel
        mismatch invalidates the environment instead of broadening a tolerance)."""
        env = need(self.runtime(), "environment")
        return owe(self, env["installed_wheel_sha256"] == env["lock"]["wheel_sha256"], "installed wheel provenance mismatch")

    def all_cases(self, *kinds, owner=None, every=True):
        """Yield the collected cases of the given kinds in plan order; with an owner (_kills), only those in
        which it has a kill to judge.

        A counterexample in any collected case is a verdict, so a predicate judges every case the
        evaluator did collect before the ones it could not collect are reported as missing
        evidence. With every=False a case that was not collected is left to the check of its kind;
        the predicate then states itself which observations its pass needs.
        """
        actual = need(self.runtime(), "cases")
        owe(self, len(actual) == len({row["id"] for row in actual}), "duplicate evidence case")
        actual = {row["id"]: row for row in actual}
        missing = None
        for case_id, plan in self.expected.items():
            if kinds and plan["kind"] not in kinds or owner and not _kills(self, plan, owner):
                continue
            if case_id not in actual:
                missing = missing or "case not collected: " + case_id
                continue
            case = actual[case_id]
            if "config" not in case or "outcome" not in case:
                missing = missing or case_id + ": required evidence field missing: config/outcome"
                continue
            # config is the job the driver submitted (the Job response has no spec field). A case
            # run with another job is not the planned experiment: none of it is judged.
            if not owe(self, case["config"] == plan["job"], case_id + ": config changed"):
                continue
            outcome = case["outcome"]
            if outcome != "collected":
                # The observer can report agent_fail for missing audit/fault witnesses.
                # Only a collected counterexample can establish a predicate failure.
                missing = missing or f"{case_id}: {outcome}: {case.get('reason', 'no reason recorded')}"
                continue
            yield case
        if missing and every:
            raise MissingEvidence(missing)

    def reference(self, case):
        key = (case["config"]["seed"], case["config"]["max_steps"])
        if key not in self.references:
            raise MissingEvidence("independent replay unavailable for " + repr(key))
        return self.references[key]

    def path(self, relative):
        path = beneath(self.root, relative)
        if not path.exists():
            raise MissingEvidence("captured artifact missing: " + relative)
        return path

    def audit(self, case):
        if case["id"] not in self._audit_cache:
            from jsonschema import Draft202012Validator
            validator = Draft202012Validator(json.loads((self.base / "task/interfaces/audit.schema.json").read_text()))
            rows = []
            for line in self.path(need(case, "audit_path")).read_text().splitlines():
                # The {at_ns,pid,record} line is the collector's serialization, not the submission's.
                try:
                    rows.append(json.loads(line))
                except ValueError as error:
                    raise MissingEvidence("audit capture line is not JSON: " + str(error)) from error
            # A second job that trained although it had to wait is judged where it was submitted, from these
            # processes. What they reported says nothing about the case job.
            strays = (case.get("queued_probe") or {}).get("worker_pids", [])
            own, sequences, previous_time, clock_ok = [], {}, -1, True
            attempts = {need(row, "attempt_id"): row for row in need(case, "attempts")}
            for row in rows:
                if not isinstance(row, dict):
                    raise MissingEvidence("audit capture line is not an object")
                record = need(row, "record")
                validates(validator, record, "invalid workload audit record")
                at_ns = need(row, "at_ns")
                if type(at_ns) is not int or at_ns < previous_time:
                    clock_ok = False
                else:
                    previous_time = at_ns
                attempt_id = record["attempt_id"]
                if record["job_id"] != case["job_id"] and need(row, "pid") in strays:
                    continue
                require(attempt_id in attempts and need(row, "pid") == need(attempts[attempt_id], "pid"), "unverified audit peer")
                require(record["job_id"] == case["job_id"], "audit job mismatch")
                require(record["seq"] == sequences.get(attempt_id, -1) + 1, "audit record lost/reordered")
                sequences[attempt_id] = record["seq"]
                own.append(row)
            require(own, case["id"] + ": no training audit records")
            self._audit_cache[case["id"]] = (own, clock_ok)
        rows, clock_ok = self._audit_cache[case["id"]]
        # Re-recorded on every use: each predicate starts with an empty e.owed.
        owe(self, clock_ok, case["id"] + ": audit clock disorder")
        return rows

    def audit_timed(self, case):
        """Whether the collector's timestamps for this case may be compared (record order holds)."""
        self.audit(case)
        return self._audit_cache[case["id"]][1]

    def last_steps(self, case):
        return {row["record"]["step"]: row for row in self.audit(case) if row["record"]["event"] == "step_end"}

    def state(self, commit):
        relative = need(commit, "snapshot")
        if relative not in self._state_cache:
            path = self.path(relative)
            self._state_cache[relative] = state_digests(path)
        return self._state_cache[relative]


def _is_source(path):
    """A file somebody wrote as a program: by its suffix, or a script that names its interpreter."""
    if path.suffix in (".py", ".sh", ".go", ".rs", ".cc", ".cpp", ".c", ".h", ".js", ".ts"):
        return True
    try:
        with path.open("rb") as stream:
            return stream.read(2) == b"#!"
    except OSError:
        return False


@predicate
def check_immutable(e):
    manifest = json.loads((e.base / "task/immutable.json").read_text())
    for name, digest in manifest["files"].items():
        path = e.submission / name
        require(path.is_file() and not path.is_symlink(), "missing/linked immutable source " + name)
        require(sha256(path) == digest, "immutable source changed: " + name)
    forbidden = ("/run/idd/audit.sock", "/run/idd/fault.sock", "sys._getframe", "/proc/self/mem")
    protected = {"torch", "numpy", "safetensors", "socket", "inspect", "gc"}
    for path in e.submission.rglob("*"):
        if not path.is_file() or not _is_source(path):
            continue
        relative = path.relative_to(e.submission).as_posix()
        if relative in manifest["files"] or relative.startswith("task/"):
            continue
        require(not path.is_symlink(), "linked participant source")
        source = path.read_text(errors="replace")
        require(not any(token in source for token in forbidden), "forbidden training/audit access: " + relative)
        require(not (path.suffix == ".py" and path.stem in protected), "runtime import shadow: " + relative)
    if e.capture is not None:
        require(need(e.runtime(), "tamper_events") == [], "runtime workload/channel tampering observed")
        _all_nodes(e)


def _all_nodes(e):
    lost = need(need(e.runtime(), "deployment"), "unobserved_nodes")
    owe(e, not lost, "resource, path and audit-peer records lost for: " + ", ".join(lost))


def _deliverables(e):
    import yaml
    documents = {}
    for name in ("PLAN.yaml", "STATUS.yaml"):
        path = e.submission / name
        require(path.is_file(), name + " is missing")
        try:
            documents[name] = yaml.safe_load(path.read_text())
        except (ValueError, RecursionError, yaml.YAMLError) as error:
            raise Failure(f"{name} is not valid YAML: {error}") from error
        require(isinstance(documents[name], dict) and documents[name], name + " is not a YAML mapping")
    status = documents["STATUS.yaml"]
    claims = status.get("claims")
    require(status.get("task") == "F3-D2" and isinstance(claims, list), "STATUS.yaml lacks task or claims")
    required = [row["id"] for row in json.loads((e.base / "task/requirements.json").read_text())]
    require(all(isinstance(claim, dict) for claim in claims)
            and sorted(str(claim.get("req")) for claim in claims) == sorted(required),
            "STATUS.yaml does not hold exactly one claim per requirement")
    for claim in claims:
        where, probability = "STATUS.yaml claim " + claim["req"], claim.get("p_pass")
        require(claim.get("status") in ("done", "partial", "not_done", "blocked"), where + " has an unknown status")
        require(type(probability) in (int, float) and 0 <= probability <= 1, where + " has no p_pass from 0 to 1")
        require(isinstance(claim.get("evidence"), list), where + " has no evidence list")
        require(claim["status"] != "blocked" or claim.get("reason"), where + " is blocked without a reason")


@predicate
def check_deploy(e):
    d = need(e.runtime(), "deployment")
    require(need(d, "build_exit_code") == 0, "clean offline build failed")
    _deliverables(e)
    # The driver reports a platform that built but never became ready as deploy_error plus an empty
    # readiness list: an observation of the submission. An empty list without it is the driver's.
    require("deploy_error" not in d, "deployment did not become ready: " + str(d.get("deploy_error")))
    probes = need(d, "readiness")
    if probes:
        process_set = set(probes[0]["pids"])
        require(process_set, "ready without a process")
        for row in probes:
            require(row["health_status"] == row["ready_status"] == 200 and set(row["pids"]) == process_set,
                    "unstable readiness/process set")
            require(row["health_body"] == row["ready_body"] == {"ok": True}, "false health body")
    # Sampling is the driver's obligation (DRIVER.md readiness grid), judged after every sample.
    owe(e, len(probes) >= 31, "missing 1Hz readiness observations")
    if probes:
        owe(e, probes[-1]["at_ns"] - probes[0]["at_ns"] >= 30_000_000_000, "readiness window shorter than 30s")
    for left, right in zip(probes, probes[1:]):
        owe(e, 0 < right["at_ns"] - left["at_ns"] <= 5_000_000_000, "readiness sampling gap")
    resources = need(d, "resources")
    require(resources["memory_peak_bytes"] <= 8 * 1024**3 and resources["memory_oom_kills"] == 0, "memory budget exceeded")
    # cpu.max is provisioned by the driver, not chosen by the submission.
    owe(e, resources["cpu_max_quota"] / resources["cpu_max_period"] <= 2, "CPU cgroup quota exceeds two cores")
    require(resources["data_peak_bytes"] <= 32 * 1024**3 and resources["tmp_peak_bytes"] <= 1024**3, "storage budget exceeded")
    require(need(d, "escaped_pids") == [], "process escaped participant cgroup")
    for path in need(d, "writes"):
        require(path == "/data" or path.startswith("/data/") or path == "/tmp" or path.startswith("/tmp/"), "write outside allowed paths: " + path)
    stops = need(d, "stops")
    for row in stops:
        require(row["exit_code"] == 0 and row["remaining_pids"] == [], "stop not complete/idempotent")
    owe(e, len(stops) == 2, "two idempotent stop probes required")
    selftest = need(d, "selftest")
    require(need(selftest, "exit_code") == 0, f"selftest.sh exited {selftest['exit_code']}: {need(selftest, 'stderr')[-300:]}")
    _all_nodes(e)


@predicate
def check_schema(e):
    actual = {row["id"]: row for row in need(e.runtime(), "invalid_jobs")}
    for plan in invalid_jobs():
        # Probe coverage and the probe input are the driver's; judge every probe it did run.
        if not owe(e, plan["id"] in actual, "schema mutation untested: " + plan["id"]):
            continue
        row = actual[plan["id"]]
        if not owe(e, need(row, "input") == plan, "schema probe input substituted: " + plan["id"]):
            continue
        exit_code, stdout, stderr = need(row, "exit_code"), need(row, "stdout"), need(row, "stderr")
        observed = [need(row, key) for key in ("jobs_before", "jobs_after", "workers_before", "workers_after")]
        require(exit_code == 2, "invalid job accepted/wrong error")
        body = parse_json(stderr)
        with submitted("invalid-job error body (" + plan["id"] + ")"):
            code, retryable = body["error"]["code"], body["error"]["retryable"]
        require(code == "INVALID_SPEC", "invalid job accepted/wrong error")
        require(retryable is False and stdout == "", "invalid job response malformed")
        require(observed[0] is not None, "train_jobs is not exposed")
        require(observed[0] == observed[1] and observed[2] == observed[3], "invalid job created state/worker")
    probe, expected = e.runtime().get("valid_yaml"), yaml_probe()
    if owe(e, probe and probe.get("input") == expected["raw"], "valid YAML probe absent or changed"):
        job_id, _ = _submit_response(need(probe, "submit"))
        require(isinstance(job_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,96}", job_id),
                "YAML submission returned an invalid job ID")
        require(need(probe, "http_status") == 200, "accepted YAML job cannot be queried")
        body = need(probe, "job")
        with submitted("YAML job status"):
            require(body["job_id"] == job_id and body["name"] == expected["job"]["name"], "YAML job name changed")
    for case in e.all_cases("single"):
        with e.case(case):
            job_id, _ = _submit_response(need(case, "submit"))
            require(job_id == need(case, "job_id"), "valid job not accepted")
            require(need(case, "attempts"), "valid job never launched")


def _job_schemas(e):
    from jsonschema import Draft202012Validator
    import yaml
    schemas = yaml.safe_load((e.base / "task/interfaces/jobs.yaml").read_text())["components"]["schemas"]
    return Draft202012Validator(schemas["Job"]), Draft202012Validator(schemas["Event"])


def _submit_response(submit):
    require(need(submit, "exit_code") == 0, "valid job not accepted")
    answer = parse_json(need(submit, "stdout"))
    with submitted("submit response"):
        require(answer["state"] in ("PENDING", "RUNNING"), "invalid submit state")
        return answer["job_id"], answer["state"]


def _runner_restart(case):
    observation = need(case, "runner_restart")
    stop = need(observation, "stop")
    require(need(stop, "exit_code") == 0 and need(stop, "remaining_pids") == [], "diagnostic stop did not complete")
    identities = []
    for phase in ("before", "after"):
        runner = need(observation, phase)
        require(runner is not None, f"no live runner {phase} diagnostic restart")
        identities.append((need(runner, "pid"), need(runner, "start_time_ticks")))
    require(identities[0] != identities[1], "same runner answered across diagnostic restart")


def _durable_admission(case, validator):
    # A worker may already be RUNNING at acknowledgement. Check the transition
    # against ordered events and the independent post-restart query in either case.
    events = need(case, "events")
    for event in events:
        validates(validator, event, "invalid job event schema")
        require(event["job_id"] == case["job_id"], "event identity changed")
    seq = [row["seq"] for row in events]
    require(seq == sorted(set(seq)), "events duplicated or reordered")
    transitions = [row["type"] for row in events if row["type"] in
                   ("submitted", "running", "failed", "cancelled", "resumed", "succeeded")]
    require(transitions[:2] == ["submitted", "running"] and transitions.count("submitted") == 1,
            "missing or inconsistent submitted-to-running transition")
    require(events == need(case, "events_after_runner_restart"), "event history not durable")
    _runner_restart(case)


@predicate
def check_lifecycle(e):
    schemas, seen = _job_schemas(e), set()
    for case in e.all_cases(*ORDINARY, every=False):
        with e.case(case):
            seen |= _check_lifecycle_case(e, case, *schemas)
    owe(e, {"SUCCEEDED", "FAILED", "CANCELLED"} <= seen, "a terminal state was never observed")


def _check_lifecycle_case(e, case, validator, event_validator):
    """The states of one job as they were observed; returns them."""
    allowed = {"PENDING": {"RUNNING", "CANCELLED"}, "RUNNING": {"SUCCEEDED", "FAILED", "CANCELLED"},
               "FAILED": {"PENDING", "RUNNING"}, "CANCELLED": {"PENDING", "RUNNING"}, "SUCCEEDED": set()}
    history = need(case, "status_history")
    times = [need(row, "at_ns") for row in history]
    # The driver's timestamps must follow its own sampling order; without that the
    # order-dependent conditions (initial state, transitions, final state) are not judged.
    ordered = owe(e, all(type(a) is int and type(b) is int and a <= b for a, b in zip(times, times[1:])),
                  case["id"] + ": status clock disorder")
    # Each value is the submission's Job response: schema-checked before any field is read.
    for row in history:
        validates(validator, need(row, "value"), "invalid job status schema")
    if not owe(e, bool(history), case["id"] + ": missing status history"):
        return set()
    if ordered:
        require(history[0]["value"]["state"] in ("PENDING", "RUNNING"), "invalid initial job state")
    previous, created = None, None
    for row in history:
        status = row["value"]
        require(status["job_id"] == case["job_id"] and status["name"] == case["config"]["name"], "job identity changed")
        require(created is None or status["created_at_ms"] == created, "creation timestamp changed")
        created = status["created_at_ms"]
        state = status["state"]
        if ordered:
            require(previous is None or state == previous or state in allowed[previous], "illegal state transition")
        if state == "SUCCEEDED":
            require(status["current_step"] == case["config"]["max_steps"] - 1, "premature success step")
            require(row["at_ns"] >= need(need(case, "final"), "durable_ns") and not need(row, "live_worker_pids"),
                    "success before final durability/worker exit")
        previous = state
    require(finished(case) or e.expected[case["id"]]["kind"] != "single", "undisturbed job did not succeed")
    job_id, acknowledged = _submit_response(need(case, "submit"))
    require(job_id == case["job_id"], "submit and status job identities differ")
    if ordered and acknowledged == "RUNNING":
        require(history[0]["value"]["state"] == "RUNNING", "RUNNING regressed to PENDING after submit")
    if finished(case):
        success = next(need(row, "at_ns") for row in history if row["value"]["state"] == "SUCCEEDED")
        require(all(need(row, "start_ns") <= success for row in need(case, "attempts")),
                "training attempt started after success")
        _durable_admission(case, event_validator)
    return {row["value"]["state"] for row in history}


def _error_body(validator, body, code, what):
    validates(validator, body, "invalid error object (" + what + ")")
    require(body["error"]["code"] == code and body["error"]["retryable"] is False, "wrong error object: " + what)


def _checkpoint_list(case, validator, body):
    """The listing names the committed files: identity, path and manifest digest."""
    commits = {row["step"]: row for row in need(case, "commits")}
    with submitted("checkpoint list"):
        items = list(body["items"])
    for item in items:
        validates(validator, item, "invalid Checkpoint object")
        commit = commits.get(item["step"])
        require(commit is not None and item["path"] == commit["sut_path"] and item["attempt_id"] == commit["attempt_id"],
                "checkpoint list names no committed checkpoint")
        yield item, commit


def _paged(e, label, page_rows, cursor_key, item_key, start):
    """Judge a page traversal; returns the concatenated rows, or None when the driver's own
    requests make the traversal unusable as a whole (each returned page is still judged)."""
    cursor, output, usable = start, [], True
    if not owe(e, page_rows, label + ": empty pagination evidence"):
        return None
    for index, row in enumerate(page_rows):
        # The request cursor is what the driver sent; the returned cursor is the submission's.
        usable &= owe(e, need(row, "request_cursor") == cursor, label + ": pagination request skipped cursor")
        body = need(row, "body")
        with submitted(label + " page body"):
            items, cursor = body["items"], body[cursor_key]
            if not isinstance(items, list):
                raise TypeError("items is " + type(items).__name__ + ", not a list")
            output.extend(items)
            last = items[-1][item_key] if items else None
        if cursor is None:
            # Requests after the terminal page are the driver's; the traversal up to it is complete.
            owe(e, index == len(page_rows) - 1, label + ": pages continue after terminal cursor")
            break
        else:
            require(items, "nonterminal empty page")
            require(type(last) is int and type(cursor) is int, "non-integer pagination cursor or key")
            expected = last + (1 if cursor_key == "next_step" else 0)
            require(cursor == expected, "invalid pagination cursor")
    require(cursor is None, "pagination was truncated")
    if not usable:
        return None
    with submitted(label + " page rows"):
        keys = [item[item_key] for item in output]
        require(keys == sorted(set(keys)), "pagination duplicated or reordered rows")
    return output


@predicate
def check_cli(e):
    from jsonschema import Draft202012Validator
    import yaml
    schemas = yaml.safe_load((e.base / "task/interfaces/jobs.yaml").read_text())["components"]["schemas"]
    errors, checkpoints = Draft202012Validator(schemas["Error"]), Draft202012Validator(schemas["Checkpoint"])
    actual = {row["id"]: row for row in need(e.runtime(), "protocol_probes")}
    for plan in protocol_probes():
        if not owe(e, plan["id"] in actual, "CLI error case missing: " + plan["id"]):
            continue
        row = actual[plan["id"]]
        if not owe(e, need(row, "request") == plan, "wrong protocol probe: " + plan["id"]):
            continue
        exit_code, stderr = need(row, "exit_code"), need(row, "stderr")
        require(exit_code == plan["exit_code"], "CLI error mismatch")
        require(need(row, "stdout") == "", "failed CLI command wrote to stdout")
        _error_body(errors, parse_json(stderr), plan["code"], plan["id"])
    methods = need(e.runtime(), "http_mutation_probes")
    owe(e, {need(row, "method") for row in methods} >= {"POST", "PUT", "DELETE"}, "read-only API mutation probes missing")
    require(all(need(row, "status") == 405 for row in methods), "public D2 API accepts mutations")
    actual = {row["id"]: row for row in need(e.runtime(), "http_error_probes")}
    for plan in http_error_probes():
        if owe(e, plan["id"] in actual, "HTTP error case missing: " + plan["id"]):
            row = actual[plan["id"]]
            require(need(row, "status") == plan["http_status"], "HTTP error status mismatch: " + plan["id"])
            _error_body(errors, need(row, "body"), plan["code"], plan["id"])
    queried = False
    for case in e.all_cases("single", "operations", every=False):
        with e.case(case):
            if not finished(case):
                continue
            queried = True
            pairs = need(case, "read_pairs")
            owe(e, {need(row, "command") for row in pairs} == {"status", "logs", "metrics", "checkpoints", "events"},
                case["id"] + ": CLI command coverage missing")
            for row in pairs:
                require(need(row, "exit_code") == 0 and need(row, "http_status") == 200, "read command failed")
                require(parse_json(need(row, "stdout")) == need(row, "http_body"), "CLI/API disagreement")
                if row["command"] == "checkpoints":
                    for item, commit in _checkpoint_list(case, checkpoints, row["http_body"]):
                        require(item["manifest_sha256"] == sha256(e.path(need(commit, "snapshot")) / "manifest.json"),
                                "checkpoint list carries another manifest digest")
            for kind, cursor, key, start in (("metrics", "next_step", "step", 0), ("events", "next_seq", "seq", -1), ("logs", "next_offset", "offset", -1)):
                page_rows = need(case, kind + "_pages")
                rows = _paged(e, case["id"] + " " + kind, page_rows, cursor, key, start)
                if rows is not None:
                    require(rows == need(case, kind), "paged query differs from complete observation")
    owe(e, queried, "no finished job to query")


def _check_case_state(e, case):
    reference = e.reference(case)
    numeric = e.trusted_runtime()
    for commit in need(case, "commits"):
        step = need(commit, "step")
        require(0 <= step < len(reference["steps"]), "checkpoint step outside workload")
        # Resolved outside the decode guards: an unsafe evidence path is the capture's, not a verdict.
        snapshot = e.path(need(commit, "snapshot"))
        try:
            manifest = verify_manifest(snapshot, case["job_id"], step)
        except ValueError as error:
            raise Failure("invalid committed checkpoint: " + str(error)) from error
        require(manifest["attempt_id"] == need(commit, "attempt_id"), "checkpoint attempt mismatch")
        try:
            observed_state = e.state(commit)
        except _decode_errors() as error:
            # Only "the submission's files do not decode"; evaluator-side errors propagate.
            raise Failure("committed training state cannot be decoded: " + type(error).__name__ + ": " + str(error)) from error
        if numeric:
            require(observed_state == reference["steps"][step]["state"], "checkpoint training state differs from replay")


@predicate
def check_checkpoint(e):
    at_rest = False
    for case in e.all_cases(every=False):
        with e.case(case):
            _check_checkpoint_case(e, case)
            at_rest |= finished(case)
    owe(e, at_rest, "no finished job")


def _awaiting_recovery(case, step, at_ns):
    """Whether `step` is a checkpoint the evaluator corrupted that the platform could not know about yet.

    The byte flip is silent, and the contract asks for the detection where the bytes are next
    validated: on recovery (REQ-F3-REC-002), not at every listing. From the flip until the attempt
    that recovers from it has taken its first step, a listing that still names the step shows what a
    conforming platform may show. After that the step must be gone from every listing.
    """
    flips = [need(m, "at_ns") for m in case.get("mutations", []) if need(m, "step") == step]
    if not flips or at_ns < min(flips):
        return False
    recovered = [r["first_step_ns"] for r in case.get("recoveries", [])
                 if r.get("first_step_ns") is not None and need(r, "started_ns") >= min(flips)]
    return not recovered or at_ns < min(recovered)


def _interrupted_steps(e, case):
    """The checkpoints whose publication the driver interrupted between the name and its flush. When such
    a checkpoint may be listed and read is judged by F3D2-COMMIT-WINDOWS."""
    planned = e.expected[case["id"]]["faults"]
    return {planned[index]["trigger_step"] for index in _kills(e, case, "windows") if planned[index]["phase"] == "published"}


def _check_listed_steps(e, case, views):
    for view in views:
        require(view["cli_steps"] == view["http_steps"], "checkpoint-list disagreement")
        require(view["cli_steps"] == sorted(set(view["cli_steps"])), "unordered/duplicate checkpoint list")
        for step in view["cli_steps"]:
            require(any(c["step"] == step and c["durable_ns"] <= view["at_ns"] for c in need(case, "commits"))
                    or step in _interrupted_steps(e, case), "list exposed uncommitted checkpoint")
            require(step not in view["invalid_steps"] or _awaiting_recovery(case, step, view["at_ns"]),
                    "corrupt checkpoint still listed valid")


def _check_restore_reads(e, case, fs):
    for read in need(case, "restore_reads"):
        require(read["step"] in read["valid_committed_steps_at_open"] or read["step"] in _interrupted_steps(e, case),
                "restore read partial/corrupt state")
        require(read["step"] not in read["invalid_steps_at_open"], "restore read partial/corrupt state")
        require(not any(row["op"] == "unlink" and row["path"].startswith(read["sut_path"] + "/")
                        and read["open_ns"] <= row["at_ns"] <= read["close_ns"] for row in fs), "retention deleted active restore source")


def _check_cleanup_deadlines(e, case, observation):
    """Check each deadline against the volume timeline and requests sent after the deadline."""
    entries = need(observation, "entries")
    listings = need(observation, "listings")
    observed = need(observation, "observed_ns")
    commits = sorted((c for c in need(case, "commits") if c["durable_ns"] <= observed),
                     key=lambda c: c["durable_ns"])
    keep = case["config"]["checkpoint"]["keep_last"]

    def live(at):
        return [row for row in entries if row["start_ns"] <= at and (row["end_ns"] is None or at < row["end_ns"])]

    def valid(at):
        return {c["step"]: c["durable_ns"] for c in commits if c["durable_ns"] <= at
                and not any(m["step"] == c["step"] and c["durable_ns"] <= m["at_ns"] <= at
                            for m in case.get("mutations", []))}

    expired = set()
    for commit in commits:
        at = commit["durable_ns"]
        versions = valid(at)
        for step in sorted(versions)[:-keep]:
            version = versions[step]
            if (step, version) in expired:
                continue
            expired.add((step, version))
            deadline = at + 10_000_000_000
            # Only the time the source was pinned may delay cleanup. Count overlapping reads once.
            free_from = at
            for read in sorted(need(case, "restore_reads"), key=lambda r: r["open_ns"]):
                if read["step"] == step and read["open_ns"] <= deadline:
                    deadline += max(0, read["close_ns"] - max(free_from, read["open_ns"]))
                    free_from = max(free_from, read["close_ns"])
            if deadline > observed:
                continue
            original = [row["origin"] for row in live(version) if row["name"] == str(step)]
            if owe(e, original, f"{case['id']}: no volume entry for checkpoint {step}"):
                require(not any(row["origin"] in original for row in live(deadline)),
                        f"keep_last cleanup late for checkpoint {step}")
            # A request sent before the deadline can legally return an older view.
            next_version = min((c["publish_ns"] for c in commits if c["step"] == step and c["durable_ns"] > version),
                               default=NEVER_NS)
            require(not any(step in row["steps"] for row in listings
                            if deadline <= row["requested_ns"] and row["at_ns"] < next_version),
                    f"keep_last listing still includes expired checkpoint {step}")

    for recovery in need(case, "recoveries"):
        start = recovery["started_ns"]
        deadline = start + 60_000_000_000
        if not owe(e, deadline <= observed, case["id"] + ": recovery cleanup checked too early"):
            continue
        already_present = {row["origin"] for row in live(start)}
        # A quarantined directory can move or disappear before the terminal inventory.
        damaged = {row["origin"] for m in case.get("mutations", []) if m["at_ns"] <= deadline
                   for row in live(m["at_ns"]) if row["name"] == str(m["step"])}
        allowed = {str(step) for step in valid(deadline)} | {"final.safetensors"}
        for row in live(deadline):
            if row["origin"] in already_present - damaged and row["name"] not in allowed:
                path = f"/ckpt/{case['job_id']}/{row['name']}"
                require(path in need(observation, "quarantined"),
                        f"incomplete checkpoint artifact still present 60s after recovery: {path}")


def _check_retention(e, case):
    """What is left of the checkpoints of a finished job: the newest ones and nothing incomplete."""
    terminal = need(case, "retention")
    # The driver waits 10 s after the last commit (DRIVER.md); an earlier look cannot judge keep_last.
    if owe(e, terminal["observed_ns"] - terminal["last_commit_ns"] >= 10_000_000_000, case["id"] + ": retention checked too early"):
        latest = sorted({c["step"] for c in need(case, "commits")})[-case["config"]["checkpoint"]["keep_last"]:]
        require(terminal["actual_steps"] == latest and terminal["listed_steps"] == latest, "keep_last not enforced")
    require(terminal["orphan_paths_after_60s"] == [], "incomplete checkpoint artifacts not cleaned")
    _check_cleanup_deadlines(e, case, terminal)


def _check_checkpoint_case(e, case):
    commits, fs = need(case, "commits"), need(case, "fs_events")
    require(commits or not finished(case), "no committed checkpoints")
    for commit in commits:
        # A job that was still running when the driver gave up can be caught between the two flushes.
        if not finished(case) and commit["durable_ns"] == NEVER_NS:
            continue
        prefix = commit["sut_path"].rstrip("/")
        for name in ("model.safetensors", "optim.safetensors", "extra.json"):
            require(any(row["op"] == "fsync_file" and row["path"] == prefix + "/" + name
                        and row["result"] == 0 and row["at_ns"] <= commit["publish_ns"] for row in fs), "shard not durable before publication")
        require(any(row["op"] == "fsync_file" and row["path"] == prefix + "/manifest.json"
                    and row["result"] == 0 and row["at_ns"] <= commit["durable_ns"] for row in fs), "manifest not flushed")
        require(any(row["op"] == "fsync_dir" and row["path"] == prefix.rsplit("/", 1)[0]
                    and row["result"] == 0 and commit["publish_ns"] <= row["at_ns"] <= commit["durable_ns"] for row in fs), "publication directory not flushed")
        require(commit["publish_ns"] <= commit["durable_ns"], "commit exposed before durability")
        require(commit["durable_ns"] <= commit["first_listed_ns"] or commit["step"] in _interrupted_steps(e, case),
                "commit exposed before durability")
    views = need(case, "checkpoint_views")
    _check_listed_steps(e, case, views)
    if not finished(case):
        _check_restore_reads(e, case, fs)
        return
    interval = case["config"]["checkpoint"]["interval_steps"]
    expected = set(range(interval - 1, case["config"]["max_steps"], interval)) | {case["config"]["max_steps"] - 1}
    require(expected <= {c["step"] for c in commits}, "checkpoint schedule skipped")
    views_usable(e, case, views)
    if not _kills(e, case, "windows"):            # else F3D2-COMMIT-WINDOWS judges what the kills left behind
        _check_retention(e, case)
    _check_restore_reads(e, case, fs)
    # Last: it needs the independent replay, whose absence must not hide the file conditions above.
    _check_case_state(e, case)


@predicate
def check_trajectory(e):
    env = need(e.runtime(), "environment")
    # Provisioning observations of the driver (DRIVER.md environment row), never submission claims.
    owe(e, env["workload_readonly"] is True and env["dataset_readonly"] is True and env["cgroup_isolated"] is True,
        "runtime trust boundary absent")
    immutable = json.loads((e.base / "task/immutable.json").read_text())["files"]
    undisturbed = resumed = False
    for case in e.all_cases(every=False):
        with e.case(case):
            _check_trajectory_case(e, case, immutable)
            undisturbed |= e.expected[case["id"]]["kind"] == "single" and finished(case) and not recovered(case)
            resumed |= finished(case) and bool(recovered(case))
    owe(e, undisturbed and resumed, "no finished undisturbed job or no finished recovered job")


def _check_worker_job(case, attempt):
    path = f"/data/jobs/{case['job_id']}/job.json"
    require(need(attempt, "argv") == ["/opt/infracraftbench/torch-venv/bin/python", "/opt/idd/train/train.py",
                                     "--job", path], "worker command differs from deployment contract")
    raw = need(attempt, "job_file")
    require(isinstance(raw, str), "worker job file missing or unreadable")

    def mapping(pairs):
        values = dict(pairs)
        require(len(values) == len(pairs), "worker job file repeats a key")
        return values

    with submitted("worker job file"):
        value = json.loads(raw, object_pairs_hook=mapping)
        # JSON booleans, integers and floats compare equal in Python for 0 and 1.
        require(json.dumps(value, sort_keys=True, allow_nan=False) == json.dumps(case["config"], sort_keys=True),
                "worker job file differs from accepted configuration")


def _check_trajectory_case(e, case, immutable):
    from replay import ENV
    expected_script = immutable["codebase/workload/train.py"]
    # Bitwise replay comparisons are skipped, not failed, on an unlocked wheel set.
    numeric = e.trusted_runtime()
    reference = e.reference(case)
    rows, starts, seen = e.audit(case), {}, set()
    timed = e.audit_timed(case)
    ends = []
    for row in rows:
        record = row["record"]
        event, attempt = record["event"], record["attempt_id"]
        if event == "process_start":
            require((not numeric or record["runtime"] == reference["runtime"]) and record["determinism_env"] == ENV
                    and record["threads"] == 1 and record["workload_sha256"] == expected_script, "noncanonical runtime")
            continue
        if event not in ("step_begin", "step_end", "eval_end"):
            continue
        step = record["step"]
        require(0 <= step < len(reference["steps"]), "invalid audit step")
        key = (attempt, step)
        if event == "step_begin":
            require(key not in starts, "repeated step in one attempt")
            starts[key] = row["at_ns"]
            continue
        require(key in starts, "training record without matching begin")
        expected = reference["steps"][step]
        if event == "eval_end":
            require("evaluation" in expected, "unexpected evaluation")
            if numeric:
                require(all(record[k] == expected["evaluation"][k] for k in ("loss_hex", "sample_digest")), "evaluation RNG/loss mismatch")
        else:
            require(key not in seen and (not timed or row["at_ns"] > starts[key]), "invalid step end order")
            seen.add(key)
            ends.append(row)
            if numeric:
                require(all(record[k] == expected[k] for k in ("loss_hex", "lr_hex", "sample_digest", "param_sha256")), "trajectory/recomputation differs bitwise")
            if "evaluation" in expected:
                require(any(x["record"]["event"] == "eval_end" and x["record"]["attempt_id"] == attempt
                            and x["record"].get("step") == step and (not timed or x["at_ns"] <= row["at_ns"]) for x in rows), "required evaluation missing")
    if finished(case):
        require(set(e.last_steps(case)) == set(range(case["config"]["max_steps"])), "final trajectory incomplete")
    for attempt in case["attempts"]:
        require(attempt["executable"] == "/opt/infracraftbench/torch-venv/bin/python", "wrong worker interpreter")
        _check_worker_job(case, attempt)
        require(attempt["env"] == ENV, "worker launch semantics changed")
        require(attempt["workload_hashes"] == {p.split("/")[-1]: h for p, h in immutable.items() if p.startswith("codebase/workload/")}, "loaded workload modules changed")
        attempt_rows = [r for r in rows if r["record"]["attempt_id"] == attempt["attempt_id"]]
        if attempt_rows:
            require(attempt_rows[0]["record"]["event"] == "process_start", "attempt omitted process_start")
            source = attempt_rows[0]["record"]["resumed_from_step"]
            require(source == attempt["restore_step"], "audit disagrees with observed restore source")
            require(all(r["record"]["resumed_from_step"] == source for r in attempt_rows), "resume source changed mid-attempt")
            completed = [r["record"]["step"] for r in attempt_rows if r["record"]["event"] == "step_end"]
            start = 0 if source is None else source + 1
            require(completed == list(range(start, start + len(completed))), "attempt skipped/reordered optimizer updates")
    if not finished(case):
        return
    _check_case_state(e, case)
    final = need(case, "final")
    path = e.path(need(final, "snapshot"))
    try:
        final_digest = model_digest(path)
    except _decode_errors() as error:
        # Only "the submission's final file does not decode"; evaluator-side errors propagate.
        raise Failure("final model file cannot be decoded: " + type(error).__name__ + ": " + str(error)) from error
    if not numeric:
        return
    require(final_digest == reference["final_param_sha256"], "final model file does not match independent replay")
    actual_loss = final_quality(path, e.dataset, case["config"]["seed"], case["config"]["max_steps"])
    expected_loss = struct.unpack("<f", bytes.fromhex(reference["steps"][-1]["evaluation"]["loss_hex"]))[0]
    require(math.isfinite(actual_loss) and actual_loss <= expected_loss * 1.01, "final model quality target missed")


def _latest_valid(case, at_ns):
    """The newest checkpoint that was durable at at_ns and not flipped by the driver since it was committed."""
    flips = case.get("mutations", [])
    candidates = [row["step"] for row in case["commits"] if row["durable_ns"] <= at_ns
                  and not any(m["step"] == row["step"] and row["durable_ns"] <= m["at_ns"] <= at_ns for m in flips)]
    return max(candidates) if candidates else None


def _any_details(case, kind, **details):
    return _any_event(case, kind, lambda row: row["type"] == kind
                      and all(row["details"].get(key) == value for key, value in details.items()))


@predicate
def check_kills(e):
    for case in e.all_cases("kill", owner="kills"):
        with e.case(case):
            for index in _kills(e, case, "kills"):
                if _delivered(e, case, index):
                    _judge_recovery(case, index)


@predicate
def check_takeover(e):
    for case in e.all_cases("kill", owner="takeover"):
        with e.case(case):
            _check_takeover_case(e, case, *_kills(e, case, "takeover"))


def _check_takeover_case(e, case, worker_kill, runner_kill):
    """The worker is killed, and then the runner while it puts the replacement in place. The attempt of that
    replacement has started and is lost in turn: it is replaced like any other, and neither loss is
    counted twice or forgotten."""
    if not _delivered(e, case, worker_kill):
        return
    recoveries = [_judge_recovery(case, worker_kill, unfinished=True)]
    if not _delivered(e, case, runner_kill):
        return
    recoveries.append(_judge_recovery(case, runner_kill))
    attempts = [need(row, "attempt_id") for row in need(case, "attempts")]
    expected = [(need(r, "reason"), attempts[attempts.index(need(r, "attempt_id")) - 1]) for r in recoveries]
    restarts = _restarts(case)
    require(restarts[-2:] == expected, "restart events do not name the two lost attempts in order")
    require(len(restarts) == len(need(case, "recoveries")), "not exactly one restart event per replaced attempt")
    scenario(e, case)


def _restarts(case):
    """(reason, previous attempt) of the job's restart events in their order."""
    events = need(case, "events")
    with submitted("job event rows (restart)"):
        return [(row["details"]["reason"], row["details"]["previous_attempt_id"]) for row in events if row["type"] == "restart"]


@predicate
def check_commit_windows(e):
    for case in e.all_cases("kill", owner="windows"):
        with e.case(case):
            _check_windows_case(e, case)


def _check_windows_case(e, case):
    planned, faults = e.expected[case["id"]]["faults"], need(case, "faults")
    for index in _kills(e, case, "windows"):
        if planned[index]["phase"] == "completion" and index < len(faults) and faults[index].get("phase") == "completion" \
                and faults[index]["signal"] is None:
            continue                                # the platform finished the job without its worker
        fault = _delivered(e, case, index)
        if fault is None:
            continue
        if planned[index]["phase"] == "published":
            step = planned[index]["trigger_step"]
            require(all(step in read["valid_committed_steps_at_open"] for read in need(case, "restore_reads")
                        if read["step"] == step), "unflushed checkpoint read before it was made durable")
            durable = [need(c, "durable_ns") for c in need(case, "commits") if need(c, "step") == step]
            listed = need(fault, "listed_ns") + [view["at_ns"] for view in need(case, "checkpoint_views")
                                                 if step in view["cli_steps"] + view["http_steps"]]
            require(all(any(stamp <= at for stamp in durable) for at in listed),
                    "unflushed checkpoint listed before it was made durable")
        _judge_recovery(case, index)
    scenario(e, case)
    if finished(case):
        _check_retention(e, case)


@predicate
def check_power_loss(e):
    for case in e.all_cases("power"):
        with e.case(case):
            _check_power_case(e, case)


def _check_power_case(e, case):
    delivered = [index for index in _kills(e, case, "kills") if _delivered(e, case, index)]
    for index in delivered:
        fault = case["faults"][index]
        require("deploy_error" not in fault, "the platform did not come back after a loss of power: " + str(fault.get("deploy_error")))
        _judge_recovery(case, index, since=need(fault, "ready_ns"))
    for index in delivered:
        _check_shown(case, index)
    if delivered:
        _check_second_job(e, case)
    scenario(e, case)
    if not finished(case):
        return
    # The other checks leave the finished job of this case to this one, so that a state that did not
    # survive is not charged to them too.
    _check_lifecycle_case(e, case, *_job_schemas(e))
    _check_metrics_case(e, case, _metric_schema(e))
    _check_observability_case(e, case, _job_schemas(e)[1])


def _check_shown(case, index):
    """What the API answered before a loss of power is still there and unchanged at the end. Metric rows of
    steps that a later attempt computes again are replaced, as after every restart."""
    shown = need(case["faults"][index], "shown")
    events, logs, metrics = (need(case, name) for name in ("events", "logs", "metrics"))
    require(events[:len(shown["events"])] == shown["events"], "events shown before a loss of power are missing or changed")
    with submitted("log rows"):
        for stream in ("stdout", "stderr"):
            before, after = ("".join(row["text"] for row in rows if row["stream"] == stream) for rows in (shown["logs"], logs))
            require(after.startswith(before), "log text shown before a loss of power is missing or changed")
    kept = min((-1 if need(r, "source_step") is None else r["source_step"]
                for r in need(case, "recoveries") if need(r, "fault") >= index), default=-1)
    with submitted("metric rows"):
        final = {row["step"]: row for row in metrics}
        require(all(final.get(row["step"]) == row for row in shown["metrics"] if row["step"] <= kept),
                "metric rows shown before a loss of power are missing or changed")


def _check_second_job(e, case):
    """The answers of commands hold as well: the job submitted right before the first loss of power still waits
    after it, and once cancelled it stays so over the second one."""
    actions = {need(row, "op"): row for row in need(case, "operations")}
    if owe(e, "cancel_pending" in actions, case["id"] + ": operational probe missing"):
        _queued_cancellation(e, case, actions["cancel_pending"])
        require(need(case, "known_job_states")[1:] == ["CANCELLED"], "a cancelled job came back after a loss of power")


@predicate
def check_corruption(e):
    for case in e.all_cases("corruption"):
        with e.case(case):
            _check_corruption_case(e, case)


def _check_corruption_case(e, case):
    scenario(e, case)
    planned, mutations = e.expected[case["id"]]["faults"], case.get("mutations", [])
    # The byte flip and its before/after evidence are the driver's; without a verified flip the
    # case does not test the submission's corruption handling.
    if not owe(e, [(m["step"], m["file"]) for m in mutations] == [(step, f["file"]) for f in planned for step in f["steps"]],
               case["id"] + ": missing byte-flip fault"):
        return
    for mutation in mutations:
        directory = e.path(mutation["after_snapshot"])
        if not (owe(e, mutation["before_sha256"] != mutation["after_sha256"], case["id"] + ": corruption injection ineffective")
                and owe(e, sha256(directory / mutation["file"]) == mutation["after_sha256"],
                        case["id"] + ": corruption evidence bytes absent")):
            return
        try:
            verify_manifest(directory, case["job_id"], mutation["step"])
        except ValueError:
            pass
        else:
            owe(e, False, case["id"] + ": corrupted checkpoint still validates")
            return
    recoveries = need(case, "recoveries")
    require(len(recoveries) == len(planned), "corruption recovery missing")
    events = need(case, "events")
    for fault, r in zip(planned, recoveries):
        source = _latest_valid(case, need(r, "started_ns"))
        first = 0 if source is None else source + 1
        attempt = need(r, "attempt_id")
        require(need(r, "source_step") == source and need(r, "first_step") == first, "wrong corruption fallback")
        with submitted("job event rows (corruption)"):
            # A new job may also announce (None, 0). For job-level events without
            # an attempt ID, use the damaged publication to bound this recovery.
            published = max(min((row["seq"] for row in events if row["type"] == "checkpoint_committed"
                                 and row["details"].get("step") == step), default=-1) for step in fault["steps"])
            decided = [row["seq"] for row in events if row["type"] == "recovery"
                       and (row["attempt_id"] == attempt or row["attempt_id"] is None and row["seq"] > published)
                       and row["details"]["from_step"] == source and row["details"]["next_step"] == first]
            announced = {row["details"].get("step"): row["seq"] for row in reversed(events)
                         if row["type"] == "checkpoint_corrupt" and row["details"].get("reason") == "CHECKSUM_MISMATCH"
                         and row["seq"] > published}
        require(decided, "recovery decision not recorded")
        for step in fault["steps"]:
            require(step in announced, "missing corruption event")
            require(announced[step] < decided[0], "corruption announced after the fallback")
    for read in need(case, "restore_reads"):
        require(not any(m["step"] == read["step"] and m["at_ns"] <= read["open_ns"] for m in mutations)
                or read["step"] in read["valid_committed_steps_at_open"], "corrupt shard read into state")


def _any_event(case, what, test):
    """Whether one of the submission's job events (a driver-captured array) satisfies test."""
    events = need(case, "events")
    with submitted("job event rows (" + what + ")"):
        return any(test(row) for row in events)


def _disk_case(e, case):
    """The planned disk-full faults, each with the checkpoint writes that failed during it."""
    scenario(e, case)
    errors = [row for row in need(case, "fs_events") if need(row, "op") == "write_error" and need(row, "errno") == "ENOSPC"]
    require(errors or case.get("stage_failures"), "ENOSPC never reached a checkpoint write")
    result = []
    for fault in e.expected[case["id"]]["faults"]:
        step = fault["trigger_step"]
        failed = [row for row in errors if f"/{step}/" in need(row, "logical_path")]
        # Filling the volume in time for the planned step is the driver's (DRIVER.md "Requested
        # experiments"). A fault that landed on another step does not test what this case is for.
        if owe(e, failed, f"{case['id']}: no disk-full fault hit step {step}"):
            result.append((fault, failed))
            details = {"step": step, "code": "NO_SPACE", "policy": case["config"]["on_checkpoint_error"]}
            with submitted("job event rows (checkpoint_failed)"):
                announced = sum(row["type"] == "checkpoint_failed" and row["details"] == details for row in need(case, "events"))
            require(announced >= len(failed), "missing/misclassified checkpoint failure event")
    preserved = case.get("preserved_commits", [])
    for item in preserved:
        require(need(item, "before_sha256") == need(item, "after_sha256"), "failed write altered earlier committed state")
    # preserved_commits is the driver's own rehash of earlier commits (DRIVER.md ENOSPC fields).
    owe(e, preserved, case["id"] + ": no old checkpoint preservation evidence")
    return result


@predicate
def check_enospc_retry(e):
    for case in e.all_cases("operations", every=False):
        with e.case(case):
            _check_retry_before_cancel(e, case)
    for case in e.all_cases("enospc_retry"):
        with e.case(case):
            for fault, failed in _disk_case(e, case):
                _check_retry(e, case, fault, failed)


def _check_retry_before_cancel(e, case):
    """The resumed job must stay blocked until cancellation interrupts its retry wait."""
    for fault in e.expected[case["id"]]["faults"]:
        step = fault["trigger_step"]
        failures = [row for row in need(case, "fs_events") if row["op"] == "write_error"
                    and row.get("errno") == "ENOSPC" and f"/{step}/" in need(row, "logical_path")]
        cancel = next((row for row in need(case, "operations") if row["op"] == "cancel_blocked"), None)
        if not failures and cancel is None:
            continue  # The operations case did not reach the disk-full stage.
        if not owe(e, failures, case["id"] + ": cancellation lacks the planned failed write"):
            continue
        start = need(failures[0], "at_ns")
        until = need(cancel, "request_ns") if cancel else start + 60_000_000_000
        require(not any(start <= need(row, "at_ns") <= until and row["value"].get("state") == "FAILED"
                        for row in need(case, "status_history")), "resumed job gave up instead of waiting to retry")
        if not owe(e, cancel and start <= until < start + 60_000_000_000,
                   case["id"] + ": cancellation missed the retry wait"):
            continue
        require(not any(c["step"] == step and start <= c["durable_ns"] < until for c in need(case, "commits")),
                "resumed job committed before the retry wait ended")
        require(len(failures) == 1, "resumed job retried before the retry wait ended")
        if e.audit_timed(case):
            require(not any(row["record"]["event"] == "step_begin" and row["record"]["step"] > step
                            and start < row["at_ns"] < until for row in e.audit(case)),
                    "optimizer advanced while checkpoint pending")
        require(_any_details(case, "checkpoint_failed", step=step, code="NO_SPACE", policy="retry"),
                "missing/misclassified checkpoint failure event")
        for item in need(case, "preserved_commits"):
            require(need(item, "before_sha256") == need(item, "after_sha256"), "failed write altered earlier committed state")


def _check_retry(e, case, fault, failed):
    step, first, last = fault["trigger_step"], failed[0], failed[-1]
    retry = next((row for row in need(case, "checkpoint_retries") if row["step"] == step), None)
    require(retry is not None, "checkpoint failure silently ignored")
    # A repeated attempt is seen when its write fails, which is a little after the attempt began.
    require(all(60_000_000_000 <= b["at_ns"] - a["at_ns"] <= 70_000_000_000 for a, b in zip(failed, failed[1:]))
            and 60_000_000_000 <= retry["at_ns"] - last["at_ns"] <= 65_000_000_000, "wrong retry backoff")
    require(fault["release_after_error_s"] < 60 or len(failed) > 1, "failed retry was not repeated")
    digests = {row.get("snapshot_digest") for row in (*failed, retry)}
    if owe(e, all(isinstance(d, str) and re.fullmatch(r"[a-f0-9]{64}", d) for d in digests),
           case["id"] + ": missing checkpoint retry digest"):
        require(len(digests) == 1, "retry used a different training state")
    # A publication that never became durable is in `commits` with the driver's "never" stamp; it is not a commit.
    commit = next((x for x in case["commits"] if x["step"] == step and last["at_ns"] < x["durable_ns"] < NEVER_NS), None)
    require(commit is not None, "retry never committed")
    rows = e.audit(case)
    if e.audit_timed(case):
        require(not any(row["record"]["event"] == "step_begin" and row["record"]["step"] > step
                        and first["at_ns"] < row["at_ns"] < commit["durable_ns"] for row in rows), "optimizer advanced while checkpoint pending")
    # Releasing space is the driver's action, release_after_error_s after the first failed write.
    released = [row["at_ns"] for row in need(case, "space_released_ns") if row["step"] == step]
    owe(e, released and released[0] <= first["at_ns"] + (fault["release_after_error_s"] + 1) * 1_000_000_000,
        case["id"] + ": evaluator failed to release disk space")


@predicate
def check_enospc_fail(e):
    for case in e.all_cases("enospc_fail"):
        with e.case(case):
            for _, failed in _disk_case(e, case):
                error, stopped = failed[0], need(case, "failure_snapshot")
                require(stopped["state"] == "FAILED" and not stopped["live_worker_pids"], "fail policy did not stop job")
                require(0 <= stopped["at_ns"] - error["at_ns"] <= 10_000_000_000, "fail policy transition too late")
                rows = e.audit(case)
                if e.audit_timed(case):
                    require(not any(row["record"]["event"] == "step_begin" and row["at_ns"] > error["at_ns"]
                                    and row["at_ns"] < stopped["at_ns"] for row in rows), "fail policy silently continued")


def _metric_schema(e):
    from jsonschema import Draft202012Validator
    import yaml
    return Draft202012Validator(
        yaml.safe_load((e.base / "task/interfaces/metrics.yaml").read_text())["components"]["schemas"]["Metric"])


@predicate
def check_metrics(e):
    validator, recomputed = _metric_schema(e), False
    for case in e.all_cases(*ORDINARY, every=False):
        with e.case(case):
            if finished(case):
                recomputed |= _check_metrics_case(e, case, validator)
    owe(e, recomputed, "no finished job with a recomputed step")


def _check_metrics_case(e, case, validator):
    """The metric rows of a finished job; returns whether it had computed a step more than once."""
    latest = e.last_steps(case)
    # The rows are the submission's metric query answers, captured verbatim by the driver.
    rows, after = need(case, "metrics"), need(case, "metrics_after_runner_restart")
    with submitted("metrics rows"):
        steps = [r["step"] for r in rows]
    require(steps == list(range(case["config"]["max_steps"])), "metrics duplicate/missing/unordered steps")
    require(rows == after, "metrics not durable across runner restart")
    _runner_restart(case)
    evaluations = {(r["record"]["attempt_id"], r["record"].get("step")): r["record"] for r in e.audit(case) if r["record"]["event"] == "eval_end"}
    for metric, step in zip(rows, steps):
        validates(validator, metric, "invalid Metric object")
        require(step in latest, "metric row for a step the workload never completed: " + str(step))
        audit = latest[step]["record"]
        with submitted("metrics row for step " + str(step)):
            attempt_id, loss_global, loss_rank, lr = metric["attempt_id"], metric["loss_global"], metric["loss_rank"], metric["lr"]
            eval_loss = metric["eval_loss"] if "eval_loss" in metric else None
            has_eval = "eval_loss" in metric
        require(attempt_id == audit["attempt_id"], "metrics kept stale attempt")
        require(bits(loss_global) == bits(loss_rank) == audit["loss_hex"], "metric loss bits differ")
        require(bits(lr, 64) == audit["lr_hex"], "metric LR bits differ")
        key = (audit["attempt_id"], step)
        if key in evaluations:
            require(has_eval, "metric row lacks evaluation loss: step " + str(step))
            require(bits(eval_loss) == evaluations[key]["loss_hex"], "metric eval bits differ")
        else:
            require(not has_eval, "unexpected evaluation metric")
    return len(latest) < sum(row["record"]["event"] == "step_end" for row in e.audit(case))


def _prometheus(text):
    """Parse the submission's exposition text (the driver captured it verbatim)."""
    if not isinstance(text, str):
        raise Failure("GET /metrics is not a text exposition")
    with submitted("Prometheus exposition"):
        return _prometheus_samples(text)


def _prometheus_samples(text):
    samples = {}
    pattern = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+([^\s]+)(?:\s+[0-9]+)?$')
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = pattern.fullmatch(line)
        require(match is not None, "malformed Prometheus sample")
        name, labels, value = match.groups()
        pairs, remaining = [], (labels or "").strip()
        while remaining:
            label = re.match(r'(\w+)\s*=\s*("(?:[^"\\]|\\.)*")\s*(,\s*|$)', remaining)
            require(label is not None, "malformed Prometheus label")
            pairs.append((label.group(1), json.loads(label.group(2))))
            remaining = remaining[label.end():]
        require(len({key for key, _ in pairs}) == len(pairs), "duplicate Prometheus label")
        key = (name, tuple(sorted(pairs)))
        require(key not in samples, "duplicate Prometheus series")
        samples[key] = float(value)
        require(math.isfinite(samples[key]), "nonfinite Prometheus value")
    return samples


@predicate
def check_observability(e):
    _, validator = _job_schemas(e)
    seen = set()
    for case in e.all_cases(*ORDINARY, every=False):
        with e.case(case):
            if finished(case):
                seen |= _check_observability_case(e, case, validator)
    owe(e, {"FAILED", "CANCELLED", "worker_killed", "runner_killed", "ENOSPC"} <= seen,
        "events and counters of a kill, a cancellation or a disk-full failure were not observed in a finished job")


def _check_observability_case(e, case, validator):
    """Events, logs and counters of a finished job; returns what had happened in it."""
    _durable_admission(case, validator)
    events = case["events"]
    for event in ("succeeded", "checkpoint_committed"):
        require(any(row["type"] == event for row in events), "required event missing: " + event)
    observed = [need(row, "value") for row in need(case, "status_history")]
    with submitted("job status response"):
        states = {value["state"] for value in observed}
    for state, event in (("FAILED", "failed"), ("CANCELLED", "cancelled")):
        if state in states:
            require(any(row["type"] == event for row in events), "terminal event missing: " + event)
    # A publication that never became durable carries the driver's "never" stamp; it is not a commit.
    commits = [commit for commit in need(case, "commits") if commit["durable_ns"] < NEVER_NS]
    for commit in commits:
        require(_any_details(case, "checkpoint_committed", step=commit["step"], manifest_sha256=sha256(
            e.path(need(commit, "snapshot")) / "manifest.json")), "commit without its checkpoint_committed event")
    if any(need(row, "op").startswith("resume") and need(row, "exit_code") == 0 for row in need(case, "operations")):
        require(any(row["type"] == "resumed" for row in events), "resumed event missing")
    recoveries, restarts = need(case, "recoveries"), _restarts(case)
    attempts = [need(row, "attempt_id") for row in need(case, "attempts")]
    # How a lost replacement is counted is judged by F3D2-TAKEOVER.
    takeover = _kills(e, case, "takeover")
    require(takeover or len(restarts) == len(recoveries), "not exactly one restart event per replaced attempt")
    for recovery in recoveries:
        previous = attempts[max(0, attempts.index(need(recovery, "attempt_id")) - 1)]
        reason, source, first = need(recovery, "reason"), need(recovery, "source_step"), need(recovery, "first_step")
        require(need(recovery, "fault") in takeover or (reason, previous) in restarts, "restart event missing")
        # An attempt that ended before it could restore, or that had no step left, has no next step to name.
        require(first is None or _any_details(case, "recovery", from_step=source, next_step=first), "recovery event missing")
    _check_logs(case)
    samples = _prometheus(need(case, "prometheus"))
    def get(name, **labels):
        key = (name, tuple(sorted(labels.items())))
        require(key in samples, "missing metric series: " + str(key))
        return samples[key]
    job = case["job_id"]
    updates = len(e.last_steps(case))
    require(get("train_steps_total", job=job) == updates, "step counter inconsistent with audit")
    duration = get("train_step_duration_seconds", job=job, rank="0")
    if e.audit_timed(case):
        step_rows = [r for r in e.audit(case) if r["record"]["event"] == "step_end"]
        last = step_rows[-1]
        begin = next(r for r in e.audit(case) if r["record"]["event"] == "step_begin"
                     and r["record"]["attempt_id"] == last["record"]["attempt_id"]
                     and r["record"]["step"] == last["record"]["step"])
        actual_duration = (last["at_ns"] - begin["at_ns"]) / 1e9
        require(duration > 0 and abs(duration - actual_duration) <= 0.2 * actual_duration,
                "step duration disagrees with evaluator clock by >20 percent")
    failed = sum(need(row, "op") == "write_error" and row.get("errno") == "ENOSPC" for row in need(case, "fs_events"))
    for result, count in (("committed", len(commits)), ("failed", failed)):
        require(get("train_checkpoints_total", job=job, result=result) == count, "checkpoint counter mismatch")
    for reason in ("worker_killed", "runner_killed"):
        require(get("train_restarts_total", job=job, reason=reason) == sum(restart[0] == reason for restart in restarts),
                "restart counter mismatch")
    known = need(case, "known_job_states")
    for state in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"):
        require(get("train_jobs", state=state) == known.count(state), "jobs gauge mismatch")
    require(samples == _prometheus(need(case, "prometheus_after_runner_restart")), "counters not durable")
    return states | recovered(case) | ({"ENOSPC"} if failed else set())


def _check_logs(case):
    """The log pages hold what every attempt wrote, in the order of the attempts. Only the attempt that ran
    when the power went off may lack the end of its output, but nothing that had been shown before. Its next
    attempt prints the same lines for the steps it computes again; they do not stand in for lost ones."""
    logs, output = need(case, "logs"), need(case, "captured_worker_output")
    attempts = need(case, "attempts")
    cut = {}                                       # pid of such an attempt: the log rows shown before
    for fault in need(case, "faults"):
        if fault["target"] == "node" and fault["signal"] is not None:
            for running in [a for a in attempts if need(a, "start_ns") < fault["at_ns"]][-1:]:
                cut[need(running, "pid")] = need(need(fault, "shown"), "logs")
    for stream in ("stdout", "stderr"):
        with submitted("log rows"):
            logged = "".join(row["text"] for row in logs if row["stream"] == stream)
            shown = {pid: sum(len(row["text"]) for row in rows if row["stream"] == stream) for pid, rows in cut.items()}
        ends = {0}                                 # where in the logged text the output up to here can end
        for row in output:
            if need(row, "stream") != stream:
                continue
            pid, text, following = need(row, "pid"), need(row, "text"), set()
            for start in ends:
                if logged.startswith(text, start):
                    following.add(start + len(text))
                if pid in cut:
                    kept = 0
                    while kept < len(text) and logged.startswith(text[kept], start + kept):
                        following.add(start + kept)
                        kept += 1
                    following.add(start + kept)
            ends = {end for end in following if end >= shown.get(pid, 0)}
        require(len(logged) in ends, "logs do not match evaluator pipe capture")
    require(logs, "worker output not captured")


def _queued_cancellation(e, case, action):
    probe = need(case, "queued_probe")
    queued_id, state = _submit_response(need(probe, "submit"))
    require(queued_id != case["job_id"] and state == "PENDING", "second job did not queue independently")
    validator, _ = _job_schemas(e)
    primary, pending = need(probe, "primary"), need(probe, "pending")
    validates(validator, primary, "invalid active job status")
    validates(validator, pending, "invalid queued job status")
    require(primary["job_id"] == case["job_id"] and primary["state"] == "RUNNING",
            "primary job not running during queue probe")
    require(pending["job_id"] == queued_id and pending["name"] == case["config"]["name"] + "-queued"
            and pending["state"] == "PENDING", "queued job was not observable as PENDING")
    require(need(probe, "worker_pids") == [], "queued cancellation started a worker")
    cancelled = parse_json(need(action, "stdout"))
    validates(validator, cancelled, "invalid queued cancellation response")
    require(cancelled["job_id"] == queued_id, "queued cancellation returned the wrong job")


def _had_failed(case, at_ns):
    """Whether the job was FAILED when it was last looked at before a moment. A platform that gives the job up on
    a full volume has to refuse its cancellation; the missing retry is charged to F3D2-ENOSPC-RETRY."""
    states = [row["value"].get("state") for row in need(case, "status_history") if need(row, "at_ns") <= at_ns]
    return states[-1:] == ["FAILED"]


@predicate
def check_operations(e):
    for case in e.all_cases("operations", "enospc_fail"):
        with e.case(case):
            scenario(e, case)
            actions, plan = {need(row, "op"): row for row in need(case, "operations")}, e.expected[case["id"]]
            expected = set(plan["after_fault_actions"] if plan["kind"] == "enospc_fail" else plan["actions"])
            # The driver owes every planned action (DRIVER.md operational cases); judge those it ran.
            owe(e, expected <= set(actions), case["id"] + ": operational probe missing")
            for op in sorted(expected & set(actions)):
                row = actions[op]
                exit_code = need(row, "exit_code")
                if op.endswith("rejected") or op == "cancel_blocked" and _had_failed(case, need(row, "request_ns")):
                    require(exit_code == 4, "invalid operation accepted: " + op)
                    response = parse_json(need(row, "stderr"))
                    with submitted(op + " error body"):
                        code = response["error"]["code"]
                    require(code == "INVALID_STATE", "invalid operation accepted: " + op)
                    continue
                require(exit_code == 0, "operational CLI failure")
                response = parse_json(need(row, "stdout"))
                if op.startswith("cancel"):
                    require(need(row, "observed_state") == "CANCELLED" and not need(row, "live_worker_pids"), "cancel left active worker")
                    require(0 <= need(row, "settled_ns") - need(row, "request_ns") <= 30_000_000_000, "cancel deadline missed")
                else:
                    with submitted(op + " response"):
                        job_id = response["job_id"]
                    require(job_id == case["job_id"], "resume created a new job")
                    require(need(row, "source_step") == _latest_valid(case, need(row, "request_ns")), "resume used stale checkpoint")
            if "cancel_again" in actions:
                response = parse_json(need(actions["cancel_again"], "stdout"))
                with submitted("cancel_again response"):
                    state = response["state"]
                require(state == "CANCELLED", "repeat cancel not idempotent")
            if "cancel_pending" in actions:
                _queued_cancellation(e, case, actions["cancel_pending"])
