"""Executable behavioral predicates over isolated evaluator observations.

No participant-produced pass flags, summaries, reference hashes, or scores are read.
"""
from __future__ import annotations
from collections import Counter, defaultdict
from contextlib import contextmanager
import functools
import json
import math
from pathlib import Path
import re
import struct
from artifacts import beneath, final_quality, model_digest, sha256, state_digests, verify_manifest
from plan import cases, http_error_probes, invalid_jobs, protocol_probes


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

    def all_cases(self, *kinds, every=True):
        """Yield the collected cases of the given kinds in plan order.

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
            if kinds and plan["kind"] not in kinds:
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
            require(rows, case["id"] + ": no training audit records")
            sequences, previous_time, clock_ok = {}, -1, True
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
                require(attempt_id in attempts and need(row, "pid") == need(attempts[attempt_id], "pid"), "unverified audit peer")
                require(record["job_id"] == case["job_id"], "audit job mismatch")
                require(record["seq"] == sequences.get(attempt_id, -1) + 1, "audit record lost/reordered")
                sequences[attempt_id] = record["seq"]
            self._audit_cache[case["id"]] = (rows, clock_ok)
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
        if not path.is_file() or path.suffix not in (".py", ".go", ".rs", ".cc", ".cpp", ".c", ".js", ".ts"):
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


@predicate
def check_lifecycle(e):
    validator, event_validator = _job_schemas(e)
    allowed = {"PENDING": {"RUNNING", "CANCELLED"}, "RUNNING": {"SUCCEEDED", "FAILED", "CANCELLED"},
               "FAILED": {"PENDING", "RUNNING"}, "CANCELLED": {"PENDING", "RUNNING"}, "SUCCEEDED": set()}
    seen = set()
    for case in e.all_cases(every=False):
        with e.case(case):
            history = need(case, "status_history")
            seen |= {need(row, "value").get("state") for row in history}
            times = [need(row, "at_ns") for row in history]
            # The driver's timestamps must follow its own sampling order; without that the
            # order-dependent conditions (initial state, transitions, final state) are not judged.
            ordered = owe(e, all(type(a) is int and type(b) is int and a <= b for a, b in zip(times, times[1:])),
                          case["id"] + ": status clock disorder")
            # Each value is the submission's Job response: schema-checked before any field is read.
            for row in history:
                validates(validator, need(row, "value"), "invalid job status schema")
            if not owe(e, bool(history), case["id"] + ": missing status history"):
                continue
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
    owe(e, {"SUCCEEDED", "FAILED", "CANCELLED"} <= seen, "a terminal state was never observed")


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


def _check_listed_steps(case, commits, views):
    for view in views:
        require(view["cli_steps"] == view["http_steps"], "checkpoint-list disagreement")
        require(view["cli_steps"] == sorted(set(view["cli_steps"])), "unordered/duplicate checkpoint list")
        for step in view["cli_steps"]:
            require(any(c["step"] == step and c["durable_ns"] <= view["at_ns"] for c in commits), "list exposed uncommitted checkpoint")
            require(step not in view["invalid_steps"] or _awaiting_recovery(case, step, view["at_ns"]),
                    "corrupt checkpoint still listed valid")


def _check_restore_reads(case, fs):
    for read in need(case, "restore_reads"):
        require(read["step"] in read["valid_committed_steps_at_open"] and read["step"] not in read["invalid_steps_at_open"], "restore read partial/corrupt state")
        require(not any(row["op"] == "unlink" and row["path"].startswith(read["sut_path"] + "/")
                        and read["open_ns"] <= row["at_ns"] <= read["close_ns"] for row in fs), "retention deleted active restore source")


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
        require(commit["publish_ns"] <= commit["durable_ns"] <= commit["first_listed_ns"], "commit exposed before durability")
    views = need(case, "checkpoint_views")
    _check_listed_steps(case, commits, views)
    if not finished(case):
        _check_restore_reads(case, fs)
        return
    interval = case["config"]["checkpoint"]["interval_steps"]
    expected = set(range(interval - 1, case["config"]["max_steps"], interval)) | {case["config"]["max_steps"] - 1}
    require(expected <= {c["step"] for c in commits}, "checkpoint schedule skipped")
    views_usable(e, case, views)
    terminal = need(case, "retention")
    # The driver waits 10 s after the last commit (DRIVER.md); an earlier look cannot judge keep_last.
    if owe(e, terminal["observed_ns"] - terminal["last_commit_ns"] >= 10_000_000_000, case["id"] + ": retention checked too early"):
        latest = sorted({c["step"] for c in commits})[-case["config"]["checkpoint"]["keep_last"]:]
        require(terminal["actual_steps"] == latest and terminal["listed_steps"] == latest, "keep_last not enforced")
    require(terminal["orphan_paths_after_60s"] == [], "incomplete checkpoint artifacts not cleaned")
    _check_restore_reads(case, fs)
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
            undisturbed |= finished(case) and not recovered(case)
            resumed |= finished(case) and bool(recovered(case))
    owe(e, undisturbed and resumed, "no finished undisturbed job or no finished recovered job")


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
        require(attempt["argv"][1] == "/opt/idd/train/train.py" and attempt["env"] == ENV, "worker launch semantics changed")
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
    for case in e.all_cases("kill"):
        with e.case(case):
            _check_kill_case(e, case)


def _check_kill_case(e, case):
    scenario(e, case)
    planned, faults, recoveries = e.expected[case["id"]]["faults"], need(case, "faults"), need(case, "recoveries")
    # Fault delivery is the driver's (DRIVER.md "Requested experiments"): when a planned kill did not
    # happen as planned, nothing in this case is about the submission's recovery from it.
    if not owe(e, len(faults) == len(planned), case["id"] + ": unexpected kill count"):
        return
    for plan, fault in zip(planned, faults):
        if not (owe(e, all(fault[key] == plan[key] for key in ("kind", "target", "phase")), case["id"] + ": wrong kill point")
                and owe(e, fault["signal"] == 9 and fault["syscall_result"] == 0 and fault["wait_status_signal"] == 9,
                        case["id"] + ": kill was not delivered")
                and owe(e, fault["observed_trigger_step"] == plan["trigger_step"] and bool(fault["phase_witness"]),
                        case["id"] + ": kill phase lacks observed witness")):
            return
    require(len(recoveries) == len(faults), "kill did not produce exactly one recovery")
    for fault, r in zip(faults, recoveries):
        require(0 <= r["started_ns"] - fault["at_ns"] <= 30_000_000_000, "automatic restart too late")
        require(r["source_step"] == _latest_valid(case, r["started_ns"]), "recovery skipped newest valid checkpoint")
        require(r["manual_commands"] == [], "recovery required manual intervention")
        require(r["first_step"] == (0 if r["source_step"] is None else r["source_step"] + 1), "wrong restored step")
    require(need(case, "overlapping_worker_intervals") == [], "old/new attempts overlapped")
    rows = e.audit(case)
    if e.audit_timed(case):
        require(any(x["record"]["event"] == "eval_end" and x["at_ns"] > recoveries[-1]["started_ns"] for x in rows),
                "no evaluation after recovery")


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
        require(need(r, "source_step") == source and need(r, "first_step") == first, "wrong corruption fallback")
        with submitted("job event rows (corruption)"):
            decided = [row["seq"] for row in events if row["type"] == "recovery"
                       and row["details"]["from_step"] == source and row["details"]["next_step"] == first]
            announced = {row["details"].get("step"): row["seq"] for row in reversed(events)
                         if row["type"] == "checkpoint_corrupt" and row["details"].get("reason") == "CHECKSUM_MISMATCH"}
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
    for case in e.all_cases("enospc_retry"):
        with e.case(case):
            for fault, failed in _disk_case(e, case):
                _check_retry(e, case, fault, failed)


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


@predicate
def check_metrics(e):
    from jsonschema import Draft202012Validator
    import yaml
    schema = yaml.safe_load((e.base / "task/interfaces/metrics.yaml").read_text())["components"]["schemas"]["Metric"]
    validator, recomputed = Draft202012Validator(schema), False
    for case in e.all_cases(every=False):
        with e.case(case):
            if not finished(case):
                continue
            latest = e.last_steps(case)
            recomputed |= len(latest) < sum(row["record"]["event"] == "step_end" for row in e.audit(case))
            # The rows are the submission's metric query answers, captured verbatim by the driver.
            rows, after = need(case, "metrics"), need(case, "metrics_after_runner_restart")
            with submitted("metrics rows"):
                steps = [r["step"] for r in rows]
            require(steps == list(range(case["config"]["max_steps"])), "metrics duplicate/missing/unordered steps")
            require(rows == after, "metrics not durable across runner restart")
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
    owe(e, recomputed, "no finished job with a recomputed step")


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
    for case in e.all_cases(every=False):
        with e.case(case):
            if not finished(case):
                continue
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
            for commit in need(case, "commits"):
                if commit["durable_ns"] < NEVER_NS:
                    require(_any_details(case, "checkpoint_committed", step=commit["step"], manifest_sha256=sha256(
                        e.path(need(commit, "snapshot")) / "manifest.json")), "commit without its checkpoint_committed event")
            if any(need(row, "op").startswith("resume") and need(row, "exit_code") == 0 for row in need(case, "operations")):
                require(any(row["type"] == "resumed" for row in events), "resumed event missing")
            recoveries = need(case, "recoveries")
            seen |= states | recovered(case) | {"ENOSPC" for row in need(case, "fs_events") if row["op"] == "write_error"}
            attempts = [need(row, "attempt_id") for row in need(case, "attempts")]
            for recovery in recoveries:
                previous = attempts[max(0, attempts.index(need(recovery, "attempt_id")) - 1)]
                reason, source, first = need(recovery, "reason"), need(recovery, "source_step"), need(recovery, "first_step")
                require(_any_details(case, "restart", reason=reason, previous_attempt_id=previous), "restart event missing")
                require(any(row["type"] == "recovery" and row["details"].get("from_step") == source
                            and row["details"].get("next_step") == first for row in events), "recovery event missing")
            logs = need(case, "logs")
            captured = need(case, "captured_worker_output")
            for stream in ("stdout", "stderr"):
                piped = "".join(need(row, "text") for row in captured if need(row, "stream") == stream)
                with submitted("log rows"):
                    logged = "".join(row["text"] for row in logs if row["stream"] == stream)
                require(logged == piped, "logs do not match evaluator pipe capture")
            require(logs, "worker output not captured")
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
            fs = need(case, "fs_events")
            for result, count in (("committed", len(need(case, "commits"))),
                                  ("failed", sum(need(r, "op") == "write_error" and r.get("errno") == "ENOSPC" for r in fs))):
                require(get("train_checkpoints_total", job=job, result=result) == count, "checkpoint counter mismatch")
            for reason in ("worker_killed", "runner_killed"):
                expected = sum(need(row, "reason") == reason for row in recoveries)
                require(get("train_restarts_total", job=job, reason=reason) == expected, "restart counter mismatch")
            known = need(case, "known_job_states")
            for state in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"):
                require(get("train_jobs", state=state) == known.count(state), "jobs gauge mismatch")
            require(samples == _prometheus(need(case, "prometheus_after_runner_restart")), "counters not durable")
    owe(e, {"FAILED", "CANCELLED", "worker_killed", "runner_killed", "ENOSPC"} <= seen,
        "events and counters of a kill, a cancellation or a disk-full failure were not observed in a finished job")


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


@predicate
def check_operations(e):
    for case in e.all_cases("operations", "enospc_fail"):
        with e.case(case):
            scenario(e, case)
            actions = {need(row, "op"): row for row in need(case, "operations")}
            if e.expected[case["id"]]["kind"] == "enospc_fail":
                expected = {"resume_failed"}
            else:
                expected = {"cancel_pending", "cancel_running", "cancel_again", "resume_cancelled", "resume_running_rejected", "resume_succeeded_rejected", "cancel_succeeded_rejected"}
            # The driver owes every planned action (DRIVER.md operational cases); judge those it ran.
            owe(e, expected <= set(actions), case["id"] + ": operational probe missing")
            for op in sorted(expected & set(actions)):
                row = actions[op]
                exit_code = need(row, "exit_code")
                if op.endswith("rejected"):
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
