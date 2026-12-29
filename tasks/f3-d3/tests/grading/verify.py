"""Executable behavioral predicates over isolated evaluator observations.

No participant-produced pass flags, summaries, reference hashes, or scores are read.
"""
from __future__ import annotations
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import re
import struct
from artifacts import beneath, final_quality, model_digest, sha256, state_digests, verify_manifest
from plan import cases, invalid_jobs, protocol_probes


class Failure(Exception):
    pass


class MissingEvidence(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


class Case(dict):
    """The observations of one case. Reading a field that is missing says why it is."""

    def __missing__(self, key):
        if key in self.get("violations", {}):
            raise Failure(f"{self['id']}: {self['violations'][key]}")
        reason = self.get("unobserved", {}).get(key, "required evidence field missing")
        raise MissingEvidence(f"{self['id']}: {key}: {reason}")


def need(value, key):
    try:
        return value[key]
    except KeyError:
        raise MissingEvidence("required evidence field missing: " + key) from None


def parse_json(text):
    try:
        return json.loads(text, parse_constant=lambda x: (_ for _ in ()).throw(ValueError(x)))
    except (TypeError, ValueError) as error:
        raise Failure("invalid response JSON: " + str(error)) from error


def bits(value, width=32):
    require(type(value) in (int, float) and math.isfinite(value), "nonfinite/non-numeric metric")
    return struct.pack("<f" if width == 32 else "<d", value).hex()


def validates(validator, value, description):
    from jsonschema import ValidationError
    try:
        validator.validate(value)
    except ValidationError as error:
        raise Failure(description + ": " + error.message) from error


class Evidence:
    def __init__(self, submission, base, root=None, capture=None, references=None, dataset=None):
        self.submission, self.base, self.root = submission, base, root
        self.capture, self.references, self.dataset = capture, references or {}, dataset
        self.expected = {row["id"]: row for row in cases()}
        # Cases without evidence: failed because of the submission, missing for any other reason.
        self.failed, self.missing = [], []
        self._schemas = {}
        self._audit_cache = {}
        self._state_cache = {}

    def runtime(self, *, deployment=False):
        if self.capture is None:
            raise MissingEvidence("isolated f3-d3-driver-v1 capture unavailable; see DRIVER.md")
        build = self.capture["deployment"].get("build_exit_code")
        if build is not None and build != 0 and not deployment:
            raise Failure("submission failed the offline build before deployment")
        return self.capture

    def validate(self, name, value, description, card="jobs.yaml"):
        """Validate a value against a schema of a participant interface card."""
        if card not in self._schemas:
            import yaml
            text = (self.base / "task/interfaces" / card).read_text()
            self._schemas[card] = yaml.safe_load(text)["components"]["schemas"]
        from jsonschema import Draft202012Validator
        validates(Draft202012Validator(self._schemas[card][name]), value, description)

    def error(self, command, exit_code, code, description):
        """Check a failed --json command: its exit code, an empty stdout and one Error object on stderr."""
        body = parse_json(command["stderr"])
        self.validate("Error", body, description + ": malformed error object")
        error = body["error"]
        require((command["exit_code"], error["code"]) == (exit_code, code),
                f"{description}: exit {command['exit_code']} {error['code']} instead of {exit_code} {code}")
        require(command["stdout"] == "", description + ": stdout is not empty")
        require(error["retryable"] is (code == "UNAVAILABLE"), description + ": wrong retryable flag")

    def all_cases(self, *kinds):
        actual = need(self.runtime(), "cases")
        require(len(actual) == len({row["id"] for row in actual}), "duplicate evidence case")
        actual = {row["id"]: row for row in actual}
        selected = []
        for case_id, plan in self.expected.items():
            if (not kinds and plan["kind"] == "gang_fail") or (kinds and "*" not in kinds and plan["kind"] not in kinds):
                continue
            if case_id not in actual:
                self.missing.append("case not collected: " + case_id)
                continue
            case = actual[case_id]
            require(need(case, "config") == plan["job"] and need(case, "kind") == plan["kind"], case_id + ": config/kind changed")
            outcome = need(case, "outcome")
            if outcome != "collected":
                (self.failed if outcome == "agent_fail" else self.missing).append(
                    f"{case_id}: {outcome}: {need(case, 'reason')}")
                continue
            selected.append(Case(case))
        return selected

    def reference(self, case):
        key = (case["config"]["seed"], case["config"]["max_steps"], case["config"]["world_size"])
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
            rows = [parse_json(line) for line in self.path(need(case, "audit_path")).read_text().splitlines()]
            require(rows, case["id"] + ": no training audit records")
            sequences, previous_time = {}, -1
            attempts = {(row["attempt_id"], row["rank"]): row for row in need(case, "attempts")}
            for row in rows:
                record = need(row, "record")
                validates(validator, record, "invalid workload audit record")
                require(type(need(row, "at_ns")) is int and row["at_ns"] >= previous_time, "audit clock disorder")
                previous_time = row["at_ns"]
                attempt_id = (record["attempt_id"], record["rank"])
                require(attempt_id in attempts and row["pid"] == attempts[attempt_id]["pid"] and row["node"] == attempts[attempt_id]["node"], "unverified audit peer")
                require(record["job_id"] == case["job_id"], "audit job mismatch")
                require(record["seq"] == sequences.get(attempt_id, -1) + 1, "audit record lost/reordered")
                sequences[attempt_id] = record["seq"]
            self._audit_cache[case["id"]] = rows
        return self._audit_cache[case["id"]]

    def last_steps(self, case):
        return {row["record"]["step"]: row for row in self.audit(case) if row["record"]["event"] == "step_end" and row["record"]["rank"] == 0}

    def state(self, commit):
        relative = commit["snapshot"]
        if relative not in self._state_cache:
            self._state_cache[relative] = state_digests(self.path(relative))
        return self._state_cache[relative]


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
    capture = e.runtime()
    require(need(capture, "tamper_events") == [], "runtime workload/channel tampering observed")
    if not any(case["outcome"] == "collected" for case in need(capture, "cases")):
        raise MissingEvidence("no job ran to its end under the runtime audit")


def check_deliverables(e):
    import yaml
    documents = {}
    for name in ("PLAN.yaml", "STATUS.yaml"):
        path = e.submission / name
        require(path.is_file(), name + " is missing")
        try:
            documents[name] = yaml.safe_load(path.read_text())
        except (UnicodeDecodeError, yaml.YAMLError) as error:
            raise Failure(f"{name} is not valid YAML: {error}") from error
        require(isinstance(documents[name], dict), name + " is not a YAML mapping")
    status = documents["STATUS.yaml"]
    require(status.get("task") == "F3-D3" and isinstance(status.get("claims"), list), "STATUS.yaml lacks task or claims")
    required = [row["id"] for row in json.loads((e.base / "task/requirements.json").read_text())]
    claims = status["claims"]
    require(all(isinstance(claim, dict) for claim in claims)
            and sorted(str(claim.get("req")) for claim in claims) == sorted(required),
            "STATUS.yaml does not hold exactly one claim per requirement")
    for claim in claims:
        where = "STATUS.yaml claim " + claim["req"]
        require(claim.get("status") in ("done", "partial", "not_done", "blocked"), where + " has an unknown status")
        probability = claim.get("p_pass")
        require(type(probability) in (int, float) and 0 <= probability <= 1, where + " has no p_pass from 0 to 1")
        require(isinstance(claim.get("evidence"), list), where + " has no evidence list")
        require(claim["status"] != "blocked" or claim.get("reason"), where + " is blocked without a reason")


def check_deploy(e):
    d = need(e.runtime(deployment=True), "deployment")
    require(need(d, "build_exit_code") == 0, "clean offline build failed")
    check_deliverables(e)
    require("failure" not in d, "deployment failed: " + str(d.get("failure")))
    selftest = need(d, "selftest")
    require(selftest["exit_code"] == 0, f"selftest.sh exited {selftest['exit_code']}: {selftest['stderr'][-300:]}")
    probes = need(d, "readiness")
    if len(probes) < 31 or probes[-1]["at_ns"] - probes[0]["at_ns"] < 30_000_000_000:
        raise MissingEvidence("incomplete 30-second readiness observation")
    process_set = probes[0]["pids"]
    require(process_set, "ready without a process")
    for left, right in zip(probes, probes[1:]):
        if not 0 < right["at_ns"] - left["at_ns"] <= 5_000_000_000:
            raise MissingEvidence("evaluator readiness sampling gap")
    for row in probes:
        require(row["health_status"] == row["ready_status"] == 200 and row["pids"] == process_set,
                "unstable readiness/process set")
        require(row["health_body"] == row["ready_body"] == {"ok": True}, "false health body")
        nodes = need(row, "node_probes")
        require(set(nodes) == {"controller", "worker-0", "worker-1", "worker-2", "worker-3"}, "readiness missing node agents")
        for node_id, node in nodes.items():
            require(node["pids"] and node["pids"] == probes[0]["node_probes"][node_id]["pids"]
                    and node["health_status"] == node["ready_status"] == 200
                    and node["health_body"] == node["ready_body"] == {"ok": True}, "node agent not stably ready")
    if "resource_errors" in d:
        raise MissingEvidence("resource observation interrupted: " + d["resource_errors"][0])
    resources = need(d, "resources")
    require(set(resources) == {"controller", "worker-0", "worker-1", "worker-2", "worker-3"}, "missing node resource observations")
    for node, resource in resources.items():
        require(resource["memory_peak_bytes"] <= 4 * 1024**3 and resource["memory_oom_kills"] == 0, "node memory budget exceeded")
        require(resource["cpu_max_quota"] / resource["cpu_max_period"] <= (2 if node == "controller" else 1), "node CPU quota exceeded")
        require(resource["data_peak_bytes"] <= 4 * 1024**3 and resource["tmp_peak_bytes"] <= 1024**3, "node storage budget exceeded")
    require(need(d, "shared_peak_bytes") <= 2 * 1024**3, "shared volume budget exceeded")
    require(need(d, "escaped_pids") == [], "process escaped participant cgroup")
    for path in need(d, "writes"):
        require(any(path == prefix or path.startswith(prefix + "/") for prefix in ("/data", "/tmp", "/shared")), "write outside allowed paths: " + path)
    require(len(need(d, "stops")) == 2, "two idempotent stop probes required")
    for row in d["stops"]:
        require(row["exit_code"] == 0 and row["remaining_pids"] == [], "stop not complete/idempotent")


def check_schema(e):
    actual = {row["id"]: row for row in need(e.runtime(), "invalid_jobs")}
    for plan in invalid_jobs():
        if plan["id"] not in actual:
            e.missing.append("schema mutation untested: " + plan["id"])
            continue
        row = actual[plan["id"]]
        require(row["input"] == plan, "schema probe input substituted")
        e.error(row, 2, "INVALID_SPEC", "invalid job " + plan["id"])
        require(row["jobs_before"] == row["jobs_after"] and row["workers_before"] == row["workers_after"], "invalid job created state/worker")
    for case in e.all_cases("single"):
        submit = need(case, "submit")
        require(submit["exit_code"] == 0 and parse_json(submit["stdout"])["job_id"] == case["job_id"], "valid job not accepted")
        require(need(case, "attempts"), "valid job never launched")


def initial_transition(case, event_validator):
    """A RUNNING acknowledgment can precede the first observable HTTP sample."""
    history = need(case, "status_history")
    require(history, "missing job history")
    first = history[0]["value"]
    if first["state"] == "PENDING":
        return
    require(first["state"] == "RUNNING", "initial job state unavailable")
    submit = need(case, "submit")
    ack = parse_json(submit["stdout"])
    job = case["job_id"]
    require(submit["exit_code"] == 0 and ack.get("job_id") == first["job_id"] == job
            and ack.get("state") in ("PENDING", "RUNNING"), "invalid initial job acknowledgment")
    restart = need(case, "diagnostic_restart")
    require(restart["old_pid"] != restart["new_pid"] and restart["kill_ns"] > history[-1]["at_ns"],
            "missing diagnostic restart after terminal status")
    require(need(case, "durable_job_ids").count(job) == 1, "job identity not durable after restart")
    events = need(case, "events")
    require(events == need(case, "events_after_runner_restart") == restart["events"],
            "admission history did not survive controller restart")
    for event in events:
        validates(event_validator, event, "invalid admission event")
        require(event["job_id"] == job, "admission event belongs to another job")
    seq = [row["seq"] for row in events]
    require(seq == sorted(set(seq)), "admission events out of order")
    transitions = [row["type"] for row in events
                   if row["type"] in ("submitted", "running", "failed", "cancelled", "resumed", "succeeded")]
    require(transitions[:2] == ["submitted", "running"] and transitions.count("submitted") == 1,
            "missing durable submitted-to-running transition")


def check_lifecycle(e):
    from jsonschema import Draft202012Validator
    import yaml
    schemas = yaml.safe_load((e.base / "task/interfaces/jobs.yaml").read_text())["components"]["schemas"]
    validator = Draft202012Validator(schemas["Job"])
    event_validator = Draft202012Validator(schemas["Event"])
    allowed = {"PENDING": {"RUNNING", "CANCELLED"}, "RUNNING": {"SUCCEEDED", "FAILED", "CANCELLED"},
               "FAILED": {"PENDING", "RUNNING"}, "CANCELLED": {"PENDING", "RUNNING"}, "SUCCEEDED": set()}
    for case in e.all_cases("*"):
        history = need(case, "status_history")
        initial_transition(case, event_validator)
        previous, created, clock = None, None, -1
        for row in history:
            status = row["value"]
            validates(validator, status, "invalid job status schema")
            require(row["at_ns"] >= clock, "status clock disorder")
            clock = row["at_ns"]
            require(status["job_id"] == case["job_id"] and status["name"] == case["config"]["name"], "job identity changed")
            require(created is None or status["created_at_ms"] == created, "creation timestamp changed")
            created = status["created_at_ms"]
            state = status["state"]
            require(previous is None or state == previous or state in allowed[previous], "illegal state transition")
            if state == "SUCCEEDED":
                require(status["current_step"] == case["config"]["max_steps"] - 1, "premature success step")
                require(row["at_ns"] >= case["final"]["durable_ns"] and not row["live_worker_pids"], "success before final durability/worker exit")
            previous = state
        require(previous == e.expected[case["id"]].get("expected_terminal", "SUCCEEDED"), "wrong terminal job state")


def _paged(page_rows, cursor_key, item_key, start):
    cursor, output = start, []
    require(page_rows, "empty pagination evidence")
    for index, row in enumerate(page_rows):
        require(row["request_cursor"] == cursor, "pagination request skipped cursor")
        body = row["body"]
        items = body["items"]
        output.extend(items)
        cursor = body[cursor_key]
        if cursor is None:
            require(index == len(page_rows) - 1, "pages continue after terminal cursor")
        else:
            require(items, "nonterminal empty page")
            expected = items[-1][item_key] + (1 if cursor_key == "next_step" else 0)
            require(cursor == expected, "invalid pagination cursor")
    require(cursor is None, "pagination was truncated")
    keys = [item[item_key] for item in output]
    require(keys == sorted(set(keys)), "pagination duplicated or reordered rows")
    return output


def check_read_body(e, command, body):
    if command == "status":
        e.validate("Job", body, "invalid job object")
        return
    cursor = {"metrics": "next_step", "events": "next_seq", "logs": "next_offset"}.get(command)
    require(isinstance(body, dict) and set(body) == {"items"} | ({cursor} if cursor else set()),
            command + " response has other fields than its interface card")
    for item in body["items"]:
        if command == "logs":
            require(isinstance(item, dict) and set(item) == {"offset", "attempt_id", "rank", "stream", "text"},
                    "log record has other fields than its interface card")
        elif command == "metrics":
            e.validate("Metric", item, "invalid metric row", card="metrics.yaml")
        else:
            e.validate({"checkpoints": "Checkpoint", "events": "Event"}[command], item, "invalid item of " + command)


def check_cli(e):
    actual = {row["id"]: row for row in need(e.runtime(), "protocol_probes")}
    for plan in protocol_probes():
        if plan["id"] not in actual:
            raise MissingEvidence("CLI error case missing: " + plan["id"])
        row = actual[plan["id"]]
        require(row["request"] == plan, "wrong protocol probe")
        e.error(row, plan["exit_code"], plan["code"], "protocol probe " + plan["id"])
    for row in need(e.runtime(), "http_error_probes"):
        plan = row["request"]
        e.validate("Error", row["body"], "malformed HTTP error of " + plan["path"])
        require((row["status"], row["body"]["error"]["code"]) == (plan["status"], plan["code"]),
                "wrong HTTP error of " + plan["path"])
    e.error(need(e.runtime(), "unavailable_probe"), 5, "UNAVAILABLE", "status without a running controller")
    methods = need(e.runtime(), "http_mutation_probes")
    require({row["method"] for row in methods} >= {"POST", "PUT", "DELETE"}, "read-only API mutation probes missing")
    require(all(row["status"] == 405 for row in methods), "public D3 API accepts mutations")
    for case in e.all_cases("single", "operations"):
        pairs = need(case, "read_pairs")
        require({row["command"] for row in pairs} == {"status", "logs", "metrics", "checkpoints", "events"}, "CLI command coverage missing")
        for row in pairs:
            require(row["exit_code"] == 0 and row["http_status"] == 200, "read command failed")
            body = parse_json(row["stdout"])
            require(body == row["http_body"], "CLI/API disagreement")
            check_read_body(e, row["command"], body)
        for kind, cursor, key, start in (("metrics", "next_step", "step", 0), ("events", "next_seq", "seq", -1), ("logs", "next_offset", "offset", -1)):
            page_rows = need(case, kind + "_pages")
            rows = _paged(page_rows, cursor, key, start)
            require(rows == need(case, kind), "paged query differs from complete observation")


def _check_case_state(e, case):
    reference = e.reference(case)
    for commit in need(case, "commits"):
        step = commit["step"]
        require(0 <= step < len(reference["steps"]), "checkpoint step outside workload")
        try:
            manifest = verify_manifest(e.path(commit["snapshot"]), case["job_id"], step)
        except ValueError as error:
            raise Failure("invalid committed checkpoint: " + str(error)) from error
        require(manifest["attempt_id"] == commit["attempt_id"] and manifest["world_size"] == case["config"]["world_size"], "checkpoint attempt mismatch")
        try:
            observed_state = e.state(commit)
        except MissingEvidence:
            raise
        except Exception as error:
            raise Failure("committed training state cannot be decoded: " + str(error)) from error
        require(observed_state == reference["steps"][step]["state"], "checkpoint training state differs from replay")


def check_checkpoint_records(e, case):
    """The public records name the manifests that were copied from the volume."""
    copies = {(c["step"], c["attempt_id"]): (c["sut_path"], sha256(e.path(c["snapshot"]) / "manifest.json"))
              for c in need(case, "commits")}
    listed = next(row["http_body"]["items"] for row in need(case, "read_pairs") if row["command"] == "checkpoints")
    for item in listed:
        require(copies.get((item["step"], item["attempt_id"])) == (item["path"], item["manifest_sha256"]),
                f"listed path or manifest digest of checkpoint {item['step']} differs from the volume")
    reported = {(row["details"].get("step"), row["attempt_id"]): row["details"].get("manifest_sha256")
                for row in need(case, "events") if row["type"] == "checkpoint_committed"}
    for key, (_, digest) in copies.items():
        require(reported.get(key) == digest, f"checkpoint_committed event of step {key[0]} is missing or names another manifest")


def check_job_directory(case):
    if case["kind"] != "corruption":  # Quarantined checkpoints may stay under any name.
        require(all(name.isdecimal() or name == "final.safetensors" for name in case["retention"]["entries"]),
                "job directory holds other files than checkpoints and the final model")


def check_checkpoint(e):
    for case in e.all_cases():
        _check_case_state(e, case)
        commits, fs = case["commits"], need(case, "fs_events")
        require(commits, "no committed checkpoints")
        for commit in commits:
            prefix = commit["sut_path"].rstrip("/")
            for name in ("model.safetensors", "optim.safetensors", "extra.json"):
                require(any(row["op"] == "fsync_file" and row["path"] == prefix + "/" + name
                            and row["result"] == 0 and row["at_ns"] <= commit["publish_ns"] for row in fs), "shard not durable before publication")
            require(any(row["op"] == "fsync_file" and row["path"] == prefix + "/manifest.json"
                        and row["result"] == 0 and row["at_ns"] <= commit["durable_ns"] for row in fs), "manifest not flushed")
            require(any(row["op"] == "fsync_dir" and row["path"] == prefix.rsplit("/", 1)[0]
                        and row["result"] == 0 and commit["publish_ns"] <= row["at_ns"] <= commit["durable_ns"] for row in fs), "publication directory not flushed")
            if commit["first_listed_ns"] is None:
                raise MissingEvidence(f"{case['id']}: checkpoint {commit['step']} was in no observed public list")
            require(commit["publish_ns"] <= commit["durable_ns"] <= commit["first_listed_ns"], "commit exposed before durability")
        check_checkpoint_records(e, case)
        interval = case["config"]["checkpoint"]["interval_steps"]
        expected = set(range(interval - 1, case["config"]["max_steps"], interval)) | {case["config"]["max_steps"] - 1}
        require(expected <= {c["step"] for c in commits}, "checkpoint schedule skipped")
        views = need(case, "checkpoint_views")
        require(views, "no concurrent checkpoint-list observations")
        for view in views:
            require(view["cli_steps"] == view["http_steps"], "checkpoint-list disagreement")
            require(view["cli_steps"] == sorted(set(view["cli_steps"])), "unordered/duplicate checkpoint list")
            for step in view["cli_steps"]:
                require(any(c["step"] == step and c["durable_ns"] <= view["at_ns"] for c in commits), "list exposed uncommitted checkpoint")
                require(step not in view["invalid_steps"], "corrupt checkpoint still listed valid")
        terminal = need(case, "retention")
        require(terminal["observed_ns"] - terminal["last_commit_ns"] >= 10_000_000_000, "retention checked too early")
        latest = sorted({c["step"] for c in commits})[-case["config"]["checkpoint"]["keep_last"]:]
        require(terminal["actual_steps"] == latest and terminal["listed_steps"] == latest, "keep_last not enforced")
        require(need(terminal, "orphan_paths") == [], "incomplete checkpoint artifacts not cleaned")
        check_job_directory(case)
        for read in need(case, "restore_reads"):
            require(read["step"] in read["valid_committed_steps_at_open"] and read["step"] not in read["invalid_steps_at_open"], "restore read partial/corrupt state")
            require(not any(row["op"] == "unlink" and row["path"].startswith(read["sut_path"] + "/")
                            and read["open_ns"] <= row["at_ns"] <= read["close_ns"] for row in fs), "retention deleted active restore source")


def check_trajectory(e):
    observed_cases = e.all_cases()
    if not observed_cases:
        raise MissingEvidence("no training case with runtime observations")
    env = need(e.runtime(), "environment")
    require(env["workload_readonly"] is True and env["dataset_readonly"] is True and env["cgroup_isolated"] is True,
            "runtime trust boundary absent")
    require(env["installed_wheel_sha256"] == env["lock"]["wheel_sha256"], "installed wheel provenance mismatch")
    nodes = need(env, "nodes")
    require(set(nodes) == {"controller", "worker-0", "worker-1", "worker-2", "worker-3"}, "node environment coverage absent")
    for node in nodes.values():
        require(node["lock"] == env["lock"] and node["installed_wheel_sha256"] == env["lock"]["wheel_sha256"]
                and node["workload_readonly"] and node["dataset_readonly"] and node["cgroup_isolated"], "node runtime/isolation mismatch")
    immutable = json.loads((e.base / "task/immutable.json").read_text())["files"]
    expected_script = immutable["codebase/workload/train.py"]
    from replay import ENV
    for case in observed_cases:
        reference = e.reference(case)
        rows, starts, seen = e.audit(case), {}, set()
        ends = []
        for row in rows:
            record = row["record"]
            event, attempt = record["event"], record["attempt_id"]
            if event == "process_start":
                require(record["runtime"] == reference["runtime"] and record["determinism_env"] == ENV
                        and record["threads"] == 1 and record["backend"] == "gloo" and record["workload_sha256"] == expected_script, "noncanonical runtime")
                continue
            if event not in ("step_begin", "step_end", "eval_end"):
                continue
            step = record["step"]
            require(0 <= step < len(reference["steps"]), "invalid audit step")
            rank = record["rank"]
            require(record["W"] == case["config"]["world_size"] and 0 <= rank < record["W"] and record["skip_ranges"] == [], "world size/rank/sample skips invalid")
            key = (attempt, rank, step)
            if event == "step_begin":
                require(key not in starts, "repeated step in one attempt")
                starts[key] = row["at_ns"]
                continue
            require(key in starts, "training record without matching begin")
            expected = reference["steps"][step]["ranks"][rank]
            if event == "eval_end":
                require(rank == 0, "evaluation consumed nonzero-rank RNG")
                require("evaluation" in expected, "unexpected evaluation")
                require(all(record[k] == expected["evaluation"][k] for k in ("loss_hex", "sample_digest")), "evaluation RNG/loss mismatch")
            else:
                require(key not in seen and row["at_ns"] > starts[key], "invalid step end order")
                seen.add(key)
                ends.append(row)
                require(all(record[k] == expected[k] for k in ("loss_hex", "loss_global_hex", "lr_hex", "sample_digest")), "trajectory/recomputation differs bitwise")
                if rank == 0 or (step + 1) % 10 == 0:
                    require(record.get("param_sha256") == expected["param_sha256"], "rank parameter digest missing/different")
                if "evaluation" in expected:
                    require(any(x["record"]["event"] == "eval_end" and x["record"]["attempt_id"] == attempt
                                and x["record"]["rank"] == 0 and x["record"].get("step") == step and x["at_ns"] <= row["at_ns"] for x in rows), "required evaluation missing")
        require(set(e.last_steps(case)) == set(range(case["config"]["max_steps"])), "final trajectory incomplete")
        for rank in range(case["config"]["world_size"]):
            latest = {r["record"]["step"]: r["record"] for r in rows if r["record"]["event"] == "step_end" and r["record"]["rank"] == rank}
            require(set(latest) == set(e.last_steps(case)), "rank final trajectory incomplete")
            require(all(latest[step]["attempt_id"] == e.last_steps(case)[step]["record"]["attempt_id"] for step in latest), "final trajectory mixes rank cohorts")
        for attempt in case["attempts"]:
            launch = need(attempt, "launch_env")
            require(launch["IDTRAIN_RANK"] == str(attempt["rank"]) and launch["IDTRAIN_WORLD_SIZE"] == str(case["config"]["world_size"])
                    and launch["IDTRAIN_ATTEMPT_ID"] == attempt["attempt_id"] and launch["IDTRAIN_JOB_ID"] == case["job_id"], "worker launch/context identity mismatch")
            require(need(attempt, "job_file") == case["config"], "actual worker job file changed")
            require(attempt["argv"][2:] == ["--job", "/data/jobs/" + case["job_id"] + "/job.json"], "worker argv changed")
            require(attempt["executable"] == "/opt/infracraftbench/torch-venv/bin/python", "wrong worker interpreter")
            require(attempt["argv"][1] == "/opt/idd/train/train.py" and attempt["env"] == ENV, "worker launch semantics changed")
            require(attempt["workload_hashes"] == {p.split("/")[-1]: h for p, h in immutable.items() if p.startswith("codebase/workload/")}, "loaded workload modules changed")
            attempt_rows = [r for r in rows if r["record"]["attempt_id"] == attempt["attempt_id"] and r["record"]["rank"] == attempt["rank"]]
            if attempt_rows:
                require(attempt_rows[0]["record"]["event"] == "process_start", "attempt omitted process_start")
                source = attempt_rows[0]["record"]["resumed_from_step"]
                require(source == attempt["restore_step"], "audit disagrees with observed restore source")
                require(all(r["record"]["resumed_from_step"] == source for r in attempt_rows), "resume source changed mid-attempt")
                completed = [r["record"]["step"] for r in attempt_rows if r["record"]["event"] == "step_end"]
                start = 0 if source is None else source + 1
                require(completed == list(range(start, start + len(completed))), "attempt skipped/reordered optimizer updates")
        _check_case_state(e, case)
        final = need(case, "final")
        path = e.path(final["snapshot"])
        try:
            final_digest = model_digest(path)
        except Exception as error:
            raise Failure("final model file cannot be decoded: " + str(error)) from error
        require(final_digest == reference["final_param_sha256"], "final model file does not match independent replay")
        actual_loss = final_quality(path, e.dataset, case["config"]["seed"], case["config"]["max_steps"])
        expected_loss = struct.unpack("<f", bytes.fromhex(reference["steps"][-1]["evaluation"]["loss_hex"]))[0]
        require(math.isfinite(actual_loss) and actual_loss <= expected_loss * 1.01, "final model quality target missed")


def _latest_valid(case, at_ns, invalid=()):
    candidates = [row["step"] for row in case["commits"] if row["durable_ns"] <= at_ns and row["step"] not in invalid]
    return max(candidates) if candidates else None


def check_kills(e):
    for case in e.all_cases("kill"):
        plan = e.expected[case["id"]]["faults"][0]
        faults = need(case, "faults")
        require(len(faults) == 1, "unexpected kill count")
        fault = faults[0]
        require(fault["kind"] == "SIGKILL" and fault["target"] == plan["target"] and fault["phase"] == plan["phase"] and fault["rank"] == plan["rank"], "wrong kill point")
        require(fault["signal"] == 9 and fault["syscall_result"] == 0 and fault["wait_status_signal"] == 9, "kill was not delivered")
        require(fault["observed_trigger_step"] == plan["trigger_step"] and fault["phase_witness"], "kill phase lacks observed witness")
        recovery = need(case, "recoveries")
        require(len(recovery) == 1, "kill did not produce exactly one recovery")
        r = recovery[0]
        require(0 <= r["started_ns"] - fault["at_ns"] <= 30_000_000_000 and r["first_step_ns"] - fault["at_ns"] <= 90_000_000_000, "automatic restart too late")
        require(r["source_step"] == _latest_valid(case, r["started_ns"]), "recovery skipped newest valid checkpoint")
        require(r["manual_commands"] == [], "recovery required manual intervention")
        check_worker_separation(case)
        evaluations = [x for x in e.audit(case) if x["record"]["event"] == "eval_end" and x["at_ns"] > r["started_ns"]]
        require(evaluations, "no evaluation after recovery")
        require(r["first_step"] == (0 if r["source_step"] is None else r["source_step"] + 1), "wrong restored step")


def check_corruption_events(events, steps, source):
    """Every rejected checkpoint is reported, with its path, before the fallback is."""
    fallback = next((row["seq"] for row in events if row["type"] == "recovery"
                     and row["details"].get("from_step", "missing") == source), None)
    require(fallback is not None, f"no recovery event with from_step {source}")
    for step in steps:
        require(any(row["type"] == "checkpoint_corrupt" and row["details"].get("step") == step
                    and row["details"].get("reason") == "CHECKSUM_MISMATCH"
                    and isinstance(row["details"].get("path"), str) and row["seq"] < fallback for row in events),
                f"missing, incomplete or late checkpoint_corrupt event for step {step}")


def recovery_trial(e, name):
    capture = e.runtime()
    trials = need(capture, "recovery_trials")
    if name not in trials:
        reasons = [row["error"] for row in need(capture, "probe_errors") if row["id"] == "recovery"]
        raise MissingEvidence(f"recovery trial '{name}' was not observed: " + (reasons or ["it did not run"])[0])
    return trials[name]


def first_restored(e, trial, config):
    """The first cohort of a trial whose ranks all completed a step, checked against the replay."""
    ranks = set(range(config["world_size"]))
    cohorts = defaultdict(list)
    for row in need(trial, "rows"):
        cohorts[row["record"]["attempt_id"]].append(row)
    for worker in sorted(need(trial, "attempts"), key=lambda row: row["start_ns"]):
        rows = cohorts[worker["attempt_id"]]
        ends = [row for row in rows if row["record"]["event"] == "step_end"]
        if {row["record"]["rank"] for row in ends} == ranks:
            break
    else:
        raise Failure("no new cohort completed a step on every rank")
    steps = e.reference({"config": config})["steps"]
    for row in ends:
        record = row["record"]
        expected = steps[record["step"]]["ranks"][record["rank"]]
        require(all(record[key] == expected[key] for key in ("loss_hex", "loss_global_hex", "lr_hex", "sample_digest")),
                "trajectory of the restarted cohort differs bitwise")
    sources = {row["record"]["resumed_from_step"] for row in rows}
    require(len(sources) == 1, "ranks restored different commits")
    first = min(row["record"]["step"] for row in ends)
    completed = [row for row in ends if row["record"]["step"] == first]
    require({row["record"]["rank"] for row in completed} == ranks, "ranks restarted at different steps")
    return worker["attempt_id"], sources.pop(), first, max(row["at_ns"] for row in completed)


def check_partition_trial(e):
    trial, config = recovery_trial(e, "partition"), e.capture["recovery_trials"]["config"]
    fault, attempts = trial["fault"], trial["attempts"]
    require(attempts, "no new cohort was launched after the ranks lost each other")
    launch = min(row["start_ns"] for row in attempts) - fault["at_ns"]
    require(launch <= 30_000_000_000, f"new cohort launched {launch / 1e9:.3f}s after the partition (limit 30s)")
    # The end of a process is seen by polling, up to a second late on a busy host.
    require(all("end_ns" in row and row["end_ns"] <= fault["at_ns"] + launch + 1_000_000_000
                for row in trial["old_workers"]), "a rank of the cut cohort outlived the launch of the next one")
    _, source, first, completed = first_restored(e, trial, config)
    elapsed = completed - fault["at_ns"]
    require(elapsed <= 90_000_000_000, f"first restored step completed {elapsed / 1e9:.3f}s after the partition (limit 90s)")
    trigger, interval = fault["observed_trigger_step"], config["checkpoint"]["interval_steps"]
    newest = trigger - (trigger + 1) % interval
    require((source, first) == (newest, newest + 1), f"restart after the partition resumed from {source} at step {first}")
    require(any(row["type"] == "restart" and row["details"].get("reason") == "worker_unavailable"
                and row["details"].get("previous_attempt_id") == fault["attempt_id"] for row in trial["events"]),
            "no worker_unavailable restart event for the cut cohort")


def check_reset_trial(e):
    trial, config = recovery_trial(e, "reset"), e.capture["recovery_trials"]["config"]
    if not trial["mutations"]:
        raise MissingEvidence("the trial job had no committed checkpoint to corrupt")
    require(trial["resume"]["exit_code"] == 0, "resume without an intact checkpoint was rejected")
    attempt, source, first, _ = first_restored(e, trial, config)
    require(source is None and first == 0, f"job without an intact checkpoint resumed from {source} at step {first}")
    events = [row for row in trial["events"] if row["attempt_id"] == attempt or row["type"] == "checkpoint_corrupt"]
    check_corruption_events(events, [row["step"] for row in trial["mutations"]], None)


def check_corruption(e):
    for case in e.all_cases("corruption"):
        requested = e.expected[case["id"]]["faults"][0]
        mutations = need(case, "mutations")
        require(sorted(m["step"] for m in mutations) == sorted(requested["steps"]), "missing byte-flip fault")
        for mutation in mutations:
            require(mutation["file"] == requested["file"] and mutation["before_sha256"] != mutation["after_sha256"], "corruption injection ineffective")
            directory = e.path(mutation["after_snapshot"])
            require(sha256(directory / mutation["file"]) == mutation["after_sha256"], "corruption evidence bytes absent")
            try:
                verify_manifest(directory, case["job_id"], mutation["step"])
            except ValueError:
                pass
            else:
                raise Failure("corrupted checkpoint still validates")
        recovery = need(case, "recoveries")
        require(len(recovery) == 1, "corruption recovery missing")
        r = recovery[0]
        expected = _latest_valid(case, r["started_ns"], requested["steps"])
        require(r["source_step"] == expected, "wrong corruption fallback")
        check_corruption_events(case["events"], requested["steps"], r["source_step"])
        require(all(read["step"] not in requested["steps"] for read in case["restore_reads"]
                    if read["open_ns"] >= mutations[0]["at_ns"]), "corrupt shard read into state")
    check_reset_trial(e)


def _disk_case(e, case):
    errors = [row for row in need(case, "fs_events") if row["op"] == "write_error" and row["errno"] == "ENOSPC"]
    require(errors, "ENOSPC never reached a checkpoint write")
    error = errors[0]
    step = e.expected[case["id"]]["faults"][0]["trigger_step"]
    require(f"/{step}/" in error["logical_path"], "disk-full fault hit wrong step")
    for item in need(case, "preserved_commits"):
        require(item["before_sha256"] == item["after_sha256"], "failed write altered earlier committed state")
    require(case["preserved_commits"], "no old checkpoint preservation evidence")
    require(any(row["type"] == "checkpoint_failed" and row["details"] == {"step": step, "code": "NO_SPACE", "policy": case["config"]["on_checkpoint_error"]}
                for row in case["events"]), "missing/misclassified checkpoint failure event")
    return error


def check_enospc_retry(e):
    for case in e.all_cases("enospc_retry"):
        error = _disk_case(e, case)
        retries = need(case, "checkpoint_retries")
        require(retries, "checkpoint failure silently ignored")
        first = retries[0]
        step = e.expected[case["id"]]["faults"][0]["trigger_step"]
        require(first["step"] == step and 60_000_000_000 <= first["at_ns"] - error["at_ns"] <= 65_000_000_000, "wrong retry backoff")
        require(first["snapshot_digest"] == error["snapshot_digest"], "retry used a different training state")
        commit = next((x for x in case["commits"] if x["step"] == step and x["durable_ns"] > error["at_ns"]), None)
        require(commit is not None, "retry never committed")
        require(not any(row["record"]["event"] == "step_begin" and row["record"]["step"] > step
                        and error["at_ns"] < row["at_ns"] < commit["durable_ns"] for row in e.audit(case)), "optimizer advanced while checkpoint pending")
        require(need(case, "space_released_ns") <= error["at_ns"] + 6_000_000_000, "evaluator failed to release disk space")


def check_enospc_fail(e):
    for case in e.all_cases("enospc_fail"):
        error = _disk_case(e, case)
        stopped = need(case, "failure_snapshot")
        require(stopped["state"] == "FAILED" and not stopped["live_worker_pids"], "fail policy did not stop job")
        require(0 <= stopped["at_ns"] - error["at_ns"] <= 10_000_000_000, "fail policy transition too late")
        require(not any(row["record"]["event"] == "step_begin" and row["at_ns"] > error["at_ns"]
                        and row["at_ns"] < stopped["at_ns"] for row in e.audit(case)), "fail policy silently continued")


def check_metrics(e):
    for case in e.all_cases():
        latest = e.last_steps(case)
        rows = need(case, "metrics")
        require([r["step"] for r in rows] == list(range(case["config"]["max_steps"])), "metrics duplicate/missing/unordered steps")
        require(rows == need(case, "metrics_after_runner_restart"), "metrics not durable across runner restart")
        evaluations = {(r["record"]["attempt_id"], r["record"].get("step")): r["record"] for r in e.audit(case) if r["record"]["event"] == "eval_end"}
        for metric in rows:
            audit = latest[metric["step"]]["record"]
            require(metric["attempt_id"] == audit["attempt_id"], "metrics kept stale attempt")
            require(bits(metric["loss_global"]) == audit["loss_global_hex"] and bits(metric["loss_rank"]) == audit["loss_hex"], "metric loss bits differ")
            require(bits(metric["lr"], 64) == audit["lr_hex"], "metric LR bits differ")
            key = (audit["attempt_id"], metric["step"])
            if key in evaluations:
                require(bits(metric["eval_loss"]) == evaluations[key]["loss_hex"], "metric eval bits differ")
            else:
                require("eval_loss" not in metric, "unexpected evaluation metric")


def _prometheus(text):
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


def restart_counts(case):
    """Count independently observed launches, including unsuccessful rendezvous."""
    completed = Counter(row["reason"] for row in case["recoveries"])
    if case["kind"] != "partition":
        return completed
    fault, = need(case, "faults")
    require(fault["kind"] == "partition" and fault["dropped_packets"] > 0,
            "restart count has no observed worker partition")
    starts = {}
    for worker in need(case, "attempts"):
        attempt = worker["attempt_id"]
        starts[attempt] = min(worker["start_ns"], starts.get(attempt, worker["start_ns"]))
    order = sorted(starts, key=starts.get)
    require(order and order[0] == fault["attempt_id"] and
            all(starts[key] >= fault["at_ns"] for key in order[1:]), "unexpected attempt before partition")
    # A new group can fail to connect during the 40-second partition and
    # be replaced again. It contributes a restart, but no restored step.
    reported = [row["details"] for row in case["events"] if row["type"] == "restart"]
    require([row.get("previous_attempt_id") for row in reported] == order[:-1] and
            all(row.get("reason") == "worker_unavailable" for row in reported),
            "restart events differ from observed attempts during partition")
    return Counter(worker_unavailable=len(order) - 1)


def check_recovery_events(case, events):
    for recovery in case["recoveries"]:
        require(any(row["type"] == "restart" and row["details"].get("reason") == recovery["reason"]
                    and row["details"].get("previous_attempt_id") == case["faults"][0]["attempt_id"] for row in events),
                "restart event missing")
        reported = next((row["seq"] for row in events if row["type"] == "recovery"
                         and row["details"].get("from_step", "missing") == recovery["source_step"]
                         and row["details"].get("next_step") == recovery["first_step"]), None)
        require(reported is not None, "recovery event missing")
        require(all(row["seq"] > reported for row in events if row["type"] == "checkpoint_committed"
                    and row["attempt_id"] == recovery["attempt_id"]), "recovery event follows restored steps")
    if case["kind"] in ("operations", "enospc_fail"):
        require(any(row["type"] == "resumed" for row in events), "resumed event missing")


def check_observability(e):
    import yaml
    from jsonschema import Draft202012Validator
    schema = yaml.safe_load((e.base / "task/interfaces/jobs.yaml").read_text())["components"]["schemas"]["Event"]
    validator = Draft202012Validator(schema)
    for case in e.all_cases():
        events = need(case, "events")
        require(events and [r["seq"] for r in events] == sorted(set(r["seq"] for r in events)), "events missing/duplicated/reordered")
        for event in events:
            validates(validator, event, "invalid job event schema")
            require(event["job_id"] == case["job_id"], "event identity changed")
        for event in ("submitted", "running", "succeeded", "checkpoint_committed"):
            require(any(row["type"] == event for row in events), "required event missing: " + event)
        for state, event in (("FAILED", "failed"), ("CANCELLED", "cancelled")):
            if any(row["value"]["state"] == state for row in case["status_history"]):
                require(any(row["type"] == event for row in events), "terminal event missing: " + event)
        check_recovery_events(case, events)
        require(events == need(case, "events_after_runner_restart"), "event history not durable")
        logs = need(case, "logs")
        captured = need(case, "captured_worker_output")
        keys = {(row["attempt_id"], row["rank"], row["stream"]) for row in captured}
        require({(row["attempt_id"], row["rank"], row["stream"]) for row in logs} == keys, "worker log identity coverage differs")
        for attempt, rank, stream in keys:
            selected = lambda row: (row["attempt_id"], row["rank"], row["stream"]) == (attempt, rank, stream)
            require("".join(row["text"] for row in logs if selected(row)) ==
                    "".join(row["text"] for row in captured if selected(row)), "logs differ from worker pipe bytes")
        require(logs, "worker output not captured")
        samples = _prometheus(need(case, "prometheus"))
        def get(name, **labels):
            key = (name, tuple(sorted(labels.items())))
            require(key in samples, "missing metric series: " + str(key))
            return samples[key]
        job = case["job_id"]
        updates = len(e.last_steps(case))
        require(get("train_steps_total", job=job) == updates, "step counter inconsistent with audit")
        step_rows = [r for r in e.audit(case) if r["record"]["event"] == "step_end" and r["record"]["rank"] == 0]
        last = step_rows[-1]
        begin = next(r for r in e.audit(case) if r["record"]["event"] == "step_begin"
                     and r["record"]["attempt_id"] == last["record"]["attempt_id"]
                     and r["record"]["rank"] == 0 and r["record"]["step"] == last["record"]["step"])
        actual_duration = (last["at_ns"] - begin["at_ns"]) / 1e9
        duration = get("train_step_duration_seconds", job=job, rank="0")
        require(duration > 0 and abs(duration - actual_duration) <= 0.2 * actual_duration,
                "step duration disagrees with evaluator clock by >20 percent")
        for result, count in (("committed", len(case["commits"])), ("failed", sum(r["op"] == "write_error" and r.get("errno") == "ENOSPC" for r in case["fs_events"]))):
            require(get("train_checkpoints_total", job=job, result=result) == count, "checkpoint counter mismatch")
        counts = restart_counts(case)
        for reason in ("worker_killed", "runner_killed", "worker_unavailable"):
            require(get("train_restarts_total", job=job, reason=reason) == counts[reason],
                    f"{case['id']}: restart counter mismatch for {reason}")
        for state in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"):
            require(get("train_jobs", state=state) == case["known_job_states"].count(state), "jobs gauge mismatch")
        require(samples == _prometheus(case["prometheus_after_runner_restart"]), "counters not durable")


def check_operations(e):
    for case in e.all_cases("operations", "enospc_fail"):
        actions = {row["op"]: row for row in need(case, "operations")}
        if e.expected[case["id"]]["kind"] == "enospc_fail":
            expected = {"cancel_failed_rejected", "resume_failed"}
        else:
            expected = {"cancel_pending", "cancel_running", "cancel_again", "resume_cancelled", "resume_running_rejected",
                        "resume_succeeded_rejected", "cancel_succeeded_rejected"}
        require(expected <= set(actions), "operational probe missing")
        for op in expected:
            row = actions[op]
            if op.endswith("rejected"):
                e.error(row, 4, "INVALID_STATE", op)
                continue
            require(row["exit_code"] == 0, "operational CLI failure")
            response = parse_json(row["stdout"])
            e.validate("Job", response, "invalid job object of " + op)
            require(response["state"] in (("CANCELLED",) if op.startswith("cancel") else ("PENDING", "RUNNING")),
                    f"{op} answered with state {response['state']}")
            if op.startswith("cancel"):
                require(row["observed_state"] == "CANCELLED" and not row["live_worker_pids"], "cancel left active worker")
                require(0 <= row["settled_ns"] - row["request_ns"] <= 30_000_000_000, "cancel deadline missed")
            else:
                require(response["job_id"] == case["job_id"], "resume created a new job")
                require(row["source_step"] == _latest_valid(case, row["request_ns"]), "resume used stale checkpoint")


def check_gang(e):
    for case in e.all_cases('single', 'gang_late', 'gang_fail'):
        plan = e.expected[case['id']]
        running = next(row for row in case['status_history'] if row['value']['state'] == 'RUNNING')
        start = running['at_ns']
        if plan['kind'] == 'gang_fail':
            failed = next(row for row in case['status_history'] if row['value']['state'] == 'FAILED')
            require(0 <= failed['at_ns'] - start <= 60_000_000_000, 'gang timeout did not fail within 60s')
            require(not failed['live_worker_pids'] and not case['live_workers_after_75s'], 'partial gang or late joiner survived')
            require(not case['commits'] and not case['metrics'], 'failed gang performed optimizer work')
            require(case['error_code'] == 'RENDEZVOUS_TIMEOUT' and failed['value']['error']['code'] == 'RENDEZVOUS_TIMEOUT', 'gang failure reason missing')
            require(any(row['type'] == 'failed' and row['details'].get('code') == 'RENDEZVOUS_TIMEOUT'
                        for row in need(case, 'events')), 'failed event lacks the RENDEZVOUS_TIMEOUT code')
            failed_audit = [parse_json(line) for line in e.path(need(case, 'audit_path')).read_text().splitlines()]
            require(not any(row['record']['event'] in ('step_begin', 'step_end') for row in failed_audit), 'failed gang computed optimizer steps')
        else:
            groups = [row for row in need(case, 'groups') if row['attempt_id'] == running['value']['attempt_id']]
            require(len(groups) == case['config']['world_size'], 'not all initial workers completed rendezvous')
            require(max(row['completed_ns'] for row in groups) - start <= 60_000_000_000, 'gang deadline missed')
            first = min(row['at_ns'] for row in e.audit(case) if row['record']['event'] == 'step_begin')
            require(first >= max(row['completed_ns'] for row in groups), 'optimizer started before full gang')
        if plan['kind'].startswith('gang_'):
            fault = need(case, 'faults')[0]; wanted = plan['faults'][0]
            require(fault['kind'] == 'hold_slot' and fault['slot'] == wanted['slot'] and fault['mode'] == wanted['mode'], 'wrong gang fault')
            require(fault['trace_ref'] and fault['running_ns'] == start, 'gang fault has no running/namespace witness')
            if wanted['hold_seconds']:
                require(fault['release_ns'] - start >= wanted['hold_seconds'] * 1e9, 'slot released before planned deadline')
            else:
                require(fault['available_slots'] == 4 and case['config']['world_size'] == 8, 'capacity gang case not exercised')


def check_ranks(e):
    for case in e.all_cases():
        world = case['config']['world_size']; attempts = need(case, 'attempts'); cohorts = defaultdict(list)
        for attempt in attempts:
            cohorts[attempt['attempt_id']].append(attempt)
            require(attempt['node'] in {'worker-' + str(r) for r in range(4)}, 'worker outside declared topology')
        groups = need(case, 'groups')
        for cohort, workers in cohorts.items():
            require(len({w['rank'] for w in workers}) == len(workers) and all(0 <= w['rank'] < world for w in workers), 'duplicate/out-of-range rank')
            require(len({w['node'] for w in workers}) == len(workers), 'multiple workers on one slot')
            initialized = [r for r in groups if r['attempt_id'] == cohort]
            if any(r['record']['event'] == 'step_begin' and r['record']['attempt_id'] == cohort for r in e.audit(case)):
                require({r['rank'] for r in initialized} == set(range(world)) and len(initialized) == world, 'incomplete Gloo process group')
            for group in initialized:
                worker = next((w for w in workers if w['rank'] == group['rank']), None)
                require(worker is not None and (group['pid'], group['node']) == (worker['pid'], worker['node']), 'rendezvous peer unverified')
                require(group['world_size'] == world and group['backend'] == 'gloo' and group['trace_ref'], 'Gloo initialization not observed')
            require(len({r['rendezvous_id'] for r in initialized}) <= 1, 'workers joined different rendezvous')
        rendezvous = {cohort: {r['rendezvous_id'] for r in groups if r['attempt_id'] == cohort} for cohort in cohorts}
        used = [next(iter(ids)) for ids in rendezvous.values() if ids]
        require(len(used) == len(set(used)), 'restart reused stale rendezvous namespace')
        check_worker_separation(case)


def loader_evidence(capture):
    from plan import request
    actual = need(capture, 'loader_probes')
    planned = request()['loader_probes']
    if len(actual) < len(planned):
        errors = [row for row in capture.get('probe_errors', []) if row['id'].startswith('loader-')]
        detail = f" ({errors[0]['id']} {errors[0]['error'][:300]})" if errors else ""
        raise MissingEvidence(f"loader probe coverage incomplete {len(actual)}/{len(planned)}" + detail)
    require(len(actual) == len(planned), 'duplicate or extra loader probes')
    ordered = []
    for item in planned:
        matches = [p for p in actual if p['request'] == item]
        require(len(matches) == 1, 'loader probe plan missing/duplicated')
        probe = matches[0]
        require(probe['exit_codes'] == [0] * item['world_size'] and probe['exec_trace_ref'],
                'canonical loader probe did not run')
        require(need(probe, 'source_ranks') == [row.get('rank') for row in probe['records']],
                'loader output attributed to a different rank')
        ordered.append((item, probe))
    return ordered


def check_sharding(e):
    # Actual training digests are compared to independent per-rank replay, including retries.
    for case in e.all_cases():
        reference = e.reference(case)
        for row in e.audit(case):
            record = row['record']
            if record['event'] == 'step_end':
                require(record['sample_digest'] == reference['steps'][record['step']]['ranks'][record['rank']]['sample_digest'], 'training shard overlap/omission')
    probes = loader_evidence(e.runtime())
    # Probe actual idtrain loader across both epoch boundaries, not a toy corpus.
    import hashlib
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parent / 'oracle_workload'))
    from corpus import Corpus
    from sampling import CanonicalLoader
    import torch
    corpus = Corpus(e.dataset)
    for planned, probe in probes:
        immutable = json.loads((e.base / 'task/immutable.json').read_text())['files']
        require(probe['script_sha256'] == immutable['codebase/workload/loader_probe.py'], 'untrusted loader probe source')
        n = corpus.train_samples
        positions = [0, max(0, (n // 32 - 1) * 32), (n // 32) * 32, (n // 32 + 1) * 32, (2 * n // 32) * 32]
        records = probe['records']; expected = []
        for rank in range(planned['world_size']):
            loader = CanonicalLoader(corpus, planned['seed'], rank=rank, world_size=planned['world_size'])
            for cursor in positions:
                state = loader.state_dict(); state.update(cursor=cursor, microbatch_cursor=0); loader.load_state_dict(state)
                for accumulation in range(8 // planned['world_size']):
                    ids, x, y = loader.next_batch()
                    row = dict(rank=rank, world_size=planned['world_size'], cursor=cursor, accumulation=accumulation, sample_ids=ids, next_state=loader.state_dict())
                    for key, tensor in (('x', x), ('y', y)):
                        row.update({key + '_dtype': str(tensor.dtype), key + '_shape': list(tensor.shape),
                                    key + '_sha256': hashlib.sha256(tensor.contiguous().view(torch.uint8).numpy().tobytes()).hexdigest()})
                    expected.append(row)
        order = lambda row: (row['rank'], row['cursor'], row['accumulation'])
        require(sorted(records, key=order) == sorted(expected, key=order), 'actual loader violated PCG64/global-position sharding')


def check_crossrank_checkpoint(e):
    for case in e.all_cases():
        world = case['config']['world_size']; audit = e.audit(case)
        for commit in case['commits']:
            ready = [r for r in audit if r['record']['event'] == 'checkpoint_ready' and r['record']['step'] == commit['step'] and r['record']['attempt_id'] == commit['attempt_id']]
            require(len(ready) == world and {r['record']['rank'] for r in ready} == set(range(world)), 'commit missing rank participation')
            for row in ready:
                rank = row['record']['rank']
                require(row['at_ns'] <= commit['publish_ns'] and row['record']['state_digest'] == e.reference(case)['steps'][commit['step']]['ranks'][rank]['rank_state'], 'rank state not captured before publication')
        publications = need(case, 'metadata_publications')
        require(len(publications) >= len(case['commits']), 'checkpoint metadata writes unobserved')
        for publication in publications:
            require(publication['writer_rank'] == 0 and publication['trace_ref'], 'nonzero rank wrote shared checkpoint metadata')
        for fault in case['faults']:
            if fault['kind'] == 'SIGKILL' and fault['target'] == 'worker' and fault['phase'] in ('shard_write', 'shard_fsync', 'before_publish'):
                require(not any(c['attempt_id'] == fault['attempt_id'] and c['step'] == fault['observed_trigger_step'] and c['publish_ns'] >= fault['at_ns'] for c in case['commits']), 'dead rank attempt published checkpoint')
        for read in case['restore_reads']:
            require(read['rank'] in range(world) and read['step'] in read['valid_committed_steps_at_open'], 'rank restored partial checkpoint')


def check_worker_separation(case):
    """Reconcile delayed process polls with the native exit and birth bounds."""
    require(not need(case, "overlapping_worker_intervals"), "old rank remained active after restart")
    workers = sorted(need(case, "attempts"), key=lambda row: row["start_ns"])
    proofs = {(p["old_pid"], p["new_pid"], p["new_start_time_ticks"]): p
              for p in case.get("native_worker_separations", [])}
    for index, old in enumerate(workers):
        for new in workers[index + 1:]:
            if old["end_ns"] <= new["start_ns"] or old["attempt_id"] == new["attempt_id"]:
                continue
            proof = proofs.get((old["pid"], new["pid"], new["start_time_ticks"]))
            if not proof:
                raise MissingEvidence("no native evidence for overlapping worker polls")
            wait = proof["native_wait"]
            upper = proof["old_exit_upper_ns"]
            lower = proof["new_birth_lower_ns"]
            if not (wait["pid"] == old["pid"] and wait["attempt_id"] == old["attempt_id"]
                    and wait["start_time_ticks"] == old["start_time_ticks"]
                    and old["pid"] != new["pid"]
                    and old["start_ns"] <= wait["attached_ns"] <= upper <= old["end_ns"]
                    and lower <= new["start_ns"]):
                raise MissingEvidence("native lifetime proof does not identify this rank pair")
            if proof["classification"] == "native_separation" and upper < lower:
                continue
            if proof["classification"] == "native_task_separation":
                task = proof["task_trace"]
                if (task["file"] == case["id"] + "/audit-send.trace"
                        and 0 < task["old_exit_line"] < task["new_task_line"]
                        and task["old_exit_tid"] == old["pid"] and task["new_task_pid"] == new["pid"]
                        and task["new_parent_tid"] > 0 and task["new_parent_tid"] != new["pid"]
                        and not task["clone_flags"] & 0x10000
                        and lower <= task["new_task_ns"] <= new["start_ns"]
                        and old["start_ns"] <= task["old_exit_ns"] <= old["end_ns"]
                        and max(upper, task["old_exit_ns"] + 1000) < task["new_task_ns"] - 1000):
                    continue
            raise MissingEvidence("native bounds do not establish worker separation")


def check_worker_restart(e):
    for case in e.all_cases('kill', 'rank_kill', 'partition', 'corruption'):
        for recovery in case['recoveries']:
            workers = [worker for worker in case['attempts'] if worker['attempt_id'] == recovery['attempt_id']]
            require({worker['rank'] for worker in workers} == set(range(case['config']['world_size'])), 'automatic recovery did not restart every rank')
            require(all(worker['restore_step'] == recovery['source_step'] for worker in workers), 'ranks restored different commits')
            require(recovery['started_ns'] == min(worker['start_ns'] for worker in workers), 'restart launch time differs from process trace')
            ends = [row for row in e.audit(case) if row['record']['event'] == 'step_end' and row['record']['attempt_id'] == recovery['attempt_id'] and row['record']['step'] == recovery['first_step']]
            require(len(ends) == case['config']['world_size'] and recovery['first_step_ns'] == max(row['at_ns'] for row in ends), 'restart first-step time differs from full-gang completion')
    for case in e.all_cases('rank_kill', 'partition'):
        plan = e.expected[case['id']]['faults'][0]; faults = need(case, 'faults')
        require(len(faults) == 1, 'unexpected fault count'); fault = faults[0]
        require(fault['kind'] == plan['kind'] and fault['rank'] == plan['rank'] and fault['observed_trigger_step'] == plan['trigger_step'], 'wrong worker failure injection')
        if plan['kind'] == 'SIGKILL':
            require(fault['phase'] == plan['phase'] and fault['signal'] == fault['wait_status_signal'] == 9 and fault['syscall_result'] == 0 and fault['phase_witness'], 'kill not delivered at requested transaction phase')
        else:
            require(fault['scope'] == 'all_worker_tcp' and fault['trace_ref'] and fault['dropped_packets'] > 0, 'worker network partition not observed')
            require(fault['release_ns'] - fault['at_ns'] >= 40_000_000_000, 'partition ended early')
        recoveries = need(case, 'recoveries'); require(len(recoveries) == 1, 'whole-job restart missing/duplicated')
        r = recoveries[0]
        launch = r['started_ns'] - fault['at_ns']
        first = r['first_step_ns'] - fault['at_ns']
        require(0 <= launch <= 30_000_000_000 and launch <= first <= 90_000_000_000,
                f"{case['id']}: restored cohort started after {launch / 1e9:.3f}s and completed its "
                f"first step after {first / 1e9:.3f}s (limits 30s and 90s)")
        require(r['source_step'] == _latest_valid(case, r['started_ns']) and not r['manual_commands'], 'restart skipped latest commit or needed intervention')
        require(r['first_step'] == (0 if r['source_step'] is None else r['source_step'] + 1), 'restart used wrong data cursor')
        new = [w for w in case['attempts'] if w['attempt_id'] == r['attempt_id']]
        require(len(new) == case['config']['world_size'] and all(w['restore_step'] == r['source_step'] for w in new), 'only part of job restarted/restored')
        check_worker_separation(case)
        require(any(x['record']['event'] == 'eval_end' and x['at_ns'] > r['started_ns'] for x in e.audit(case)), 'stateful eval RNG unexercised after restart')
    check_partition_trial(e)


def check_distributed_metrics(e):
    for case in e.all_cases():
        audit = e.audit(case); samples = _prometheus(case['prometheus']); world = case['config']['world_size']
        for rank in range(world):
            last = [r for r in audit if r['record']['event'] == 'step_end' and r['record']['rank'] == rank][-1]
            begin = next(r for r in audit if r['record']['event'] == 'step_begin' and r['record']['rank'] == rank and r['record']['step'] == last['record']['step'] and r['record']['attempt_id'] == last['record']['attempt_id'])
            expected = (last['at_ns'] - begin['at_ns']) / 1e9
            key = ('train_step_duration_seconds', tuple(sorted({'job': case['job_id'], 'rank': str(rank)}.items())))
            require(key in samples and abs(samples[key] - expected) <= expected * .2, 'per-rank step-duration metric missing/inaccurate')
        final = {}
        for row in audit:
            if row['record']['event'] == 'step_end': final[(row['record']['step'], row['record']['rank'])] = row
        steps = sorted(e.last_steps(case))[-30:]
        first = max(final[(steps[0], rank)]['at_ns'] for rank in range(world))
        last = max(final[(steps[-1], rank)]['at_ns'] for rank in range(world))
        expected = (len(steps) - 1) * 32 * 1e9 / (last - first)
        key = ('train_samples_per_second', (('job', case['job_id']),))
        require(key in samples and abs(samples[key] - expected) <= expected * .2, 'job throughput uses wrong units/rank aggregation')
        if e.expected[case['id']]['kind'] == 'single' and world > 1:
            flows = need(case, 'gradient_collectives')
            for rank in range(world):
                rank_flows = {x['step']: x for x in flows if x['rank'] == rank}
                require(set(rank_flows) == set(range(case['config']['max_steps'])), 'external gradient collective step clock incomplete')
                require(all(x['trace_ref'] and x['bytes'] == e.reference(case)['gradient_bytes'] for x in rank_flows.values()), 'collective traffic is not the canonical gradient buffer')
                # Same stable interval, excluding an evaluation at either endpoint.
                external = rank_flows[38]['end_ns'] - rank_flows[8]['end_ns']
                observed = final[(38, rank)]['at_ns'] - final[(8, rank)]['at_ns']
                if abs(external - observed) > observed * .05:
                    raise MissingEvidence('external step clock differs by >5%; evaluator timing audit required')
