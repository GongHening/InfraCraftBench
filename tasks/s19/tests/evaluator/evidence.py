"""Evidence model for S19: strict loading, identity binding and shared reducers.

Nothing here imports torch or submission code. Missing evaluator evidence raises
Missing (INCONCLUSIVE); a contract violation by the system under test raises
Failure (FAIL). Values produced by the SUT are always validated before use.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import contextmanager
import hashlib
import json
import math
from pathlib import Path
from statistics import median

from link_receipt import dropped_packets
import plan as plan_module
import schedule_model as model

HERE = Path(__file__).resolve().parent
NS = 1_000_000_000
STAGES = 4
TERMINAL = ("SUCCEEDED", "FAILED", "CANCELLED")
INCIDENT_EVENTS = ("worker_failed", "peer_aborted", "hang_detected", "attempt_fenced")
PAYLOAD_MIN_BYTES = 4096  # pipeline.md exempts only smaller metadata messages
# Events and states are polled every 0.1 to 0.25 s, files, catalogs and metrics every second. Reactions that
# are faster than the polling can tell apart count as equally fast: no result is below these seconds.
RESOLUTION_S = {**dict.fromkeys(("cancel_s", "crash_detection_s", "budget_exhausted_s", "replacement_s",
                                 "replacement_event_s", "outage_event_s", "commit_event_s"), 0.5),
                **dict.fromkeys(("checkpoint_cleanup_s", "catalog_publish_s", "catalog_cleanup_s",
                                 "commit_gauge_s"), 1.0)}


class Failure(Exception):
    """Confirmed violation by the system under test."""


class Missing(Exception):
    """Evaluator evidence, facility or reference unavailable (INCONCLUSIVE)."""


def require(condition, message):
    if not condition:
        raise Failure(message)


def need(mapping, key):
    if not isinstance(mapping, dict) or key not in mapping:
        gaps = mapping.get("gaps") if isinstance(mapping, dict) else None
        reason = gaps.get(key) if isinstance(gaps, dict) else None
        raise Missing("required evidence field missing: " + str(key) + (f" ({reason})" if reason else ""))
    return mapping[key]


def sut(mapping, key, what):
    """Field of a document produced by the SUT; absence is a contract violation."""
    if not isinstance(mapping, dict) or key not in mapping:
        raise Failure(f"{what}: missing field {key!r}")
    return mapping[key]


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key " + repr(key))
        result[key] = value
    return result


def _reject(value):
    raise ValueError("non-finite JSON number " + value)


def loads(text):
    return json.loads(text, object_pairs_hook=_unique, parse_constant=_reject)


def sut_json(text, what):
    try:
        return loads(text)
    except (TypeError, ValueError) as error:
        raise Failure(f"{what}: invalid JSON: {error}") from error


def sha256_file(path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def beneath(root: Path, relative) -> Path:
    if root is None:
        raise Missing("no capture directory")
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
        raise Missing("unsafe evidence path: " + repr(relative))
    current = root
    for part in Path(relative).parts:
        current = current / part
        if current.is_symlink():
            raise Missing("symlink in evidence path: " + relative)
    path = root / relative
    if not path.resolve().is_relative_to(root.resolve()):
        raise Missing("evidence path escapes the capture: " + relative)
    if not path.exists():
        raise Missing("captured artifact missing: " + relative)
    return path


class Schemas:
    """Draft 2020-12 validation; jsonschema absent means INCONCLUSIVE, never PASS."""

    def __init__(self, directory: Path):
        self.directory = directory
        self._validators = {}

    def validator(self, name):
        if name not in self._validators:
            try:
                from jsonschema import Draft202012Validator
            except ImportError as error:
                raise Missing("jsonschema is not installed; cannot validate " + name) from error
            self._validators[name] = Draft202012Validator(loads((self.directory / name).read_text()))
        return self._validators[name]

    def check(self, name, value, what):
        errors = sorted(self.validator(name).iter_errors(value), key=lambda error: list(error.absolute_path))
        if errors:
            location = "/".join(str(part) for part in errors[0].absolute_path)
            raise Failure(f"{what} violates {name} at '{location}': {errors[0].message}")


class Evidence:
    def __init__(self, request, capture_root=None, capture=None, references=None, reference_errors=None,
                 submission=None):
        self.request = request
        self.root = capture_root
        self.capture = capture
        self.references = references or {}
        self.reference_errors = reference_errors or {}
        self.submission = submission
        self.schemas = Schemas(HERE / "contracts/task/interfaces")
        self.planned = {row["id"]: row for row in request["cases"]}
        self._actual = None
        self._cache = {}
        self._durations = defaultdict(list)
        self._invalid_metrics = set()
        self._measuring = True
        self.performance_diagnostics = {}

    def diagnostic(self, check, seed):
        return self.performance_diagnostics.setdefault(check, {}).setdefault(str(seed), {})

    def performance_exemptions(self, rows):
        """Only a complete, verified outage without any checkpoint rename can be exempt."""
        passed = {row["id"] for row in rows if row["status"] == "PASS"}
        outages = self.performance_diagnostics.get("S19-REC-006", {})
        if ("outage_event_s" not in self._durations and "outage_event_s" not in self._invalid_metrics
                and {"S19-REC-006", "S19-CKP-001"} <= passed
                and self.request.get("seeds") == plan_module.SEEDS
                and set(outages) == {str(seed) for seed in plan_module.SEEDS}
                and all(row.get("capture_verified") is True and row.get("outage_commits") == 0
                        for row in outages.values())):
            return {"outage_event_s": "No checkpoint was committed during any verified controller outage."}
        return {}

    def measure(self, name, elapsed_ns):
        """Keep evaluator-clock samples separate from functional verdicts."""
        if not self._measuring:
            return
        if type(elapsed_ns) not in (int, float) or elapsed_ns < 0 or not math.isfinite(elapsed_ns):
            self._invalid_metrics.add(name)
            return
        self._durations[name].append(elapsed_ns / NS)

    @contextmanager
    def unmeasured(self):
        """Judge a case whose latencies come from its fault plan without adding them to the metrics."""
        self._measuring = False
        try:
            yield
        finally:
            self._measuring = True

    @property
    def performance_metrics(self):
        return {key: max(median(samples), RESOLUTION_S.get(key, 0)) for key, samples in self._durations.items()
                if key not in self._invalid_metrics}

    # capture access -------------------------------------------------------
    def runtime(self):
        if self.capture is None:
            raise Missing("nothing was captured")
        return self.capture

    def actual_cases(self):
        if self._actual is None:
            rows = need(self.runtime(), "cases")
            ids = [row.get("id") for row in rows]
            if len(ids) != len(set(ids)):
                raise Missing("duplicate case identity in capture")
            self._actual = {row["id"]: row for row in rows}
        return self._actual

    def plan(self, case):
        """Planned case; a reference-platform pair carries plan_id of its candidate case."""
        return self.planned[case.get("plan_id", case["id"])]

    def spec(self, case):
        return plan_module.normalized(self.plan(case)["spec"])

    def cached(self, name, compute):
        if ("global", name) not in self._cache:
            self._cache[("global", name)] = compute()
        return self._cache[("global", name)]

    def case(self, case_id):
        planned = self.planned.get(case_id)
        if planned is None:
            raise RuntimeError("verifier asked for an unplanned case " + case_id)
        actual = self.actual_cases().get(case_id)
        if actual is None:
            raise Missing("case not collected: " + case_id)
        if (need(actual, "spec") != planned["spec"] or actual.get("kind") != planned["kind"]
                or actual.get("seed") != planned["seed"]):
            raise Missing(case_id + ": driver submitted a different job than planned")
        outcome = need(actual, "outcome")
        if outcome == "infra_error":
            raise Missing(case_id + ": infrastructure error: " + str(actual.get("reason")))
        if outcome == "agent_fail":
            raise Failure(case_id + ": " + str(actual.get("reason") or "observed protocol violation or crash"))
        if outcome != "collected":
            raise Missing(case_id + ": unknown outcome " + repr(outcome))
        need(actual, "job_id")
        if planned["kind"] == "partition":
            # Other recovery checks also assume an actual partition took place.
            self.faults(actual, "link_drop")
        return actual

    def cases(self, seed, *kinds):
        """The cases of these kinds. Without a kind all but the compound ones, which have a check of their own."""
        kinds = kinds or plan_module.SIMPLE_KINDS
        ids = [cid for cid, row in self.planned.items() if row["seed"] == seed and row["kind"] in kinds]
        if not ids:
            raise RuntimeError(f"no planned case for seed {seed} kinds {kinds}")
        # A partial development run may omit any case. Examine the observations
        # that are available before reporting incomplete evaluator coverage.
        first_missing = None
        for cid in ids:
            try:
                case = self.case(cid)
            except Missing as error:
                if first_missing is None:
                    first_missing = error
                continue
            yield case
        if first_missing is not None:
            raise first_missing

    def compound(self, seed):
        """The compound cases that were collected. Their own checks report the others."""
        for cid, row in self.planned.items():
            if row["seed"] == seed and row["kind"] in plan_module.COMPOUND_KINDS:
                try:
                    case = self.case(cid)
                except (Failure, Missing):
                    continue
                yield case

    def deployments(self, seed):
        """Every planned case of the seed with a deployment record, also when its job could not be observed."""
        missing = None
        for cid, planned in self.planned.items():
            if planned["seed"] != seed:
                continue
            actual = self.actual_cases().get(cid)
            if actual is None or "deployment" not in actual:
                missing = missing or Missing("no deployment observed for " + cid)
                continue
            yield actual
        if missing is not None:
            raise missing

    def jsonl(self, case, field):
        key = (case["id"], field)
        if key not in self._cache:
            path = beneath(self.root, need(case, field))
            rows = []
            for number, line in enumerate(path.read_text().splitlines(), 1):
                if not line.strip():
                    continue
                try:
                    rows.append(loads(line))
                except ValueError as error:
                    raise Missing(f"{case['id']}: corrupt {field} line {number}: {error}") from error
            self._cache[key] = rows
        return self._cache[key]

    def copied_json(self, relative, what):
        return sut_json(beneath(self.root, relative).read_text(), what)

    # processes and attempts -------------------------------------------------
    def stage_processes(self, case):
        key = (case["id"], "stage_processes")
        if key not in self._cache:
            rows = []
            for proc in need(case, "processes"):
                if need(proc, "role") != "stage":
                    continue
                env = need(proc, "env")
                stage = env.get("HERON_STAGE")
                require(env.get("HERON_JOB_ID") == case["job_id"] and env.get("HERON_ATTEMPT_ID")
                        and stage in ("0", "1", "2", "3") and env.get("HERON_STAGES") == "4",
                        f"{case['id']}: stage process {proc.get('pid')} lacks the HERON_* launch identity")
                rows.append({**proc, "attempt_id": env["HERON_ATTEMPT_ID"], "stage": int(stage)})
            require(rows, f"{case['id']}: the job started no stage process")
            self._cache[key] = rows
        return self._cache[key]

    def attempts(self, case):
        """Attempts ordered by their first process start."""
        key = (case["id"], "attempts")
        if key not in self._cache:
            grouped = defaultdict(list)
            for proc in self.stage_processes(case):
                grouped[proc["attempt_id"]].append(proc)
            out = []
            for attempt_id, procs in grouped.items():
                ends = [p.get("end_ns") for p in procs]
                out.append({"attempt_id": attempt_id, "processes": procs,
                            "start_ns": min(need(p, "start_ns") for p in procs),
                            "end_ns": None if any(end is None for end in ends) else max(ends)})
            self._cache[key] = sorted(out, key=lambda row: row["start_ns"])
        return self._cache[key]

    # audit ------------------------------------------------------------------
    def split_step(self, case):
        """The step whose optimizer update the evaluator splits in the first attempt, or None."""
        return next((fault["trigger_step"] for fault in self.plan(case)["faults"]
                     if fault.get("phase") == "split_update"), None)

    def audit(self, case):
        key = (case["id"], "audit")
        if key in self._cache:
            return self._cache[key]
        registry = {(p["node"], p["pid"]): p for p in self.stage_processes(case)}
        sequences = {}
        previous = -1
        out = []
        split = self.split_step(case)
        generations = defaultdict(int)
        for row in self.jsonl(case, "audit_path"):
            at_ns, record = need(row, "at_ns"), need(row, "record")
            if type(at_ns) is not int or at_ns < previous:
                raise Missing(case["id"] + ": audit collector clock disorder")
            previous = at_ns
            proc = registry.get((row.get("node"), row.get("pid")))
            if proc is None:
                raise Missing(case["id"] + ": audit row from a process absent from the exec registry")
            self.schemas.check("audit.schema.json", record, case["id"] + " audit record")
            require((record["job_id"], record["attempt_id"], record["stage"])
                    == (case["job_id"], proc["attempt_id"], proc["stage"]),
                    f"{case['id']}: audit identity differs from the launch identity of pid {row['pid']}")
            ident = (row["node"], row["pid"])
            require(record["seq"] == sequences.get(ident, -1) + 1,
                    f"{case['id']}: audit records of pid {row['pid']} lost or reordered")
            sequences[ident] = record["seq"]
            item = {**record, "at_ns": at_ns, "node": row["node"], "pid": row["pid"]}
            if split is not None:
                # Keep physical attempt IDs intact. Only the pre-replacement copy
                # of the split step needs a separate numerical/schedule key.
                owner = item["attempt_id"], item["stage"]
                if item["event"] == "group_ready":
                    generations[owner] += 1
                item["generation"] = generations[owner]
                first = self.attempts(case)[0]["attempt_id"]
                if item.get("step") == split and generations[owner] == 1 and item["attempt_id"] == first:
                    item["discarded"] = True
            out.append(item)
        self._cache[key] = out
        return out

    def events_of(self, case, event):
        return [row for row in self.audit(case) if row["event"] == event]

    def compute_ops(self, case):
        """{(attempt, stage, step): [op]} with properly nested begin/end records."""
        key = (case["id"], "ops")
        if key in self._cache:
            return self._cache[key]
        result = defaultdict(list)
        open_op = {}
        for row in self.audit(case):
            event = row["event"]
            if event not in ("fwd_begin", "fwd_end", "bwd_begin", "bwd_end"):
                continue
            ident = (row["attempt_id"], row["stage"], row["node"], row["pid"])
            kind = "F" if event.startswith("fwd") else "B"
            if event.endswith("_begin"):
                require(ident not in open_op, f"{case['id']}: stage {row['stage']} began {kind}{row['mb']} "
                        "before the previous compute operation ended")
                op = {"kind": kind, "mb": row["mb"], "step": row["step"], "rows": row["rows"],
                      "begin_ns": row["at_ns"], "end_ns": None, "recompute": row.get("recompute"),
                      "sample_digest": row.get("sample_digest"), "pid": row["pid"]}
                open_op[ident] = op
                result[(step_owner(row), row["stage"], row["step"])].append(op)
            else:
                op = open_op.pop(ident, None)
                require(op is not None and (op["kind"], op["mb"], op["step"]) == (kind, row["mb"], row["step"]),
                        f"{case['id']}: unmatched {event} for micro-batch {row['mb']} step {row['step']}")
                op["end_ns"] = row["at_ns"]
                op["mb_loss_hex"] = row.get("mb_loss_hex")
        require(result, f"{case['id']}: no forward/backward audit records")
        self._cache[key] = dict(result)
        return self._cache[key]

    def step_ends(self, case):
        """{(attempt, stage, step): row}; duplicates are contract violations."""
        key = (case["id"], "step_ends")
        if key not in self._cache:
            out = {}
            for row in self.events_of(case, "step_end"):
                ident = (step_owner(row), row["stage"], row["step"])
                require(ident not in out, f"{case['id']}: duplicate step_end {ident}")
                out[ident] = row
            require(out, f"{case['id']}: no stage completed a training step")
            self._cache[key] = out
        return self._cache[key]

    def completed_steps(self, case):
        """{(attempt, step): completion_ns} for steps ended by all four stages of an attempt."""
        key = (case["id"], "completed")
        if key not in self._cache:
            grouped = defaultdict(dict)
            for (attempt, stage, step), row in self.step_ends(case).items():
                if not row.get("discarded"):
                    grouped[(attempt, step)][stage] = row["at_ns"]
            self._cache[key] = {ident: max(stages.values()) for ident, stages in grouped.items()
                                if set(stages) == set(range(STAGES))}
        return self._cache[key]

    def step_durations(self, case, attempt_id):
        """{step: E_t - E_(t-1)} for consecutive completed steps of one attempt."""
        done = {step: at for (attempt, step), at in self.completed_steps(case).items() if attempt == attempt_id}
        return {step: done[step] - done[step - 1] for step in done if step - 1 in done}

    def restores(self, case, attempt_id):
        return [row for row in self.events_of(case, "restore") if row["attempt_id"] == attempt_id]

    # other streams -------------------------------------------------------------
    def p2p(self, case):
        return self.jsonl(case, "p2p_path")

    def fs_events(self, case):
        return self.jsonl(case, "fs_path")

    def scrapes(self, case):
        return self.jsonl(case, "metrics_path")

    def job_root(self, case):
        return "/shared/ckpt/" + case["job_id"] + "/"

    def observed_events(self, case, event_type=None):
        rows = []
        for row in need(case, "event_observations"):
            event = need(row, "event")
            if event_type is None or (isinstance(event, dict) and event.get("type") == event_type):
                rows.append(row)
        return rows

    def final_events(self, case):
        events = need(case, "events_final")
        require(isinstance(events, list), f"{case['id']}: events response is not a list")
        return events

    def terminal(self, case):
        """(state, first observation ns) of the first terminal status, or (None, None)."""
        for snap in need(case, "status_history"):
            body = snap.get("body")
            if snap.get("status") == 200 and isinstance(body, dict) and body.get("state") in TERMINAL:
                return body["state"], snap["at_ns"]
        return None, None

    def require_terminal(self, case, expected):
        state, _ = self.terminal(case)
        require(state == expected, f"{case['id']}: terminal state {state}, expected {expected}")

    def _partition_receipt(self, case, target, fault):
        try:
            detail = loads(fault["detail"])
            nodes = []
            for stage in target["link"]:
                proc, = (p for p in self.stage_processes(case) if p["stage"] == stage
                         and p["attempt_id"] == fault["attempt_id"]
                         and p["start_ns"] <= fault["at_ns"]
                         and (p["end_ns"] is None or p["end_ns"] >= fault["at_ns"]))
                nodes.append(proc["node"])
            addresses = [case["deployment"]["addresses"][node] for node in nodes]
            counts = dropped_packets(detail)
            if (type(detail["netns"]) is not int or detail["netns"] <= 0
                    or len(set(addresses)) != 2 or detail["nodes"] != nodes or detail["addresses"] != addresses
                    or not fault["at_ns"] + target["duration_seconds"] * NS <= detail["sample_ns"] <= fault["release_ns"]
                    or not sum(counts.values()) or counts != detail["dropped_packets"]):
                raise ValueError("partition scope, timing or counters do not match")
        except (KeyError, TypeError, IndexError, ValueError) as error:
            raise Missing(f"{case['id']}: incomplete partition evidence: {error}") from error

    def faults(self, case, kind=None):
        planned = self.plan(case)["faults"]
        delivered = need(case, "faults")
        # The faults of a compound case wait for reactions of the system, which can stay away. Its check
        # judges that. The receipts must still describe the planned prefix in delivery order.
        partial = case["kind"] in plan_module.COMPOUND_KINDS
        if len(delivered) > len(planned) or len(delivered) < len(planned) and not partial:
            raise Missing(f"{case['id']}: fault plan not fully delivered ({len(delivered)}/{len(planned)})")
        rows = []
        for target, fault in zip(planned, delivered):
            for field in ("id", "kind", "stage", "link", "checkpoint_step"):
                if field in target and need(fault, field) != target[field]:
                    raise Missing(f"{case['id']}: receipt for {target['id']} differs from planned {field}")
            if need(fault, "effective") is not True:
                raise Missing(f"{case['id']}: fault {fault.get('id')} was not effective: {fault.get('detail')}")
            need(fault, "at_ns")
            if target["kind"] == "link_drop":
                self._partition_receipt(case, target, fault)
            if kind is None or fault.get("kind") == kind:
                rows.append(fault)
        return rows

    def publications(self, case):
        """Every archived publication, including earlier attempts at a recomputed step."""
        key = (case["id"], "publications")
        if key not in self._cache:
            out = []
            for row in sorted(need(case, "commits"), key=lambda r: need(r, "rename_ns")):
                step = need(row, "step")
                manifest = self.copied_json(need(row, "manifest_copy"), f"{case['id']} manifest step {step}")
                out.append({**row, "manifest": manifest})
            require(out or self.plan(case)["expect_terminal"] != "SUCCEEDED",
                    f"{case['id']}: no checkpoint was committed")
            self._cache[key] = out
        return self._cache[key]

    def commits(self, case):
        """The final version of each step, for catalog and retention checks."""
        return {row["step"]: row for row in self.publications(case)}

    # numerical reference ---------------------------------------------------
    def reference(self, case):
        key = plan_module.reference_key(self.plan(case)["spec"])
        if key not in self.references:
            raise Missing("single-process reference unavailable for %r: %s"
                          % (key, self.reference_errors.get(key, "not computed")))
        return self.references[key]


def step_owner(row):
    return row["attempt_id"] + ("#discarded" if row.get("discarded") else "")


def compare_trajectory(e: Evidence, case, *, require_complete: bool):
    """Every step_end of every attempt equals the reference; optionally all steps completed."""
    ref = e.reference(case)
    steps = ref["steps"]
    for (attempt, stage, step), row in sorted(e.step_ends(case).items(), key=lambda item: item[0][2]):
        require(0 <= step < len(steps), f"{case['id']}: step {step} outside the job")
        expected = steps[step]
        where = f"{case['id']} attempt {attempt} stage {stage} step {step}"
        require(row["grad_norm_hex"] == expected["grad_norm_hex"],
                f"{where}: global gradient norm {row['grad_norm_hex']} != reference {expected['grad_norm_hex']}")
        require(row["lr_hex"] == expected["lr_hex"], f"{where}: learning rate differs from the reference")
        require(row["param_sha256"] == expected["stages"][stage]["param_sha256"],
                f"{where}: parameters after the update differ from the reference")
        if stage == STAGES - 1:
            require(row.get("loss_hex") == expected["loss_hex"],
                    f"{where}: step loss {row.get('loss_hex')} != reference {expected['loss_hex']}")
        if stage in (0, STAGES - 1):
            require(row.get("sample_digest") == expected["sample_digest"], f"{where}: step samples differ")
    if require_complete:
        done = {step for (_, step) in e.completed_steps(case)}
        missing = sorted(set(range(len(steps))) - done)
        require(not missing, f"{case['id']}: steps never completed by any attempt: {missing[:8]}")


def incident_free(e: Evidence, case):
    types = Counter(event.get("type") for event in e.final_events(case) if isinstance(event, dict))
    bad = {kind: types[kind] for kind in INCIDENT_EVENTS if types[kind]}
    require(not bad, f"{case['id']}: healthy job reported incidents {bad}")
    attempts = e.attempts(case)
    require(len(attempts) == 1, f"{case['id']}: healthy job ran {len(attempts)} attempts")


def micro_sizes(e: Evidence, case):
    return model.sizes(e.spec(case)["micro_batches"])
