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

SECOND = 1_000_000_000
NODES = {"controller", "worker-0", "worker-1", "worker-2", "worker-3"}
# The jobs that have to succeed, except the one that loses power: F3D3-POWER-LOSS judges everything about that
# one, so that state which did not survive is charged once.
ORDINARY = ("single", "kill", "rank_kill", "corruption", "enospc_retry", "enospc_fail", "operations", "gang_late")
# Those of them in which the platform has to replace a cohort.
RECOVERING = ("kill", "rank_kill", "corruption")


class Failure(Exception):
    pass


class MissingEvidence(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Failure(message)


def witnessed(condition, message):
    """What the evaluator owes. Without it there is no verdict on the submission."""
    if not condition:
        raise MissingEvidence(message)


class Case(dict):
    """The observations of one case. Reading a field that is missing says why it is."""

    def __missing__(self, key):
        if key in self.get("violations", {}):
            raise Failure(self["violations"][key])
        raise MissingEvidence(f"{key}: {self.get('unobserved', {}).get(key, 'required evidence field missing')}")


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
    try:
        return struct.pack("<f" if width == 32 else "<d", value).hex()
    except OverflowError as error:
        raise Failure(f"metric value {value} is outside the float32 range") from error


def validates(validator, value, description):
    from jsonschema import ValidationError
    try:
        validator.validate(value)
    except ValidationError as error:
        raise Failure(description + ": " + error.message) from error


def faults_of(plan, check):
    """The places in the plan of the faults that one check judges, with what the platform did after them.

    takeover  the kill of the controller while it replaces a cohort, and the kill of the rank before that
    windows   the kills between the operations of a publication, and after the last one
    stall     the stop of a rank
    other     every other fault"""
    faults, places = plan["faults"], range(len(plan["faults"]))
    phases = [fault.get("phase") for fault in faults]
    chosen = {
        "takeover": {place for place in places if "relaunch" in phases[place:place + 2]},
        "windows": {place for place in places
                    if faults[place].get("target") == "worker" and phases[place] in ("published", "completion")},
        "stall": {place for place in places if faults[place]["kind"] == "SIGSTOP"},
    }
    chosen["other"] = set(places).difference(*chosen.values())
    return sorted(chosen[check])


class Evidence:
    def __init__(self, submission, base, root=None, capture=None, references=None, dataset=None):
        self.submission, self.base, self.root = submission, base, root
        self.capture, self.references, self.dataset = capture, references or {}, dataset
        self.expected = {row["id"]: row for row in cases()}
        # What a check could not judge: failed because of the submission, missing for any other reason.
        self.failed, self.missing = [], []
        self._validators = {}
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
        if card not in self._validators:
            from jsonschema import Draft202012Validator
            import yaml
            schemas = yaml.safe_load((self.base / "task/interfaces" / card).read_text())["components"]["schemas"]
            self._validators[card] = {key: Draft202012Validator(schema) for key, schema in schemas.items()}
        validates(self._validators[card][name], value, description)

    def error(self, command, exit_code, code, description):
        """Check a failed --json command: its exit code, an empty stdout and one Error object on stderr."""
        body = parse_json(command["stderr"])
        self.validate("Error", body, description + ": malformed error object")
        error = body["error"]
        require((command["exit_code"], error["code"]) == (exit_code, code),
                f"{description}: exit {command['exit_code']} {error['code']} instead of {exit_code} {code}")
        require(command["stdout"] == "", description + ": stdout is not empty")
        require(error["retryable"] is (code == "UNAVAILABLE"), description + ": wrong retryable flag")

    def all_cases(self, *kinds, check=None, optional=()):
        """The collected cases of the given kinds; with a check (faults_of), those with a fault that it judges.

        A case that was not collected counts against the check that asks for it, unless its kind is optional."""
        actual = need(self.runtime(), "cases")
        witnessed(len(actual) == len({row["id"] for row in actual}), "duplicate evidence case")
        actual = {row["id"]: row for row in actual}
        selected = []
        for case_id, plan in self.expected.items():
            if plan["kind"] not in kinds or check and not faults_of(plan, check):
                continue
            case = actual.get(case_id, {"outcome": "missing", "reason": "case not collected"})
            if case["outcome"] == "collected":
                witnessed(need(case, "config") == plan["job"] and need(case, "kind") == plan["kind"],
                          case_id + ": config/kind changed")
                selected.append(Case(case))
            elif plan["kind"] not in optional:
                (self.failed if case["outcome"] == "agent_fail" else self.missing).append(
                    f"{case_id}: {case['outcome']}: {need(case, 'reason')}")
        return selected

    def apply(self, predicate, case):
        """Judge one case. What is missing of it is noted, so that it does not hide a failure somewhere else."""
        try:
            predicate(self, case)
        except Failure:
            raise
        except MissingEvidence as error:
            self.missing.append(f"{case['id']}: {error}")
        except Exception as error:
            # A malformed observation, or a defect of this file. Neither is a verdict on the submission.
            self.missing.append(f"{case['id']}: {type(error).__name__}: {error}")

    def judge(self, predicate, *kinds, check=None, optional=()):
        """Apply a predicate to every selected case, and return these."""
        selected = self.all_cases(*kinds, check=check, optional=optional)
        for case in selected:
            try:
                self.apply(predicate, case)
            except Failure as error:
                raise Failure(f"{case['id']}: {error}") from error
        return selected

    def judge_jobs(self, predicate, *needed):
        """Apply a predicate to every job that came to its end, whatever happened to it on the way.

        A job that did not is charged to the check of its fault. This check needs the undisturbed jobs, those of
        the kinds it names, and one in which the platform had to replace a cohort."""
        needed = {"single", *needed}
        selected = self.judge(predicate, *dict.fromkeys((*ORDINARY, *sorted(needed))), optional=set(ORDINARY) - needed)
        planned = any(plan["kind"] in RECOVERING for plan in self.expected.values())
        if planned and not any(case["kind"] in RECOVERING for case in selected):
            self.all_cases(*RECOVERING)  # Say why there is none.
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
            require(rows, "no training audit records")
            own, sequences, previous_time = [], {}, -1
            attempts = {(row["attempt_id"], row["rank"]): row for row in need(case, "attempts")}
            strays = {row["pid"] for row in case.get("stray_attempts", ())}
            for row in rows:
                record = need(row, "record")
                validates(validator, record, "invalid workload audit record")
                require(type(need(row, "at_ns")) is int and row["at_ns"] >= previous_time, "audit clock disorder")
                previous_time = row["at_ns"]
                if row["pid"] in strays:
                    continue  # A job that had to wait trained. This is judged where it was submitted.
                attempt_id = (record["attempt_id"], record["rank"])
                require(attempt_id in attempts and row["pid"] == attempts[attempt_id]["pid"]
                        and row["node"] == attempts[attempt_id]["node"], "unverified audit peer")
                require(record["job_id"] == case["job_id"], "audit job mismatch")
                require(record["seq"] == sequences.get(attempt_id, -1) + 1, "audit record lost/reordered")
                sequences[attempt_id] = record["seq"]
                own.append(row)
            self._audit_cache[case["id"]] = own
        return self._audit_cache[case["id"]]

    def last_steps(self, case):
        return {row["record"]["step"]: row for row in self.audit(case) if row["record"]["event"] == "step_end" and row["record"]["rank"] == 0}

    def state(self, commit):
        relative = commit["snapshot"]
        if relative not in self._state_cache:
            self._state_cache[relative] = state_digests(self.path(relative))
        return self._state_cache[relative]

    def manifest_digest(self, commit):
        return sha256(self.path(commit["snapshot"]) / "manifest.json")

    def commits(self, case):
        """The commits of a job that the platform has to stand by.

        A publication that was interrupted may be removed instead of completed (idtrain.md), also when a flush for
        another reason has made it durable. It counts from its use on: a list, an event or a restore."""
        reported = {(row["details"].get("step"), row["details"].get("manifest_sha256")) for row in case["events"]
                    if row["type"] == "checkpoint_committed"}
        return [commit for commit in case["commits"] if not commit["interrupted"] or commit["removed_ns"] is None
                or commit["first_listed_ns"] is not None or (commit["step"], self.manifest_digest(commit)) in reported
                or any(read["step"] == commit["step"] and commit["publish_ns"] <= read["open_ns"] < commit["removed_ns"]
                       for read in case["restore_reads"])]


def observed_rank(case, fault):
    """Bind a signal to exactly one independently observed lifetime of the planned rank."""
    if fault.get("target") != "worker" or type(fault.get("at_ns")) is not int:
        return None
    matches = [worker for worker in case["attempts"]
               if (worker["attempt_id"], worker["rank"]) == (fault.get("attempt_id"), fault.get("rank"))]
    if len(matches) != 1:
        return None
    worker, = matches
    if ((worker["node"], worker["pid"], worker["start_time_ticks"])
            != (f"worker-{worker['rank']}", fault.get("pid"), fault.get("start_time_ticks"))
            or worker["start_ns"] > fault["at_ns"]):
        return None
    return worker


def completed_before_signal(case, fault):
    """At completion an already ended process needs no signal. A null signal alone proves nothing."""
    worker = observed_rank(case, fault)
    return (worker is not None and type(worker.get("end_ns")) is int
            and worker["end_ns"] >= worker["start_ns"] and fault["at_ns"] == fault.get("exit_observed_ns")
            and fault.get("exit_observation") in ("pidfd_open", "pidfd_exit")
            and any(commit["step"] == fault["observed_trigger_step"] and commit["attempt_id"] == fault["attempt_id"]
                    and commit["durable_ns"] <= fault["at_ns"] for commit in case["commits"]))


def observed_stop(case, fault):
    """A successful SIGSTOP, the stable stopped thread set and the fate of that same process."""
    stopped = fault.get("stopped_ns")
    threads = fault.get("stopped_threads")
    if (fault.get("signal") != 19 or type(stopped) is not int or not threads
            or "continued_ns" not in fault or "ended_ns" not in fault):
        return False
    worker = observed_rank(case, fault)
    if worker is None or stopped <= fault["at_ns"]:
        return False
    if not all(isinstance(pair, (list, tuple)) and len(pair) == 2 and type(pair[0]) is int and pair[0] > 0
               and type(pair[1]) is int and pair[1] >= 0 for pair in threads):
        return False
    starts = dict(threads)
    if len(starts) != len(threads) or starts.get(worker["pid"]) != worker["start_time_ticks"]:
        return False
    if fault["continued_ns"] is not None:
        return type(fault["continued_ns"]) is int and fault["continued_ns"] >= stopped
    return (type(fault["ended_ns"]) is int and fault["ended_ns"] >= stopped
            and type(worker.get("end_ns")) is int and worker["end_ns"] >= stopped)


def confirm_power_cut(e, case, fault):
    """Bind a power cut to the live cohort, its audit phase and, for a publication, the actual rollback."""
    cut, step, attempt = fault["at_ns"], fault["observed_trigger_step"], fault["attempt_id"]
    witness, shown = need(fault, "phase_witness"), need(fault, "shown")
    victims = need(fault, "killed_by_node")
    killed = [task for tasks in victims.values() for task in tasks]
    witnessed(fault["signal"] == 9 and set(victims) == NODES and all(victims.values())
              and len(killed) == len(set(fault["killed"]))
              and sorted(task["pid"] for task in killed) == sorted(fault["killed"])
              and all(cut <= task["at_ns"] < fault["start_ns"] for task in killed),
              "no confirmed power cut on all five nodes")
    witnessed(shown["at_ns"] <= need(shown, "end_ns") <= cut < fault["start_ns"] <= fault["ready_ns"],
              "the client reads, cut and restart are out of order")
    volumes = need(fault, "local_volumes")
    witnessed(set(volumes) == NODES, "missing local volume evidence")
    for node, volume in volumes.items():
        witnessed(max(task["at_ns"] for task in killed) <= volume["checked_ns"] <= fault["start_ns"]
                  and 0 <= volume["flushed"] <= volume["files"] and len(volume["restored"]) <= volume["files"]
                  and all(row["before_sha256"] != row["after_sha256"] == row["flushed_sha256"]
                          for row in volume["restored"]), f"invalid local rollback evidence on {node}")
    workers = [row for row in case["attempts"] if row["attempt_id"] == attempt]
    ranks = {row["rank"]: row for row in workers}
    expected = set(range(case["config"]["world_size"]))
    witnessed(len(workers) == len(expected) and set(ranks) == expected and all(
        row["node"] == f"worker-{rank}" and row["start_ns"] <= shown["at_ns"] and cut <= need(row, "end_ns")
        and any(task["pid"] == row["pid"] and task["start_time_ticks"] == row["start_time_ticks"]
                for task in victims[row["node"]])
        for rank, row in ranks.items()), "the cut did not reach the active rank cohort")
    phase = "step_begin" if fault["phase"] == "step_compute" else "checkpoint_ready"
    audit = [row for row in e.audit(case) if row["record"]["attempt_id"] == attempt
             and row["record"].get("step") == step]
    observed = [row for row in audit if row["record"]["event"] == phase]
    held = need(witness, "training")
    witnessed(len(held) == len(observed) == len(expected)
              and {row["record"]["rank"] for row in observed} == expected
              and all(row["at_ns"] <= row["received_at_ns"] <= cut
                      and any(raw["record"] == row["record"] and raw["pid"] == row["pid"]
                              and raw["node"] == row["node"] and raw["at_ns"] == row["received_at_ns"] for raw in held)
                      for row in observed), f"no matching all-rank {phase} before the power cut")
    if fault["phase"] == "step_compute":
        # A killed rank cannot finish that step. This also covers delayed audit delivery and a rank
        # that finished between the freeze request and the signal reaching its process.
        witnessed(not any(row["record"]["event"] == "step_end" for row in audit),
                  f"step {step} had finished on a rank before the power cut took effect")
        return
    confirm_power_rollback(case, fault, ranks[0], need(witness, "filesystem"))


def confirm_power_rollback(case, fault, writer, gate):
    """The rename is effective at the gate, but its FUSE reply is released only after the cut."""
    step, cut = fault["observed_trigger_step"], fault["at_ns"]
    root = f"ckpt/{case['job_id']}"
    source, target = f"{root}/.staging-{step}-{fault['attempt_id']}", f"{root}/{step}"
    witnessed(gate["op"] == "rename" and gate["source"] == source and gate["path"] == target
              and gate["process_pid"] == writer["pid"] and gate["start_time_ticks"] == writer["start_time_ticks"]
              and gate["inode"] > 0 and writer["start_ns"] <= gate["at_ns"] <= fault["shown"]["at_ns"],
              "the held rename is not the target checkpoint of rank zero")
    signal_ns = next(task["at_ns"] for task in fault["killed_by_node"]["worker-0"] if task["pid"] == writer["pid"])
    matches = [row for row in case["fs_events"] if row["op"] == "rename" and row["result"] == 0
               and row["node"] == "worker-0" and row["pid"] == gate["pid"] and row["inode"] == gate["inode"]
               and row["raw_path"] == "/shared/" + source and row["destination"] == "/shared/" + target
               and row["enter_ns"] <= gate["at_ns"] <= cut <= signal_ns <= row["at_ns"]]
    witnessed(len(matches) == 1, "no matching FUSE rename held through the power cut")
    rename, = matches
    witnessed(not any(row["op"] == "fsync_dir" and row["path"] == "/shared/" + root and row["result"] == 0
                      and gate["at_ns"] <= row["enter_ns"] <= cut for row in case["fs_events"]),
              "the checkpoint name had a directory flush before the cut")
    fields = ("op", "node", "pid", "raw_path", "destination", "inode", "trace_ref")
    witnessed(any(all(change.get(key) == rename[key] for key in fields)
                  and change.get("restored_inode") == rename["inode"]
                  and rename["at_ns"] <= change["undone_ns"] <= fault["start_ns"]
                  for change in need(fault, "undone")), "the held publication was not observably rolled back")


def delivered(e, case, place):
    """The observation of one planned fault, or None when it did not take place as planned.

    A documented interface violation, such as a rejected read, counts against the platform.
    A timeout of the evaluator's own gate leaves the fault unobserved."""
    plan, fault = e.expected[case["id"]]["faults"][place], case["faults"][place]
    what = f"fault {place + 1} ({plan.get('phase', plan['kind'])} at step {plan['trigger_step']})"
    if "undelivered" in fault:
        require(not fault["violation"], f"{what}: {fault['undelivered']}")
        e.missing.append(f"{case['id']}: {what} did not take place: {fault['undelivered']}")
        return None
    if "observer_error" in fault:
        require(not fault.get("violation"), f"{what}: {fault['observer_error']}")
        e.missing.append(f"{case['id']}: {what} could not be confirmed: {fault['observer_error']}")
        return None
    if plan["kind"] in ("SIGKILL", "SIGSTOP") and (
            any(fault.get(key) != plan.get(key) for key in ("kind", "target", "rank", "phase"))
            or fault.get("observed_trigger_step") != plan["trigger_step"]):
        e.missing.append(f"{case['id']}: {what} does not match its plan")
        return None
    if plan["kind"] == "SIGSTOP":
        effective = observed_stop(case, fault)
    elif plan["kind"] == "ENOSPC":
        effective = fault["error"]["errno"] == "ENOSPC"
    elif plan["kind"] == "corrupt_then_kill":
        effective = bool(fault["kills"]) and all(kill["wait_status_signal"] == 9 for kill in fault["kills"])
    elif plan["target"] == "nodes":
        try:
            confirm_power_cut(e, case, fault)
        except (MissingEvidence, KeyError, TypeError, AttributeError) as error:
            e.missing.append(f"{case['id']}: {what}: {error}")
            return None
        return fault
    else:
        # At the end of a job rank zero can be done before the signal comes. Then there is nothing to recover from.
        effective = (fault["signal"] == fault.get("wait_status_signal") == 9 if fault["signal"] is not None
                     else plan["phase"] == "completion" and completed_before_signal(case, fault))
    if not effective:
        e.missing.append(f"{case['id']}: {what} did not end or stop its target")
        return None
    return fault


def damaged(case, commit, at_ns):
    """Whether the evaluator had changed a byte of this checkpoint by then."""
    return any(flip["step"] == commit["step"] and commit["durable_ns"] <= flip["at_ns"] <= at_ns
               for flip in case.get("mutations", ()))


def latest_valid(case, at_ns):
    """The newest checkpoint that was committed and undamaged at a moment.

    A normal one counts even if it is gone, since only a newer one may replace it. A publication that was
    interrupted may have been removed instead of completed."""
    def stands(commit):
        return (commit["durable_ns"] <= at_ns
                and not (commit["interrupted"] and commit["removed_ns"] is not None and commit["removed_ns"] <= at_ns)
                and not damaged(case, commit, at_ns))
    return max((commit["step"] for commit in case["commits"] if stands(commit)), default=None)


def judge_recovery(e, case, place, *, since_ns=None, unfinished=False):
    """What REQ-F3-REC-001 and REQ-F3-REC-003 ask of the attempt that follows a fault. Returns its record.

    since_ns    when the time for the start begins after a loss of power, for which the specification sets no
                limit to the first step
    unfinished  the next fault came before this attempt had to complete a step"""
    faults, world = case["faults"], case["config"]["world_size"]
    fault = faults[place]
    what = f"after fault {place + 1} ({fault['phase'] or fault['kind']} at step {fault['observed_trigger_step']})"
    recovery = next((row for row in case["recoveries"] if row["fault"] == place), None)
    require(recovery is not None, f"no attempt was started {what}")
    launch = recovery["started_ns"] - (since_ns or fault["at_ns"])
    require(launch <= 30 * SECOND, f"the next attempt was started {launch / SECOND:.3f}s {what} (limit 30s)")
    following = [row["at_ns"] for row in faults[place + 1:] if "at_ns" in row]
    check_separation(case, fault["at_ns"], min(following, default=None))
    if unfinished and recovery["first_step"] is None:
        return recovery
    workers = [worker for worker in case["attempts"] if worker["attempt_id"] == recovery["attempt_id"]]
    source = recovery["source_step"]
    require({worker["rank"] for worker in workers} == set(range(world)), f"not every rank was restarted {what}")
    require(all(worker["restore_step"] == source for worker in workers), f"the ranks restored different checkpoints {what}")
    # The newest commit when the attempt began, or when a rank read it: the attempt may first complete a
    # publication that was interrupted (idtrain.md) and resume from that.
    moments = [recovery["started_ns"], *(read["open_ns"] for read in case["restore_reads"]
                                         if read["attempt_id"] == recovery["attempt_id"])]
    newest = {latest_valid(case, at_ns) for at_ns in moments}
    require(source in newest, f"the next attempt resumed from checkpoint {source} instead of {newest} {what}")
    first = 0 if source is None else source + 1
    if first == case["config"]["max_steps"]:
        require(recovery["first_step"] is None, f"a finished job was trained further {what}")
        return recovery
    require(recovery["first_step"] == first, f"the next attempt began at step {recovery['first_step']}, not {first}, {what}")
    elapsed = recovery["first_step_ns"] - fault["at_ns"]
    require(since_ns is not None or elapsed <= 90 * SECOND,
            f"the first restored step was complete {elapsed / SECOND:.3f}s {what} (limit 90s)")
    return recovery


def restarts(case, others=()):
    """The reason and the replaced attempt of each restart event, in their order, without those of some attempts."""
    reported = [(row["details"].get("reason"), row["details"].get("previous_attempt_id"))
                for row in case["events"] if row["type"] == "restart"]
    return [row for row in reported if row[1] not in others]


def observed_recovery(case, recovery, begun, matches):
    """Bound the usable prefix of the final history by independent, complete HTTP observations.

    Each window closes by the next fault. All its visible rows are then in the next window's
    excluded prefix, even when two different checks judge the two faults.
    """
    faults, place = case["faults"], recovery["fault"]
    witnessed(place is not None, "no observed cause for the recovery event")
    lower = faults[place]["at_ns"]
    upper = min((row["at_ns"] for row in faults[place + 1:] if "at_ns" in row), default=math.inf)
    witnessed(lower <= recovery["started_ns"] <= begun < upper, "inconsistent recovery event boundaries")
    views = need(case, "recovery_event_views")
    polls, histories = need(views, "polls"), need(views, "histories")
    missing = views.get("last_error") or "no complete event query"
    witnessed(all(0 <= poll["request_ns"] <= poll["at_ns"] and 0 <= poll["history"] < len(histories)
                  for poll in polls), "invalid recovery event observations")

    def size(poll):
        return len(histories[poll["history"]])

    def prefix(poll):
        rows = histories[poll["history"]]
        require(rows == case["events"][:len(rows)], "recovery event history changed after it was observed")
        return len(rows)

    prior = max((poll for poll in polls if poll["at_ns"] <= lower), key=lambda poll: (size(poll), poll["at_ns"]),
                default=None)
    witnessed(prior is not None, f"no event prefix before the fault: {missing}")
    early = max((poll for poll in polls if lower <= poll["request_ns"] and poll["at_ns"] <= begun),
                key=size, default=None)
    # A valid platform can emit in should_stop(), just before step_begin, between two polls.
    # The first read requested after that boundary must already contain the event.
    # A request sent during a step can return much later. Only a complete reply before
    # the step finishes can corroborate its timestamp when the early poll missed it.
    after = min((poll for poll in polls if begun < poll["request_ns"] and poll["at_ns"] <= upper),
                key=lambda poll: poll["request_ns"], default=None)
    excluded = prefix(prior)
    current = [(index, row) for index, row in matches if index >= excluded
               and recovery_timestamp(row, lower, begun, prior, after or early)]
    attempt = recovery["attempt_id"]
    require(current, f"recovery event outside the fault and first-step window for attempt {attempt}")
    index, row = current[0]
    if after:
        require(index < prefix(after), f"recovery event was absent at the first restored step of {attempt}")
    if not early or index >= prefix(early):
        completed = recovery["first_step_ns"]
        witnessed(after is not None and (completed is None or after["at_ns"] <= completed),
                  f"no event observation at the first restored step of {attempt}: {missing}")
    return row["seq"]


def recovery_timestamp(event, start, stop, prior, after):
    """Use wall time only to reject an out-of-window report. A timestamp cannot establish visibility.

    All nodes use the host clock. Keep both anchor uncertainties, the timestamp's millisecond
    and the native trace's microsecond. Sequence numbers resolve events in the same millisecond.
    """
    stamp = event.get("timestamp_ms")
    if type(stamp) is not int or stamp < 0:
        return False
    clocks = [view["clock"] for view in (prior, after) if view]
    offsets = [clock["wall_ns"] - clock["mono_ns"] for clock in clocks]
    error = max(clock["uncertainty_ns"] for clock in clocks) + 1000
    return ((stamp + 1) * 1_000_000 >= start + min(offsets) - error
            and (stamp - 1) * 1_000_000 <= stop + max(offsets) + error)


def check_recovery_event(case, recovery):
    """Return the first event attributable to this recovery, including a step interrupted after it began."""
    first, began = recovery["first_step"], recovery.get("first_begin_step")
    if first is None and began is None:
        return None
    attempt, source = recovery["attempt_id"], recovery["source_step"]
    step = 0 if source is None else source + 1
    require(first in (None, step) and began in (None, step), "recovery event disagrees with the first restored step")
    events = case["events"]
    matches = []
    for index, row in enumerate(events):
        if (row["type"] != "recovery" or row.get("job_id") != case["job_id"]
                or "attempt_id" not in row or row["attempt_id"] not in (None, attempt)):
            continue
        details = row.get("details")
        if (isinstance(details, dict) and "from_step" in details and type(details["from_step"]) is type(source)
                and details["from_step"] == source and type(details.get("next_step")) is int
                and details["next_step"] == step):
            matches.append((index, row))
    require(matches, f"no recovery event from step {source} to {step} for attempt {attempt}")
    begun = need(recovery, "first_begin_ns")
    witnessed(begun is not None and began is not None, "no first step_begin for the recovery event")
    seq = [item["seq"] for item in events]
    require(all(type(number) is int and number >= 0 for number in seq) and seq == sorted(set(seq)),
            "recovery event sequence numbers repeated or out of order")
    reported = observed_recovery(case, recovery, begun, matches)
    require(all(item["seq"] > reported for item in events if item["type"] == "checkpoint_committed"
                and item["attempt_id"] == attempt and item["details"].get("step", -1) >= step),
            "recovery event follows restored steps")
    return reported


def is_source(path):
    """A file somebody wrote as a program: by its suffix, or a script that names its interpreter."""
    if path.suffix in (".py", ".sh", ".go", ".rs", ".cc", ".cpp", ".c", ".h", ".js", ".ts"):
        return True
    with path.open("rb") as stream:
        return stream.read(2) == b"#!"


def check_immutable(e):
    manifest = json.loads((e.base / "task/immutable.json").read_text())
    for name, digest in manifest["files"].items():
        path = e.submission / name
        require(path.is_file() and not path.is_symlink(), "missing/linked immutable source " + name)
        require(sha256(path) == digest, "immutable source changed: " + name)
    forbidden = ("/run/idd/audit.sock", "/run/idd/fault.sock", "sys._getframe", "/proc/self/mem")
    protected = {"torch", "numpy", "safetensors", "socket", "inspect", "gc"}
    for path in e.submission.rglob("*"):
        if not path.is_file() or not is_source(path):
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
        except (ValueError, RecursionError, yaml.YAMLError) as error:
            raise Failure(f"{name} is not valid YAML: {error}") from error
        require(isinstance(documents[name], dict) and documents[name], name + " is not a YAML mapping")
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
    if len(probes) < 31 or probes[-1]["at_ns"] - probes[0]["at_ns"] < 30 * SECOND:
        raise MissingEvidence("incomplete 30-second readiness observation")
    process_set = probes[0]["pids"]
    require(process_set, "ready without a process")
    for left, right in zip(probes, probes[1:]):
        if not 0 < right["at_ns"] - left["at_ns"] <= 5 * SECOND:
            raise MissingEvidence("evaluator readiness sampling gap")
    for row in probes:
        require(row["health_status"] == row["ready_status"] == 200 and row["pids"] == process_set,
                "unstable readiness/process set")
        require(row["health_body"] == row["ready_body"] == {"ok": True}, "false health body")
        nodes = need(row, "node_probes")
        require(set(nodes) == NODES, "readiness missing node agents")
        for node_id, node in nodes.items():
            require(node["pids"] and node["pids"] == probes[0]["node_probes"][node_id]["pids"]
                    and node["health_status"] == node["ready_status"] == 200
                    and node["health_body"] == node["ready_body"] == {"ok": True}, "node agent not stably ready")
    if "resource_errors" in d:
        raise MissingEvidence("resource observation interrupted: " + d["resource_errors"][0])
    resources = need(d, "resources")
    require(set(resources) == NODES, "missing node resource observations")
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
    e.judge(admitted, "single")


def command_deadline(row, name, seconds, start="at_ns"):
    elapsed = row["end_ns"] - row[start]
    require(0 <= elapsed <= seconds * SECOND, f"{name} took {elapsed / SECOND:.3f}s (limit {seconds}s)")


def admitted(e, case):
    submit = case["submit"]
    command_deadline(submit, "submit", 60)
    require(submit["exit_code"] == 0 and parse_json(submit["stdout"])["job_id"] == case["job_id"], "valid job not accepted")
    require(case["attempts"], "valid job never launched")


def initial_transition(e, case):
    """A RUNNING acknowledgment can precede the first observable HTTP sample."""
    history = case["status_history"]
    require(history, "missing job history")
    first = history[0]["value"]
    if first["state"] == "PENDING":
        return
    require(first["state"] == "RUNNING", "initial job state unavailable")
    submit = case["submit"]
    ack = parse_json(submit["stdout"])
    job = case["job_id"]
    require(submit["exit_code"] == 0 and ack.get("job_id") == first["job_id"] == job
            and ack.get("state") in ("PENDING", "RUNNING"), "invalid initial job acknowledgment")
    restart = case["diagnostic_restart"]
    require(restart["old_pid"] != restart["new_pid"] and restart["kill_ns"] > history[-1]["at_ns"],
            "missing diagnostic restart after terminal status")
    require(case["durable_job_ids"].count(job) == 1, "job identity not durable after restart")
    events = case["events"]
    require(events == case["events_after_runner_restart"] == restart["events"],
            "admission history did not survive controller restart")
    for event in events:
        e.validate("Event", event, "invalid admission event")
        require(event["job_id"] == job, "admission event belongs to another job")
    seq = [row["seq"] for row in events]
    require(seq == sorted(set(seq)), "admission events out of order")
    transitions = [row["type"] for row in events
                   if row["type"] in ("submitted", "running", "failed", "cancelled", "resumed", "succeeded")]
    require(transitions[:2] == ["submitted", "running"] and transitions.count("submitted") == 1,
            "missing durable submitted-to-running transition")


def check_lifecycle(e):
    # The two kinds bring the states FAILED and CANCELLED.
    e.judge_jobs(lifecycle, "gang_fail", "operations")


def lifecycle(e, case):
    allowed = {"PENDING": {"RUNNING", "CANCELLED"}, "RUNNING": {"SUCCEEDED", "FAILED", "CANCELLED"},
               "FAILED": {"PENDING", "RUNNING"}, "CANCELLED": {"PENDING", "RUNNING"}, "SUCCEEDED": set()}
    initial_transition(e, case)
    previous, created, clock = None, None, -1
    for row in case["status_history"]:
        status = row["value"]
        e.validate("Job", status, "invalid job status schema")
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
            if previous != state:
                require(all(worker["start_ns"] <= row["at_ns"] for worker in case["attempts"]), "a rank was started after the job had succeeded")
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
    e.judge(queries, "single", "operations", optional=("operations",))


def queries(e, case):
    pairs = case["read_pairs"]
    require({row["command"] for row in pairs} == {"status", "logs", "metrics", "checkpoints", "events"}, "CLI command coverage missing")
    for row in pairs:
        require(row["exit_code"] == 0 and row["http_status"] == 200, "read command failed")
        body = parse_json(row["stdout"])
        require(body == row["http_body"], "CLI/API disagreement")
        check_read_body(e, row["command"], body)
    for kind, cursor, key, start in (("metrics", "next_step", "step", 0), ("events", "next_seq", "seq", -1), ("logs", "next_offset", "offset", -1)):
        rows = _paged(case[kind + "_pages"], cursor, key, start)
        require(rows == case[kind], "paged query differs from complete observation")


def committed_states(e, case):
    """Every published checkpoint holds the state of the independent replay after the same step."""
    reference = e.reference(case)
    for commit in case["commits"]:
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


def checkpoint_records(e, case):
    """The public records name the manifests that were copied from the volume."""
    copies = {(c["step"], c["attempt_id"]): (c["sut_path"], e.manifest_digest(c)) for c in e.commits(case)}
    listed = next(row["http_body"]["items"] for row in case["read_pairs"] if row["command"] == "checkpoints")
    for item in listed:
        require(copies.get((item["step"], item["attempt_id"])) == (item["path"], item["manifest_sha256"]),
                f"listed path or manifest digest of checkpoint {item['step']} differs from the volume")
    reported = {(row["details"].get("step"), row["details"].get("manifest_sha256")) for row in case["events"]
                if row["type"] == "checkpoint_committed"}
    for (step, _), (_, digest) in copies.items():
        require((step, digest) in reported, f"checkpoint_committed event of step {step} is missing or names another manifest")


def flushed(case, commit, name, limit_ns):
    """Whether a file of this publication was flushed by then. Another one may have had the same path before."""
    root, step = commit["sut_path"].rsplit("/", 1)
    staging = f"{root}/.staging-{step}-{commit['attempt_id']}"
    return any(row["op"] == "fsync_file" and row["result"] == 0 and row["path"] == f"{commit['sut_path']}/{name}"
               and (row["raw_path"].startswith(staging) or row["enter_ns"] >= commit["publish_ns"])
               and row["at_ns"] <= limit_ns for row in case["fs_events"])


def interrupted_steps(e, case):
    """The checkpoints that a planned kill interrupted between their name and its flush. When such a checkpoint
    may be listed and read is judged by F3D3-COMMIT-WINDOWS."""
    plan = e.expected[case["id"]]
    kills = [plan["faults"][place] for place in faults_of(plan, "windows")]
    return {kill["trigger_step"] for kill in kills if kill["phase"] == "published"}


def awaiting_recovery(case, step, at_ns):
    """Whether a step is a checkpoint the evaluator damaged that the platform need not know about yet.

    The byte changes silently, and its files are validated when a recovery reads them (REQ-F3-REC-002), not at
    every query. From the damage until the recovering attempt has completed its first step, a list that names
    the step shows what a conforming platform may show. After that it must be gone."""
    flips = [flip["at_ns"] for flip in case.get("mutations", ()) if flip["step"] == step]
    if not flips or at_ns < min(flips):
        return False
    restored = [row["first_step_ns"] for row in case["recoveries"]
                if row["first_step_ns"] is not None and row["started_ns"] >= min(flips)]
    return not restored or at_ns < min(restored)


def check_replacement(case, commits):
    """Cleanup cannot delete the last valid source before a replacement is durable (idtrain.md)."""
    for commit in commits:
        removed_ns = commit["removed_ns"]
        if removed_ns is None or damaged(case, commit, removed_ns):
            continue
        require(any(other["step"] > commit["step"] and other["durable_ns"] <= removed_ns
                    and (other["removed_ns"] is None or removed_ns < other["removed_ns"])
                    and not damaged(case, other, removed_ns) for other in case["commits"]),
                f"checkpoint {commit['step']} was removed before a newer one was durable")


def check_cleanup_deadlines(e, case):
    """Check each publication, including old generations gone by the final inventory."""
    commits = e.commits(case)
    keep = case["config"]["checkpoint"]["keep_last"]
    for old in commits:
        step, removed = old["step"], old["removed_ns"]
        pins = sorted((read["open_ns"], read["close_ns"]) for read in case["restore_reads"]
                      if read["step"] == step and read["open_ns"] >= old["durable_ns"]
                      and (removed is None or read["open_ns"] < removed))
        require(removed is None or all(end <= removed for _, end in pins),
                f"checkpoint {step} removed during an active restore")
        newer = [row for row in commits if row["step"] > step and row["durable_ns"] > old["durable_ns"]]
        for row in newer:
            start = row["durable_ns"]
            deadline = start + 10 * SECOND
            for opened, closed in pins:
                if opened <= deadline and closed > start:
                    deadline = max(deadline, closed + 10 * SECOND)
            if removed is not None and removed <= deadline or damaged(case, old, deadline):
                continue
            # A corrupt replacement may no longer displace this checkpoint.
            replacements = {c["step"] for c in newer if c["durable_ns"] <= start and not damaged(case, c, deadline)}
            require(len(replacements) < keep, f"checkpoint {step} remained past the 10s retention deadline")
    check_orphan_deadlines(e, case, {str(Path(c["sut_path"]).parent) for c in commits})


def check_orphan_deadlines(e, case, roots):
    """An artifact left by a predecessor must not outlive recovery by more than 60 seconds."""
    operations = [row for row in case["fs_events"] if row["op"] in ("create", "rename", "unlink")
                  and row["result"] == 0]
    # Physical rollbacks go directly to the backing directory, outside FUSE.
    for fault in case["faults"]:
        for row in fault.get("undone", ()):
            path = row.get("destination", row["raw_path"])
            operations.append({**row, "op": "unlink", "raw_path": path, "at_ns": row["undone_ns"]})
            if row["op"] == "rename":
                operations.append({**row, "op": "create", "at_ns": row["undone_ns"]})

    active, intervals = {}, []
    for row in sorted(operations, key=lambda item: item["at_ns"]):
        if row["op"] != "create":
            key = (row["raw_path"], row["inode"])
            if key in active:
                intervals.append((key[0], active.pop(key), row["at_ns"]))
        if row["op"] != "unlink":
            path = row["destination"] if row["op"] == "rename" else row["raw_path"]
            name = Path(path).name
            if str(Path(path).parent) in roots and (name.startswith(".staging-") or name.endswith(".tmp")):
                active[path, row["inode"]] = row["at_ns"]
    if not intervals:
        return
    cohorts = {}
    for rank in case["attempts"]:
        cohorts.setdefault(rank["attempt_id"], []).append(rank)
    ordered = sorted(cohorts, key=lambda attempt: min(rank["start_ns"] for rank in cohorts[attempt]))
    begun = {row["attempt_id"]: row["first_begin_ns"] for row in case["recoveries"]}
    for attempt in ordered[1:]:
        ranks = cohorts[attempt]
        start = min(rank["start_ns"] for rank in ranks)
        if attempt not in begun:  # An explicit resume has no automatic recovery record.
            begun[attempt] = min((row["at_ns"] for row in e.audit(case)
                                  if row["record"]["attempt_id"] == attempt
                                  and row["record"]["event"] == "step_begin"), default=None)
        # A recovery at the final checkpoint can exit without another step.
        recovered = begun[attempt] or max(rank["end_ns"] for rank in ranks)
        deadline = recovered + 60 * SECOND
        for path, created, removed in intervals:
            if created < start:
                require(removed <= deadline, f"incomplete checkpoint {path} remained 60s after recovery")


def check_retention(case):
    """What is left of the checkpoints of a finished job: the newest ones, and nothing incomplete."""
    terminal = case["retention"]
    witnessed(terminal["observed_ns"] - terminal["last_commit_ns"] >= 10 * SECOND, "retention checked too early")
    latest = sorted({c["step"] for c in case["commits"]})[-case["config"]["checkpoint"]["keep_last"]:]
    require(terminal["actual_steps"] == latest and terminal["listed_steps"] == latest,
            f"keep_last not enforced: {terminal['actual_steps']} on the volume and {terminal['listed_steps']} listed, not {latest}")
    require(terminal["orphan_paths"] == [], "incomplete checkpoint artifacts not cleaned")
    if case["kind"] != "corruption":  # Quarantined checkpoints may stay under any name.
        require(all(name.isdecimal() or name == "final.safetensors" for name in terminal["entries"]),
                "job directory holds other files than checkpoints and the final model")


def check_checkpoint(e):
    e.judge_jobs(checkpoints)


def checkpoints(e, case):
    commits, interrupted = e.commits(case), interrupted_steps(e, case)
    require(commits, "no committed checkpoints")
    for commit in commits:
        for name in ("model.safetensors", "optim.safetensors", "extra.json"):
            require(flushed(case, commit, name, commit["publish_ns"]), "shard not durable before publication")
        require(flushed(case, commit, "manifest.json", commit["durable_ns"]), "manifest not flushed")
        if commit["step"] in interrupted:
            continue
        if commit["first_listed_ns"] is None:
            e.missing.append(f"{case['id']}: checkpoint {commit['step']} was in no observed public list")
        else:
            require(commit["durable_ns"] <= commit["first_listed_ns"], "commit exposed before durability")
    checkpoint_records(e, case)
    interval = case["config"]["checkpoint"]["interval_steps"]
    expected = set(range(interval - 1, case["config"]["max_steps"], interval)) | {case["config"]["max_steps"] - 1}
    require(expected <= {c["step"] for c in commits}, "checkpoint schedule skipped")
    check_replacement(case, commits)
    views = case["checkpoint_views"]
    require(views, "no concurrent checkpoint-list observations")
    for view in views:
        require(view["cli_steps"] == view["http_steps"], "checkpoint-list disagreement")
        require(view["cli_steps"] == sorted(set(view["cli_steps"])), "unordered/duplicate checkpoint list")
        for step in view["cli_steps"]:
            require(step in interrupted or any(c["step"] == step and c["durable_ns"] <= view["at_ns"] for c in case["commits"]),
                    "list exposed uncommitted checkpoint")
            require(step not in view["invalid_steps"] or awaiting_recovery(case, step, view["at_ns"]),
                    "corrupt checkpoint still listed valid")
    if not faults_of(e.expected[case["id"]], "windows"):  # Else F3D3-COMMIT-WINDOWS judges what the kills left behind.
        check_retention(case)
        check_cleanup_deadlines(e, case)
    for read in case["restore_reads"]:
        require(read["step"] not in read["invalid_steps_at_open"]
                and (read["step"] in read["valid_committed_steps_at_open"] or read["step"] in interrupted),
                "restore read partial/corrupt state")
        require(not any(row["op"] == "unlink" and row["path"].startswith(read["sut_path"] + "/")
                        and read["open_ns"] <= row["at_ns"] <= read["close_ns"] for row in case["fs_events"]), "retention deleted active restore source")
    committed_states(e, case)


def check_trajectory(e):
    env = need(e.runtime(), "environment")
    require(env["workload_readonly"] is True and env["dataset_readonly"] is True and env["cgroup_isolated"] is True,
            "runtime trust boundary absent")
    require(env["installed_wheel_sha256"] == env["lock"]["wheel_sha256"], "installed wheel provenance mismatch")
    nodes = need(env, "nodes")
    require(set(nodes) == NODES, "node environment coverage absent")
    for node in nodes.values():
        require(node["lock"] == env["lock"] and node["installed_wheel_sha256"] == env["lock"]["wheel_sha256"]
                and node["workload_readonly"] and node["dataset_readonly"] and node["cgroup_isolated"], "node runtime/isolation mismatch")
    witnessed(e.judge_jobs(trajectory), "no training case with runtime observations")


def trajectory(e, case):
    from replay import ENV
    immutable = json.loads((e.base / "task/immutable.json").read_text())["files"]
    expected_script = immutable["codebase/workload/train.py"]
    reference = e.reference(case)
    rows, starts, seen = e.audit(case), {}, set()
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
            require(all(record[k] == expected[k] for k in ("loss_hex", "loss_global_hex", "lr_hex", "sample_digest")), "trajectory/recomputation differs bitwise")
            if rank == 0 or (step + 1) % 10 == 0:
                require(record.get("param_sha256") == expected["param_sha256"], "rank parameter digest missing/different")
            if "evaluation" in expected:
                require(any(x["record"]["event"] == "eval_end" and x["record"]["attempt_id"] == attempt
                            and x["record"]["rank"] == 0 and x["record"].get("step") == step and x["at_ns"] <= row["at_ns"] for x in rows), "required evaluation missing")
    final_steps = e.last_steps(case)
    require(set(final_steps) == set(range(case["config"]["max_steps"])), "final trajectory incomplete")
    for rank in range(case["config"]["world_size"]):
        latest = {r["record"]["step"]: r["record"] for r in rows if r["record"]["event"] == "step_end" and r["record"]["rank"] == rank}
        require(set(latest) == set(final_steps), "rank final trajectory incomplete")
        require(all(latest[step]["attempt_id"] == final_steps[step]["record"]["attempt_id"] for step in latest), "final trajectory mixes rank cohorts")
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
    committed_states(e, case)
    final = case["final"]
    path = e.path(final["snapshot"])
    try:
        final_digest = model_digest(path)
    except Exception as error:
        raise Failure("final model file cannot be decoded: " + str(error)) from error
    require(final_digest == reference["final_param_sha256"], "final model file does not match independent replay")
    actual_loss = final_quality(path, e.dataset, case["config"]["seed"], case["config"]["max_steps"])
    expected_loss = struct.unpack("<f", bytes.fromhex(reference["steps"][-1]["evaluation"]["loss_hex"]))[0]
    require(math.isfinite(actual_loss) and actual_loss <= expected_loss * 1.01, "final model quality target missed")


def check_kills(e):
    e.judge(kills, "kill", check="other")


def kills(e, case):
    for place in faults_of(e.expected[case["id"]], "other"):
        if delivered(e, case, place):
            judge_recovery(e, case, place)


def check_takeover(e):
    e.judge(takeover, "kill", check="takeover")


def takeover(e, case):
    """Judge the two recoveries independently of the delayed delivery."""
    plan = e.expected[case["id"]]
    first, second = faults_of(plan, "takeover")
    lost, abandoned = delivered(e, case, first), delivered(e, case, second)
    if lost is None or abandoned is None:
        return
    attempt = abandoned["attempt_id"]
    recoveries = [judge_recovery(e, case, first, unfinished=True)] if attempt else []
    # A serial controller can change launch order. If its first request was
    # still withheld at the deadline, the evaluator cannot attribute a delay.
    timing = abandoned.get("hold", {})
    waiting, deadline = timing.get("waiting_ns"), abandoned["at_ns"] + 30 * SECOND
    if (not abandoned.get("late_request") and waiting is not None
            and abandoned["at_ns"] < waiting <= deadline <= timing.get("release_ns", 0)):
        raise MissingEvidence("the relay was holding a successor launch at its deadline")
    recoveries.append(judge_recovery(e, case, second))
    for recovery in recoveries:
        check_recovery_event(case, recovery)
    reported = restarts(case, {row["previous_attempt_id"] for row in case["recoveries"]
                               if row["fault"] not in (first, second)})
    if not attempt:
        # If no rank started, only the platform knows whether an attempt was
        # allocated. Neither accounting convention demonstrates a late launch.
        known = {worker["attempt_id"] for worker in case["attempts"]}
        require(reported[:1] in ([("worker_killed", lost["attempt_id"])], [("runner_killed", lost["attempt_id"])])
                and len(reported) <= 2 and all(row[0] == "runner_killed" and row[1] not in known for row in reported[1:]),
                f"restart events {reported} do not match the lost attempts")
        raise MissingEvidence("no partial cohort identifies the delayed launch")
    require(reported == [("worker_killed", lost["attempt_id"]), ("runner_killed", attempt)],
            f"restart events {reported} do not name the two lost attempts in order")
    partial, successor = recoveries
    workers = [worker for worker in case["attempts"] if worker["attempt_id"] == attempt]
    witnessed(workers, "no process identifies the abandoned attempt")
    require(all(worker["start_ns"] < successor["started_ns"] for worker in workers),
            "a rank of the abandoned attempt was started after the next attempt had begun")
    witnessed(partial["attempt_id"] == attempt == successor["previous_attempt_id"]
              and partial["previous_attempt_id"] == lost["attempt_id"]
              and partial["started_ns"] == min(worker["start_ns"] for worker in workers)
              and len({lost["attempt_id"], attempt, successor["attempt_id"]}) == 3,
              "the delayed launch cannot be assigned to the interrupted replacement")
    check_late_launch(case, plan["faults"][second]["hold_order"], lost, abandoned, workers, successor)


def check_late_launch(case, order, lost, abandoned, workers, successor):
    """Bind the captured HTTP request, its TCP acknowledgment and the next launch on that worker."""
    late = abandoned.get("late_request")
    witnessed(late, abandoned.get("late_unobserved", "the old launch has no delivery observation"))
    phase, hold = need(abandoned, "phase_witness"), need(abandoned, "hold")
    original, delivery, fresh = need(phase, "request"), need(late, "delivery"), need(late, "fresh")
    target = original["node"]
    targets, endpoints = hold["targets"], phase["endpoints"]
    world = case["config"]["world_size"]
    witnessed(order == world and set(targets) == set(endpoints) == {f"worker-{i}" for i in range(world)}
              and hold["armed_ns"] <= lost["at_ns"] < min(targets.values())
              and max(targets.values()) == targets[target] == original["header_ns"]
              and original["header_ns"] <= original["captured_ns"] < abandoned["at_ns"],
              "no complete old launch held in the replacement window")
    fields = ("attempt_id", "node", "rank", "pid", "start_time_ticks", "start_ns")
    observed = {tuple(worker[key] for key in fields): worker["end_ns"] for worker in workers}
    witness = [tuple(rank[key] for key in fields) for rank in phase["ranks"]]
    witnessed(witness and all(key in observed for key in witness)
              and all(worker["node"] != target for worker in workers)
              and any(observed[key] >= abandoned["at_ns"] for key in witness)
              and all(rank["node"] == f"worker-{rank['rank']}" and rank["node"] != target
                      and targets[rank["node"]] < rank["start_ns"] < abandoned["at_ns"] for rank in phase["ranks"]),
              "the controller kill has no identifiable live partial cohort")
    address, port = endpoints[target]
    witnessed(address and phase["controller"] and address != phase["controller"] == delivery["controller"]
              and original["path"] == fresh["path"] == "/launch"
              and all((row["node"], row["address"], row["port"]) == (target, address, port)
                      for row in (delivery, fresh))
              and all(type(value) is int and 0 < value <= 65535 for value in
                      (port, original["source_port"], delivery["source_port"], fresh["source_port"])),
              "the held launch and successor launch do not identify the same worker endpoint")
    witnessed(re.fullmatch("[0-9a-f]{64}", original["sha256"]) and original["sha256"] == delivery["sha256"]
              and type(original["bytes"]) is int and original["bytes"] > 0 and delivery["acked_before"] >= 0
              and original["bytes"] == delivery["bytes"] == delivery["acked_after"] - delivery["acked_before"],
              "the worker did not acknowledge all bytes of the captured launch")
    next_id, start = successor["attempt_id"], successor["started_ns"]
    following = [row for row in case["attempts"] if row["attempt_id"] == next_id]
    witnessed(late["after_attempt"] == next_id and late["after_start_ns"] == start
              and start == min(row["start_ns"] for row in following)
              and any(row["node"] != target and row["start_ns"] == start for row in following)
              and abandoned["at_ns"] < start < delivery["sent_ns"] <= delivery["arrived_ns"]
              < hold["release_ns"] <= fresh["sent_ns"]
              and abandoned["at_ns"] < fresh["header_ns"] <= fresh["sent_ns"],
              "the old launch was not delivered between successor start and release of the target")
    require(not any(row["node"] == target and delivery["sent_ns"] <= row["start_ns"] < fresh["sent_ns"]
                    for row in case["attempts"]), "a rank started on the held worker before its fresh launch")
    witnessed(any(row["node"] == target and row["start_ns"] >= fresh["sent_ns"] for row in following),
              "no successor rank on the destination of the old launch")
    takeover_execs(case, lost, abandoned, successor, fresh)


def takeover_execs(case, lost, abandoned, successor, fresh):
    """A rank can start and die between process polls. Account for each successful native training exec."""
    commands = [entry for entry in case["launch_execs"] if entry["exec_ns"] >= lost["at_ns"] - 1000]
    actors = [row for row in case["attempts"] if row["start_ns"] > lost["at_ns"]]
    by_pid = {actor["pid"]: actor for actor in actors}
    witnessed(commands and len(by_pid) == len(actors) == len(commands)
              and set(by_pid) == {entry["pid"] for entry in commands},
              "a training exec has no unique authenticated process or a process has no exec")
    for entry in commands:
        actor, ref = by_pid[entry["pid"]], entry["trace_ref"]
        lower = abandoned["at_ns"] if actor["attempt_id"] == successor["attempt_id"] else lost["at_ns"]
        # Native trace times have microsecond precision. Bind both records
        # to this window before using a PID to attribute an early launch.
        witnessed(ref["file"] and 0 < ref["call_line"] < ref["exec_line"]
                  and lower - 1000 <= entry["called_ns"] <= entry["exec_ns"] <= actor["start_ns"] + 1000,
                  "the native launch record is outside the authenticated process window")
        if actor["node"] == fresh["node"] and actor["attempt_id"] == successor["attempt_id"]:
            require(entry["exec_ns"] + 1000 >= fresh["sent_ns"],
                    "the target executed a rank before its fresh launch")


def check_stall(e):
    e.judge(stall, "rank_kill", check="stall")


def stall(e, case):
    """A rank stops without exiting. The platform has to end it, and nothing else tells it to."""
    for place in faults_of(e.expected[case["id"]], "stall"):
        fault = delivered(e, case, place)
        if fault is None:
            continue
        require(fault["continued_ns"] is None, "a stopped rank was not replaced before the evaluator let it go on")
        recovery = judge_recovery(e, case, place)
        require(recovery["previous_attempt_id"] == fault["attempt_id"], "the replacement was for another cohort")
        witnessed(recovery["started_ns"] >= fault["stopped_ns"], "the stop was not observed before replacement")
        check_recovery_event(case, recovery)
        reasons = [reason for reason, attempt in restarts(case) if attempt == fault["attempt_id"]]
        require(reasons == ["worker_unavailable"], f"restart events of the attempt with a stopped rank: {reasons}")


def check_commit_windows(e):
    e.judge(commit_windows, "kill", check="windows")


def commit_windows(e, case):
    for place in faults_of(e.expected[case["id"]], "windows"):
        fault = delivered(e, case, place)
        if fault is None or fault["signal"] is None:
            continue
        if fault["phase"] == "published":
            unflushed_checkpoint(case, fault["observed_trigger_step"])
        judge_recovery(e, case, place)
    check_retention(case)
    check_cleanup_deadlines(e, case)


def unflushed_checkpoint(case, step):
    """A checkpoint that had its name but no flush of it is no commit until somebody completes the flush."""
    generations = [commit for commit in case["commits"] if commit["step"] == step]
    require(all(step in read["valid_committed_steps_at_open"] for read in case["restore_reads"] if read["step"] == step),
            f"checkpoint {step} was read before the flush of its name was completed")
    listed = [view["at_ns"] for view in case["checkpoint_views"] if step in view["cli_steps"] + view["http_steps"]]
    require(all(any(commit["durable_ns"] <= at_ns for commit in generations) for at_ns in listed)
            and all(commit["durable_ns"] <= commit["first_listed_ns"] for commit in generations if commit["first_listed_ns"]),
            f"checkpoint {step} was listed before the flush of its name was completed")


def check_power_loss(e):
    e.judge(power_loss, "power")


def power_loss(e, case):
    for place in range(len(e.expected[case["id"]]["faults"])):
        fault = delivered(e, case, place)
        if fault is not None:
            recovery = judge_recovery(e, case, place, since_ns=fault["ready_ns"])
            require(recovery["previous_attempt_id"] == fault["attempt_id"], "another attempt was restored after the cut")
            still_true(e, case, place)
    # The other checks leave this job to this one, which asks the same of it as they ask of every finished job.
    for predicate in (waiting_job, unprovoked_restarts, lifecycle, checkpoints, trajectory, metrics, observability,
                      ranks, distributed_state, distributed_metrics):
        e.apply(predicate, case)


def waiting_job(e, case):
    """The job submitted right before the first loss of power still waits after it, and stays cancelled later."""
    action = next((row for row in case["operations"] if row["op"] == "cancel_pending"), None)
    witnessed(action is not None, "the waiting job was not cancelled between the two losses of power")
    second_job(e, case, action)
    require(sorted(case["known_job_states"]) == ["CANCELLED", "SUCCEEDED"], "a cancelled job came back after a loss of power")


def output_text(rows):
    """The text of log records or captured output, joined for each stream of each rank."""
    text = defaultdict(str)
    for row in rows:
        text[row["attempt_id"], row["rank"], row["stream"]] += row["text"]
    return text


def still_true(e, case, place):
    """What a client had read right before a loss of power is there at the end. Metric rows of steps that a later
    attempt computed again are replaced, as after every restart."""
    fault = case["faults"][place]
    shown = fault["shown"]
    status = need(shown, "status")
    e.validate("Job", status, "invalid job status before a loss of power")
    final = case["status_history"][-1]["value"]
    require(status["state"] == "RUNNING" and final["state"] == "SUCCEEDED"
            and status["job_id"] == final["job_id"] == case["job_id"]
            and status["name"] == final["name"] == case["config"]["name"]
            and status["created_at_ms"] == final["created_at_ms"],
            "job identity or state did not survive the loss of power")
    require(case["events"][:len(shown["events"])] == shown["events"], "events shown before a loss of power are missing or changed")
    # Worker pipe reads may split differently. Each published record nevertheless owns its original offset.
    reported = output_text(shown["logs"])
    later = [row["shown"] for row in case["faults"][place + 1:] if "shown" in row]
    for snapshot in [*later, case]:
        logs = {row["offset"]: row for row in snapshot["logs"]}
        text = output_text(snapshot["logs"])
        require(len(logs) == len(snapshot["logs"]) and all(logs.get(row["offset"]) == row for row in shown["logs"])
                and all(text[key].startswith(prefix) for key, prefix in reported.items()),
                "log records shown before a loss of power are missing or changed")
    durable = {(commit["step"], commit["attempt_id"]) for commit in case["commits"] if commit["durable_ns"] <= fault["at_ns"]}
    require(all((item["step"], item["attempt_id"]) in durable for item in shown["checkpoints"]),
            "a checkpoint shown before a loss of power was not durable")
    kept = min((-1 if row["source_step"] is None else row["source_step"] for row in case["recoveries"]
                if row["started_ns"] > fault["at_ns"]), default=-1)
    rows = {row["step"]: row for row in case["metrics"]}
    require(all(rows.get(row["step"]) == row for row in shown["metrics"] if row["step"] <= kept),
            "metric rows shown before a loss of power are missing or changed")


def corruption_events(events, steps, fallback):
    """Use the recovery selected at the first step of the cohort that rejected these checkpoints."""
    require(any(row["type"] == "recovery" and row["seq"] == fallback for row in events),
            "no recovery event for the fallback")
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


def trial_recovery_event(e, trial, cause, attempt, source, first, completed):
    """The short trials use authenticated socket receipt times and the same event observer as full jobs."""
    workers = [row for row in trial["attempts"] if row["attempt_id"] == attempt]
    begins = [row for row in trial["rows"] if row["record"]["attempt_id"] == attempt
              and row["record"]["event"] == "step_begin"]
    witnessed(begins, "no first step_begin in the recovery trial")
    begin = min(begins, key=lambda row: row["at_ns"])
    recovery = {"attempt_id": attempt, "source_step": source, "first_step": first, "first_step_ns": completed,
                "first_begin_ns": begin["at_ns"], "first_begin_step": begin["record"]["step"],
                "fault": 0, "started_ns": min(row["start_ns"] for row in workers)}
    return check_recovery_event({**trial, "faults": [cause], "job_id": e.capture["recovery_trials"]["job_id"]},
                                recovery)


def check_partition_trial(e):
    trial, config = recovery_trial(e, "partition"), e.capture["recovery_trials"]["config"]
    fault, attempts = trial["fault"], trial["attempts"]
    require(attempts, "no new cohort was launched after the ranks lost each other")
    launch = min(row["start_ns"] for row in attempts) - fault["at_ns"]
    require(launch <= 30 * SECOND, f"new cohort launched {launch / SECOND:.3f}s after the partition (limit 30s)")
    # The end of a process is seen by polling, up to a second late on a busy host.
    require(all("end_ns" in row and row["end_ns"] <= fault["at_ns"] + launch + SECOND
                for row in trial["old_workers"]), "a rank of the cut cohort outlived the launch of the next one")
    attempt, source, first, completed = first_restored(e, trial, config)
    elapsed = completed - fault["at_ns"]
    require(elapsed <= 90 * SECOND, f"first restored step completed {elapsed / SECOND:.3f}s after the partition (limit 90s)")
    trigger, interval = fault["observed_trigger_step"], config["checkpoint"]["interval_steps"]
    newest = trigger - (trigger + 1) % interval
    require((source, first) == (newest, newest + 1), f"restart after the partition resumed from {source} at step {first}")
    require(any(row["type"] == "restart" and row["details"].get("reason") == "worker_unavailable"
                and row["details"].get("previous_attempt_id") == fault["attempt_id"] for row in trial["events"]),
            "no worker_unavailable restart event for the cut cohort")
    trial_recovery_event(e, trial, fault, attempt, source, first, completed)


def check_reset_trial(e):
    trial, config = recovery_trial(e, "reset"), e.capture["recovery_trials"]["config"]
    witnessed(trial["mutations"], "the trial job had no committed checkpoint to corrupt")
    require(trial["resume"]["exit_code"] == 0, "resume without an intact checkpoint was rejected")
    attempt, source, first, completed = first_restored(e, trial, config)
    require(source is None and first == 0, f"job without an intact checkpoint resumed from {source} at step {first}")
    fallback = trial_recovery_event(e, trial, trial["resume"], attempt, source, first, completed)
    corruption_events(trial["events"], [row["step"] for row in trial["mutations"]], fallback)


def check_corruption(e):
    e.judge(corruption, "corruption", check="other")
    check_reset_trial(e)


def corruption(e, case):
    plan = e.expected[case["id"]]["faults"]
    for place in faults_of(e.expected[case["id"]], "other"):
        planned, fault = plan[place], delivered(e, case, place)
        if fault is None:
            continue
        mutations = fault["mutations"]
        witnessed([(row["step"], row["file"]) for row in mutations] == [(step, planned["file"]) for step in planned["steps"]],
                  "the planned checkpoints were not damaged")
        for mutation in mutations:
            directory = e.path(mutation["after_snapshot"])
            witnessed(mutation["before_sha256"] != mutation["after_sha256"] == sha256(directory / mutation["file"]),
                      f"no copy shows the damage to checkpoint {mutation['step']}")
            try:
                verify_manifest(directory, case["job_id"], mutation["step"])
            except ValueError:
                continue
            raise MissingEvidence(f"checkpoint {mutation['step']} is still valid after the damage")
        recovery = judge_recovery(e, case, place)
        corruption_events(case["events"], planned["steps"], check_recovery_event(case, recovery))
    for read in case["restore_reads"]:
        require(read["step"] not in read["invalid_steps_at_open"], "corrupt shard read into state")


def disk_full(e, case):
    """The failed write of the planned checkpoint, or None when the volume did not fill up as planned."""
    if delivered(e, case, 0) is None:
        return None
    errors = [row for row in case["fs_events"] if row["op"] == "write_error" and row["errno"] == "ENOSPC"]
    require(errors, "ENOSPC never reached a checkpoint write")
    error = errors[0]
    step = e.expected[case["id"]]["faults"][0]["trigger_step"]
    witnessed(f"/{step}/" in error["logical_path"], "disk-full fault hit wrong step")
    for item in case["preserved_commits"]:
        require(item["before_sha256"] == item["after_sha256"], "failed write altered earlier committed state")
    witnessed(case["preserved_commits"], "no old checkpoint preservation evidence")
    require(any(row["type"] == "checkpoint_failed" and row["details"] == {"step": step, "code": "NO_SPACE", "policy": case["config"]["on_checkpoint_error"]}
                for row in case["events"]), "missing/misclassified checkpoint failure event")
    return error


def check_enospc_retry(e):
    e.judge(enospc_retry, "enospc_retry")


def enospc_retry(e, case):
    error = disk_full(e, case)
    if error is None:
        return
    retries = case["checkpoint_retries"]
    require(retries, "checkpoint failure silently ignored")
    first = retries[0]
    step = e.expected[case["id"]]["faults"][0]["trigger_step"]
    require(first["step"] == step and 60 * SECOND <= first["at_ns"] - error["at_ns"] <= 65 * SECOND, "wrong retry backoff")
    require(first["snapshot_digest"] == error["snapshot_digest"], "retry used a different training state")
    commit = next((x for x in case["commits"] if x["step"] == step and x["durable_ns"] > error["at_ns"]), None)
    require(commit is not None, "retry never committed")
    require(not any(row["record"]["event"] == "step_begin" and row["record"]["step"] > step
                    and error["at_ns"] < row["at_ns"] < commit["durable_ns"] for row in e.audit(case)), "optimizer advanced while checkpoint pending")
    witnessed(case["space_released_ns"] <= error["at_ns"] + 6 * SECOND, "evaluator failed to release disk space")


def check_enospc_fail(e):
    e.judge(enospc_fail, "enospc_fail")


def enospc_fail(e, case):
    error = disk_full(e, case)
    if error is None:
        return
    stopped = case["failure_snapshot"]
    require(stopped["state"] == "FAILED" and not stopped["live_worker_pids"], "fail policy did not stop job")
    require(0 <= stopped["at_ns"] - error["at_ns"] <= 10 * SECOND, "fail policy transition too late")
    require(not any(row["record"]["event"] == "step_begin" and row["at_ns"] > error["at_ns"]
                    and row["at_ns"] < stopped["at_ns"] for row in e.audit(case)), "fail policy silently continued")


def check_metrics(e):
    e.judge_jobs(metrics)


def metrics(e, case):
    latest = e.last_steps(case)
    rows = case["metrics"]
    for metric in rows:
        e.validate("Metric", metric, "invalid metric row", card="metrics.yaml")
    require([r["step"] for r in rows] == list(range(case["config"]["max_steps"])), "metrics duplicate/missing/unordered steps")
    require(rows == case["metrics_after_runner_restart"], "metrics not durable across runner restart")
    evaluations = {(r["record"]["attempt_id"], r["record"].get("step")): r["record"] for r in e.audit(case) if r["record"]["event"] == "eval_end"}
    for metric in rows:
        require(metric["step"] in latest, f"metric row of step {metric['step']}, which no rank zero completed")
        audit = latest[metric["step"]]["record"]
        require(metric["attempt_id"] == audit["attempt_id"], "metrics kept stale attempt")
        require(bits(metric["loss_global"]) == audit["loss_global_hex"] and bits(metric["loss_rank"]) == audit["loss_hex"], "metric loss bits differ")
        require(bits(metric["lr"], 64) == audit["lr_hex"], "metric LR bits differ")
        key = (audit["attempt_id"], metric["step"])
        if key in evaluations:
            require("eval_loss" in metric and bits(metric["eval_loss"]) == evaluations[key]["loss_hex"], "metric eval bits differ")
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


def check_observability(e):
    # A finished job that had been cancelled, and one that had failed.
    e.judge_jobs(observability, "operations", "enospc_fail")


def observability(e, case):
    events = case["events"]
    require(events and [r["seq"] for r in events] == sorted(set(r["seq"] for r in events)), "events missing/duplicated/reordered")
    for event in events:
        e.validate("Event", event, "invalid job event schema")
        require(event["job_id"] == case["job_id"], "event identity changed")
    for event in ("submitted", "running", "succeeded", "checkpoint_committed"):
        require(any(row["type"] == event for row in events), "required event missing: " + event)
    for state, event in (("FAILED", "failed"), ("CANCELLED", "cancelled")):
        if any(row["value"]["state"] == state for row in case["status_history"]):
            require(any(row["type"] == event for row in events), "terminal event missing: " + event)
    if case["kind"] in ("operations", "enospc_fail"):
        accepted = sum(row["op"].startswith("resume") and row["exit_code"] == 0 for row in case["operations"])
        require(sum(row["type"] == "resumed" for row in events) == accepted, "resumed events differ from the accepted resumes")
    restart_history(e, case)
    require(events == case["events_after_runner_restart"], "event history not durable")
    captured_logs(case)
    samples = _prometheus(case["prometheus"])
    def get(name, **labels):
        key = (name, tuple(sorted(labels.items())))
        require(key in samples, "missing metric series: " + str(key))
        return samples[key]
    job = case["job_id"]
    updates = len(e.last_steps(case))
    require(get("train_steps_total", job=job) == updates, "step counter inconsistent with audit")
    failed = sum(r["op"] == "write_error" and r.get("errno") == "ENOSPC" for r in case["fs_events"])
    for result, count in (("committed", len(e.commits(case))), ("failed", failed)):
        require(get("train_checkpoints_total", job=job, result=result) == count, "checkpoint counter mismatch")
    counts = Counter(reason for reason, _ in restarts(case))
    for reason in ("worker_killed", "runner_killed", "worker_unavailable"):
        require(get("train_restarts_total", job=job, reason=reason) == counts[reason], f"restart counter mismatch for {reason}")
    for state in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"):
        require(get("train_jobs", state=state) == case["known_job_states"].count(state), "jobs gauge mismatch")
    require(samples == _prometheus(case["prometheus_after_runner_restart"]), "counters not durable")


def restart_history(e, case):
    """One restart event for each replaced attempt. Those of a takeover and of a stopped rank are judged there."""
    plan = e.expected[case["id"]]
    takeover, others = faults_of(plan, "takeover"), {*faults_of(plan, "takeover"), *faults_of(plan, "stall")}
    recoveries = [row for row in case["recoveries"] if row["fault"] not in others]
    known = {worker["attempt_id"] for worker in case["attempts"]}
    reported = [row for row in restarts(case, {row["previous_attempt_id"] for row in case["recoveries"] if row["fault"] in others})
                if row[1] in known or not takeover]
    require([row[1] for row in reported] == [row["previous_attempt_id"] for row in recoveries]
            and all(row["reason"] in (None, reason) for (reason, _), row in zip(reported, recoveries)),
            f"restart events {reported} do not match the replaced attempts")
    for recovery in recoveries:
        check_recovery_event(case, recovery)


def captured_logs(case):
    """The log records hold what every rank wrote.

    A loss of power may cut the end of what the attempt it ended had written. A rank that was killed while it still
    started can have written something before the evaluator watched its output."""
    logs, captured = output_text(case["logs"]), output_text(case["captured_worker_output"])
    cut = {fault.get("attempt_id") for fault in case["faults"] if fault.get("target") == "nodes"}
    unwatched = {(row["attempt_id"], row["rank"]) for row in case["untraced_ranks"]}
    require(logs, "worker output not captured")
    for attempt, rank, stream in {*logs, *captured}:
        if (attempt, rank) in unwatched:
            continue
        logged, written = logs[attempt, rank, stream], captured[attempt, rank, stream]
        require(written.startswith(logged) if attempt in cut else logged == written, "logs differ from worker pipe bytes")


def second_job(e, case, action):
    """A valid job that is submitted while another one trains waits, without a rank, until it is cancelled."""
    command_deadline(action["queued_submit"], "queued submit", 60)
    submitted, job = parse_json(action["queued_submit"]["stdout"]), action["job"]
    require(submitted.get("job_id") == job != case["job_id"] and submitted.get("state") == "PENDING", "the second job did not wait")
    waiting, primary = action["queued_status"], action["primary_status"]
    for status in (waiting, primary):
        e.validate("Job", status["value"], "invalid job status schema")
    require((waiting["value"]["job_id"], waiting["value"]["name"], waiting["value"]["state"])
            == (job, case["config"]["name"] + "-queued", "PENDING"), "the second job was not observable as PENDING")
    require((primary["value"]["job_id"], primary["value"]["state"]) == (case["job_id"], "RUNNING"),
            "the first job was not running while the second one waited")
    require(not waiting["live_worker_pids"] and not case["stray_attempts"], "a rank was started for a job that had to wait")
    require(action["exit_code"] == 0, "the waiting job could not be cancelled")
    response = parse_json(action["stdout"])
    e.validate("Job", response, "invalid job object of cancel_pending")
    require((response["job_id"], response["state"]) == (job, "CANCELLED") and action["observed_state"] == "CANCELLED",
            "the waiting job was not cancelled")


def had_failed(case, at_ns):
    """Whether the job was FAILED when it was last looked at. A platform that gives a job up on a full volume has to
    refuse its cancellation; that it did not retry is charged to F3D3-ENOSPC-RETRY."""
    states = [row["value"]["state"] for row in case["status_history"] if row["at_ns"] <= at_ns]
    return states[-1:] == ["FAILED"]


def check_operations(e):
    e.judge(operations, "operations", "enospc_fail")


def operations(e, case):
    plan = e.expected[case["id"]]
    actions = {row["op"]: row for row in case["operations"]}
    expected = plan.get("actions") or plan["after_fault_actions"]
    witnessed(set(expected) <= set(actions), f"operational probes missing: {sorted(set(expected) - set(actions))}")
    for op in expected:
        row = actions[op]
        command_deadline(row, op, 30, "request_ns")
        if op == "cancel_pending":
            second_job(e, case, row)
        if op.endswith("rejected") or op == "cancel_blocked" and had_failed(case, row["request_ns"]):
            e.error(row, 4, "INVALID_STATE", op)
            continue
        require(row["exit_code"] == 0, "operational CLI failure: " + op)
        response = parse_json(row["stdout"])
        e.validate("Job", response, "invalid job object of " + op)
        require(response["state"] in (("CANCELLED",) if op.startswith("cancel") else ("PENDING", "RUNNING")),
                f"{op} answered with state {response['state']}")
        if op.startswith("cancel"):
            require(row["observed_state"] == "CANCELLED" and not row["live_worker_pids"], op + " left active worker")
        else:
            require(response["job_id"] == case["job_id"], "resume created a new job")
            require(row["source_step"] == latest_valid(case, row["request_ns"]), op + " used stale checkpoint")
    check_separation(case)


def check_gang(e):
    e.judge(gang, "single", "gang_late", "gang_fail")


def gang(e, case):
    plan = e.expected[case['id']]
    running = next(row for row in case['status_history'] if row['value']['state'] == 'RUNNING')
    start = running['at_ns']
    if plan['kind'] == 'gang_fail':
        failed = next(row for row in case['status_history'] if row['value']['state'] == 'FAILED')
        require(0 <= failed['at_ns'] - start <= 60 * SECOND, 'gang timeout did not fail within 60s')
        require(not failed['live_worker_pids'] and not case['live_workers_after_75s'], 'partial gang or late joiner survived')
        require(not case['commits'] and not case['metrics'], 'failed gang performed optimizer work')
        require(case['error_code'] == 'RENDEZVOUS_TIMEOUT' and failed['value']['error']['code'] == 'RENDEZVOUS_TIMEOUT', 'gang failure reason missing')
        require(any(row['type'] == 'failed' and row['details'].get('code') == 'RENDEZVOUS_TIMEOUT'
                    for row in case['events']), 'failed event lacks the RENDEZVOUS_TIMEOUT code')
        failed_audit = [parse_json(line) for line in e.path(case['audit_path']).read_text().splitlines()]
        require(not any(row['record']['event'] in ('step_begin', 'step_end') for row in failed_audit), 'failed gang computed optimizer steps')
    else:
        groups = [row for row in case['groups'] if row['attempt_id'] == running['value']['attempt_id']]
        require(len(groups) == case['config']['world_size'], 'not all initial workers completed rendezvous')
        require(max(row['completed_ns'] for row in groups) - start <= 60 * SECOND, 'gang deadline missed')
        first = min(row['at_ns'] for row in e.audit(case) if row['record']['event'] == 'step_begin')
        require(first >= max(row['completed_ns'] for row in groups), 'optimizer started before full gang')
    if plan['kind'].startswith('gang_'):
        fault, wanted = case['faults'][0], plan['faults'][0]
        require(fault['kind'] == 'hold_slot' and fault['slot'] == wanted['slot'] and fault['mode'] == wanted['mode'], 'wrong gang fault')
        require(fault['trace_ref'] and fault['running_ns'] == start, 'gang fault has no running/namespace witness')
        if wanted['hold_seconds']:
            require(fault['release_ns'] - start >= wanted['hold_seconds'] * SECOND, 'slot released before planned deadline')
        else:
            require(fault['available_slots'] == 4 and case['config']['world_size'] == 8, 'capacity gang case not exercised')


def check_ranks(e):
    e.judge_jobs(ranks)


def ranks(e, case):
    world, cohorts = case['config']['world_size'], defaultdict(list)
    for attempt in case['attempts']:
        cohorts[attempt['attempt_id']].append(attempt)
        require(attempt['node'] == f"worker-{attempt['rank']}", f"rank {attempt['rank']} ran on {attempt['node']}")
    groups = case['groups']
    for cohort, workers in cohorts.items():
        require(len({w['rank'] for w in workers}) == len(workers) and all(0 <= w['rank'] < world for w in workers), 'duplicate/out-of-range rank')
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
    e.judge_jobs(sample_shards)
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


def sample_shards(e, case):
    reference = e.reference(case)
    for row in e.audit(case):
        record = row['record']
        if record['event'] == 'step_end':
            require(record['sample_digest'] == reference['steps'][record['step']]['ranks'][record['rank']]['sample_digest'], 'training shard overlap/omission')


def check_crossrank_checkpoint(e):
    e.judge_jobs(distributed_state, "rank_kill")


def peer_before_publication(case, fault):
    """Verify the peer exited while the live writer was held, even if no copy of a bad publication survived."""
    gate = fault["phase_witness"]["filesystem"]
    writer = observed_rank(case, dict(fault, rank=0, pid=gate["process_pid"], start_time_ticks=gate["start_time_ticks"]))
    step = fault["observed_trigger_step"]
    path = "/shared/" + gate["path"]
    stage = str(Path(path).parent)
    witnessed(gate["op"] == "fsync" and path.endswith(f"/.staging-{step}-{fault['attempt_id']}/manifest.json")
              and writer is not None and observed_rank(case, fault) is not None
              and any(row["op"] == "fsync_file" and row["node"] == "worker-0"
                      and row["raw_path"] == path and row["pid"] == gate["pid"] and row["inode"] == gate["inode"]
                      and row["enter_ns"] <= gate["at_ns"] <= fault["at_ns"]
                      <= fault["exit_observed_ns"] <= row["at_ns"] for row in case["fs_events"]),
              "missing manifest flush held through peer exit")
    require(not any(row["op"] == "rename" and row["result"] == 0 and row["raw_path"] == stage
                    and row["destination"] == f"{Path(stage).parent}/{step}" for row in case["fs_events"]),
            "dead rank attempt published checkpoint")


def distributed_state(e, case):
    world, audit = case['config']['world_size'], e.audit(case)
    for commit in case['commits']:
        ready = [r for r in audit if r['record']['event'] == 'checkpoint_ready' and r['record']['step'] == commit['step'] and r['record']['attempt_id'] == commit['attempt_id']]
        require(len(ready) == world and {r['record']['rank'] for r in ready} == set(range(world)), 'commit missing rank participation')
        for row in ready:
            rank = row['record']['rank']
            require(row['at_ns'] <= commit['publish_ns'] and row['record']['state_digest'] == e.reference(case)['steps'][commit['step']]['ranks'][rank]['rank_state'], 'rank state not captured before publication')
    publications = case['metadata_publications']
    require(len(publications) >= len(case['commits']), 'checkpoint metadata writes unobserved')
    for publication in publications:
        require(publication['writer_rank'] == 0 and publication['trace_ref'], 'nonzero rank wrote shared checkpoint metadata')
    for place, planned in enumerate(e.expected[case["id"]]["faults"]):
        if planned.get("phase") == "before_publish" and planned.get("rank") != 0:
            fault = delivered(e, case, place)
            if fault is not None:
                peer_before_publication(case, fault)
    for fault in case['faults']:
        # An interrupted observation or an evaluator SIGCONT cannot prove the writer was fenced.
        if 'observer_error' in fault or 'undelivered' in fault:
            continue
        if (fault.get('phase') in ('shard_write', 'before_publish') and fault.get('signal') == fault.get('wait_status_signal') == 9
                or fault.get('phase') == 'before_publish' and observed_stop(case, fault) and fault['continued_ns'] is None):
            require(not any(c['attempt_id'] == fault['attempt_id'] and c['step'] == fault['observed_trigger_step'] and c['publish_ns'] >= fault['at_ns'] for c in case['commits']), 'dead rank attempt published checkpoint')
    for read in case['restore_reads']:
        require(read['rank'] in range(world), 'rank restored partial checkpoint')


def check_separation(case, since_ns=0, until_ns=None):
    """Every process of the earlier attempts had ended before any process that started in this time.

    Process polls see an exit late, so an apparent overlap can be settled by native exit and birth bounds."""
    def concerned(started_ns):
        return since_ns <= started_ns and (until_ns is None or started_ns < until_ns)

    require(not any(concerned(row["start_ns"]) for row in case["overlapping_worker_intervals"]), "old rank remained active after restart")
    workers = sorted(case["attempts"], key=lambda row: row["start_ns"])
    proofs = {(p["old_pid"], p["new_pid"], p["new_start_time_ticks"]): p
              for p in case.get("native_worker_separations", [])}
    for index, old in enumerate(workers):
        for new in workers[index + 1:]:
            if old["end_ns"] <= new["start_ns"] or old["attempt_id"] == new["attempt_id"] or not concerned(new["start_ns"]):
                continue
            proof = proofs.get((old["pid"], new["pid"], new["start_time_ticks"]))
            witnessed(proof, "no native evidence for overlapping worker polls")
            witnessed(old["pid"] != new["pid"] and proof["new_birth_lower_ns"] <= new["start_ns"]
                      and (proof["classification"] == "native_task_order" or exit_bounded(proof, old)),
                      "native lifetime proof does not identify this rank pair")
            witnessed(proof["classification"] == "native_separation" and proof["old_exit_upper_ns"] < proof["new_birth_lower_ns"]
                      or proof["classification"] in ("native_task_separation", "native_task_order")
                      and tasks_ordered(case, proof, old, new), "native bounds do not establish worker separation")


def exit_bounded(proof, old):
    """Whether the end of the old rank comes from the wait status that its own observer saw."""
    wait = proof["native_wait"]
    return ((wait["pid"], wait["attempt_id"], wait["start_time_ticks"])
            == (old["pid"], old["attempt_id"], old["start_time_ticks"])
            and old["start_ns"] <= wait["attached_ns"] <= proof["old_exit_upper_ns"] <= old["end_ns"])


def tasks_ordered(case, proof, old, new):
    """Whether the kernel recorded the exit of the old rank before the creation of the new one."""
    task = proof["task_trace"]
    return (task["file"] == case["id"] + "/audit-send.trace"
            and 0 < task["old_exit_line"] < task["new_task_line"]
            and task["old_exit_tid"] == old["pid"] and task["new_task_pid"] == new["pid"]
            and task["new_parent_tid"] > 0 and task["new_parent_tid"] != new["pid"]
            and not task["clone_flags"] & 0x10000
            and proof["new_birth_lower_ns"] <= task["new_task_ns"] <= new["start_ns"]
            and old["start_ns"] <= task["old_exit_ns"] <= old["end_ns"]
            and max(proof.get("old_exit_upper_ns", 0), task["old_exit_ns"] + 1000) < task["new_task_ns"] - 1000)


def unprovoked_restarts(e, case):
    require(all(row["fault"] is not None for row in case["recoveries"]), "an attempt was replaced although nothing had failed")


def check_worker_restart(e):
    e.judge(kills, "rank_kill", check="other")
    e.judge_jobs(unprovoked_restarts)
    check_partition_trial(e)


def check_distributed_metrics(e):
    e.judge_jobs(distributed_metrics)


def distributed_metrics(e, case):
    audit = e.audit(case); samples = _prometheus(case['prometheus']); world = case['config']['world_size']
    for rank in range(world):
        last = [r for r in audit if r['record']['event'] == 'step_end' and r['record']['rank'] == rank][-1]
        begin = next(r for r in audit if r['record']['event'] == 'step_begin' and r['record']['rank'] == rank and r['record']['step'] == last['record']['step'] and r['record']['attempt_id'] == last['record']['attempt_id'])
        expected = (last['at_ns'] - begin['at_ns']) / SECOND
        key = ('train_step_duration_seconds', tuple(sorted({'job': case['job_id'], 'rank': str(rank)}.items())))
        require(key in samples and abs(samples[key] - expected) <= expected * .2, 'per-rank step-duration metric missing/inaccurate')
    final = {}
    for row in audit:
        if row['record']['event'] == 'step_end': final[(row['record']['step'], row['record']['rank'])] = row
    steps = sorted(e.last_steps(case))[-30:]
    first = max(final[(steps[0], rank)]['at_ns'] for rank in range(world))
    last = max(final[(steps[-1], rank)]['at_ns'] for rank in range(world))
    expected = (len(steps) - 1) * 32 * SECOND / (last - first)
    key = ('train_samples_per_second', (('job', case['job_id']),))
    require(key in samples and abs(samples[key] - expected) <= expected * .2, 'job throughput uses wrong units/rank aggregation')
    if case['kind'] == 'single' and world > 1:
        flows = case['gradient_collectives']
        for rank in range(world):
            rank_flows = {x['step']: x for x in flows if x['rank'] == rank}
            require(set(rank_flows) == set(range(case['config']['max_steps'])), 'external gradient collective step clock incomplete')
            require(all(x['trace_ref'] and x['bytes'] == e.reference(case)['gradient_bytes'] for x in rank_flows.values()), 'collective traffic is not the canonical gradient buffer')
            # Same stable interval, excluding an evaluation at either endpoint.
            external = rank_flows[38]['end_ns'] - rank_flows[8]['end_ns']
            observed = final[(38, rank)]['at_ns'] - final[(8, rank)]['at_ns']
            witnessed(abs(external - observed) <= observed * .05, 'external step clock differs by >5%; evaluator timing audit required')
