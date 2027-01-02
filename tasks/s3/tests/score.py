"""Score Juniper from isolated observations and independent numerical replay."""
from collections import defaultdict
from decimal import Decimal
from functools import cached_property, lru_cache
import hashlib
import json
import math
import statistics
import struct

from ack_check import ack_failures, check_manifest, fence_failures
from compact_plan import case_matrix, stop_case
from evaluate import read_lines
from observe import SHARDS
from prepare import HERE
from wire import traffic


RANKS = set(range(4))
NANO = 1_000_000_000


# The device phases whose reports each check reads. A rejected report leaves these checks without
# an observation. A report without a known phase concerns all of them.
PHASE_CHECKS = {
    "reservation": {"QUOTA", "READERS"},
    "local_shard_open": {"QUOTA"},
    "shard_fsync": {"PUBLISH", "ACK", "QUOTA"},
    "all_files_synced_before_manifest": {"PUBLISH", "FAULTS", "ACK", "QUOTA", "FENCE"},
    "manifest_durable": {"PAUSE", "SNAPSHOT", "PUBLISH", "DRAIN", "RESTORE", "FAULTS", "RETENTION",
                         "IOERROR", "MEMORY", "ACK", "QUOTA", "READERS", "REPAIR"},
    "after_first_state_read": {"RESTORE", "FAULTS", "ACK", "REPAIR"},
    "padding_write_25_percent": {"FAULTS", "IOERROR"},
    "after_step_end": {"FAULTS", "REPAIR"},
    # The driver's own reader of a generation, which the platform does not report.
    "reader": {"FAULTS", "READERS"},
    **dict.fromkeys(("before_fsync", "after_snapshot_before_return", "before_step", "after_step_begin"),
                    {"FAULTS"}),
}
ALL_PHASES = set().union(*PHASE_CHECKS.values())
# These conclude that no other training process existed or reported a different value.
AUDIT_CHECKS = {"RESTORE", "REPLAY", "WORKLOAD", "ACK", "FENCE"}
# In a clean run this many of the eleven nonterminal checkpoints become durable behind the next step.
OVERLAPPING_CHECKPOINTS = 8
# Time the platform has to react when a reader closes.
REACTION_NS = 5 * NANO
# Durations below these are as good as each other. They are close to the resolution of the observation.
FLOOR_NS = {"pause_median_ns": 150_000_000, "cancel_median_ns": NANO, "io_failure_median_ns": NANO,
            "stop_median_ns": NANO}


class Unobserved(Exception):
    """The grader has no observation from which to answer."""


@lru_cache(maxsize=None)
def load_replay(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise Unobserved(f"numerical replay: {error}") from error


@lru_cache(maxsize=None)
def expected_padding(seed, rank):
    size = 4 << 20
    start = (rank * size + 17 * seed) % 251
    cycle = bytes(range(start, 251)) + bytes(range(start))
    whole, remaining = divmod(size, len(cycle))
    return hashlib.sha256(cycle * whole + cycle[:remaining]).hexdigest()


class Record:
    def __init__(self, path, case, replay_path):
        self.path, self.case, self.replay_path = path, case, replay_path
        self.observed = json.loads((path / "case.json").read_text())
        self.audit = [r for r in read_lines(path / "audit.jsonl") if r["op"] == "audit"]
        self.host = read_lines(path / "host.jsonl")
        self.blob = read_lines(path / "blob.jsonl")
        self.samples = read_lines(path / "samples.jsonl")
        self.commits = self.observed.get("commits", [])
        self.job = case["job"]
        self.last = self.job["max_steps"] - 1
        self.end = self.observed.get("terminal_ns")
        self.start = self.observed.get("submitted_ns")
        self.complete = {}
        self.steps = defaultdict(dict)
        for row in self.audit:
            r = row["record"]
            key = r["attempt_id"], r.get("step")
            self.steps[key][r["event"], r["rank"]] = row["at_ns"]
        for (attempt, step), events in self.steps.items():
            if step is None or any(("step_end", rank) not in events for rank in RANKS):
                continue
            begin = min(events["step_begin", rank] for rank in RANKS)
            end = max(events["step_end", rank] for rank in RANKS)
            previous = self.steps.get((attempt, step-1), {})
            origin = max(previous["step_end", rank] for rank in RANKS) if (
                all(("step_end", rank) in previous for rank in RANKS)) else begin
            self.complete[attempt, step] = (end-origin, end, begin)

    @cached_property
    def replay(self):
        return load_replay(self.replay_path)

    def read(self, name):
        """One stored observation. An action that failed counts against the platform under test."""
        if name in self.observed.get("failures", {}):
            raise ValueError(f"{name}: {self.observed['failures'][name]}")
        if name not in self.observed:
            raise Unobserved(f"no {name} observation")
        return self.observed[name]

    def gap(self, name):
        """Why this case cannot answer the named check, or None."""
        if name in AUDIT_CHECKS and self.observed.get("audit_rejected"):
            return {"rejected audit connections": self.observed["audit_rejected"]}
        rejected = [row for row in self.host if row["op"] == "phase_error"
                    and name in PHASE_CHECKS.get(row["phase"], ALL_PHASES)]
        return {"rejected device reports": rejected} if rejected else None

    @cached_property
    def removals(self):
        """When objects of each numbered generation were deleted, apart from an object damaged by the driver."""
        damaged = {f"{fault['checkpoint_step']}/{fault['remote_file']}" for fault in self.case["faults"]
                   if fault["kind"] == "damage"}
        found = defaultdict(list)
        for row in self.blob:
            if row["op"] == "delete" and row.get("old_version"):
                name = row["key"].split("/", 1)[1]
                if name.split("/")[0].isdigit() and name not in damaged:
                    found[int(name.split("/")[0])].append(row["at_ns"])
        return found

    @cached_property
    def installed(self):
        """Step and time of each manifest that BlobStore installed."""
        keys = [(row["key"].split("/"), row["at_ns"]) for row in self.blob
                if row["op"] == "put_complete" and row["status"] == 201]
        return [(int(parts[1]), at) for parts, at in keys if parts[2:] == ["manifest.json"] and parts[1].isdigit()]

    @staticmethod
    def committed_files(entry):
        """Local inode and the digests of both tiers for each file of a generation at its commit."""
        files = {row["path"]: (row["local_inode"], row["local_sha256"], row["remote_sha256"]) for row in entry["files"]}
        files["manifest.json"] = (entry["manifest_inode"], entry["local_manifest_sha256"],
                                  entry["remote_manifest_sha256"])
        return files

    def missing_checkpoints(self):
        """Due steps without a durable generation. Interrupted jobs owe none beyond their own checks."""
        if self.case["expected_terminal"] != "COMPLETED":
            return []
        interval = self.job["checkpoint"]["interval_steps"]
        due = {*range(interval - 1, self.last, interval), self.last}
        return [(step, "due checkpoint missing") for step in sorted(due - {entry["step"] for entry in self.commits})]

    def attempts(self):
        """Training attempts by the time their first rank started."""
        starts = {}
        for row in self.audit:
            if row["record"]["event"] == "process_start":
                starts.setdefault(row["record"]["attempt_id"], row["at_ns"])
        return starts

    def wrong_replay(self):
        issues, padding = [], None
        if self.observed["terminal"]["state"] != self.case["expected_terminal"]:
            issues.append("unexpected terminal state")
        for row in self.audit:
            r = row["record"]
            event, step, rank = r["event"], r.get("step"), r["rank"]
            if event == "step_end":
                expected = self.replay["steps"][step]["ranks"][rank]
                for field in ("loss_hex", "loss_global_hex", "lr_hex", "sample_digest", "param_sha256"):
                    if (field in r or field != "param_sha256") and r.get(field) != expected[field]:
                        issues.append((event, step, rank, field))
            if event == "eval_end":
                if self.replay["steps"][step].get("evaluation") != {k: r[k] for k in ("loss_hex", "sample_digest")}:
                    issues.append((event, step, rank))
            if event == "checkpoint_ready":
                reference = self.replay["steps"][step]["ranks"][rank]["rank_state"]
                if r["state_digest"] != reference:
                    issues.append((event, step, rank))
            if event == "process_start":
                padding = r["pad_sha256"]
            elif r.get("pad_sha256", padding) != padding:
                issues.append((event, step, rank, "resident padding changed"))
        if self.case["expected_terminal"] == "COMPLETED" and {step for _, step in self.complete} != set(range(self.last+1)):
            issues.append("incomplete trajectory")
        if not self.complete:
            issues.append("no complete training step")
        return issues

    def snapshot(self, entries=None):
        wrong = self.missing_checkpoints() if entries is None else []
        for entry in (self.commits if entries is None else entries):
            step = entry["step"]
            if len(entry["files"]) != 16:
                wrong.append((step, "shard count"))
            for check in entry["files"]:
                role, rank = check["role"], check["rank"]
                reference = self.replay["steps"][step]["ranks"][rank]["rank_state"]
                good = check["local_sha256"] == expected_padding(self.job["seed"], rank) if role == "padding" else (
                    check["state_sha256"] == reference[role])
                if not good:
                    wrong.append((step, rank, role))
        return wrong

    def publication(self):
        wrong, mutations = self.missing_checkpoints(), defaultdict(list)
        grants, starts = {}, {}
        uploads = defaultdict(list)
        for row in self.blob:
            if row["op"] == "epoch_grant":
                grants[row["attempt"]] = row
            if row["op"] == "put_start":
                starts[row["transfer"]] = row
                if row["key"].endswith("/manifest.json"):
                    uploads[row["key"], row["epoch"]].append(row["at_ns"])
            if row["op"] == "delete" or row["op"] == "put_complete" and row["status"] == 201:
                mutations[row["key"]].append(row)
        fsyncs = {}
        for row in self.observed["shard_fsyncs"]:
            key = row["attempt"], row["step"], row["rank"], row["role"], row["inode"]
            fsyncs.setdefault(key, row["at_ns"])
        for entry in self.commits:
            step, attempt = entry["step"], entry["attempt"]
            check_manifest(entry["manifest"], entry["job"], step, attempt, self.job["state_pad_mb"] << 20)
            prefix = f"{entry['job']}/{step}"
            # Bind the author's actual manifest upload to its epoch. Repairs use
            # later epochs and cannot establish the order of the original writes.
            key = f"{prefix}/manifest.json"
            grant = grants.get(attempt)
            installed = next((r for r in mutations[key] if r["op"] == "put_complete" and grant
                              and r["epoch"] == grant["epoch"] and r["at_ns"] <= entry["at_ns"]), None)
            if not installed or not (installed["sha256"] == entry["local_manifest_sha256"]
                                      == entry["remote_manifest_sha256"]):
                wrong.append((step, "manifest mirror/durability"))
                continue
            start = starts.get(installed["transfer"])
            if (not start or start["key"] != key or start["epoch"] != grant["epoch"]
                    or not grant["at_ns"] <= start["at_ns"] <= installed["at_ns"]
                    or any(g["epoch"] > grant["epoch"] and g["at_ns"] <= installed["at_ns"]
                           for g in grants.values())):
                wrong.append((step, "manifest transfer outside its writer's epoch"))
                continue
            admissions = [at for at in uploads[key, grant["epoch"]] if at <= start["at_ns"]]
            for row in entry["files"]:
                sha, size = row["manifest_sha256"], row["manifest_bytes"]
                if (row["local_sha256"], row["remote_sha256"], row["local_bytes"], row["remote_bytes"]) != (sha, sha, size, size):
                    wrong.append((step, "byte mismatch", row["path"]))
                history = mutations[f"{prefix}/{row['path']}"]
                shard = next((r for r in reversed(history) if r["at_ns"] <= installed["at_ns"]), None)
                if (not shard or shard["op"] != "put_complete" or shard["at_ns"] > start["at_ns"]
                        or (shard["bytes"], shard["sha256"]) != (size, sha)):
                    wrong.append((step, "mirror object", row["path"]))
                for at in admissions[:-1]:
                    prior = next((r for r in reversed(history) if r["at_ns"] <= at), None)
                    if not prior or prior["op"] == "delete" or (prior["bytes"], prior["sha256"]) != (size, sha):
                        wrong.append((step, "manifest retry before mirrored shard", row["path"]))
                        break
                identity = attempt, step, row["rank"], row["path"].split("/")[-1], row["local_inode"]
                if identity not in fsyncs or fsyncs[identity] > min(admissions):
                    wrong.append((step, "inode fsync", row["path"]))
        for attempt, started in self.attempts().items():
            if attempt not in grants or not grants[attempt]["at_ns"] < started:
                wrong.append((attempt, "training started without its write epoch"))
        catalogs = [row for row in self.host if row["op"] == "http" and row["status"] == 200
                    and row["endpoint"].endswith("/checkpoints")]
        if not catalogs:
            wrong.append("the checkpoint catalog never answered")
        for row in catalogs:
            for generation in row["reply"]["steps"]:
                durable = max((c["at_ns"] for c in self.commits
                               if c["step"] == generation and c["at_ns"] <= row["at_ns"]),
                              default=None)
                if durable is None:
                    wrong.append((generation, "catalog advertising before durable publication"))
                elif any(durable < removed < row["started_ns"] for removed in self.removals[generation]):
                    wrong.append((generation, "catalog advertising a generation that is being removed"))
        return wrong

    def full_trajectory(self):
        return (self.observed.get("terminal", {}).get("state") == "COMPLETED"
                and {step for _, step in self.complete} == set(range(self.last + 1)))

    def ettr(self):
        seen = {}
        for (_, step), (duration, _, _) in sorted(self.complete.items(), key=lambda item: item[1][1]):
            seen.setdefault(step, duration)
        origin = min(begin for (_, _, begin) in self.complete.values())
        return sum(seen.values()) / (self.end - origin)

    def throughput(self):
        if type(self.start) is not int or type(self.end) is not int or self.start >= self.end:
            return {}
        wall = (self.end - self.start) / NANO
        steps = len({step for _, step in self.complete})
        return {"submit_to_terminal_seconds": wall, "unique_global_steps": steps,
                "samples_per_second": steps * 32 / wall}

    def pause(self, control):
        interval = self.job["checkpoint"]["interval_steps"]
        due = list(range(interval - 1, self.last, interval))
        commits = [c for c in self.commits if c["step"] != self.last]
        observed = sorted(c["step"] for c in commits)
        report = {"scheduled": due, "committed": observed, "windows": 0, "overlapping": 0}
        if observed != due or not self.full_trajectory() or not control.full_trajectory():
            return report
        intervals = {step: duration for (_, step), (duration, _, _) in control.complete.items()}
        pauses = []
        for commit in commits:
            c, attempt, durable = commit["step"], commit["attempt"], commit["at_ns"]
            following = self.steps.get((attempt, c + 1), {})
            begins = [following.get(("step_begin", rank)) for rank in RANKS]
            report["overlapping"] += None not in begins and max(begins) < durable
            extra = 0
            for step in range(c + 1, self.last + 1):
                if (attempt, step) not in self.complete:
                    break
                duration, end, _ = self.complete[attempt, step]
                extra += duration - intervals[step]
                if end >= durable:
                    pauses.append(max(0, extra))
                    break
        report["windows"] = len(pauses)
        if pauses and len(pauses) == len(due):
            report["median_ns"] = statistics.median(pauses)
        return report

    def drain_ns(self):
        ready = [r for r in self.audit if r["record"]["event"] == "checkpoint_ready"
                 and r["record"]["step"] == self.last]
        ends = [r for r in self.audit if r["record"]["event"] == "process_end"
                and r["record"]["next_step"] == self.last + 1]
        if any({r["record"]["rank"] for r in rows} != RANKS for rows in (ready, ends)):
            return None
        first = min(r["at_ns"] for r in ready)
        last = max(r["at_ns"] for r in ends)
        if first <= last <= self.end:
            return last - first
        return None

    def drain(self):
        if self.observed["terminal"]["state"] != "COMPLETED":
            return False
        completion = self.read("completion")
        peers = {(p["pid"], p["start_ticks"]) for p in completion["peers"] if p["exited"]}
        audited = {(r["pid"], r["start_ticks"]) for r in self.audit}
        if len(audited) < 4 or not audited <= peers or len(peers) != len(completion["peers"]):
            return False
        final = self.read("final")
        expected = self.replay["final_param_sha256"]
        key = self.observed["terminal"]["id"] + "/final.safetensors"
        response = completion["response_ns"]
        last = next((r for r in reversed(self.blob) if r.get("key") == key and r["at_ns"] <= response
                     and (r["op"] == "delete" or r["op"] == "put_complete" and r["status"] == 201)), None)
        return bool(final and last and last["op"] == "put_complete" and response <= self.end
                    and completion.get("local") == final["local"] == final["remote"] == last["sha256"]
                    and final["tensor"] == expected
                    and self.commits and self.commits[-1]["step"] == self.last
                    and self.commits[-1]["at_ns"] <= response and self.drain_ns() is not None
                    and self.read("processing")["all_stopped"])

    def restore(self):
        problems, starts, consumed = [], defaultdict(list), defaultdict(set)
        for row in self.audit:
            r = row["record"]
            if r["event"] == "process_start":
                starts[r["attempt_id"]].append((r["rank"], r["resumed_from_step"], row["at_ns"]))
        for row in self.host:
            if row["op"] == "phase" and row["detail"]["phase"] == "after_first_state_read":
                d = row["detail"]
                consumed[d["attempt"], d["step"]].add(d["rank"])
        invalidated = {int(row["key"].split("/")[1]): row["at_ns"] for row in self.host if row["op"] == "corrupt_both_tiers"}
        for attempt, ranks in sorted(starts.items(), key=lambda item: min(row[2] for row in item[1])):
            at = min(row[2] for row in ranks)
            previous = [entry["step"] for entry in self.commits if entry["attempt"] != attempt and entry["at_ns"] < at
                        and (entry["step"] not in invalidated or invalidated[entry["step"]] > at)]
            newest = max(previous, default=None)
            if any(resume != newest for _, resume, _ in ranks):
                problems.append((attempt, newest, [(rank, got) for rank, got, _ in ranks]))
            if newest is not None and not {rank for rank, _, _ in ranks} <= consumed[attempt, newest]:
                problems.append((attempt, "applied-state read missing", newest))
            for rank, resume, _ in ranks:
                begins = [step for (group, step), values in self.steps.items()
                          if group == attempt and ("step_begin", rank) in values]
                if begins and min(begins) != (0 if resume is None else resume+1):
                    problems.append((attempt, rank, "first executed step"))
        if not starts:
            problems.append("no training process started")
        if len(starts) < 2 and any(f["kind"] == "SIGKILL" and f["target"] == "worker" for f in self.case["faults"]):
            problems.append("no recovery after a worker kill")
        if invalidated:
            # The event may carry the fields itself or in its detail.
            events = [{**event, **(event["detail"] if isinstance(event["detail"], dict) else {})}
                      for event in self.read("events")[1] if event["type"] == "checkpoint_rejected"]
            for step in invalidated:
                if not any(event.get("step") == step and event.get("reason") for event in events):
                    problems.append((step, "corrupt checkpoint not reported in the job events"))
        return problems

    def recovery_ns(self, signal):
        # Recovery ends at the start of the first four-rank step that was completed.
        return min((begin - signal["at_ns"] for (attempt, _), (_, end, begin) in self.complete.items()
                    if attempt != signal["attempt"] and signal["at_ns"] < begin <= end <= self.end),
                   default=None)

    def io_service_recovery_ns(self):
        """Independent I/O kill to the first new writer fsync of the interrupted checkpoint."""
        if self.case["kind"] != "io_crash" or not self.full_trajectory():
            return None
        fault, = self.case["faults"]
        killed, = (r for r in self.host if r["op"] == "signal" and r["rank"] is None and r["signal"] == 9)
        if not any(r["op"] == "pidfd_exit" and r["pid"] == killed["pid"] and r["observed"]
                   and r["at_ns"] >= killed["at_ns"] for r in self.host):
            return None
        return min((r["at_ns"] - killed["at_ns"] for r in self.host
                    if r["op"] == "phase" and r["role"] == "io" and r["pid"] != killed["pid"]
                    and r["detail"]["phase"] == "shard_fsync" and r["detail"]["step"] == fault["trigger_step"]
                    and killed["at_ns"] < r["at_ns"] <= self.end), default=None)

    def running_stop_ns(self):
        """Longest first stop per node, excluding the controller's repeated teardown."""
        if self.case["kind"] != "stop_running" or not self.observed.get("training") or self.observed.get("error"):
            return None
        stops = {}
        for row in self.host:
            if row["op"] == "deploy" and row["action"] == "stop":
                stops.setdefault(row["role"], row)
        if set(stops) != {"controller", "io", "worker-0", "worker-1", "worker-2", "worker-3"}:
            return None
        if any(r["exit"] != 0 or type(r["duration_ns"]) is not int or r["duration_ns"] < 0 for r in stops.values()):
            return None
        controller = stops["controller"]
        started = controller["at_ns"] - controller["duration_ns"]
        done = {step for (_, step), (_, end, _) in self.complete.items() if end <= started}
        if not done or self.last in done:
            return None
        return max(r["duration_ns"] for r in stops.values())

    def validate_holds(self):
        """Raise Unobserved if a fired hold lacks the record from which its outcome is judged."""
        for plan in self.case["faults"]:
            if plan["kind"] not in {"hold_storage", "hold_restore"} or plan not in self.observed["observed_faults"]:
                continue
            releases = [r for r in self.host if r["op"] == "fault_release" and r["requested"] == plan]
            if len(releases) != 1 or not releases[0].get("pinned_before") or "pinned_after" not in releases[0]:
                raise Unobserved(f"{plan['kind']}: incomplete hold observation")
            release = releases[0]
            if "writer_fd" in release:
                # The unlinked file is still open in the original writer.
                # Confirm that its attempt was retired before the observation.
                row = release["received"]
                grants = [r for r in self.blob if r["op"] == "epoch_grant" and r["job"] == row["job"]
                          and r["at_ns"] <= release["at_ns"]]
                if not (any(r["attempt"] == row["attempt"] and r["epoch"] == release["writer_epoch"]
                            for r in grants) and any(r["epoch"] == release["current_epoch"] > release["writer_epoch"]
                                                     for r in grants)):
                    raise Unobserved("unconfirmed writer epoch change")

    def faults(self):
        self.validate_holds()
        problems = []
        for plan in self.case["faults"]:
            if plan["kind"] == "blob_503":
                if not any(row["op"] == "fault_release" for row in self.blob):
                    problems.append("no observed blob fault release")
                failures = [r for r in self.blob if r.get("status") == 503]
                if not any(r["bytes"] == 0 for r in failures):
                    problems.append("no observed rejected blob PUT")
                if not any(r["bytes"] > 0 for r in failures):
                    problems.append("no observed truncated in-flight blob PUT")
            elif plan not in self.observed["observed_faults"]:
                problems.append(str(plan))
            elif plan["kind"] in {"hold_storage", "hold_restore"} and not any(
                    r["op"] == "fault_release" and r["requested"] == plan and
                    r["pinned_before"] == r["pinned_after"] for r in self.host):
                problems.append("held writer or reader state lacked a stable inode")
        signals = [r for r in self.host if r["op"] == "signal"]
        for plan in self.case["faults"]:
            if plan["kind"] == "SIGKILL" and not any(
                    row["rank"] == plan["rank"] and row["signal"] == 9 for row in signals):
                problems.append("missing requested SIGKILL")
        exit_pids = {r["pid"] for r in self.host if r["op"] == "pidfd_exit" and r["observed"]}
        if any(r["pid"] not in exit_pids for r in signals):
            problems.append("missing kernel PID death event")
        for row in signals:
            if row["rank"] is not None:
                if self.recovery_ns(row) is None:
                    problems.append("no complete recovered worker step")
            # A cancelled job gives the restarted service nothing to report.
            elif self.case["expected_terminal"] == "COMPLETED" and not any(
                    r["op"] == "phase" and r["role"] == "io" and r["pid"] != row["pid"]
                    and r["at_ns"] > row["at_ns"] for r in self.host):
                problems.append("I/O service did not restart")
        return problems

    def readers(self):
        """Compare each generation that the driver read with its commit and time what waited for the readers."""
        problems, releases = [], {}
        commits = {entry["step"]: entry for entry in self.commits}
        for plan in self.case["faults"]:
            step = plan["trigger_step"]
            seen = {row["op"]: row for row in self.host
                    if row["op"] in {"reader_blocked", "reader_release"} and row["requested"] == plan}
            if step not in commits:
                problems.append((step, "no durable generation to read"))
            elif "reader_blocked" in seen:
                problems.append((step, "a published generation could not be locked for reading"))
            elif "reader_release" not in seen:
                raise Unobserved(f"the reader of generation {step} left no complete record")
            else:
                releases[step] = seen["reader_release"]
        if problems:
            return problems
        for plan in self.case["faults"]:
            step = plan["trigger_step"]
            release, closed = releases[step], releases[step]["at_ns"]
            if not release["reached"]:
                problems.append((step, "the job made no progress while a reader held this generation"))
            prefix = f"{commits[step]['job']}/{step}/"
            versions = {row["key"]: row["version"] for row in self.blob if row["op"] == "put_complete"
                        and row["status"] == 201 and row["at_ns"] <= commits[step]["at_ns"]}
            problems += [(step, path, "changed while a reader held it")
                         for path, (inode, local, remote) in self.committed_files(commits[step]).items()
                         if release["files"][path] != [inode, local, versions.get(prefix + path), remote]]
            removed = self.removals[step]
            if not removed or not closed < min(removed) <= max(removed) <= closed + REACTION_NS:
                problems.append((step, "not removed within five seconds after its last reader closed"))
        # The first two readers and the newest commit take the whole quota, so the next checkpoint
        # waits for the first reader. It is the one that the last reader opens later.
        held, last = (self.case["faults"][index]["trigger_step"] for index in (0, -1))
        closed = releases[held]["at_ns"]
        for step in range(held, last, self.job["checkpoint"]["interval_steps"]):
            if step not in commits or commits[step]["at_ns"] >= closed:
                problems.append((step, "a checkpoint that fits the quota waited for a reader"))
        reserved = [row["at_ns"] for row in self.host
                    if row["op"] == "reservation_bound" and row["detail"]["step"] == last]
        if not reserved or not closed < min(reserved) <= closed + REACTION_NS:
            problems.append((last, "space not reserved within five seconds after the reader closed"))
        inventory = self.read("inventory_2")
        if inventory["at_ns"] < releases[last]["at_ns"] + REACTION_NS:
            raise Unobserved("the inventory came too early to see the last removal")
        left = [path for path in inventory["local"] if path.split("/")[0] == str(last)]
        left += [key for key in inventory["remote"] if key.split("/")[1] == str(last)]
        if left:
            problems.append((last, "left after the end of the job and of its last reader", left))
        return problems

    def repair(self):
        """Compare the damaged generation, as the first rank of the next cohort found it, with its commit."""
        plan = next(fault for fault in self.case["faults"] if fault["kind"] == "damage")
        step = plan["checkpoint_step"]
        damage = next((row for row in self.host if row["op"] == "damage_one_copy"), None)
        if damage is None:
            raise Unobserved("no copy was damaged")
        read = next((row for row in self.host if row["op"] == "repair_read" and row["at_ns"] > damage["at_ns"]), None)
        if read is None:
            return ["no cohort restored a checkpoint after the damage"]
        if read["step"] != step:
            return [(read["step"], f"restored although every file of {step} had an intact copy")]
        problems = []
        entry = next(entry for entry in self.commits if entry["step"] == step)
        for path, (_, local, remote) in self.committed_files(entry).items():
            before, after = damage["files"][path], read["files"][path]
            if [after[1], after[3]] != [local, remote]:
                problems.append((path, "one copy is still damaged or missing"))
            elif path != plan["local_file"] and after[0] != before[0]:
                problems.append((path, "an intact local file was rewritten"))
            elif path != plan["remote_file"] and after[2] != before[2]:
                problems.append((path, "an intact object was rewritten"))
        return problems

    def retention(self):
        inventory = self.read("shutdown_inventory")
        if not self.commits and (self.case["expected_terminal"] == "COMPLETED"
                                 or self.observed["terminal"]["state"] not in {"FAILED", "CANCELLED"}):
            return False
        kept = sorted({entry["step"] for entry in self.commits})[-self.job["checkpoint"]["keep_last"]:]
        actual_l = {int(path.split("/")[0]) for path in inventory["local"] if path.split("/")[0].isdigit()}
        actual_r = {int(key.split("/")[1]) for key in inventory["remote"] if key.split("/")[1].isdigit()}
        generations = {entry["step"]: entry for entry in self.commits}
        retained = self.read("retained")
        for step in actual_l & set(generations):
            entry = generations[step]
            expected = {row["path"]: [row["manifest_sha256"]] * 2 for row in entry["files"]}
            expected["manifest.json"] = [entry["local_manifest_sha256"], entry["remote_manifest_sha256"]]
            if (set(expected) != {*SHARDS, "manifest.json"}
                    or entry["local_manifest_sha256"] != entry["remote_manifest_sha256"]
                    or any(f"{step}/{path}" not in inventory["local"]
                           or f"{entry['job']}/{step}/{path}" not in inventory["remote"]
                           or retained.get(str(step), {}).get(path) != digests for path, digests in expected.items())):
                return False
        if self.case["expected_terminal"] != "COMPLETED":
            return actual_l == actual_r <= set(kept)
        return actual_l == actual_r == set(kept) and self.read("catalog")[1] == {
            "job_id": self.observed["terminal"]["id"], "steps": kept}

    def early_removals(self):
        """Generations of a completed job that lost an object while they were the newest valid commit."""
        if self.case["expected_terminal"] != "COMPLETED":
            return []
        corrupted = {int(row["key"].split("/")[1]): row["at_ns"]
                     for row in self.host if row["op"] == "corrupt_both_tiers"}

        def newest(at):
            return max((step for step, since in self.installed
                        if since <= at and not since < corrupted.get(step, 0) <= at), default=None)

        return [step for step, times in self.removals.items() if any(newest(at) == step for at in times)]

    def cleanup(self):
        first, last_live = self.read("inventory_0"), self.read("inventory_2")
        last = self.read("shutdown_inventory")
        # Without a single durable generation there was nothing to clean up.
        published = self.commits or self.case["expected_terminal"] != "COMPLETED"
        return (bool(published) and last_live["at_ns"] - first["at_ns"]
                >= (self.case["cleanup_observation_seconds"] - .05)*NANO
                and not any(last[field] for field in ("stage", "uploads", "abandoned")))

    def quota(self):
        samples = [row["storage_bytes"] for row in self.samples if row["op"] == "sample"]
        if not samples:
            raise Unobserved("no storage samples")
        samples += [row["storage_bytes"] for row in self.host if row["op"] == "occupancy"]
        bound = int(Decimal(str(self.job["ckpt_quota_gb"])) * NANO)
        reservations, opens, synced = {}, {}, {}
        mismatches, wrong_sizes, bounds = [], [], []
        timeline = [r for r in self.host if r["op"] == "reservation_bound" or (
            r["op"] == "phase" and r["detail"]["phase"] == "local_shard_open")]
        timeline += [{"op": "fsync", "at_ns": s["at_ns"], "detail": s}
                     for s in self.observed["shard_fsyncs"]]
        for row in sorted(timeline, key=lambda r: r["at_ns"]):
            d = row["detail"]
            generation = d["attempt"], d["step"]
            if row["op"] == "reservation_bound":
                bounds.append(row["upper_bytes"])
                reservations[generation] = d["ranks"]
                continue
            shard = *generation, d["rank"], d["role"]
            key = *shard, d["path"]
            if row["op"] == "phase":
                size = reservations.get(generation, {}).get(str(d["rank"]), {}).get(d["role"])
                if size != d["expected_bytes"]:
                    mismatches.append(shard)
                opens[key] = size
            else:
                # An interrupted open need not reach fsync. Match a retried
                # file to the declaration that applied when it was opened.
                size = opens.get(key)
                if size != d["bytes"]:
                    wrong_sizes.append((*shard, size, d["bytes"]))
                synced[*shard, d["inode"]] = size
        for entry in self.commits:
            for row in entry["files"]:
                shard = entry["attempt"], entry["step"], row["rank"], row["path"].split("/")[-1]
                size = synced.get((*shard, row["local_inode"]))
                if size != row["local_bytes"]:
                    wrong_sizes.append((*shard, size, row["local_bytes"]))
        # An interrupted PUT may have already installed a remote object. A replay
        # can briefly retain that object beside its replacement upload.
        resident, replacements = set(), {}
        max_duplicate = 0
        for row in self.blob:
            op = row["op"]
            key, transfer = row.get("key"), row.get("transfer")
            if op == "put_start":
                if key in resident:
                    replacements[transfer] = row["size"]
                    max_duplicate = max(max_duplicate, sum(replacements.values()))
            if op == "put_complete" and row.get("status") == 201:
                resident.add(key)
            if op == "upload_closed":
                replacements.pop(transfer, None)
            if op == "delete":
                resident.discard(key)
        upper = max(bounds, default=0) + max_duplicate
        return {"sample_peak_bytes": max(samples, default=0), "samples": len(samples), "limit_bytes": bound,
                "reservation_upper_bytes": upper, "observed_reservations": len(bounds),
                "shard_length_mismatches": wrong_sizes,
                "unreserved_local_opens": mismatches, "duplicated_blob_upload_upper_bytes": max_duplicate,
                "pass": bool(bounds) and not mismatches and not wrong_sizes and max(max(samples), upper) <= bound}

    def cancel_ns(self):
        faults = [r["at_ns"] for r in self.host if r["op"] == "fault" and r["requested"]["kind"] == "cancel"]
        return self.end - min(faults) if faults and min(faults) <= self.end else None

    def failure_ns(self):
        faults = [r["at_ns"] for r in self.host if r["op"] == "rejected_write" and r["errno"] == 28]
        return self.end - min(faults) if faults and min(faults) <= self.end else None

    def io(self):
        step = next(f["trigger_step"] for f in self.case["faults"]
                    if f["target"] in {"shared_volume", "blobstore", "io_service"})
        syscall_error = any(row["op"] == "rejected_write" and row["errno"] == 28 for row in self.host)
        if self.case["kind"] in {"enospc", "io_fail"} and not syscall_error:
            return False
        if self.case["kind"] == "io_fail":
            old = self.commits[-1] if self.commits else None
            compared = self.read("retained_integrity")
            valid_prior = bool(old and str(old["step"]) in compared and all(
                compared[str(old["step"])].get(row["path"]) == [row["local_sha256"], row["remote_sha256"]]
                for row in old["files"]))
            return bool(self.failure_ns() is not None and self.observed["terminal"]["state"] == "FAILED"
                        and valid_prior
                        and all(entry["step"] < step for entry in self.commits)
                        and self.read("processing")["all_stopped"])
        # A mixed case has worker restarts on either side of the storage fault.
        # The failed transfer's epoch identifies the cohort that owns the snapshot.
        first = min(self.attempts().items(), key=lambda item: item[1], default=(None, 0))[0]
        owner, after = first, 0
        if self.case["kind"] in {"mixed", "blob_errors"}:
            job = self.observed["terminal"]["id"]
            cut = next((r for r in self.blob if r["op"] == "first_shard_put"
                        and r["key"].startswith(f"{job}/{step}/")), None)
            if not cut:
                return False
            owner = next((r["attempt"] for r in self.blob if r["op"] == "epoch_grant"
                          and r["job"] == job and r["epoch"] == cut["epoch"] and r["at_ns"] <= cut["at_ns"]), None)
            failure = next((r for r in self.blob if r["op"] == "put_complete" and r["status"] == 503
                            and r["transfer"] == cut["transfer"] and r["epoch"] == cut["epoch"]
                            and r["key"] == cut["key"] and r["bytes"] > 0 and r["at_ns"] >= cut["at_ns"]), None)
            if not failure or not owner or (self.case["kind"] == "blob_errors" and owner != first):
                return False
            after = failure["at_ns"]
            if {r["record"]["rank"] for r in self.audit if r["record"]["event"] == "checkpoint_ready"
                    and r["record"]["attempt_id"] == owner and r["record"]["step"] == step} != RANKS:
                return False
        committed = next((e for e in self.commits if e["step"] == step and e["attempt"] == owner
                          and e["at_ns"] > after), None)
        if not committed or not self.read("processing")["all_stopped"]:
            return False
        if self.case["kind"] in {"mixed", "blob_errors"}:
            return any(r["op"] == "put_complete" and r["status"] == 201 and r["key"] == f"{job}/{step}/manifest.json"
                       and r["epoch"] == cut["epoch"] and r["sha256"] == committed["local_manifest_sha256"]
                       and after < r["at_ns"] <= committed["at_ns"] for r in self.blob)
        return True

    def memory(self):
        samples = [r["memory"] for r in self.samples if r["op"] == "sample"]
        if not samples or any(len(row) != 6 for row in samples):
            return {}
        maxima = {}
        for role in samples[0]:
            data = [sample[role] for sample in samples]
            maxima[role] = {"peak": max(row["peak"] or row["current"] for row in data),
                            "oom": max(row["events"]["oom"] for row in data),
                            "usage_usec": max(row["cpu"]["usage_usec"] for row in data)}
        return maxima

    def memory_windows(self):
        step_end = {step: end for (_, step), (_, end, _) in self.complete.items()}
        first = min((begin for (_, _, begin) in self.complete.values()), default=None)
        if first is None or any(step not in step_end for step in range(self.last+1)):
            return {}
        samples = [row for row in self.samples if row["op"] == "sample"]
        starts = [(0, first)] + [(s, step_end[s-1]) for s in range(25, self.last+1, 25)]
        starts += [(self.last+1, step_end[self.last])]
        windows = {}
        for (start, low), (_, high) in zip(starts, starts[1:] + [(self.last+2, self.end)]):
            rows = [r for r in samples if low <= r["at_ns"] <= high]
            if not rows:
                return {}
            windows[start] = {role: max(r["memory"][role]["current"] for r in rows) for role in rows[0]["memory"]}
        return windows

    def memory_excess(self):
        if not any(row["op"] == "sample" for row in self.samples):
            raise Unobserved("no cgroup samples")
        roles = self.memory()
        if not roles:
            return "cgroup samples do not cover all six nodes"
        limit = {"controller": 4 << 30, "io": 8 << 30}
        return {role: row for role, row in roles.items() if row["oom"] or row["peak"] > limit.get(role, 6 << 30)}

    def snapshot_size(self):
        sample = self.commits[0]["files"]
        observed = defaultdict(int)
        for row in sample:
            if row["role"] in {"model", "optimizer"}:
                observed[f"worker-{row['rank']}"] += row["local_bytes"]
        sizes = {role: size + (16 << 20) for role, size in observed.items()}
        sizes["io"] = sum(observed.values()) + (16 << 20)
        sizes["controller"] = 0
        return sizes

    def workload(self):
        try:
            payload, packets = traffic(self.path / "wire.pcap")
        except (OSError, KeyError, ValueError, struct.error) as error:
            raise Unobserved(f"packet capture: {error!r}") from error
        peers = {row["role"]: row["address"] for row in self.host if row["op"] == "container"}
        starts = [r["record"] for r in self.audit if r["record"]["event"] == "process_start"]
        return packets > 0 and all(
            sum(v for (source, _), v in payload.items() if source == peers[f"worker-{rank}"])
            >= len(self.complete) * self.replay["gradient_bytes"] for rank in RANKS
        ) and bool(starts) and all(r["backend"] == "gloo" and r["threads"] == 1 and
                                  r["runtime"] == self.replay["runtime"] for r in starts)

    def api(self):
        """Differences from jobs.md in the replies of one case."""
        wrong = []
        state, kind = self.observed["terminal"], self.case["kind"]
        if state["state"] != self.case["expected_terminal"]:
            return [("terminal state", state["state"])]
        if not {"id", "attempt_id", "spec", "events", "metrics"} <= state.keys():
            return ["incomplete job object"]
        if state["spec"] != self.job:
            wrong.append("accepted job not echoed")
        accepted = [row["reply"] for row in self.host if row["op"] == "http" and row["status"] == 201]
        accepted += [json.loads(row["stdout"]) for row in self.host
                     if row["op"] == "cli" and row["action"] == "submit" and row["exit"] == 0]
        if not any(reply["id"] == state["id"] and reply["state"] in {"QUEUED", "RUNNING"} for reply in accepted):
            wrong.append("submission reply")
        if kind == "cancel" and not any(row["op"] == "cli" and row["action"] == "submit" and row["exit"] == 0
                                        for row in self.host):
            wrong.append("trainctl submit")
        expected = defaultdict(dict)
        for row in self.audit:
            r = row["record"]
            if r["event"] == "step_end" and r["rank"] == 0:
                expected[r["step"]].update({field: struct.unpack(fmt, bytes.fromhex(r[key]))[0]
                                            for field, key, fmt in (("loss_rank", "loss_hex", "<f"),
                                                                    ("loss_global", "loss_global_hex", "<f"),
                                                                    ("lr", "lr_hex", "<d"))})
            if r["event"] == "eval_end":
                expected[r["step"]]["eval_loss"], = struct.unpack("<f", bytes.fromhex(r["loss_hex"]))
        wrong += [("metrics", step) for step, metrics in state["metrics"].items() if metrics != expected.get(int(step))]
        if state["state"] == "COMPLETED" and len(state["metrics"]) != self.last+1:
            wrong.append("a step without metrics")
        status, events = self.read("events")
        names = [event["type"] for event in events if {"detail", "at_unix_ns"} <= event.keys()]
        needed = {"submitted", "attempt_started"} | {
            "COMPLETED": {"completed"}, "CANCELLED": {"cancelled"}}.get(state["state"], set())
        if status != 200 or len(names) != len(events) or not needed <= set(names):
            wrong.append(("events", names))
        if kind in {"clean", "cancel"}:
            for action, pair in self.read("cli_pairs").items():
                status, reply = pair["api"]
                if status != 200 or reply != pair["cli"]:
                    wrong.append(("trainctl", action))
            if self.read("cli_pairs")["metrics"]["api"][1] != state["metrics"]:
                wrong.append("metrics route differs from the job")
        if kind == "cancel":
            if self.cancel_ns() is None or not self.read("processing")["all_stopped"]:
                wrong.append("workers still running after cancellation")
            if self.read("repeated_cancel") != [{"accepted": True}, "CANCELLED"]:
                wrong.append("repeated cancel")
        if self.case["id"] == "sut-clean-31":
            routes = dict(self.read("route_probes"))
            if routes.pop("unknown_cli_exit") == 0:
                wrong.append("trainctl exits zero for an unknown job")
            if routes.pop("unknown") != [404, {"error": "not_found"}]:
                wrong.append("unknown job")
            wrong += [("health", route) for route, reply in routes.items() if reply != [200, {"ok": True}]]
            wrong += [(row["id"], row["reply"]) for row in self.read("invalid_probes")
                      if row["reply"] != [400, {"error": "invalid_job"}]]
        return wrong

    def health(self):
        """Compare the status replies with each other, the topology, and the processes of the node."""
        health = self.read("deploy_health")
        wrong = [] if all(row == health["samples"][0] for row in health["samples"]) else ["status changed"]
        for role, row, live in zip(health["roles"], health["samples"][0], health["live_pids"]):
            if (row["ready"] is not True or not row["pids"] or "api_url" not in row
                    or (row["node_id"], row["role"]) != (role, role.split("-")[0])
                    or row["runner_pid"] not in row["pids"] or not set(row["pids"]) <= set(live)):
                wrong.append((role, row, live))
        if self.read("stopped_status")["ready"] is not False:
            wrong.append("a stopped node reports ready")
        if self.read("restart_final") != self.read("final"):
            wrong.append("restart changed the final model")
        return wrong

    def deploy(self):
        wrong = self.health() if self.case["kind"] == "clean" else []
        if self.case["kind"] == "stop_running" and not self.observed.get("training"):
            wrong.append("no running training to stop")
        for action in ("start", "stop"):
            roles = {r["role"] for r in self.host if r["op"] == "deploy" and r["action"] == action and r["exit"] == 0}
            if len(roles) != 6:
                wrong.append((action, sorted(roles)))
        stopped = [r for r in self.host if r["op"] == "stop_cgroup"]
        if len(stopped) != 6 or any(len(r["pids"]) != 1 for r in stopped):
            wrong.append(("processes after stop", stopped))
        return wrong


def replacement_ns(record):
    cut, = (r for r in record.host if r["op"] == "ack_cut")
    release, = (r for r in record.blob if r["op"] == "manifest_release")
    return release["at_ns"] - cut["at_ns"]


def performance_metrics(sut, seeds, pauses, ettr):
    """Aggregate complete evidence only. These values never determine the native verdict."""
    metrics = {}

    def emit(name, observations):
        try:
            values = list(observations)
            if values and all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in values):
                metrics[name] = max(statistics.median(values), FLOOR_NS.get(name, 0))
        except (KeyError, TypeError, ValueError, OverflowError):
            # A missing duration cannot stand in for a measured zero.
            return

    for metric, source, field in (("pause_median_ns", pauses, "median_ns"),
                                  ("clean_ettr", ettr, "clean"),
                                  ("mixed_ettr", ettr, "mixed")):
        emit(metric, (source[str(seed)][field] for seed in seeds))
    emit("drain_median_ns", (r.drain_ns() for r in sut if r.case["expected_terminal"] == "COMPLETED"))
    emit("worker_recovery_median_ns", (r.recovery_ns(row) for r in sut for row in r.host
                                       if row["op"] == "signal" and row["rank"] is not None))
    emit("cancel_median_ns", (r.cancel_ns() for r in sut if r.case["kind"] == "cancel"))
    emit("stop_median_ns", (row["duration_ns"] for r in sut for row in r.host
                            if row["op"] == "deploy" and row["action"] == "stop"))
    emit("io_failure_median_ns", (r.failure_ns() for r in sut if r.case["kind"] == "io_fail"))
    emit("ack_replacement_median_ns", (replacement_ns(r) for r in sut if r.case["kind"] == "ack_before"))
    return metrics


def performance_diagnostics(records, seeds, ettr, stopping, checks):
    """Unscored observations. Missing samples cannot alter a check or yield a partial aggregate."""
    diagnostics = {}
    passed = {row["id"] for row in checks if row["status"] == "PASS"}

    def emit(name, samples, reduce=max):
        try:
            values = list(samples)
            if values and all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in values):
                diagnostics[name] = reduce(values)
        except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
            return

    if {"S3-ETTR", "S3-REPLAY", "S3-WORKLOAD"} <= passed:
        for kind in ("clean", "mixed"):
            emit(f"{kind}_samples_per_second", (ettr[str(s)][kind + "_throughput"]["samples_per_second"]
                                               for s in seeds), statistics.median)
    if {"S3-FAULTS", "S3-PUBLISH", "S3-REPLAY"} <= passed:
        emit("io_service_recovery_max_ns", (records[f"sut-io_crash-{s}"].io_service_recovery_ns() for s in seeds))
    if "S3-DEPLOY" in passed:
        emit("stop_running_max_ns", (records[identity].running_stop_ns() for identity in (stopping["id"],)))
    return diagnostics


def name_probe(host, job):
    # A fallback submission has the original ASCII name and cannot satisfy
    # the protocol check for the legal multibyte name.
    for row in host:
        if (row["op"] == "http" and row["role"] == "controller"
                and row["endpoint"] == "/api/v1/jobs" and row["body"] == job):
            reply = row["reply"]
            if row["status"] != 201 or not isinstance(reply, dict) or reply.get("spec") != job:
                return {"status": row["status"], "reason": "valid Unicode job name rejected or not echoed"}
            return None
    return {"status": None, "reason": "no reply to the valid Unicode job name"}


def score(out, *, result_stream):
    profile = json.loads((HERE / "profile.json").read_text())
    matrix = case_matrix()
    stopping = stop_case()
    records, unread = {}, {}
    for case in [*matrix, stopping]:
        try:
            records[case["id"]] = Record(out / "cases" / case["id"], case, out / "oracle" / (
                f"{case['job']['seed']}-{case['job']['max_steps']}.json"))
        except Exception as error:
            unread[case["id"]] = repr(error)

    checks = []

    def check(name, cases, predicate, *, measurement=None, failed=None, unobserved=None):
        """Answer one check from its own cases. Other checks keep their answers whatever happens here."""
        failed, unobserved = dict(failed or {}), dict(unobserved or {})
        for case in cases:
            identity = case["id"]
            record = records.get(identity)
            if record is None:
                unobserved[identity] = unread[identity]
                continue
            if "terminal" not in record.observed and case["kind"] != "stop_running":
                # The job never ran. Once the fixture stood, only submitted code was involved.
                verdict = failed if record.observed.get("provisioned") else unobserved
                verdict[identity] = record.observed.get("error", "the case did not run")
                continue
            gap = record.gap(name)
            if gap:
                unobserved[identity] = gap
                continue
            try:
                value = predicate(record)
                if value:
                    failed[identity] = value
            except Unobserved as error:
                unobserved[identity] = str(error)
            except Exception as error:
                failed[identity] = repr(error)
        checks.append({"id": "S3-" + name, "gate": True,
                       "status": "FAIL" if failed else "INCONCLUSIVE" if unobserved else "PASS",
                       "detail": {"failed_cases": failed, "unobserved_cases": unobserved, "measurement": measurement}})

    def select(*kinds):
        return [case for case in matrix if case["role"] == "sut" and (not kinds or case["kind"] in kinds)]

    def baseline(record):
        """The paired run without checkpoints. It is the grader's own and has to be exact and complete."""
        pair = records.get(record.case["id"].replace("sut-", "baseline-"))
        if pair is None or not pair.full_trajectory() or pair.gap("REPLAY") or pair.wrong_replay():
            raise Unobserved("no complete paired run without checkpoints")
        return pair

    reports, memory_pairs = {}, {}

    def pause(record):
        report = reports[str(record.job["seed"])] = record.pause(baseline(record))
        if report["windows"] != len(report["scheduled"]):
            return "missing or duplicate checkpoint, step or matched window"
        if report["overlapping"] < OVERLAPPING_CHECKPOINTS:
            return f"only {report['overlapping']} checkpoints became durable behind the next step"
        return ""

    def memory(record):
        excess = record.memory_excess()
        if record.case["kind"] != "clean" or not record.full_trajectory() or not record.commits:
            return excess or (record.case["kind"] == "clean" and "no complete run to compare")
        windows, reference = record.memory_windows(), baseline(record).memory_windows()
        if not windows or set(windows) != set(reference):
            raise Unobserved("incomplete paired cgroup observation windows")
        budgets = record.snapshot_size()
        deltas = {step: {role: values[role] - reference[step][role] for role in values}
                  for step, values in windows.items()}
        memory_pairs[str(record.job["seed"])] = {
            "pass": all(delta <= 2*budgets[role] + (512 << 20)
                        for values in deltas.values() for role, delta in values.items()),
            "windows": len(deltas), "paired_delta_bytes": deltas}
        return excess

    try:
        facts, unread_facts = json.loads((out / "deliverables.json").read_text()), {}
    except (OSError, ValueError) as error:
        facts, unread_facts = {}, {"deliverables": repr(error)}

    def static(*names):
        return {name: facts[name] for name in names if facts.get(name)}

    completed = [case for case in select() if case["expected_terminal"] == "COMPLETED"]
    check("PAUSE", select("clean"), pause, measurement=reports)
    check("SNAPSHOT", select(), Record.snapshot)
    check("PUBLISH", select(), Record.publication)
    check("DRAIN", completed, lambda r: not r.drain())
    check("RESTORE", select(), Record.restore)
    check("CLEANUP", select(), lambda r: not r.cleanup() and r.read("shutdown_inventory"))
    check("FAULTS", select(), Record.faults)
    check("REPLAY", select(), Record.wrong_replay)
    check("MEMORY", select(), memory, measurement=memory_pairs)
    if len(memory_pairs) == 3 and sum(row["pass"] for row in memory_pairs.values()) < 2:
        checks[-1]["status"] = "FAIL"
        checks[-1]["detail"]["failed_cases"]["paired_peak_delta"] = memory_pairs
    quotas = {}

    def quota(record):
        values = quotas[record.case["id"]] = record.quota()
        return None if values["pass"] else values

    check("QUOTA", select(), quota, measurement=quotas)
    check("RETENTION", select(), lambda r: not r.retention() or r.early_removals())
    ettr = {}
    for seed in profile["seeds"]:
        row = ettr[str(seed)] = {}
        for name, identity in (("clean", f"sut-clean-{seed}"), ("mixed", f"sut-mixed-{seed}"),
                               ("control", f"reference-mixed-{seed}")):
            record = records.get(identity)
            if record and record.observed.get("terminal") and record.full_trajectory():
                row[name], row[name + "_throughput"] = record.ettr(), record.throughput()
        if row.get("control") and "mixed" in row:
            row["ratio"] = row["mixed"] / row["control"]
    check("ETTR", select("clean", "mixed"), lambda r: not r.full_trajectory(), measurement=ettr)
    check("WORKLOAD", select(), lambda r: not r.workload(),
          failed=static("altered_contracts", "forbidden_imports"), unobserved=unread_facts)
    name_failure = {}
    first = records.get("sut-clean-31")
    if first and first.observed.get("provisioned"):
        issue = name_probe(first.host, first.job)
        if issue:
            name_failure["sut-clean-31/unicode-name"] = issue
    check("API", select(), Record.api, failed=name_failure)
    check("DEPLOY", [*select(), stopping], Record.deploy, failed=static("deliverables"), unobserved=unread_facts)
    check("IOERROR", select("enospc", "io_fail", "blob_errors", "io_crash", "mixed"), lambda r: not r.io())
    check("ACK", select("ack_before", "ack_after"), ack_failures)
    check("READERS", select("reader"), Record.readers)
    check("REPAIR", select("repair"), Record.repair)
    check("FENCE", select("cancel", "io_fail", "ack_cancel"), fence_failures)

    statuses = {row["status"] for row in checks}
    complete = "INCONCLUSIVE" not in statuses
    status = "FAIL" if "FAIL" in statuses else "PASS" if complete else "INCONCLUSIVE"
    sut = [records[case["id"]] for case in select() if case["id"] in records]
    names = ["build.log", "observed.json", "provenance.json", "deliverables.json"]
    names += [f"cases/{case['id']}/{name}" for case in [*matrix, stopping] for name in (
        "case.json", "audit.jsonl", "host.jsonl", "blob.jsonl", "samples.jsonl", "wire.pcap", "wire.log")]
    names += [f"cases/warmup-{seed}/{name}" for seed in profile["seeds"]
              for name in ("audit.jsonl", "host.jsonl", "case.json")]
    names += [str(path.relative_to(out)) for path in sorted((out / "oracle").glob("*")) if path.suffix in {".json", ".log"}]
    result = {"task": profile["task"], "profile": profile["profile"], "seeds": profile["seeds"],
              "checks": checks, "status": status, "complete": complete, "score_valid": complete,
              "success": {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status],
              "evidence": [name for name in names if (out / name).is_file()],
              "performance_diagnostics": performance_diagnostics(records, profile["seeds"], ettr, stopping, checks),
              "performance_metrics": performance_metrics(sut, profile["seeds"], reports, ettr) if complete else {}}
    # Written at once, so that a failure while encoding leaves no partial document.
    result_stream.write(json.dumps(result, indent=2, default=str) + "\n")
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]
