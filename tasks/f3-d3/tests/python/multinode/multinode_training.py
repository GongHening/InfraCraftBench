"""Observations of a job that has to succeed, from its submission until after its end."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from pathlib import Path
import shutil
import threading
import time
from urllib.parse import quote

from .multinode_audit_timing import AuditSendTrace, launch_execs, metadata_publications
from .multinode_capacity import CapacityFault
from .multinode_checkpoints import CheckpointSurvey, archive_blob, attach_durability, directory_flushes, file_digest
from .multinode_files import bind_parser_reads, scan_proxy_trace
from .multinode_lifecycle import process_birth_clock, worker_intervals
from .multinode_output import RankOutput
from .multinode_power import PowerLoss
from .multinode_probe import SubmissionFailure, http, inventory
from .multinode_queries import PAGES, http_all, page_all, query_snapshot, restart_controller
from .multinode_sockets import RendezvousSockets
from .multinode_trace import CheckpointParserTrace, CollectiveTrace, GlooTrace
from .multinode_traffic import BridgeTraffic, clock_anchor, gradient_collectives, tcp_packets


def _path(location, root):
    return str(Path(location).relative_to(root))


class Observed(dict):
    """The observations of one case, and for each field that is missing why it is.

    violations are fields the platform left without an answer, unobserved are those the evaluator missed."""

    def __init__(self, **fields):
        super().__init__(fields)
        self.unobserved, self.violations = {}, {}

    def __missing__(self, field):
        if field in self.violations:
            raise SubmissionFailure(self.violations[field])
        raise RuntimeError(f"{field} was not observed: {self.unobserved.get(field, 'no observation was made')}")

    @contextmanager
    def observing(self, *fields):
        try:
            yield
        except Exception as error:
            submission = isinstance(error, SubmissionFailure)
            reason = str(error) if submission else f"{type(error).__name__}: {error}"
            for field in fields:
                self.pop(field, None)
                (self.violations if submission else self.unobserved).setdefault(field, reason)


class RecoveryEvents:
    """Observe the public event history independently of the training ranks.

    A periodic reader captures prefixes before faults and while a replacement launches. A separate
    reader wakes at the first step of each cohort, even if a poll is stuck in a controller restart.
    Neither reader holds the audit lock across a request or delays the workload.
    """

    def __init__(self, origin, job, audit):
        self.origin, self.job, self.audit = origin, job, audit
        self.path = "/api/v1/jobs/" + quote(job, safe="")
        self.stopped = threading.Event()
        self.lock = threading.Condition()
        self.pending = 0
        self.histories, self.polls = [], []
        self.last_error = None

    def sample(self):
        with self.lock:
            self.pending += 1
        try:
            requested = time.monotonic_ns()
            events = http_all(self.origin, self.path, "events", stopped=self.stopped)
            observed, clock = time.monotonic_ns(), clock_anchor()
            with self.lock:
                if not self.histories or self.histories[-1] != events:
                    self.histories.append(events)
                self.polls.append({"request_ns": requested, "at_ns": observed, "clock": clock,
                                   "history": len(self.histories) - 1})
        except Exception as error:
            # A daemon or node loss can interrupt an in-flight response. Only complete
            # observations can establish a prefix. Keep the diagnostic if a window is missed.
            with self.lock:
                if not self.stopped.is_set():
                    self.last_error = f"{type(error).__name__}: {error}"
        finally:
            with self.lock:
                self.pending -= 1
                self.lock.notify_all()

    def periodic(self):
        while not self.stopped.is_set():
            self.sample()
            self.stopped.wait(.25)

    def first_steps(self):
        index, seen = 0, set()
        while not self.stopped.is_set():
            with self.audit.condition:
                self.audit.condition.wait_for(lambda: self.stopped.is_set() or len(self.audit.rows) > index)
                if self.stopped.is_set():
                    return
                new = {row["record"]["attempt_id"] for row in self.audit.rows[index:]
                       if row["record"]["job_id"] == self.job and row["record"]["event"] == "step_begin"}
                index = len(self.audit.rows)
            if new - seen:
                seen.update(new)
                self.sample()

    def __enter__(self):
        self.threads = [threading.Thread(target=watch, daemon=True) for watch in (self.periodic, self.first_steps)]
        for thread in self.threads:
            thread.start()
        return self

    def snapshot(self):
        # A short trial ends as soon as the ranks finish one step. Give the concurrent
        # first-step request its HTTP response interval before taking that trial's snapshot.
        with self.lock:
            self.lock.wait_for(lambda: not self.pending, timeout=3)
            return {"histories": self.histories[:], "polls": self.polls[:], "last_error": self.last_error}

    def stop(self):
        self.stopped.set()
        with self.audit.condition:
            self.audit.condition.notify_all()
        for thread in self.threads:
            thread.join()

    def __exit__(self, *exc):
        self.stop()


class LiveTraining:
    def __init__(self, nodes, audit, storage, network, runtime, directory, capture_dir, plan):
        self.nodes, self.audit, self.storage = nodes, audit, storage
        self.network, self.runtime = network, runtime
        self.kind, self.world = plan["kind"], plan["job"]["world_size"]
        # A fault can also interrupt a peer's traceback while the cohort is
        # being fenced, even if the targeted rank was killed mid-checkpoint.
        self.trace_writes = bool(plan["faults"])
        self.trace_launches = any(row.get("phase") == "relaunch" for row in plan["faults"])
        self.measure_gradients = plan["kind"] == "single" and self.world > 1
        self.directory, self.capture_dir = directory, capture_dir
        self.controller = nodes["controller"]
        self.clean = ExitStack()

    def __enter__(self):
        try:
            library, = (self.runtime / "venv/lib").glob("python*/site-packages/torch/lib/libtorch_cpu.so")
            self.gloo = self.clean.enter_context(GlooTrace(library, self.directory / "gloo.trace"))
            self.sockets = self.clean.enter_context(RendezvousSockets(self.audit, self.directory / "rendezvous.jsonl"))
            self.output = self.clean.enter_context(RankOutput(self.audit, self.directory / "pipes", trace_writes=self.trace_writes))
            parser, = (self.runtime / "venv/lib").glob("python*/site-packages/safetensors/_safetensors_rust*.so")
            self.parser = self.clean.enter_context(CheckpointParserTrace(parser, self.directory / "parser.trace"))
            self.parser.follow(self.audit)
            self.audit_timing = self.clean.enter_context(AuditSendTrace(
                self.nodes, self.directory / "audit-send.trace", trace_writes=self.trace_writes,
                trace_launches=self.trace_launches))
            if self.measure_gradients:
                self.collectives = self.clean.enter_context(CollectiveTrace(library, self.directory / "gloo-collectives.trace"))
            if self.world > 1:
                self.traffic = self.clean.enter_context(BridgeTraffic(self.network.bridge, self.network.network,
                                                                     self.directory / "bridge-traffic"))
            return self
        except BaseException:
            self.clean.close()
            raise

    def track_job(self, job, origin):
        self.job, self.origin = job, origin
        if self.kind in ("kill", "rank_kill", "power", "corruption"):
            self.recovery_events = self.clean.enter_context(RecoveryEvents(origin, job, self.audit))
        self.checkpoints = self.clean.enter_context(CheckpointSurvey(
            self.controller, origin, self.storage.data, job, self.directory / "checkpoints",
            blob_store=self.capture_dir / "immutable-snapshots"))

    def follow_agents(self):
        """Observe the ranks of worker agents that were started again. No rank may run yet."""
        self.audit_timing.extend()

    def _file_events(self):
        events = []
        device = self.storage.data.stat().st_dev
        for node in self.nodes:
            raw = self.storage.location / (node + "-fuse.log")
            events.extend(scan_proxy_trace(raw, node, device, trace_name=_path(raw, self.capture_dir),
                                           include_metadata=True, include_created=True))
        return sorted(events, key=lambda row: row["at_ns"])

    def _groups(self, attempts):
        groups = self.sockets.bind(self.gloo.snapshot(attempts))
        for row in groups:
            row["trace_ref"] = {"file": _path(self.gloo.output, self.capture_dir),
                                "entry_line": row["entry_line"], "return_line": row["return_line"],
                                "socket_file": _path(self.sockets.output, self.capture_dir),
                                "socket_lines": row["socket_refs"]}
        return groups

    def _copy_final(self, fs, faults):
        final = self.checkpoints.source / "final.safetensors"
        snap = self.directory / "final.safetensors"
        shutil.copyfile(final, snap)
        archive_blob(snap, self.capture_dir / "immutable-snapshots", file_digest(snap))
        path = f"/shared/ckpt/{final.parent.name}/final.safetensors"
        writes = [row for row in fs if row["op"] == "rename" and row["result"] == 0 and row["destination"] == path]
        published = max(writes, key=lambda row: row["enter_ns"], default=None)
        if published is None or published["inode"] != final.stat().st_ino:
            raise SubmissionFailure("the final model was not published by a rename")
        file_flushed = any(row["op"] == "fsync_file" and row["path"] == path and row["inode"] == published["inode"]
                           and row["pid"] == published["pid"] and row["result"] == 0
                           and row["at_ns"] <= published["at_ns"] for row in fs)
        if not file_flushed:
            raise SubmissionFailure("no observed file flush for the final model")
        own, flushes = directory_flushes(fs, published)
        # Rank zero owes this flush, unless it was killed while it finished the job.
        killed = any(row.get("phase") == "completion" and row.get("signal") for row in faults)
        flush = next(iter(own or (flushes if killed else [])), None)
        if flush is None:
            raise SubmissionFailure("no observed directory flush for the final model")
        return {"snapshot": _path(snap, self.capture_dir), "durable_ns": flush["at_ns"],
                "trace_ref": flush["trace_ref"]}

    def finish(self, status_history, sequence, operator=None):
        """Collect every observation of a succeeded job. One that fails does not take the others with it."""
        data = Observed(status_history=status_history)
        capacity = next((fault for fault in sequence.faults if isinstance(fault, CapacityFault)), None)
        terminal = status_history[-1]["at_ns"]
        remaining = terminal + 10_000_000_000 - time.monotonic_ns()
        time.sleep(max(0, remaining) / 1e9)
        deadline = terminal + 60_000_000_000
        faults = data["faults"] = sequence.rows()
        if self.kind == "corruption":
            data["mutations"] = [mutation for fault in faults for mutation in fault.get("mutations", ())]
        with self.audit.lock:
            ranks = list(self.audit.attempts.values())
            audit_rows = list(self.audit.rows)
        # Ranks of the second job, which was cancelled while it waited, would be here too.
        attempts = data["attempts"] = [row for row in ranks if row["job_id"] == self.job]
        data["stray_attempts"] = [row for row in ranks if row["job_id"] != self.job]
        timing_file = _path(self.audit_timing.output, self.capture_dir)

        with data.observing("retention"):
            while True:
                orphans = sorted(path.name for path in self.checkpoints.source.iterdir()
                                 if path.name.startswith(".staging-") or path.name.endswith(".tmp"))
                remaining = deadline - time.monotonic_ns()
                if not orphans or remaining <= 0:
                    break
                time.sleep(min(1, remaining / 1e9))
        with data.observing("checkpoint_views"):
            data["checkpoint_views"] = self.checkpoints.finish()["views"]
        with data.observing("fs_events"):
            data["fs_events"] = self._file_events()
        with data.observing("commits"):
            returned = {(row["record"]["attempt_id"], row["record"]["step"]) for row in audit_rows
                        if row["record"]["event"] == "checkpoint_done" and row["record"]["rank"] == 0}
            data["commits"] = attach_durability(
                self.checkpoints, data["fs_events"], returned=returned,
                undone=[change for fault in faults for change in fault.get("undone", ())],
                relative_prefix=_path(self.checkpoints.out, self.capture_dir) + "/")
        with data.observing("final"):
            data["final"] = self._copy_final(data["fs_events"], faults)
        with data.observing("retention"):
            commits = data["commits"]
            if not commits:
                raise SubmissionFailure("the job published no durable checkpoint")
            actual, invalid = self.checkpoints.inspect()
            data["retention"] = {
                "observed_ns": time.monotonic_ns(), "last_commit_ns": max(row["durable_ns"] for row in commits),
                "actual_steps": actual, "listed_steps": data["checkpoint_views"][-1]["http_steps"],
                "invalid_steps": invalid, "orphan_paths": orphans,
                "entries": sorted(path.name for path in self.checkpoints.source.iterdir())}

        with data.observing("audit_path"):
            audit_path = self.audit.out / "audit-monotonic.jsonl"
            audit_rows = self.audit_timing.rebase(audit_rows, audit_path, timing_file)
            data["audit_path"] = _path(audit_path, self.capture_dir)
        if self.trace_launches:
            with data.observing("launch_execs"):
                data["audit_path"]  # Requires a complete trace, including its coverage counter.
                data["launch_execs"] = launch_execs(self.audit_timing.launch_events, timing_file)
        with data.observing("captured_worker_output", "interrupted_worker_writes", "untraced_ranks"):
            own = {row["attempt_id"] for row in attempts}
            captured = [row for row in self.output.finish(self.audit_timing.write_events, timing_file)
                        if row["attempt_id"] in own]
            for row in captured:
                if "trace_ref" in row:
                    ref = row["trace_ref"]
                    ref["file"] = _path(self.output.directory / ref["file"], self.capture_dir)
            for ref in self.output.interruptions:
                ref["file"] = _path(self.output.directory / ref["file"], self.capture_dir)
            data["captured_worker_output"] = captured
            data["interrupted_worker_writes"] = self.output.interruptions
            data["untraced_ranks"] = [row for row in self.output.untraced if row["attempt_id"] in own]
        with data.observing("restore_reads", "recoveries"):
            resumed = operator.resumed if operator else [capacity.resume] if capacity and capacity.resume else []
            data["restore_reads"], data["recoveries"] = bind_recovery(
                attempts, audit_rows, data["fs_events"], data["commits"], self.parser.snapshot(), faults,
                _path(self.parser.output, self.capture_dir),
                resumed=[row["request_ns"] for row in resumed if row["exit_code"] == 0])
        if self.kind in ("kill", "rank_kill", "power", "corruption"):
            with data.observing("recovery_event_views"):
                self.recovery_events.stop()
                # Without the native send times, a delayed socket read is no bound on when a step began.
                data["audit_path"]
                data["recovery_event_views"] = self.recovery_events.snapshot()
        with data.observing("groups"):
            data["groups"] = self._groups(attempts)
        with data.observing("metadata_publications"):
            data["metadata_publications"] = metadata_publications(ranks, data["fs_events"], self.audit_timing.tasks,
                                                                  timing_file)

        with data.observing("metrics", "events", "logs", "prometheus", "read_pairs"):
            data.update(query_snapshot(self.controller, self.origin, self.job))
        for kind in PAGES:
            with data.observing(kind + "_pages"):
                data[kind + "_pages"] = page_all(self.controller, self.job, kind)
        after_restart = ("metrics", "events", "prometheus")
        with data.observing("diagnostic_restart", *(name + "_after_runner_restart" for name in after_restart)):
            restart = restart_controller(self.controller, self.origin, self.job)
            with self.audit.lock:
                if set(self.audit.attempts) != {(row["pid"], row["start_time_ticks"]) for row in ranks}:
                    raise SubmissionFailure("the controller restart started another training attempt")
            data["diagnostic_restart"] = restart
            for name in after_restart:
                data[name + "_after_runner_restart"] = restart[name]
        with data.observing("durable_job_ids", "known_job_states"):
            data["durable_job_ids"] = inventory(self.controller)
            known_states = []
            for job in data["durable_job_ids"]:
                code, view = http(self.origin, "GET", "/api/v1/jobs/" + quote(job, safe=""))
                if code != 200:
                    raise SubmissionFailure(f"the status query of the recorded job {job} failed with HTTP {code}")
                known_states.append(view["state"])
            data["known_job_states"] = known_states

        if operator:
            with data.observing("operations"):
                data["operations"] = operator.finish(data["restore_reads"])
        if self.kind == "power":
            with data.observing("operations"):
                data["operations"] = queued_job_actions(sequence)
        if capacity:
            episode = {"enospc_retry": ("checkpoint_retries",), "enospc_fail": ("failure_snapshot", "operations")}
            with data.observing("preserved_commits", "space_released_ns", *episode.get(self.kind, ())):
                data.update(capacity.shape(data["fs_events"], data["commits"], data["restore_reads"]))
        anchors = []
        if self.world > 1:
            with data.observing("worker_packet_trace"):
                data["worker_packet_trace"] = _path(self.traffic.finish(), self.capture_dir)
                anchors = self.traffic.anchors
        with data.observing("overlapping_worker_intervals", "native_worker_separations"):
            data["overlapping_worker_intervals"], data["native_worker_separations"] = worker_intervals(
                attempts, self.output.terminal_wait, anchors, process_birth_clock(),
                tasks=self.audit_timing.tasks, trace_file=timing_file)
        if self.measure_gradients:
            with data.observing("gradient_collectives"):
                data["gradient_collectives"] = gradient_collectives(
                    audit_rows, self.collectives.snapshot(),
                    tcp_packets(self.capture_dir / data["worker_packet_trace"], anchors), self.network.addresses,
                    native_file=_path(self.collectives.output, self.capture_dir),
                    packet_file=data["worker_packet_trace"])
        return data

    def __exit__(self, *exc):
        self.clean.close()


def queued_job_actions(sequence):
    """What became of the job that was submitted right before the first loss of power."""
    outages = [fault for fault in sequence.faults if isinstance(fault, PowerLoss)]
    rows = [row for fault in outages for row in fault.operations]
    if not rows:
        failures = [fault.failure for fault in outages if fault.failure]
        raise failures[0] if failures else RuntimeError("the job that waited was not queried")
    return rows


def restart_reason(fault):
    """The reason that a restart event gives for the replacement of the attempt a fault has ended."""
    if fault["target"] in ("runner", "nodes"):
        return "runner_killed"
    return "worker_unavailable" if fault["kind"] in ("SIGSTOP", "partition") else "worker_killed"


def ends_attempt(fault):
    return ("undelivered" not in fault and fault["kind"] in ("SIGKILL", "SIGSTOP", "partition", "corrupt_then_kill")
            and fault.get("signal", 9) is not None)


def bind_reads(attempts, operations, commits, parser_rows, mutations, parser_trace):
    """The checkpoints that ranks deserialized, from native parser inputs and inode lifetimes."""
    by_pid = {row["pid"]: row for row in attempts}
    opened = {}
    for read in bind_parser_reads(parser_rows, operations):
        pid = read["pid"]
        if pid not in by_pid:
            continue
        actor = by_pid[pid]
        source = str(Path(read["path"]).parent)
        if not Path(source).name.isdecimal():
            raise SubmissionFailure(f"a rank deserialized {read['path']}, which is no published checkpoint")
        if (pid, source) not in opened:
            available, invalid = set(), set()
            for commit in commits:
                if (commit["durable_ns"] > read["open_ns"]
                        or commit["removed_ns"] is not None and commit["removed_ns"] < read["open_ns"]):
                    continue
                corrupt = any(row["step"] == commit["step"] and commit["publish_ns"] < row["at_ns"] < read["open_ns"]
                              for row in mutations)
                (invalid if corrupt else available).add(commit["step"])
            opened[pid, source] = {"rank": actor["rank"], "node": actor["node"], "pid": pid,
                                   "attempt_id": actor["attempt_id"], "step": int(Path(source).name),
                                   "sut_path": source, "open_ns": read["open_ns"], "close_ns": read["close_ns"],
                                   "valid_committed_steps_at_open": sorted(available),
                                   "invalid_steps_at_open": sorted(invalid), "native_parser_trace": parser_trace,
                                   "observed_shards": []}
        row = opened[pid, source]
        row["open_ns"] = min(row["open_ns"], read["open_ns"])
        row["close_ns"] = max(row["close_ns"], read["close_ns"])
        row["observed_shards"].append(read)
    for actor in attempts:
        sources = {read["step"] for read in opened.values() if read["pid"] == actor["pid"]}
        if len(sources) > 1:
            raise SubmissionFailure(f"rank {actor['rank']} deserialized more than one checkpoint: {sorted(sources)}")
        actual = next(iter(sources), None)
        if "restore_step" in actor and actor["restore_step"] != actual:
            raise SubmissionFailure(f"rank {actor['rank']} declared the restore of checkpoint {actor['restore_step']}, "
                                    f"but deserialized {actual}")
        actor["restore_step"] = actual
    return list(opened.values())


def bind_recovery(attempts, audit, operations, commits, parser_rows, faults, parser_trace, *, resumed=()):
    """The restored checkpoints, and one row per attempt that replaced another without a resume.

    fault is the index of the planned fault that ended the attempt before, or None if nothing the evaluator did
    can have been the cause. Each fault and each resume, given by the time of its request, brings one attempt.
    source_step is None if the ranks started at step 0, or did not all restore the same checkpoint. first_step and
    first_step_ns stay None for an attempt in which no step was completed by every rank. first_begin_ns
    bounds the event deadline at the earliest step_begin of any rank, even if that step never finished."""
    mutations = [row for fault in faults for row in fault.get("mutations", ())]
    reads = bind_reads(attempts, operations, commits, parser_rows, mutations, parser_trace)
    cohorts = {}
    for actor in sorted(attempts, key=lambda row: row["start_ns"]):
        cohorts.setdefault(actor["attempt_id"], []).append(actor)
    causes = [(fault["at_ns"], index) for index, fault in enumerate(faults) if ends_attempt(fault)]
    causes = sorted(causes + [(at_ns, "resume") for at_ns in resumed], key=lambda cause: cause[0])
    recoveries, previous = [], None
    for attempt, workers in cohorts.items():
        started_ns, before, previous = workers[0]["start_ns"], previous, attempt
        if before is None:
            continue
        earlier = [cause for cause in causes if cause[0] < started_ns]
        cause = earlier[-1][1] if earlier else None
        causes = causes[len(earlier):]
        if cause == "resume":
            continue
        records = [row for row in audit if row["record"]["attempt_id"] == attempt
                   and row["record"].get("job_id") == workers[0].get("job_id")]
        begin = min((row for row in records if row["record"]["event"] == "step_begin"),
                    key=lambda row: row["at_ns"], default=None)
        ends = [row for row in records if row["record"]["event"] == "step_end"]
        first_step = min((row["record"]["step"] for row in ends), default=None)
        completed = [row["at_ns"] for row in ends if row["record"]["step"] == first_step]
        if len(completed) < workers[0]["world_size"]:
            first_step = None
        sources = {row["restore_step"] for row in workers}
        recoveries.append({"fault": cause, "attempt_id": attempt, "previous_attempt_id": before,
                           "started_ns": started_ns, "source_step": sources.pop() if len(sources) == 1 else None,
                           "first_begin_ns": begin["at_ns"] if begin else None,
                           "first_begin_step": begin["record"]["step"] if begin else None,
                           "first_step": first_step, "first_step_ns": None if first_step is None else max(completed),
                           "reason": None if cause is None else restart_reason(faults[cause])})
    return reads, recoveries
