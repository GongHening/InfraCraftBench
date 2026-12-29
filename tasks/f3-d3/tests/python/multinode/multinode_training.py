"""Common successful-case observations for isolated F3 training."""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from pathlib import Path
import shutil
import time
from urllib.parse import quote

from .multinode_audit_timing import AuditSendTrace, metadata_publications
from .multinode_capacity import CapacityFault
from .multinode_checkpoints import CheckpointSurvey, archive_blob, attach_durability, file_digest
from .multinode_files import bind_parser_reads, scan_proxy_trace
from .multinode_lifecycle import process_birth_clock, worker_intervals
from .multinode_output import RankOutput
from .multinode_probe import SubmissionFailure, http, inventory
from .multinode_queries import PAGES, page_all, query_snapshot, restart_controller
from .multinode_retention import verify_publication
from .multinode_sockets import RendezvousSockets
from .multinode_trace import CheckpointParserTrace, CollectiveTrace, GlooTrace
from .multinode_traffic import BridgeTraffic, gradient_collectives, tcp_packets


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


class LiveTraining:
    def __init__(self, nodes, audit, storage, network, runtime, directory, capture_dir, plan):
        self.nodes, self.audit, self.storage = nodes, audit, storage
        self.network, self.runtime = network, runtime
        self.world = plan["job"]["world_size"]
        # A fault can also interrupt a peer's traceback while the cohort is
        # being fenced, even if the targeted rank was killed mid-checkpoint.
        self.trace_writes = bool(plan.get("faults")) or plan["kind"] == "operations"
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
                self.nodes, self.directory / "audit-send.trace", trace_writes=self.trace_writes))
            if self.measure_gradients:
                self.collectives = self.clean.enter_context(CollectiveTrace(library, self.directory / "gloo-collectives.trace"))
            if self.world > 1:
                self.traffic = self.clean.enter_context(BridgeTraffic(self.network.bridge, self.network.network,
                                                                     self.directory / "bridge-traffic"))
            return self
        except BaseException:
            self.clean.close()
            raise

    def track_job(self, job, origin, *, scans=None):
        self.job, self.origin = job, origin
        self.checkpoints = self.clean.enter_context(CheckpointSurvey(
            self.controller, origin, self.storage.data, job, self.directory / "checkpoints",
            blob_store=self.capture_dir / "immutable-snapshots", scans=scans))

    def _file_events(self):
        events = []
        device = self.storage.data.stat().st_dev
        for node in self.nodes:
            raw = self.storage.location / (node + "-fuse.log")
            events.extend(scan_proxy_trace(raw, node, device, trace_name=_path(raw, self.capture_dir),
                                           include_metadata=True))
        return sorted(events, key=lambda row: row["at_ns"])

    def _groups(self, attempts):
        groups = self.sockets.bind(self.gloo.snapshot(attempts))
        for row in groups:
            row["trace_ref"] = {"file": _path(self.gloo.output, self.capture_dir),
                                "entry_line": row["entry_line"], "return_line": row["return_line"],
                                "socket_file": _path(self.sockets.output, self.capture_dir),
                                "socket_lines": row["socket_refs"]}
        return groups

    def _copy_final(self, fs):
        final = self.checkpoints.source / "final.safetensors"
        snap = self.directory / "final.safetensors"
        shutil.copyfile(final, snap)
        archive_blob(snap, self.capture_dir / "immutable-snapshots", file_digest(snap))
        path = f"/shared/ckpt/{final.parent.name}/final.safetensors"
        writes = [row for row in fs if row["op"] == "rename" and row.get("destination") == path
                  and row["inode"] == final.stat().st_ino]
        if len(writes) != 1:
            raise SubmissionFailure("final model has no unique inode-backed publication")
        published, = writes
        file_flushed = any(row["op"] == "fsync_file" and row["path"] == path and row["inode"] == published["inode"]
                           and row["pid"] == published["pid"] and row["result"] == 0
                           and row["at_ns"] <= published["at_ns"] for row in fs)
        if not file_flushed:
            raise SubmissionFailure("no observed file flush for the final model")
        flush = next((row for row in fs if row["op"] == "fsync_dir" and row["path"] == str(Path(path).parent)
                      and row["pid"] == published["pid"] and row["enter_ns"] >= published["at_ns"]
                      and row["result"] == 0), None)
        if flush is None:
            raise SubmissionFailure("no observed directory flush for the final model")
        return {"snapshot": _path(snap, self.capture_dir), "durable_ns": flush["at_ns"],
                "trace_ref": flush["trace_ref"]}

    def finish(self, status_history, recovery_fault=None, operation_trial=None):
        """Collect every observation of a succeeded job. One that fails does not take the others with it."""
        data = Observed(status_history=status_history)
        terminal = status_history[-1]["at_ns"]
        remaining = terminal + 10_000_000_000 - time.monotonic_ns()
        time.sleep(max(0, remaining) / 1e9)
        deadline = terminal + 60_000_000_000
        with self.audit.lock:
            attempts = data["attempts"] = list(self.audit.attempts.values())
            audit_rows = list(self.audit.rows)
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
            prefix = _path(self.checkpoints.out, self.capture_dir) + "/"
            data["commits"] = attach_durability(self.checkpoints, data["fs_events"], relative_prefix=prefix)
        with data.observing("final"):
            data["final"] = self._copy_final(data["fs_events"])
        with data.observing("retention"):
            commits = data["commits"]
            if not commits:
                raise SubmissionFailure("the job published no durable checkpoint")
            actual, invalid = self.checkpoints.inspect()
            data["retention"] = {
                "observed_ns": time.monotonic_ns(), "last_commit_ns": commits[-1]["durable_ns"],
                "actual_steps": actual, "listed_steps": data["checkpoint_views"][-1]["http_steps"],
                "invalid_steps": invalid, "orphan_paths": orphans,
                "entries": sorted(path.name for path in self.checkpoints.source.iterdir())}

        with data.observing("audit_path"):
            audit_path = self.audit.out / "audit-monotonic.jsonl"
            audit_rows = self.audit_timing.rebase(audit_rows, audit_path, timing_file)
            data["audit_path"] = _path(audit_path, self.capture_dir)
        with data.observing("captured_worker_output", "interrupted_worker_writes"):
            captured = self.output.finish(self.audit_timing.write_events, timing_file)
            for row in captured:
                if "trace_ref" in row:
                    ref = row["trace_ref"]
                    ref["file"] = _path(self.output.directory / ref["file"], self.capture_dir)
            for ref in self.output.interruptions:
                ref["file"] = _path(self.output.directory / ref["file"], self.capture_dir)
            data["captured_worker_output"] = captured
            data["interrupted_worker_writes"] = self.output.interruptions
        with data.observing("faults"):
            faults = [recovery_fault.finish(self.capture_dir, self.output.directory)] if recovery_fault else []
            if faults and faults[0].get("phase") == "retention":
                verify_publication(faults[0], data["commits"], data["fs_events"])
            if faults and faults[0]["kind"] == "corrupt_then_kill":
                data["mutations"] = faults[0]["mutations"]
            data["faults"] = faults
        with data.observing("restore_reads", "recoveries"):
            data["restore_reads"], data["recoveries"] = bind_recovery(
                attempts, audit_rows, data["fs_events"], data["commits"], self.parser.snapshot(), data["faults"],
                _path(self.parser.output, self.capture_dir), explicit_resume=operation_trial is not None)
        with data.observing("groups"):
            data["groups"] = self._groups(attempts)
        with data.observing("metadata_publications"):
            data["metadata_publications"] = metadata_publications(attempts, data["fs_events"], self.audit_timing.tasks,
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
                if set(self.audit.attempts) != {(row["pid"], row["start_time_ticks"]) for row in attempts}:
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

        if operation_trial:
            with data.observing("operations"):
                data["operations"] = operation_trial.finish(data["restore_reads"])
        elif isinstance(recovery_fault, CapacityFault):
            with data.observing("preserved_commits", "space_released_ns", "checkpoint_retries", "failure_snapshot",
                                "operations"):
                data.update(recovery_fault.shape(self.capture_dir, data["fs_events"], data["commits"],
                                                 data["restore_reads"]))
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



def bind_recovery(attempts, audit, operations, commits, parser_rows, faults, parser_trace, *, explicit_resume=False):
    """Derive restored generations from native parser inputs and inode lifetimes."""
    by_pid = {row["pid"]: row for row in attempts}
    mutations = faults[0].get("mutations", []) if faults else []
    opened = {}
    for read in bind_parser_reads(parser_rows, operations):
        pid = read["pid"]
        if pid not in by_pid:
            continue
        actor = by_pid[pid]
        source = str(Path(read["path"]).parent)
        if not Path(source).name.isdecimal():
            raise RuntimeError("native parser read was not a numbered checkpoint generation")
        number = int(Path(source).name)
        key = pid, source
        if key not in opened:
            available, invalid = [], []
            for commit in commits:
                prefix = commit["sut_path"] + "/"
                if commit["durable_ns"] > read["open_ns"]:
                    continue
                deleted = any(event["op"] == "unlink" and event["result"] == 0
                              and event["path"].startswith(prefix)
                              and commit["publish_ns"] < event["at_ns"] < read["open_ns"]
                              for event in operations)
                corrupt = any(row["step"] == commit["step"] and
                              commit["publish_ns"] < row["at_ns"] < read["open_ns"] for row in mutations)
                if corrupt:
                    invalid.append(commit["step"])
                elif not deleted:
                    available.append(commit["step"])
            opened[key] = {"rank": actor["rank"], "node": actor["node"], "pid": pid,
                           "attempt_id": actor["attempt_id"], "step": number, "sut_path": source,
                           "open_ns": read["open_ns"], "close_ns": read["close_ns"],
                           "valid_committed_steps_at_open": sorted(set(available)),
                           "invalid_steps_at_open": sorted(set(invalid)), "native_parser_trace": parser_trace,
                           "observed_shards": []}
        row = opened[key]
        row["open_ns"] = min(row["open_ns"], read["open_ns"])
        row["close_ns"] = max(row["close_ns"], read["close_ns"])
        row["observed_shards"].append(read)
    for actor in attempts:
        sources = [read["step"] for read in opened.values() if read["pid"] == actor["pid"]]
        actual = sources[0] if sources else None
        if len(set(sources)) > 1 or ("restore_step" in actor and actor["restore_step"] != actual):
            raise RuntimeError("the rank's declared restore boundary differs from native consumption")
        actor["restore_step"] = actual

    cohorts = {}
    for actor in attempts:
        cohorts.setdefault(actor["attempt_id"], []).append(actor)
    recoveries = []
    if len(cohorts) > 1 and not faults and not explicit_resume:
        raise RuntimeError("no independent cause was recorded for the additional training cohort")
    if faults and faults[0]["kind"] != "ENOSPC":
        fault = faults[0]
        for cohort, workers in cohorts.items():
            if cohort == fault["attempt_id"]:
                continue
            ends = [row for row in audit if row["record"]["event"] == "step_end" and
                    row["record"]["attempt_id"] == cohort]
            if not ends:
                continue
            first_step = ends[0]["record"]["step"]
            completed = [row["at_ns"] for row in ends if row["record"]["step"] == first_step]
            sources = {row["restore_step"] for row in workers}
            if len(sources) != 1 or len(completed) != len(workers):
                raise RuntimeError("could not join one restore generation and first step for the replacement gang")
            source, = sources
            recoveries.append({"attempt_id": cohort, "started_ns": min(row["start_ns"] for row in workers),
                               "source_step": source, "first_step": first_step, "first_step_ns": max(completed),
                               "reason": ("worker_unavailable" if fault["kind"] == "partition" else
                                          "runner_killed" if fault.get("target") == "runner" else "worker_killed"),
                               "manual_commands": []})
    return list(opened.values()), recoveries
