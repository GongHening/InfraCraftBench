"""Planned faults of one job: verified moments, signals, a worker partition and storage mutations."""
from __future__ import annotations

import base64
from contextlib import contextmanager
from dataclasses import dataclass, field
import hashlib
import json
import math
import os
from pathlib import Path
import select
import shutil
import signal
import stat
import struct
import threading
import time

from .multinode_checkpoints import SHARDS, checkpoint_root, file_digest
from .multinode_controller import ControllerTrace, killed_line
from .multinode_observe import identity, task_stat
from .multinode_probe import SubmissionFailure

# The FUSE observer waits this long for a checkpoint operation after all ranks are ready.
OPERATION_SECONDS = 30
# How long to keep an unreplaced process stopped before cleanup. The public restart deadline is separate.
REPLACEMENT_SECONDS = 45


def proxy_gates(plan):
    """The operation of worker-0's view that is held for each planned fault, None where there is none."""
    def gate(fault):
        step, job = fault.get("trigger_step"), r"^ckpt/[A-Za-z0-9_-]+/"
        staging = job + rf"\.staging-{step}-[^/]+/"
        return {
            "ENOSPC": {"op": "json_tail", "path": staging + r"extra\.json$", "payload": True},
            "shard_write": {"op": "model_tail", "path": staging + r"(model\.safetensors|\.tmp[^/]*)$", "payload": True},
            "before_publish": {"op": "manifest_flush", "path": staging + r"manifest\.json$"},
            "published": {"op": "renamed", "path": job + rf"{step}$"},
            "completion": {"op": "changed", "path": job + ".+", "commit": step},
        }.get(fault.get("phase", fault["kind"]))

    return [gate(fault) for fault in plan["faults"]]


def model_shapes():
    """Frozen TinyGPT state_dict, including the independent head and both embeddings."""
    shapes = {"head.weight": [4096, 256], "tokens.weight": [4096, 256],
              "positions.weight": [128, 256], "norm.bias": [256], "norm.weight": [256]}
    for block in range(4):
        for layer, dims in (("norm1", [256]), ("norm2", [256]), ("attention.qkv", [768, 256]),
                            ("attention.projection", [256, 256]), ("mlp.0", [1024, 256]), ("mlp.2", [256, 1024])):
            shapes[f"blocks.{block}.{layer}.weight"] = dims
            shapes[f"blocks.{block}.{layer}.bias"] = dims[:1]
    return shapes


def model_proof(data, expected):
    """Match the exact schema and reproduce state.tensor_digest without loading participant code."""
    size = int.from_bytes(data[:8], "little")
    if not 0 < size <= 32 << 20 or len(data) < size + 8:
        raise ValueError("incomplete safetensors model header")
    header = json.loads(data[8:8+size])
    shapes = model_shapes()
    if not isinstance(header, dict) or set(header) - {"__metadata__"} != shapes.keys():
        raise ValueError("unexpected model tensors")
    values = memoryview(data)[8+size:]
    ranges = []
    digest = hashlib.sha256()
    for name, dims in sorted(shapes.items()):
        item = header[name]
        start, stop = item["data_offsets"]
        if (item["dtype"] != "F32" or item["shape"] != dims or type(start) is not int
                or type(stop) is not int or stop - start != 4 * math.prod(dims)):
            raise ValueError("unexpected model tensor layout")
        ranges.append((start, stop))
        meta = json.dumps(dict(name=name, dtype="torch.float32", shape=dims),
                          sort_keys=True, separators=(",", ":")).encode()
        digest.update(struct.pack("<Q", len(meta)) + meta + struct.pack("<Q", stop - start))
        digest.update(values[start:stop])
    last = 0
    for start, stop in sorted(ranges):
        if start != last:
            raise ValueError("noncontiguous model tensor data")
        last = stop
    if len(values) != last or digest.hexdigest() != expected:
        raise ValueError("model write does not match checkpoint_ready")
    return {"header_sha256": hashlib.sha256(data[:8+size]).hexdigest(), "model_bytes": 8+size+last,
            "model_digest": digest.hexdigest()}


def read_held_file(path, inode, limit, *, prefix=None):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode) or before.st_size > limit
                or (inode is not None and before.st_ino != inode)
                or (prefix is not None and not 0 <= prefix <= before.st_size)):
            raise RuntimeError("unbound or oversized staged file")
        data = stream.read(prefix if prefix is not None else limit + 1)
        after = os.fstat(fd)
        if (len(data) != (before.st_size if prefix is None else prefix)
                or before.st_ctime_ns != after.st_ctime_ns or path.lstat().st_ino != before.st_ino):
            raise RuntimeError("staged file changed while held")
    return data


def verify_staging(paused, root, job, cohort, request, ready):
    """Prove that the held operation belongs to the planned checkpoint and carries the ranks' real state."""
    phase, step = request["phase"], request["trigger_step"]
    stage = root / f".staging-{step}-{cohort}"
    name = Path(paused["path"]).name
    if (stage.parent != root or paused["path"] != f"ckpt/{root.name}/{stage.name}/{name}" or stage.is_symlink()
            or not stage.is_dir() or (root / str(step)).exists() or not paused["inode"]):
        raise RuntimeError("unbound staged checkpoint")
    path = stage / name
    if phase == "before_publish":
        if paused["op"] != "fsync" or name != "manifest.json":
            raise RuntimeError("not a manifest flush")
        raw = read_held_file(path, paused["inode"], 1 << 20)
        manifest = json.loads(raw)
        if ((manifest["format"], manifest["job_id"], manifest["attempt_id"], manifest["step"], manifest["world_size"])
                != ("f3-checkpoint-v2", job, cohort, step, ready["W"])
                or sorted(row["path"] for row in manifest["files"]) != sorted(SHARDS)):
            raise RuntimeError("manifest is for another checkpoint")
        for row in manifest["files"]:
            shard = read_held_file(stage / row["path"], None, 64 << 20)
            if len(shard) != row["bytes"] or hashlib.sha256(shard).hexdigest() != row["sha256"]:
                raise RuntimeError("manifest differs from staged shards")
            if row["path"] == "model.safetensors":
                paused.update(model_proof(shard, ready["state_digest"]["model"]))
        paused["manifest_sha256"] = hashlib.sha256(raw).hexdigest()
        return
    if (phase != "shard_write" or paused["op"] != "write" or paused["offset"] < 0
            or (name != "model.safetensors" and not name.startswith(".tmp"))):
        raise RuntimeError("unexpected staged model write")
    payload = base64.b64decode(paused.pop("payload"), validate=True)
    if not payload or len(payload) != paused["request_bytes"]:
        raise RuntimeError("incomplete model write request")
    model = read_held_file(path, paused["inode"], 32 << 20, prefix=paused["offset"]) + payload
    paused.update(model_proof(model, ready["state_digest"]["model"]))


def flip_byte(path, byte="middle"):
    """Durably change the first or the middle byte of a checkpoint file and return its offset."""
    with os.fdopen(os.open(path, os.O_RDWR | os.O_NOFOLLOW), "r+b", buffering=0) as file:
        offset = {"first": 0, "middle": os.fstat(file.fileno()).st_size // 2}[byte]
        file.seek(offset)
        original = file.read(1)
        if len(original) != 1:
            raise RuntimeError("cannot flip a byte in an empty file")
        file.seek(offset)
        file.write(bytes([original[0] ^ 1]))
        os.fsync(file.fileno())
    return offset


class TargetGone(ProcessLookupError):
    """The kernel confirmed that the target ended before any signal was sent."""


def exited(fd, timeout_ms=0):
    """Only a readable pidfd confirms exit. An invalid descriptor is an observer error."""
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    events = poll.poll(timeout_ms)
    if not events:
        return False
    if not events[0][1] & select.POLLIN:
        raise RuntimeError(f"unexpected pidfd poll result: {events}")
    return True


def thread_states(pid):
    """A disappearing thread invalidates the whole sample, including the threads already read."""
    return {int(thread.name): task_stat(thread) for thread in (Path("/proc") / str(pid) / "task").iterdir()}


def stopped_threads(pid, ticks):
    """All thread identities of a stopped rank. Never accept an empty or partial scan."""
    try:
        threads = thread_states(pid)
    except (FileNotFoundError, ProcessLookupError):
        return None
    if pid not in threads or any(state not in ("T", "t") for _, state in threads.values()):
        return None
    if threads[pid][0] != ticks:
        raise RuntimeError("the stopped rank changed identity")
    return sorted((tid, start) for tid, (start, _) in threads.items())


@dataclass
class Site:
    """What the faults of one job act on: its deployment and the observers of the job."""

    network: object
    nodes: dict
    audit: object
    storage: object
    capture_dir: Path
    origin: str
    agents: dict = field(default_factory=dict)  # Per node: the PIDs and the URL of its own agent.
    training: object = None
    # Set while the nodes have no power: a query that fails then says nothing about the platform.
    dark: threading.Event = field(default_factory=threading.Event)
    launch_relay: object = None


class Fault:
    """One planned fault, or several that belong together, of one job.

    results holds a row for each of them that was delivered, in the order of the plan."""

    def __init__(self, plan, planned, job, site, output, timeout, *, gate=None):
        self.plan, self.planned, self.job, self.site = plan, planned, job, site
        self.world = plan["job"]["world_size"]
        self.output, self.timeout, self.gate = Path(output), timeout, gate
        self.stop, self.done = threading.Event(), threading.Event()
        self.since_ns = 0  # When the fault before this one was delivered. It ended all earlier attempts.
        self.results = []
        self.failure = None
        self.broken = False  # Whether the deployment cannot be used any more after the failure.

    def run(self):
        try:
            self.deliver()
        except Exception as error:
            self.failure = error
        finally:
            self.disarm()
            if self.failure is not None and self.results and len(self.results) == len(self.planned):
                # A signal or power cut was already recorded. Keep its evidence and classify the later failure.
                self.results[-1].update(observer_error=f"{type(self.failure).__name__}: {self.failure}",
                                        violation=isinstance(self.failure, SubmissionFailure))
            try:
                self.output.write_text(json.dumps(self.rows(), indent=2, allow_nan=False) + "\n")
            except (OSError, TypeError, ValueError) as error:
                self.failure = self.failure or error
                for row in self.results:
                    row.setdefault("observer_error", f"could not save the fault trace: {error}")
                    row.setdefault("violation", False)
            finally:
                self.done.set()

    def deliver(self):
        raise NotImplementedError

    def disarm(self):
        """Let an operation pass that is held or still to come: it must not strand its caller."""
        if self.gate is not None:
            try:
                self.gate.disarm()
            except OSError as error:
                # A blocked operation could otherwise cost the platform its case deadline.
                self.broken = True
                self.failure = self.failure or error

    def rows(self):
        """One row per planned fault. One that was not delivered says why, and whether the platform is the cause."""
        reason = str(self.failure or "it was still waited for when the job ended")
        violation = isinstance(self.failure, SubmissionFailure)
        return self.results + [{**planned, "undelivered": reason, "violation": violation}
                               for planned in self.planned[len(self.results):]]

    def relative(self, path):
        return str(Path(path).relative_to(self.site.capture_dir))

    def record(self, planned, cohort, at_ns, **observed):
        self.results.append({
            "kind": planned["kind"], "target": planned.get("target"), "rank": planned.get("rank"),
            "phase": planned.get("phase"), "observed_trigger_step": planned["trigger_step"], "attempt_id": cohort,
            "at_ns": at_ns, **observed, "trace_ref": self.relative(self.output)})
        return self.results[-1]

    def wait_phase(self, event, step):
        """The first attempt after the fault before this one of which all ranks reported the event."""
        until = time.monotonic() + self.timeout
        audit = self.site.audit
        with audit.condition:
            earlier = {row["attempt_id"] for row in audit.attempts.values() if row["start_ns"] <= self.since_ns}
            index, found = 0, {}
            while time.monotonic() < until and not self.stop.is_set():
                for index, row in enumerate(audit.rows[index:], start=index + 1):
                    record = row["record"]
                    if (record["event"] == event and record.get("step") == step and record["job_id"] == self.job
                            and record["attempt_id"] not in earlier):
                        found.setdefault(record["attempt_id"], {})[record["rank"]] = row
                        if len(found[record["attempt_id"]]) == self.world:
                            return record["attempt_id"], list(found[record["attempt_id"]].values())
                audit.condition.wait(.1)
        raise TimeoutError(f"all-rank {event} was not observed at step {step}")

    def cohort(self, attempt):
        with self.site.audit.lock:
            return [row for row in self.site.audit.attempts.values()
                    if row["job_id"] == self.job and row["attempt_id"] == attempt]

    def member(self, attempt, rank):
        target, = [row for row in self.cohort(attempt) if row["rank"] == rank]
        return target

    def later_ranks(self, attempts, since_ns):
        """The ranks that were started after a moment for an attempt other than the given ones."""
        with self.site.audit.lock:
            return [row for row in self.site.audit.attempts.values() if row["job_id"] == self.job
                    and row["attempt_id"] not in attempts and row["start_ns"] > since_ns]

    def gated_writer(self, paused, cohort):
        """A stalled FUSE request can identify the calling thread, not its leader."""
        writer = self.member(cohort, 0)
        pid, ticks = writer["pid"], writer["start_time_ticks"]
        tid = paused["pid"]
        if (writer["node"] != "worker-0" or pid not in self.site.nodes["worker-0"].pids() or identity(pid) != ticks
                or not Path(f"/proc/{pid}/task/{tid}").is_dir()):
            raise RuntimeError("gate caller does not belong to the verified checkpoint writer")
        thread_ticks = identity(tid)
        if (identity(pid) != ticks or not Path(f"/proc/{pid}/task/{tid}").is_dir()
                or identity(tid) != thread_ticks):
            raise RuntimeError("checkpoint writer changed at the live gate")
        paused.update(process_pid=pid, start_time_ticks=ticks, thread_start_time_ticks=thread_ticks)
        return writer

    def staged_writer(self, paused, cohort, planned, witnesses):
        writer = self.gated_writer(paused, cohort)
        ready, = [row["record"] for row in witnesses if row["pid"] == writer["pid"]]
        if (ready["event"], ready["attempt_id"], ready["step"], ready["rank"]) != (
                "checkpoint_ready", cohort, planned["trigger_step"], 0):
            raise RuntimeError("missing matching checkpoint_ready witness")
        verify_staging(paused, checkpoint_root(self.site.storage.data, self.job), self.job, cohort, planned, ready)
        return self.gated_writer(paused, cohort)

    def held(self, step, phase):
        try:
            return self.gate.wait(OPERATION_SECONDS)
        except TimeoutError as error:
            raise TimeoutError(f"the FUSE gate did not observe {phase} of checkpoint {step} "
                               f"within its {OPERATION_SECONDS} s observation window") from error

    def moment(self, planned):
        """Wait for the planned moment: the records of all ranks, and the held operation where there is one."""
        phase, step = planned["phase"], planned["trigger_step"]
        event = {"step_compute": "step_begin", "after_commit": "checkpoint_done"}.get(phase, "checkpoint_ready")
        cohort, records = self.wait_phase(event, step)
        witness = {"training": records}
        if self.gate is not None:
            paused = witness["filesystem"] = self.held(step, phase)
            if phase in ("shard_write", "before_publish"):
                self.staged_writer(paused, cohort, planned, records)
            elif phase == "published":
                self.gated_writer(paused, cohort)
        return cohort, witness

    def step_ended(self, cohort, step):
        return any(row["record"]["event"] == "step_end" and row["record"].get("step") == step
                   and row["record"]["attempt_id"] == cohort for row in self.site.audit.rows)

    @contextmanager
    def signalled(self, node, pid, ticks, number, computing=None):
        """Keep the verified pidfd open through the observation and any cleanup."""
        try:
            fd = os.pidfd_open(pid)
        except ProcessLookupError as error:
            raise TargetGone("pidfd_open") from error
        try:
            try:
                # Even a zombie still has a start time. Check it before accepting any exit.
                actual = identity(pid, include_zombie=True)
            except (FileNotFoundError, ProcessLookupError) as error:
                if exited(fd):
                    raise TargetGone("pidfd_exit") from error
                raise
            if actual != ticks:
                raise RuntimeError("the target process changed before the planned signal")
            if exited(fd):
                raise TargetGone("pidfd_exit")
            if pid not in self.site.nodes[node].pids():
                if exited(fd):
                    raise TargetGone("pidfd_exit")
                raise RuntimeError(f"the target process is not on {node}")
            with self.site.audit.lock:
                if computing is not None and self.step_ended(*computing):
                    raise RuntimeError("the computation of the step ended before the planned signal")
                at_ns = time.monotonic_ns()
                try:
                    signal.pidfd_send_signal(fd, number)
                except ProcessLookupError as error:
                    if exited(fd):
                        raise TargetGone("pidfd_exit") from error
                    raise
            yield fd, at_ns
        finally:
            os.close(fd)

    def release_gate(self):
        # A signal to the caller of a held operation acts when the operation returns.
        if self.gate is not None and self.gate.pending:
            self.gate.release()

    def strike(self, node, pid, ticks, number=signal.SIGKILL, *, computing=None, hold_writer=False):
        """Signal a verified process during the requested computation and confirm a SIGKILL exit."""
        with self.signalled(node, pid, ticks, number, computing) as (fd, at_ns):
            if not hold_writer:
                self.release_gate()
            if number != signal.SIGKILL:
                return at_ns, None
            if not exited(fd, 10_000):
                raise RuntimeError("the target process did not exit after SIGKILL")
            ended_ns = time.monotonic_ns()
            if hold_writer:
                # The surviving writer must still be inside the manifest flush when its peer exits.
                self.release_gate()
            return at_ns, ended_ns

    def killed(self, trace, pid, ticks, ended_ns):
        """What the signal, the exit and the native wait status showed of a process that got SIGKILL."""
        line = killed_line(trace)
        return {"signal": 9, "pid": pid, "start_time_ticks": ticks, "exit_observed_ns": ended_ns,
                "wait_status_signal": None if line is None else 9,
                "wait_trace_ref": {"file": self.relative(trace), "line": line}}

    def rank_trace(self, pid, ticks):
        return self.site.training.output.directory / f"pid-{pid}-{ticks}.{pid}"

    def kill_rank(self, planned, cohort, *, computing=None):
        target = self.member(cohort, planned["rank"])
        pid, ticks = target["pid"], target["start_time_ticks"]
        if target["node"] != f"worker-{planned['rank']}":
            raise RuntimeError("the target rank is on the wrong node")
        try:
            hold = planned["phase"] == "before_publish" and planned["rank"] != 0
            at_ns, ended_ns = self.strike(target["node"], pid, ticks, computing=computing, hold_writer=hold)
        except TargetGone as error:
            if planned["phase"] != "completion":
                raise
            # Rank zero may finish before the first directory change after the last commit.
            observed_ns = time.monotonic_ns()
            return observed_ns, {"signal": None, "pid": pid, "start_time_ticks": ticks,
                                 "exit_observed_ns": observed_ns, "exit_observation": str(error)}
        return at_ns, self.killed(self.rank_trace(pid, ticks), pid, ticks, ended_ns)

    def kill_controller(self, trace, *, computing=None):
        """SIGKILL the traced daemon. Its identity was established before the planned moment: asking
        deploy.sh status only then would take longer than a short step."""
        at_ns, ended_ns = self.strike("controller", trace.pid, trace.ticks, computing=computing)
        return at_ns, self.killed(trace.main, trace.pid, trace.ticks, ended_ns)

    def controller_trace(self):
        return ControllerTrace(self.site.nodes["controller"], self.output.with_name(self.output.stem + "-controller"))


class Kill(Fault):
    """SIGKILL of the controller daemon or of one rank."""

    def deliver(self):
        planned, = self.planned
        phase, step = planned["phase"], planned["trigger_step"]
        if planned["target"] == "runner":
            with self.controller_trace() as trace:
                cohort, witness = self.moment(planned)
                at_ns, observed = self.kill_controller(trace, computing=(cohort, step))
        else:
            cohort, witness = self.moment(planned)
            computing = (cohort, step) if phase == "step_compute" else None
            at_ns, observed = self.kill_rank(planned, cohort, computing=computing)
        self.record(planned, cohort, at_ns, phase_witness=witness, **observed)


class Stop(Fault):
    """Freeze one rank and follow the same process until the platform ends it or the evaluator intervenes."""

    def deliver(self):
        planned, = self.planned
        cohort, witness = self.moment(planned)
        target = self.member(cohort, planned["rank"])
        node, pid, ticks = target["node"], target["pid"], target["start_time_ticks"]
        if node != f"worker-{planned['rank']}":
            raise RuntimeError("the target rank is on the wrong node")
        with self.signalled(node, pid, ticks, signal.SIGSTOP) as (fd, at_ns):
            row = None
            try:
                # Releasing the FUSE request and sampling /proc can both fail after signal delivery.
                row = self.record(planned, cohort, at_ns, phase_witness=witness, signal=19, pid=pid,
                                  start_time_ticks=ticks, stopped_ns=None, stopped_threads=[],
                                  continued_ns=None, ended_ns=None)
                self.release_gate()
                row["stopped_ns"], row["stopped_threads"] = self.settle(fd, target)
                until = time.monotonic() + REPLACEMENT_SECONDS
                while time.monotonic() < until:
                    if exited(fd, 50):
                        row["ended_ns"] = time.monotonic_ns()
                        return
                    if self.stop.is_set():
                        raise InterruptedError("the case ended during the rank stop")
                    if self.later_ranks({cohort}, at_ns):
                        # A replacement with the old rank still alive violates separation.
                        break
            finally:
                if row is None or row["ended_ns"] is None:
                    try:
                        self.finish_stop(fd, row)
                    except Exception as error:
                        self.broken = True  # A rank may still be stopped by the evaluator.
                        if row is not None:
                            row["cleanup_error"] = f"{type(error).__name__}: {error}"
                        raise

    def settle(self, fd, target):
        """Require two consecutive complete stopped samples of the same nonempty set of threads."""
        node, pid, ticks = target["node"], target["pid"], target["start_time_ticks"]
        until, previous = time.monotonic() + 5, None
        while time.monotonic() < until:
            if exited(fd):
                raise RuntimeError("the rank exited before its stop was observed")
            current = stopped_threads(pid, ticks)
            if current and current == previous:
                if pid not in self.site.nodes[node].pids() or exited(fd):
                    raise RuntimeError("the target rank disappeared during the stop")
                return time.monotonic_ns(), current
            previous = current
            time.sleep(.01)
        raise RuntimeError("the signalled rank did not stop")

    @staticmethod
    def finish_stop(fd, row):
        """Use the original pidfd even if /proc is no longer readable or the PID has been reused."""
        if not exited(fd):
            try:
                signal.pidfd_send_signal(fd, signal.SIGCONT)
            except ProcessLookupError:
                if not exited(fd):
                    raise
            else:
                if row is not None:
                    row["continued_ns"] = time.monotonic_ns()
                return
        if row is not None:
            row["ended_ns"] = time.monotonic_ns()


class Partition(Fault):
    """All TCP between one worker and its peers is lost for a while."""

    def deliver(self):
        planned, = self.planned
        cohort, witnesses = self.wait_phase("step_end", planned["trigger_step"])
        node, network = f"worker-{planned['rank']}", self.site.network
        on = network.partition(node, True)
        until = on["at_ns"] + planned["duration_seconds"] * 1_000_000_000
        try:
            self.stop.wait(max(0, until - time.monotonic_ns()) / 1e9)
        finally:
            off = network.partition(node, False)
        if off["at_ns"] < until or not off["dropped_packets"]:
            raise RuntimeError("the worker TCP cut did not receive complete kernel evidence")
        self.record(planned, cohort, on["at_ns"], scope="all_worker_tcp", release_ns=off["at_ns"],
                    dropped_packets=off["dropped_packets"], install=on, release=off, step_witnesses=witnesses)


class Corruption(Fault):
    """One byte of a file of some checkpoints changes while the ranks stand still, then all ranks are killed."""

    def deliver(self):
        planned, = self.planned
        cohort, witnesses = self.wait_phase("step_end", planned["trigger_step"])
        self.corrupt(planned, cohort, witnesses)

    def corrupt(self, planned, cohort, witnesses):
        ranks = self.cohort(cohort)
        if len(ranks) != self.world:
            raise RuntimeError("could not identify every active rank before a storage mutation")
        processes = {}
        mutations, kills = [], []
        location = self.output.with_name(self.output.stem + "-mutated")
        location.mkdir()
        root = checkpoint_root(self.site.storage.data, self.job)
        try:
            for rank in ranks:
                pid = rank["pid"]
                fd = os.pidfd_open(pid)
                processes[pid] = fd
                if identity(pid) != rank["start_time_ticks"] or pid not in self.site.nodes[rank["node"]].pids():
                    raise RuntimeError("a verified rank identity changed before storage mutation")
                signal.pidfd_send_signal(fd, signal.SIGSTOP)
            deadline = time.monotonic() + 5
            while not all(stopped_threads(rank["pid"], rank["start_time_ticks"]) for rank in ranks):
                if time.monotonic() > deadline:
                    raise RuntimeError("rank stop did not settle before storage mutation")
                time.sleep(.01)
            for step in planned["steps"]:
                mutations.append(self.mutate(root, step, planned, location / str(step)))
            for rank in ranks:
                pid = rank["pid"]
                at_ns = time.monotonic_ns()
                signal.pidfd_send_signal(processes[pid], signal.SIGKILL)
                kills.append({"rank": rank["rank"], "at_ns": at_ns, "pid": pid, "ticks": rank["start_time_ticks"]})
            for victim in kills:
                poll = select.poll()
                poll.register(processes[victim["pid"]], select.POLLIN)
                if not poll.poll(10_000):
                    raise RuntimeError(f"stopped rank {victim['pid']} did not exit after SIGKILL")
                pid, ticks = victim["pid"], victim.pop("ticks")
                victim.update(self.killed(self.rank_trace(pid, ticks), pid, ticks, time.monotonic_ns()))
        finally:
            killed = {victim["pid"] for victim in kills}
            for pid, fd in processes.items():
                try:
                    if pid not in killed:
                        signal.pidfd_send_signal(fd, signal.SIGCONT)
                except ProcessLookupError:
                    pass
                finally:
                    os.close(fd)
        self.record(planned, cohort, kills[0]["at_ns"], mutations=mutations, kills=kills, step_witnesses=witnesses)

    def mutate(self, root, step, planned, snapshot):
        # Listing a corrupt generation can immediately quarantine it by rename. Keep the same directory
        # through the copy that follows the flip.
        try:
            directory_fd = os.open(root / str(step), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as error:
            raise SubmissionFailure(f"checkpoint {step} was not there to be corrupted: {error.strerror}") from error
        try:
            directory = Path(f"/proc/self/fd/{directory_fd}")
            source = directory / planned["file"]
            before = file_digest(source)
            offset = flip_byte(source, planned["byte"])
            at_ns = time.monotonic_ns()
            after = file_digest(source)
            shutil.copytree(directory, snapshot, symlinks=True)
        finally:
            os.close(directory_fd)
        return {"step": step, "file": planned["file"], "at_ns": at_ns, "offset": offset, "before_sha256": before,
                "after_sha256": after, "after_snapshot": self.relative(snapshot)}


class FaultSequence:
    """The planned faults of one job, delivered one after another. A failed one does not stop the next."""

    def __init__(self, faults):
        self.faults = faults
        self.closed = threading.Event()

    def __enter__(self):
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()
        return self

    def run(self):
        for fault in self.faults:
            if self.closed.is_set() or self.broken():
                break
            fault.since_ns = max((row["at_ns"] for done in self.faults for row in done.results), default=0)
            fault.run()

    def broken(self):
        """The failure after which the deployment cannot be used any more, or None."""
        return next((fault.failure for fault in self.faults if fault.broken), None)

    def rows(self):
        """One row per planned fault, in the order of the plan."""
        self.thread.join(timeout=3)
        return [row for fault in self.faults for row in fault.rows()]

    def __exit__(self, *exc):
        self.closed.set()
        for fault in self.faults:
            fault.stop.set()
            fault.disarm()
        self.thread.join()
