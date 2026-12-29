"""Live phase witnesses for the inherited F3 training interruption scenarios."""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
import select
import signal
import subprocess
import time

from .multinode_faults import RecoveryFault
from .multinode_observe import identity
from .multinode_probe import DEPLOY
from .multinode_queries import _host_pid


def database_operation(line):
    """Match successful writes or flushes to the database or its SQLite WAL."""
    match = re.search(r"\b(pwrite64|fsync|fdatasync)\(\d+<(/data/state/jobs\.db(?:-wal)?)>.*= (-?\d+)\s*$", line)
    if match is None:
        return None
    syscall, path, result = match.groups()
    if (int(result) > 0 if syscall == "pwrite64" else int(result) == 0):
        return path
    return None


class ControllerTrace:
    def __init__(self, controller, path):
        self.controller, self.path = controller, Path(path)
        self.process = None

    def __enter__(self):
        try:
            self.path.mkdir()
            self.pid = self.authority()
            self.mark = identity(self.pid)
            self.stem = self.path / f"pid-{self.pid}"
            stderr = self.path / "strace-stderr.txt"
            with stderr.open("x") as stream:
                self.process = subprocess.Popen(
                    ["strace", "-ff", "-q", "-ttt", "-yy", "-s", "0",
                     "-e", "trace=pwrite64,write,fsync,fdatasync", "-o", str(self.stem), "-p", str(self.pid)],
                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=stream)
            until = time.monotonic() + 5
            while self.process.poll() is None and time.monotonic() < until:
                status = Path(f"/proc/{self.pid}/status").read_text()
                if any(line.startswith("TracerPid:") and int(line.split()[-1])
                       for line in status.splitlines()):
                    return self
                time.sleep(.01)
            raise RuntimeError("could not attach the controller metadata/exit observer")
        except BaseException:
            self.__exit__()
            raise

    def authority(self):
        status = self.controller.command(DEPLOY, "status", timeout=5)
        if status["exit_code"] != 0:
            raise RuntimeError("the authoritative controller status was unavailable")
        return _host_pid(self.controller, json.loads(status["stdout"])["runner_pid"])

    def files(self):
        return list(self.path.glob(self.stem.name + ".[0-9]*"))

    def metadata_after(self, stopped, timeout=15):
        offsets = {path: path.stat().st_size for path in self.files()}
        root = Path(f"/proc/{self.pid}/root")
        until = time.monotonic() + timeout
        while not stopped.is_set() and time.monotonic() < until:
            for path in self.files():
                with path.open() as stream:
                    stream.seek(offsets.get(path, 0))
                    while line := stream.readline():
                        if not line.endswith("\n"):
                            break
                        offset = stream.tell()
                        offsets[path] = offset
                        database = database_operation(line)
                        if database:
                            inode = (root / database.lstrip("/")).stat()
                            return {"database": database, "kind": "controller_database_write_or_flush",
                                    "controller_pid": self.pid,
                                    "device": inode.st_dev, "inode": inode.st_ino, "at_ns": time.monotonic_ns(),
                                    "raw_trace": str(path), "end_offset": offset, "syscall": line.rstrip("\n")}
            stopped.wait(.002)
        raise TimeoutError("no scoped controller metadata operation followed the training witness")

    def native_exit(self):
        self.process.wait(timeout=10)
        path = self.path / f"{self.stem.name}.{self.pid}"
        for index, line in enumerate(path.read_text().splitlines(), start=1):
            if "+++ killed by SIGKILL +++" in line:
                return path, index
        raise RuntimeError("actual controller SIGKILL status was not recorded")

    def __exit__(self, *exc):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            self.process.wait(timeout=10)


class LegacyKill(RecoveryFault):
    def __init__(self, *args, scans=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.scans = scans

    def __enter__(self):
        requested, = self.plan["faults"]
        self.controller_trace = None
        if requested["target"] == "runner":
            self.controller_trace = ControllerTrace(self.nodes["controller"], self.output.parent / "controller-trace")
            self.controller_trace.__enter__()
        try:
            return super().__enter__()
        except BaseException:
            if self.controller_trace is not None:
                self.controller_trace.__exit__()
            raise

    def wait_initialization(self, rank):
        deadline = time.monotonic() + self.timeout
        while not self.stop.is_set() and time.monotonic() < deadline:
            with self.audit.lock:
                actors = [row for row in self.audit.attempts.values() if row["rank"] == rank and "end_ns" not in row]
                actor = actors[0] if actors else None
                if actor and any(row["pid"] == actor["pid"] and row["record"]["event"] == "process_start"
                                 for row in self.audit.rows):
                    raise RuntimeError("the selected rank initialized before its exec witness was observed")
            if actor:
                try:
                    status = Path(f"/proc/{actor['pid']}/status").read_text()
                    tracer = next(line for line in status.splitlines() if line.startswith("TracerPid:"))
                    if int(tracer.split()[-1]):
                        return actor["attempt_id"], [{"kind": "registered_workload_exec",
                                                      "observer_tracer_pid": int(tracer.split()[-1]), **actor}]
                except FileNotFoundError:
                    pass
            self.stop.wait(.01)
        raise TimeoutError("the selected initialization exec was not observed")

    def witness(self, request):
        phase, step = request["phase"], request["trigger_step"]
        if phase == "initialization":
            return self.wait_initialization(request["rank"])
        elif phase == "step_compute":
            return self.wait_phase("step_begin", step)
        elif phase == "between_steps":
            return self.wait_phase("step_end", step)
        elif phase == "after_commit":
            return self.wait_phase("checkpoint_done", step)
        return self.wait_phase("checkpoint_ready", step)

    def run(self):
        try:
            requested, = self.plan["faults"]
            phase, step = requested["phase"], requested["trigger_step"]
            cohort, records = self.witness(requested)
            gate = self.storage.gates.get("worker-0")
            witness = {"training": records}
            try:
                if phase == "retention":
                    with self.audit.lock:
                        writer, = [row for row in self.audit.attempts.values() if row["rank"] == 0
                                   and row["attempt_id"] == cohort and row["node"] == "worker-0"]
                    gate, witness["filesystem"] = self.scans.wait(self.job, cohort, step, writer, self.stop)
                elif gate:
                    witness["filesystem"] = gate.wait(30)
                    self.staged_writer(witness["filesystem"], cohort, requested, records)
                if phase == "runner_metadata":
                    witness["metadata"] = self.controller_trace.metadata_after(self.stop)
                if self.controller_trace is not None:
                    # Asking for the authoritative PID again would take long enough for a short
                    # step to end. The birth time below proves that it is still the same process.
                    pid, ticks = self.controller_trace.pid, self.controller_trace.mark
                else:
                    with self.audit.lock:
                        target = next(row for row in self.audit.attempts.values()
                                      if row["attempt_id"] == cohort and row["rank"] == requested["rank"])
                    pid, ticks = target["pid"], target["start_time_ticks"]
                    if pid not in self.nodes[target["node"]].pids():
                        raise RuntimeError("selected worker left its node cgroup")
                fd = os.pidfd_open(pid)
                try:
                    if identity(pid) != ticks:
                        raise RuntimeError("target PID was reused before the planned interruption")
                    with self.audit.lock:
                        if phase == "step_compute" and any(
                                row["record"]["event"] == "step_end" and row["record"].get("step") == step
                                and row["record"]["attempt_id"] == cohort for row in self.audit.rows):
                            raise RuntimeError("target computation ended before the planned signal")
                        if phase == "between_steps" and any(
                                row["record"]["event"] == "step_begin" and row["record"].get("step") == step + 1
                                and row["record"]["attempt_id"] == cohort for row in self.audit.rows):
                            raise RuntimeError("the next step already started before the planned signal")
                        if phase == "retention" and any(
                                row["record"]["event"] == "checkpoint_ready" and row["record"]["step"] > step
                                for row in self.audit.rows):
                            raise RuntimeError("retention scan was not scoped to the requested generation")
                        at_ns = time.monotonic_ns()
                        signal.pidfd_send_signal(fd, signal.SIGKILL)
                    if gate:
                        scan = witness["filesystem"]
                        if scan.get("process_pid", scan["pid"]) == pid:
                            gate.release()
                    poll = select.poll()
                    poll.register(fd, select.POLLIN)
                    if not poll.poll(10_000):
                        raise RuntimeError("scheduled interruption victim did not exit")
                finally:
                    os.close(fd)
            finally:
                if gate and gate.pending:
                    gate.release()
            self.result = {"kind": "SIGKILL", "signal": 9, "syscall_result": 0, "target": requested["target"],
                           "rank": requested["rank"], "phase": phase, "observed_trigger_step": step, "phase_witness": witness,
                           "attempt_id": cohort, "at_ns": at_ns, "pid": pid, "start_time_ticks": ticks}
            self.output.write_text(json.dumps(self.result, indent=2, allow_nan=False) + "\n")
        except Exception as error:
            self.failure = error
        finally:
            if self.scans is None:
                self.disarm_writer()
            else:
                try:
                    self.scans.disarm()
                except OSError as error:
                    self.failure = error

    def finish(self, capture_dir, output_trace_dir):
        if self.controller_trace is None:
            return super().finish(capture_dir, output_trace_dir)
        self.thread.join(timeout=3)
        if self.failure:
            raise RuntimeError(f"could not validate the live phase: {self.failure}") from self.failure
        if self.result is None:
            raise RuntimeError("the required controller phase was not observed")
        trace, line = self.controller_trace.native_exit()
        return {**self.result, "trace_ref": str(self.output.relative_to(capture_dir)), "wait_status_signal": 9,
                "wait_trace_ref": {"file": str(trace.relative_to(capture_dir)), "line": line}}

    def __exit__(self, *exc):
        try:
            super().__exit__(*exc)
        finally:
            if self.controller_trace:
                self.controller_trace.__exit__()
