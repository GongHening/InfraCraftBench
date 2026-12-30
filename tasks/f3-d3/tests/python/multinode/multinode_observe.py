"""Evaluator-side process and audit observations for isolated training ranks."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import socket
import stat
import struct
import threading
import time

from .multinode_sandbox import APP_UID, UID_BASE

CREDENTIALS = struct.Struct("3i")
MAX_RECORD = 65536


def digest(path):
    value = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            value.update(chunk)
    return value.hexdigest()


def task_stat(path):
    """Start time and scheduler state of one process or thread, independent of its command name."""
    raw = (path / "stat").read_text(errors="replace")
    fields = raw[raw.rfind(")") + 2:].split()
    return int(fields[19]), fields[0]


def identity(pid, *, include_zombie=False):
    ticks, state = task_stat(Path("/proc") / str(pid))
    if state == "Z" and not include_zombie:
        raise ProcessLookupError(pid)
    return ticks


def _map_env(pid):
    contents = (Path("/proc") / str(pid) / "environ").read_bytes()
    return dict(item.decode(errors="replace").split("=", 1) for item in contents.split(b"\0") if b"=" in item)


def worker_job(root, argv, launch):
    """Observe the mandatory --job file even when IDTRAIN_JOB_SPEC is inline JSON."""
    job = launch["IDTRAIN_JOB_ID"]
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", job):
        raise ValueError("invalid job identity")
    path = f"/data/jobs/{job}/job.json"
    if argv[2:] != ["--job", path]:
        raise ValueError("missing canonical worker job file")
    # The worker owns /data. Never follow its symlinks into the evaluator.
    parent = os.open(root / "data", os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for component in ("jobs", job):
            child = os.open(component, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            os.close(parent)
            parent = child
        fd = os.open("job.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError("worker job is not a regular file")
            spec = json.load(stream)
    finally:
        os.close(parent)
    context = launch["IDTRAIN_JOB_SPEC"]
    if context != path and json.loads(context) != spec:
        raise ValueError("worker context disagrees with job file")
    return spec


class RankedAudit:
    def __init__(self, nodes, workload, out):
        self.nodes, self.workload, self.out = nodes, Path(workload), Path(out)
        self.lock = threading.RLock()
        self.condition = threading.Condition(self.lock)
        self.listeners = []
        self.closed = threading.Event()
        self.connections = set()
        self.rows = []
        self.attempts = {}
        self.rejected = []
        self._threads = []
        self.script_hash = digest(self.workload / "train.py")
        self.probe_hash = digest(self.workload / "loader_probe.py")

    def __enter__(self):
        self.out.mkdir(parents=True, exist_ok=True)
        self.log = (self.out / "audit.jsonl").open("x", buffering=1)
        self.process_log = (self.out / "processes.jsonl").open("x", buffering=1)
        self.reject_log = (self.out / "rejected.jsonl").open("x", buffering=1)
        for node in self.nodes.values():
            if node.name == "controller":
                continue
            sock = socket.socket(socket.AF_UNIX)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            # AF_UNIX limits addresses to 107 bytes. A short procfd name still binds the
            # actual evaluator-owned inode in the node's readonly /run/idd mount.
            directory = os.open(node.idd, os.O_DIRECTORY)
            try:
                sock.bind(f"/proc/self/fd/{directory}/audit.sock")
            finally:
                os.close(directory)
            (node.idd / "audit.sock").chmod(0o666)
            sock.listen(16)
            sock.settimeout(.2)
            self.listeners.append(sock)
            self.thread(self.serve, node, sock)
        self.thread(self.watch)
        return self

    def thread(self, fn, *args):
        t = threading.Thread(target=fn, args=args, daemon=True)
        self._threads.append(t)
        t.start()

    def observe(self, node, pid):
        proc = Path("/proc") / str(pid)
        ticks = identity(pid)
        key = (pid, ticks)
        if key in self.attempts:
            return self.attempts[key]
        argv = [x.decode() for x in (proc / "cmdline").read_bytes().rstrip(b"\0").split(b"\0")]
        if len(argv) < 2 or argv[1] not in ("/opt/idd/train/train.py", "/opt/idd/train/loader_probe.py"):
            return None
        root = proc / "root"
        if pid not in node.pids() or not (root / "opt/infracraftbench/torch-venv/bin/python").samefile(proc / "exe"):
            raise ValueError("training process does not use this node's frozen interpreter")
        script = root / argv[1].lstrip("/")
        expected = self.script_hash if argv[1].endswith("/train.py") else self.probe_hash
        if digest(script) != expected:
            raise ValueError("training process does not use the canonical script")
        env = _map_env(pid)
        launch = {k: v for k, v in env.items() if k.startswith(("IDTRAIN_", "IDD_"))}
        actual = {"job_id": launch["IDTRAIN_JOB_ID"], "attempt_id": launch["IDTRAIN_ATTEMPT_ID"],
                  "rank": int(launch["IDTRAIN_RANK"]), "world_size": int(launch["IDTRAIN_WORLD_SIZE"]),
                  "node": node.name, "pid": pid, "start_time_ticks": ticks, "start_ns": time.monotonic_ns(),
                  "executable": argv[0], "resolved_executable": os.readlink(proc / "exe"),
                  "argv": argv, "launch_env": launch, "env": {k: env.get(k) for k in (
                      "OMP_NUM_THREADS", "MKL_NUM_THREADS", "MKL_CBWR", "ATEN_CPU_CAPABILITY",
                      "ONEDNN_MAX_CPU_ISA", "PYTHONHASHSEED")}, "job_file": worker_job(root, argv, launch),
                  "script": argv[1], "script_sha256": expected,
                  "workload_hashes": {p.name: digest(root / "opt/idd/train" / p.name) for p in self.workload.glob("*.py")}}
        if identity(pid) != ticks:
            raise ValueError("PID reused during registration")
        self.attempts[key] = actual
        self.process_log.write(json.dumps({"event": "observed_exec", **actual}) + "\n")
        return actual

    def watch(self):
        while not self.closed.wait(.04):
            for node in self.nodes.values():
                if node.name == "controller":
                    continue
                try:
                    pids = node.pids()
                except OSError:
                    continue
                with self.lock:
                    for pid in pids:
                        try:
                            self.observe(node, pid)
                        except (OSError, UnicodeError, KeyError, ValueError):
                            continue
                    for (pid, ticks), row in self.attempts.items():
                        if row["node"] != node.name or "end_ns" in row:
                            continue
                        try:
                            # The cgroup listing can predate registration by the audit socket.
                            # Its omission of a PID is not evidence that the process has exited.
                            if identity(pid) == ticks:
                                continue
                        except (FileNotFoundError, ProcessLookupError):
                            pass
                        except OSError:
                            continue  # Retry an unavailable observation on the next poll.
                        row["end_ns"] = time.monotonic_ns()
                        self.process_log.write(json.dumps({"event": "observed_exit", "pid": pid, "ticks": ticks,
                                                           "at_ns": row["end_ns"]}) + "\n")

    def serve(self, node, listener):
        while not self.closed.is_set():
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self.lock:
                if self.closed.is_set():
                    connection.close()
                    return
                self.connections.add(connection)
                self.thread(self.accept, node, connection)

    def recv_records(self, conn, peer):
        pending = bytearray()
        while True:
            data, ancillary, flags, _ = conn.recvmsg(MAX_RECORD, socket.CMSG_SPACE(CREDENTIALS.size))
            if not data:
                if pending:
                    raise ValueError("truncated audit record")
                return
            senders = [CREDENTIALS.unpack(value) for level, kind, value in ancillary
                       if level == socket.SOL_SOCKET and kind == socket.SCM_CREDENTIALS]
            if flags & socket.MSG_CTRUNC or senders != [peer]:
                raise ValueError("audit writer does not match the connecting process")
            pending.extend(data)
            while (end := pending.find(b"\n")) >= 0:
                if end >= MAX_RECORD:
                    raise ValueError("audit record exceeds framing limit")
                yield json.loads(pending[:end + 1]), end + 1
                del pending[:end + 1]
            if len(pending) >= MAX_RECORD:
                raise ValueError("audit record exceeds framing limit")

    def accept(self, node, conn):
        pid = None
        try:
            with conn:
                peer = CREDENTIALS.unpack(conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED,
                                                          CREDENTIALS.size))
                pid, uid, gid = peer
                if uid != UID_BASE + APP_UID or gid != UID_BASE + APP_UID:
                    raise ValueError("audit peer has unexpected mapped credentials")
                with self.lock:
                    expected = self.observe(node, pid)
                    if expected is None or expected["script"] != "/opt/idd/train/train.py" or self.script_hash == self.probe_hash:
                        raise ValueError("unexpected workload peer")
                for seq, (record, wire_bytes) in enumerate(self.recv_records(conn, peer)):
                    if (record["seq"], record["job_id"], record["attempt_id"], record["rank"], record["W"]) != (
                            seq, expected["job_id"], expected["attempt_id"], expected["rank"], expected["world_size"]):
                        raise ValueError("audit identity/sequence mismatch")
                    with self.condition:
                        row = {"at_ns": time.monotonic_ns(), "node": node.name, "pid": pid,
                               "record": record, "wire_bytes": wire_bytes}
                        self.rows.append(row)
                        self.log.write(json.dumps(row, allow_nan=False) + "\n")
                        if record["event"] == "process_start":
                            expected["restore_step"] = record["resumed_from_step"]
                        self.condition.notify_all()
        except (FileNotFoundError, ProcessLookupError):
            pass  # The peer was killed before it could be identified. None of its records were read.
        except Exception as error:
            with self.lock:
                row = {"pid": pid, "node": node.name, "at_ns": time.monotonic_ns(), "reason": str(error)}
                self.rejected.append(row)
                self.reject_log.write(json.dumps(row, allow_nan=False) + "\n")
        finally:
            with self.lock:
                self.connections.discard(conn)

    def wait(self, predicate, timeout):
        until = time.monotonic() + timeout
        with self.condition:
            index = 0
            while time.monotonic() < until:
                for row in self.rows[index:]:
                    if predicate(row):
                        return row
                index = len(self.rows)
                self.condition.wait(max(0, until - time.monotonic()))
        raise TimeoutError("requested workload phase was not observed")

    def __exit__(self, *exc):
        self.closed.set()
        for listener in self.listeners:
            listener.close()
        with self.lock:
            for connection in self.connections:
                try:
                    connection.shutdown(socket.SHUT_RD)
                except OSError:
                    pass
        for thread in self._threads:
            thread.join()
        self.log.close()
        self.process_log.close()
        self.reject_log.close()
