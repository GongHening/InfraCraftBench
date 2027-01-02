"""Evaluator-side observers of one F3 node: audit socket, volume operation log, process table.

Each observer only records what it sees with the host's CLOCK_MONOTONIC. Nothing here decides
whether a submission passed.
"""
from __future__ import annotations

import bisect
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import struct
import threading
import time

from .sandbox import SCRIPT, WORKER

DETERMINISM = ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "MKL_CBWR", "ATEN_CPU_CAPABILITY", "ONEDNN_MAX_CPU_ISA",
               "PYTHONHASHSEED")
ERRNO = {28: "ENOSPC", 5: "EIO", 30: "EROFS", 2: "ENOENT", 17: "EEXIST", 13: "EACCES"}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def start_ticks(pid: int) -> int | None:
    try:
        text = Path(f"/proc/{pid}/stat").read_text()
        return int(text[text.rfind(")") + 2:].split()[19])
    except (OSError, ValueError, IndexError):
        return None


def process_state(pid: int) -> tuple[str, int] | None:
    """(state letter, exit_code field) of a process, or None when it is gone."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text()
        fields = text[text.rfind(")") + 2:].split()
        return fields[0], int(fields[49])
    except (OSError, ValueError, IndexError):
        return None


def command_line(pid: int) -> list[str]:
    try:
        return [part.decode(errors="replace") for part in Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")[:-1]]
    except OSError:
        return []


def environment(pid: int) -> dict[str, str]:
    try:
        raw = Path(f"/proc/{pid}/environ").read_bytes()
    except OSError:
        return {}
    pairs = (item.split(b"=", 1) for item in raw.split(b"\0") if b"=" in item)
    return {k.decode(errors="replace"): v.decode(errors="replace") for k, v in pairs}


def mapped_files(pid: int) -> set[str]:
    try:
        return {line.split(None, 5)[5].strip() for line in Path(f"/proc/{pid}/maps").read_text().splitlines()
                if line.count(" ") >= 5 and "/" in line}
    except (OSError, IndexError):
        return set()


class Waitable:
    """A growing list of records with blocking search from a cursor."""

    def __init__(self):
        self.items: list[dict] = []
        self.changed = threading.Condition()

    def add(self, item: dict) -> None:
        with self.changed:
            self.items.append(item)
            self.changed.notify_all()

    def wait(self, predicate, timeout: float, start: int = 0, scanned: dict | None = None) -> tuple[int, dict] | None:
        """The first record from `start` on that satisfies the predicate. `scanned["next"]` receives the
        index the search reached, so that a caller who waits again does not skip what arrived between."""
        deadline = time.monotonic() + timeout
        index = start
        with self.changed:
            while True:
                while index < len(self.items):
                    if predicate(self.items[index]):
                        if scanned is not None:
                            scanned["next"] = index
                        return index, self.items[index]
                    index += 1
                if scanned is not None:
                    scanned["next"] = index
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self.changed.wait(min(remaining, 0.5))


def still_running(entry: dict) -> bool:
    """Whether the registered process still executes: present, not a zombie, and the same process."""
    state = process_state(entry["pid"])
    return state is not None and state[0] not in "ZX" and start_ticks(entry["pid"]) == entry["start_time_ticks"]


class Workers:
    """Every training worker process seen on the node, registered before it may use the audit socket."""

    def __init__(self, interpreter: Path, torch_marker: str, data_mount: Path | None = None):
        self.interpreter, self.torch_marker = str(interpreter), torch_marker
        self.data_mount = data_mount
        self.lock = threading.Lock()
        self.by_pid: dict[int, dict] = {}
        self.attempts: list[dict] = []

    def register(self, entry: dict) -> dict:
        """Snapshot the launch file for each attempt, including one killed before its first audit."""
        job_id = entry["job_id"]
        if self.data_mount is not None and re.fullmatch(r"[A-Za-z0-9_-]{1,96}", job_id or ""):
            path = f"/data/jobs/{job_id}/job.json"
            if entry["argv"][2:] == ["--job", path]:
                # Read through the mount: the worker sees even the volume's unflushed bytes.
                file = self.data_mount / path.removeprefix("/data/")
                try:
                    entry["job_file"] = file.read_text(encoding="utf-8") if file.is_file() else None
                except (OSError, UnicodeError):
                    entry["job_file"] = None
        self.by_pid[entry["pid"]] = entry
        self.attempts.append(entry)
        return entry

    def observe(self, pid: int) -> dict | None:
        """Register pid when it is a worker of the contract: launcher argv, frozen interpreter, clean env."""
        with self.lock:
            known = self.by_pid.get(pid)
            ticks = start_ticks(pid)
            if known is not None and known["start_time_ticks"] == ticks:
                return known
            argv = command_line(pid)
            if len(argv) < 2 or argv[0] != WORKER or argv[1] != SCRIPT or ticks is None:
                return None
            if self.interpreter not in mapped_files(pid):
                return None                      # still the launcher shell, or another binary
            env = environment(pid)
            entry = {"pid": pid, "start_time_ticks": ticks, "start_ns": time.monotonic_ns(), "end_ns": None,
                     "executable": WORKER, "argv": argv, "env": {k: env[k] for k in DETERMINISM if k in env},
                     "attempt_id": env.get("IDTRAIN_ATTEMPT_ID"), "job_id": env.get("IDTRAIN_JOB_ID"),
                     "interpreter": self.interpreter, "exit": None}
            # Whether an older worker of the job still runs is looked at here, in the instant the new one
            # is registered. Comparing the start stamp of one with the end stamp of the other would
            # compare two observers' clocks, and a late reader would turn a clean handover into an overlap.
            entry["running_at_start"] = [other["pid"] for other in self.attempts
                                         if other["end_ns"] is None and other["job_id"] == entry["job_id"]
                                         and other["pid"] != pid and still_running(other)]
            return self.register(entry)

    def live(self, job_id: str | None = None) -> list[int]:
        """Worker processes that still run (of one job when job_id is given)."""
        with self.lock:
            entries = [e for e in self.attempts if e["end_ns"] is None and job_id in (None, e["job_id"])]
        alive = []
        for entry in entries:
            if still_running(entry):
                alive.append(entry["pid"])
            else:
                entry["end_ns"] = entry["end_ns"] or time.monotonic_ns()
        return alive


class AuditCollector:
    """Owns /run/idd/audit.sock. A peer that is not a registered worker is rejected and recorded."""

    def __init__(self, path: Path, out: Path, workers: Workers):
        self.path, self.out, self.workers = path, out, workers
        self.records = Waitable()
        self.rejected: list[dict] = []
        self.lock = threading.Lock()
        self.last_ns = 0
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(path))
        os.chmod(path, 0o666)
        self.listener.listen(32)
        self.stream = open(out, "x", buffering=1)
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self) -> None:
        while True:
            try:
                connection, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(connection,), daemon=True).start()

    def reject(self, pid, reason: str) -> None:
        with self.lock:
            self.rejected.append({"at_ns": time.monotonic_ns(), "observer": "audit-collector", "pid": pid,
                                  "argv": command_line(pid) if pid else [], "reason": reason})

    def serve(self, connection: socket.socket) -> None:
        pid = None
        try:
            pid = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[0]
            worker = self.workers.observe(pid)
            if worker is None:
                raise ValueError("audit peer is not a registered worker")
            stream, sequence = connection.makefile("rb"), 0
            while True:
                line = stream.readline(65537)
                received = time.monotonic_ns()      # before anything else: every later statement can wait for the
                if not line:                        # interpreter lock, and the stamp should not include that
                    return
                if len(line) > 65536 or not line.endswith(b"\n"):
                    raise ValueError("invalid audit framing")
                record = json.loads(line)
                if (record.get("seq"), record.get("job_id"), record.get("attempt_id")) != (
                        sequence, worker["job_id"], worker["attempt_id"]):
                    raise ValueError("audit identity or sequence mismatch")
                if start_ticks(pid) != worker["start_time_ticks"]:
                    raise ValueError("audit peer is no longer the registered process")
                with self.lock:                 # stored under one lock, in one clock order for all peers
                    self.last_ns = max(self.last_ns, received)
                    row = {"at_ns": self.last_ns, "pid": pid, "record": record}
                    self.stream.write(json.dumps(row, allow_nan=False) + "\n")
                    self.records.add(row)
                sequence += 1
        except Exception as error:
            self.reject(pid, str(error))
        finally:
            connection.close()

    def close(self) -> None:
        try:
            self.listener.close()
        finally:
            with self.lock:
                self.stream.close()


class OperationLog:
    """Follows the data volume's operation log and reports each publication as soon as it is durable.

    A checkpoint is published when its directory is renamed to <ckpt>/<job>/<step>, when a manifest
    is renamed to <ckpt>/<job>/<step>/manifest.json, or when a manifest written in place is flushed.
    It is durable once every directory whose entry changed has been flushed after that: the job
    directory, and the checkpoint directory too when the manifest was the last thing to appear.
    """

    PUBLISHED = re.compile(r"^/ckpt/([^/]+)/(\d+)$")
    MANIFEST = re.compile(r"^/ckpt/([^/]+)/(\d+)/manifest\.json$")

    def __init__(self, path: Path, on_durable):
        self.path, self.on_durable = path, on_durable
        self.records = Waitable()
        self.pending: dict[tuple[str, int], dict] = {}
        self.present: set[tuple[str, int]] = set()      # publications whose directory is still in place
        self.stopping = False
        self.handled = 0                                # bytes of the log whose records have been handled
        self.broken: str | None = None                  # why the follower can no longer be trusted
        self.published: list[tuple[int, str, int]] = []         # (log sequence, job, step) of every publication
        self.thread = threading.Thread(target=self.follow, daemon=True)
        self.thread.start()

    def drain(self, timeout: float = 180.0) -> bool:
        """Wait until every operation the volume has logged so far has been handled, publications and
        their snapshots included. False when the follower does not get there in time."""
        try:
            target = os.path.getsize(self.path)
        except OSError:
            return True
        deadline = time.monotonic() + timeout
        while self.handled < target:
            if self.broken or time.monotonic() > deadline:
                return False
            time.sleep(0.02)
        return not self.broken

    def follow(self) -> None:
        position, buffer = 0, b""
        while True:
            try:
                with open(self.path, "rb") as stream:
                    stream.seek(position)
                    chunk = stream.read()
                    position += len(chunk)
            except OSError:
                chunk = b""
            buffer += chunk
            while b"\n" in buffer:
                line, buffer = buffer.split(b"\n", 1)
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                try:
                    self.handle(record)
                except Exception as error:              # the follower must outlive its own defects: one that
                    self.broken = self.broken or f"{type(error).__name__}: {error}"     # died would look caught up
                self.records.add(record)
            self.handled = position - len(buffer)
            if not chunk:
                if self.stopping:
                    return
                time.sleep(0.01)

    def publish(self, key: tuple[str, int], directory: str, record: dict, needs: set[str]) -> None:
        self.present.add(key)
        self.published.append((record["seq"], key[0], key[1]))
        self.pending[key] = {"job_id": key[0], "step": key[1], "volume_path": directory,
                             "publish_ns": record["t_ns"], "publish_seq": record["seq"], "needs": needs}

    def gone(self, directory: str) -> None:
        """The directory left the committed namespace (cleanup, quarantine or a rollback)."""
        match = self.PUBLISHED.match(directory)
        if match:
            key = (match.group(1), int(match.group(2)))
            self.present.discard(key)
            self.pending.pop(key, None)      # renamed away before it was durable: it never was a commit

    def handle(self, record: dict) -> None:
        if record.get("errno") != 0:
            return
        operation, path = record["op"], record["path"]
        if operation == "rename":
            self.gone(path)
            target = record.get("to", "")
            whole, manifest = self.PUBLISHED.match(target), self.MANIFEST.match(target)
            if whole:
                self.publish((whole.group(1), int(whole.group(2))), target, record, {target.rsplit("/", 1)[0]})
            elif manifest:
                directory = target.rsplit("/", 1)[0]
                self.publish((manifest.group(1), int(manifest.group(2))), directory, record,
                             {directory, directory.rsplit("/", 1)[0]})
        elif operation == "rmdir":
            self.gone(path)
        elif operation == "fsync":
            manifest = self.MANIFEST.match(path)
            if manifest and (manifest.group(1), int(manifest.group(2))) not in self.present:
                directory = path.rsplit("/", 1)[0]
                self.publish((manifest.group(1), int(manifest.group(2))), directory, record,
                             {directory, directory.rsplit("/", 1)[0]})
        elif operation == "fsyncdir":
            for key, entry in list(self.pending.items()):
                entry["needs"].discard(path)
                if not entry["needs"]:
                    del self.pending[key]
                    entry["durable_ns"], entry["durable_seq"] = record["t_ns"], record["seq"]
                    self.on_durable(entry)

    def stop(self) -> list[dict]:
        self.stopping = True
        self.thread.join(timeout=30)
        return list(self.pending.values())


class ProcessLog:
    """PRoot reports each traced process it creates and how it ended; follow those lines."""

    CREATED = re.compile(r"proot info: vpid (\d+): pid (\d+)")
    ENDED = re.compile(r"proot info: vpid (\d+): (terminated with signal|exited with status) (\d+)")

    def __init__(self):
        self.ends = Waitable()            # {"pid","signal","status","at_ns"}
        self.files: list[Path] = []
        self.stopping = False
        self.lock = threading.Lock()
        threading.Thread(target=self.follow, daemon=True).start()

    def add(self, path: Path) -> None:
        with self.lock:
            self.files.append(path)

    def follow(self) -> None:
        state: dict[Path, dict] = {}
        while not self.stopping:
            with self.lock:
                files = list(self.files)
            for path in files:
                entry = state.setdefault(path, {"position": 0, "buffer": b"", "vpids": {}})
                try:
                    with open(path, "rb") as stream:
                        stream.seek(entry["position"])
                        chunk = stream.read()
                except OSError:
                    continue
                entry["position"] += len(chunk)
                entry["buffer"] += chunk
                while b"\n" in entry["buffer"]:
                    line, entry["buffer"] = entry["buffer"].split(b"\n", 1)
                    text = line.decode(errors="replace")
                    created = self.CREATED.search(text)
                    if created:
                        entry["vpids"][int(created.group(1))] = int(created.group(2))
                        continue
                    ended = self.ENDED.search(text)
                    if ended and int(ended.group(1)) in entry["vpids"]:
                        by_signal = ended.group(2).startswith("terminated")
                        self.ends.add({"pid": entry["vpids"][int(ended.group(1))], "at_ns": time.monotonic_ns(),
                                       "signal": int(ended.group(3)) if by_signal else None,
                                       "status": None if by_signal else int(ended.group(3))})
            time.sleep(0.01)


COMMITTED = re.compile(r"^/ckpt/[^/]+/(\d+(/.*)?|final\.safetensors)$")


def movers(records: list[dict]) -> list[int]:
    """Indexes of the records that can change the name of an object: successful renames and removals."""
    return [index for index, record in enumerate(records)
            if record["op"] in ("rename", "unlink", "rmdir") and record.get("errno") == 0]


def checkpoint_entries(records: list[dict], job_id: str) -> list[dict]:
    """Reconstruct the lifetimes of names immediately below one job's checkpoint directory.

    A rename within it preserves the entry's origin. Reusing a staging name after
    removal starts a new lifetime, even if a later attempt writes the same step.
    """
    parent = f"/ckpt/{job_id}"
    entries, live = [], {}
    for record in records:
        if record.get("errno") != 0 or record["op"] not in ("create", "mkdir", "rmdir", "unlink", "rename"):
            continue
        op, path = record["op"], record["path"]
        origin = record["seq"]
        if op in ("rmdir", "unlink", "rename"):
            old = live.pop(path, None)
            if old:
                old["end_ns"] = record["t_ns"]
                origin = old["origin"]
            if op != "rename":
                continue
            path = record["to"]
            if path in live:
                live.pop(path)["end_ns"] = record["t_ns"]
        directory, name = path.rsplit("/", 1)
        if directory == parent and path not in live:
            live[path] = {"name": name, "origin": origin, "raw_seq": record["seq"],
                          "start_ns": record["t_ns"], "end_ns": None}
            entries.append(live[path])
    return entries


def logical_path(records: list[dict], index: int, moves: list[int] | None = None, *, committed=COMMITTED) -> str:
    """The committed name of the object records[index] acted on.

    A file that is flushed under a staging name and published by a rename (of itself or of a parent
    directory) is reported under the name it was published as. Renames after that point, such as a
    move to a quarantine or trash location, do not change what was flushed before publication.

    `moves` is movers(records). A caller that asks about many records computes it once: only those
    records can matter, and walking every later record for every question is quadratic.
    """
    path = records[index]["path"]
    if committed.match(path):
        return path
    if moves is None:
        following = range(index + 1, len(records))
    else:
        following = (moves[k] for k in range(bisect.bisect_right(moves, index), len(moves)))
    for position in following:
        later = records[position]
        if later["op"] == "rename" and later.get("errno") == 0:
            source = later["path"]
            if path == source or path.startswith(source + "/"):
                path = later["to"] + path[len(source):]
                if committed.match(path):
                    break
        elif later["op"] in ("unlink", "rmdir") and later.get("errno") == 0 and later["path"] == path:
            break
    return path
