"""Evaluator-side process inventory, peer-verified observation and checkpoint capture."""
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path
import copy
import json
import os
import re
import select
import shutil
import socket
import stat
import struct
import threading
import time

from cluster import dump, strict_json, PYTHON, ROLES

TICK_NS = 1_000_000_000 // os.sysconf("SC_CLK_TCK")


def proc_start(text):
    return int(text[text.rfind(")") + 2:].split()[19])


def _pending_shard_bytes(pending):
    """Only a rename to a scheduled tensor can retire a sampled temporary file."""
    if not pending:
        return 0
    # All writers share one short deadline. Keep the original sizes for failed
    # writes, unlinks, unrelated replacements and files still being staged.
    deadline = time.monotonic() + 0.2
    while True:
        remaining = []
        for directory, sampled in pending:
            for name in ("model.safetensors", "optim.safetensors"):
                try:
                    final = os.stat(name, dir_fd=directory, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                if (os.path.samestat(sampled, final) and final.st_nlink == 1
                        and final.st_size >= sampled.st_size):
                    break
            else:
                remaining.append((directory, sampled))
        delay = deadline - time.monotonic()
        if not remaining or delay <= 0:
            return sum(info.st_size for _, info in remaining)
        pending = remaining
        time.sleep(min(0.005, delay))


class Observer:
    def __init__(self, cluster, output):
        self.cluster, self.output = cluster, output
        self.processes, self.commit_keys, self.cgroups = {}, set(), {}
        self.audit, self.hooks, self.rejections, self.commits = [], [], [], []
        self.escaped = defaultdict(list)
        self.sample_error = None
        self.sampling = True
        self.listeners = []
        self.connections = 0
        self.lock = threading.RLock()
        self.thread = None

    def setup(self):
        for role in ROLES[1:]:
            directory = self.cluster.directory / f"{role}-channel"
            directory.mkdir()
            self.cluster.audit_mounts[role] = directory
            for name in ("audit", "telemetry"):
                listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                fd = os.open(directory, os.O_DIRECTORY)
                try:
                    listener.bind(f"/proc/self/fd/{fd}/{name}.sock")
                finally:
                    os.close(fd)
                listener.listen(32)
                self.listeners.append(listener)
                threading.Thread(target=self.accept, args=(listener, role, name), daemon=True).start()

    def start(self):
        for role, info in self.cluster.info.items():
            proc = Path("/proc") / str(info["init_pid"])
            relative = (proc / "cgroup").read_text().split("0::", 1)[1].strip()
            self.cgroups[role] = Path("/sys/fs/cgroup") / relative.lstrip("/")
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def accept(self, listener, role, name):
        while self.sampling:
            try:
                connection, _ = listener.accept()
            except OSError:
                return
            threading.Thread(target=self.receive, args=(connection, role, name), daemon=True).start()

    def register(self, role, pid, *, refresh=False):
        proc = Path("/proc") / str(pid)
        key = (pid, proc_start((proc / "stat").read_text()))
        # exec keeps the PID and start time. During exec, cmdline can be
        # empty or still refer to a launcher such as setsid. Retry an empty
        # sample and refresh launcher metadata before using it as identity.
        row = self.processes.get(key)
        if row is not None:
            if row["role"] == "stage" or row["end_ns"] is not None:
                return row
            if row["argv"][0] and not refresh:
                return row
        owner = (proc / "cgroup").read_text().split("0::", 1)[1].strip()
        if self.cgroups[role] != Path("/sys/fs/cgroup") / owner.lstrip("/"):
            self.escaped[role].append(pid)
            raise ValueError(f"{role}: process {pid} belongs to {owner}")
        argv = [arg.decode(errors="replace") for arg in (proc / "cmdline").read_bytes().strip(b"\0").split(b"\0")]
        env = {}
        executable = os.readlink(proc / "exe")
        is_stage = argv[:3] == [PYTHON, "-m", "heron.stage_main"]
        if is_stage:
            block = (proc / "environ").read_bytes()
            if not block:
                raise ProcessLookupError(f"process {pid} is exiting")
            for pair in block.split(b"\0"):
                if pair.startswith(b"HERON_"):
                    key_bytes, value = pair.split(b"=", 1)
                    env[key_bytes.decode()] = value.decode()
            if "HERON_ATTEMPT_ID" not in env:
                raise ValueError(f"{role}: stage {pid} has no attempt identity")
        daemon = Path(argv[0]).name
        process_role = {"heron-agent": "agent", "heron-controller": "controller",
                        "heron-watchdog": "watchdog"}.get(daemon, "other")
        if row is None:
            # The sampler sees a process some time after the kernel created it.
            seen_ns = time.monotonic_ns()
            age_ns = time.clock_gettime_ns(time.CLOCK_BOOTTIME) - key[1] * TICK_NS
            row = {"pid": pid, "start_ticks": key[1], "node": role, "start_ns": seen_ns, "created_ns": seen_ns - age_ns,
                   "end_ns": None, "imports": [], "vmhwm_samples": [], "exit_code": None,
                   "exit_signal": None, "trace_ref": "processes.json"}
            self.processes[key] = row
        row.update(exe=executable, argv=argv, env=env, role="stage" if is_stage else process_role)
        if is_stage:
            try:
                fd = os.pidfd_open(pid)
            except ProcessLookupError:
                row["end_ns"] = time.monotonic_ns()
            else:
                threading.Thread(target=self.wait_exit, args=(row, fd), daemon=True).start()
        return row

    def wait_exit(self, row, fd):
        try:
            poll = select.poll()
            poll.register(fd, select.POLLIN)
            poll.poll()
            at_ns = time.monotonic_ns()
            with self.lock:
                if row["end_ns"] is None:
                    row["end_ns"] = at_ns
        finally:
            os.close(fd)

    def receive(self, connection, role, name):
        pid = None
        try:
            with connection:
                pid, uid, _ = struct.unpack("3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
                with self.lock:
                    row = self.register(role, pid, refresh=True)
                    self.connections += 1
                    channel = self.connections
                if uid != os.getuid() or row["role"] != "stage":
                    raise ValueError("observer connection from an unregistered executable")
                env = row["env"]
                sequence = 0
                with connection.makefile("rb") as stream:
                    while line := stream.readline(65537):
                        if len(line) > 65536:
                            raise ValueError("invalid observer framing")
                        if not line.endswith(b"\n"):
                            break       # A killed process leaves its last record unfinished.
                        record = strict_json(line)
                        with self.lock:
                            at_ns = time.monotonic_ns()
                            if name == "audit":
                                identity = (record["protocol"], record["seq"], record["job_id"], record["attempt_id"],
                                            str(record["stage"]), record["stages"])
                                expected = ("heron-audit-v1", sequence, env["HERON_JOB_ID"], env["HERON_ATTEMPT_ID"],
                                            env["HERON_STAGE"], 4)
                                if identity != expected:
                                    raise ValueError("audit identity does not match the observed process")
                                self.audit.append({"at_ns": at_ns, "node": role, "pid": pid, "record": record})
                                sequence += 1
                            else:
                                if record["kind"] == "imports":
                                    row["imports"] = record["modules"]
                                self.hooks.append({**record, "channel": channel, "at_ns": at_ns, "node": role, "pid": pid,
                                                   "stage": int(env["HERON_STAGE"]), "attempt_id": env["HERON_ATTEMPT_ID"]})
        except (FileNotFoundError, ProcessLookupError):
            pass        # The process was killed before it could be identified. Nothing was recorded for it.
        except (OSError, ValueError, KeyError, TypeError) as error:
            with self.lock:
                self.rejections.append({"node": role, "pid": pid, "channel": name, "error": str(error)})

    def sample(self):
        while self.sampling:
            try:
                self.tick()
                self.sample_error = None
            except OSError as error:
                self.sample_error = f"{type(error).__name__}: {error}"
            time.sleep(0.05)

    def tick(self):
        now = time.monotonic_ns()
        alive = set()
        for role, group in self.cgroups.items():
            for pid in map(int, (group / "cgroup.procs").read_text().split()):
                if pid == 0:
                    continue
                try:
                    with self.lock:
                        row = self.register(role, pid)
                        alive.add((pid, row["start_ticks"]))
                        samples = row["vmhwm_samples"]
                        if row["role"] != "stage" or samples and now - samples[-1]["at_ns"] < 250_000_000:
                            continue
                        status = Path(f"/proc/{pid}/status").read_text()
                        for line in status.splitlines():
                            if line.startswith("VmHWM:"):
                                samples.append({"at_ns": now, "bytes": int(line.split()[1]) * 1024})
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    continue
                except ValueError as error:
                    refused = {"node": role, "pid": pid, "channel": "exec", "error": str(error)}
                    with self.lock:
                        if refused not in self.rejections:
                            self.rejections.append(refused)
        with self.lock:
            for key, row in self.processes.items():
                if key not in alive and row["start_ns"] < now and row["end_ns"] is None:
                    row["end_ns"] = now

    def process(self, row):
        path = Path(f"/proc/{row['pid']}/stat")
        try:
            return proc_start(path.read_text()) == row["start_ticks"] and row["end_ns"] is None
        except (FileNotFoundError, ProcessLookupError):
            return False

    def controller(self):
        """Refresh the controller identity at the trigger, under the sampler lock."""
        with self.lock:
            for row in tuple(self.processes.values()):
                if row["node"] != "controller" or row["end_ns"] is not None:
                    continue
                try:
                    if not self.process(row):
                        continue
                    current = self.register("controller", row["pid"], refresh=True)
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    continue
                if (current is row and row["role"] == "controller"
                        and row["argv"][0].endswith("/heron-controller")
                        and Path(row["exe"]).name == "heron-controller"):
                    return row
        return None

    def daemon(self, role, pid):
        """The process that a PID of the node's own namespace names, or None."""
        for host in map(int, (self.cgroups[role] / "cgroup.procs").read_text().split()):
            try:
                status = Path(f"/proc/{host}/status").read_text()
                own = next(line.split()[-1] for line in status.splitlines() if line.startswith("NSpid:"))
                if int(own) == pid:
                    with self.lock:
                        return {"pid": host, "role": self.register(role, host, refresh=True)["role"],
                                "idle": host in self.cluster.idle_pids[role]}
            except (OSError, ValueError):
                continue
        return None

    def memory(self):
        rows = []
        for role, group in self.cgroups.items():
            events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
            rows.append({"node": role, "peak_bytes": int((group / "memory.peak").read_text()),
                         "oom_kills": int(events["oom_kill"])})
        return rows

    def stage_pids(self):
        with self.lock:
            return sorted(row["pid"] for row in self.processes.values()
                          if row["role"] == "stage" and row["end_ns"] is None)

    def shared_extra_bytes(self, job, spec):
        # Never follow a symlink supplied by the job.
        checkpoint = self.cluster.shared / "ckpt" / job / "shards"
        period, steps = spec["checkpoint"]["interval_steps"], spec["max_steps"]
        scheduled = {f"{x:08d}" for x in (set(range(period - 1, steps, period)) | {steps - 1})}
        with self.lock:
            attempts = {p["env"]["HERON_ATTEMPT_ID"] for p in self.processes.values() if p["role"] == "stage"}
        shard_dirs = {checkpoint / step / attempt / f"stage-{s}"
                      for step in scheduled for attempt in attempts for s in range(4)}
        total, pending = 0, []
        with ExitStack() as handles:
            for base, _, files in os.walk(self.cluster.shared, followlinks=False):
                folder = Path(base)
                shard = folder in shard_dirs
                slots = 2 if shard else 0  # At most one writer per scheduled tensor.
                for name in files:
                    if shard and name in ("extra.json", "model.safetensors", "optim.safetensors"):
                        continue
                    try:
                        # safetensors 0.8 writes a .tmpXXXXXX sibling before rename.
                        # Pin both inodes so an unlink and reuse cannot prove identity.
                        if slots and re.fullmatch(r"\.tmp[A-Za-z0-9]{6}", name):
                            slots -= 1
                            directory = os.open(folder, os.O_DIRECTORY | os.O_PATH | os.O_NOFOLLOW)
                            handles.callback(os.close, directory)
                            fd = os.open(name, os.O_PATH | os.O_NOFOLLOW, dir_fd=directory)
                            handles.callback(os.close, fd)
                            info = os.fstat(fd)
                            if stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                                pending.append((directory, info))
                                continue
                        else:
                            info = (folder / name).lstat()
                        total += info.st_size
                    except FileNotFoundError:
                        pass
            return total + _pending_shard_bytes(pending)

    def _read_manifests(self, root):
        # Retention can unlink a captured manifest between glob and open.
        # Rescan the directory to include the replacement generation and
        # timestamp that observation. Never discard an unseen commit or
        # retry indefinitely if the same path keeps disappearing.
        retryable = {f"{step:08d}.json" for step, _ in self.commit_keys}
        while True:
            paths = sorted((root / "manifests").glob("*.json"))
            now = time.monotonic_ns()
            manifests = {}
            for path in paths:
                try:
                    if not stat.S_ISREG(path.lstat().st_mode):
                        raise ValueError(f"manifest {path.name} is not a regular file")
                    manifests[path.name] = strict_json(path.read_text())
                except FileNotFoundError:
                    if path.name not in retryable:
                        raise
                    retryable.remove(path.name)
                    break
            else:
                return now, manifests

    def checkpoint_inventory(self, job, local_spec=None):
        root = self.cluster.shared / "ckpt" / job
        now, manifests = self._read_manifests(root)
        for val in manifests.values():
            key = (val["step"], val["attempt_id"])
            if key in self.commit_keys:
                continue
            destination = self.cluster.directory / "commits" / f"{key[0]:08d}-{len(self.commit_keys) + 1:04d}"
            destination.mkdir(parents=True)
            copy_path = destination / "manifest.json"
            dump(copy_path, val)
            for shard in val["shards"]:
                rel = Path(shard["dir"])
                directory = (root / rel).resolve(strict=True)
                if rel.is_absolute() or ".." in rel.parts or directory != root / rel or not directory.is_relative_to(root):
                    raise ValueError("invalid shard path in checkpoint manifest")
                for name in ("extra.json", "model.safetensors", "optim.safetensors"):
                    source = directory / name
                    if source.is_symlink() or not source.is_file():
                        raise ValueError("checkpoint file is not regular")
                    output = destination / rel / name
                    output.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(source, output)
            self.commits.append({"step": key[0], "attempt_id": key[1], "first_inventory_ns": now,
                                 "manifest_copy": str(copy_path.relative_to(self.output)),
                                 "shards_copy": str(destination.relative_to(self.output))})
            self.commit_keys.add(key)
        extra = {} if local_spec is None else {"shared_extra_bytes": self.shared_extra_bytes(job, local_spec)}
        return {**extra, "at_ns": now, "manifests": list(manifests),
                "tmp_files": [path.name for path in (root / "manifests").glob(".tmp-*")],
                "shard_dirs": sorted(str(path.relative_to(root)) for path in (root / "shards").glob("*/*")
                                     if path.is_dir())}

    def finalize(self):
        with self.lock:
            rows = {k: copy.deepcopy(getattr(self, k)) for k in ("audit", "hooks", "rejections")}
        for name, stream in rows.items():
            path = self.cluster.directory / f"{name}.jsonl"
            path.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in stream))
        return copy.deepcopy(list(self.processes.values()))

    def close(self):
        self.sampling = False
        for listener in self.listeners:
            listener.close()
        if self.thread is not None:
            self.thread.join(timeout=2)
