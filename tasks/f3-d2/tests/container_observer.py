"""Docker adapter for the native F3-D2 workload and observations."""
from __future__ import annotations

import ctypes
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import re
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time

from training import driver as native
from training.observe import DETERMINISM, Waitable, Workers, environment, still_running
from training.sandbox import Assets, LAUNCHER, PROBE, Sandbox, SCRIPT, Shared, Volume, WORKER

RUNTIME = "/opt/infracraftbench/f3rt"
LABEL = "org.infracraftbench.run=" + os.environ["CB_SINGLE_HOST_RUN"]
SCRATCH = Path(os.environ["CB_F3D2_SCRATCH"])
RECEIPTS = SCRATCH / "containers.jsonl"
EVENT_LOCK = threading.Lock()
ENGINE = ("docker", "--host", os.environ["CB_F3D2_ENGINE_ENDPOINT"])
DETACHED = ("run", "--detach", "--network", "none", "--cap-drop", "ALL",
            "--security-opt", "no-new-privileges", "--ipc", "none", "--pids-limit", "4096")
LIBC = ctypes.CDLL(None, use_errno=True)
# What the API can have told an operator before a loss of power: the arguments of Case.everything.
STREAMS = {"events": ("events", "next_seq", -1, "after_seq"), "metrics": ("metrics", "next_step", 0, "from_step"),
           "logs": ("logs", "next_offset", -1, "after_offset")}


def record(row):
    with EVENT_LOCK, RECEIPTS.open("a") as stream:
        stream.write(json.dumps({"time_ns": time.time_ns(), **row}) + "\n")


def docker(*args):
    return subprocess.check_output([*ENGINE, *args], text=True, timeout=120).strip()


def namespace_pid(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("NSpid:"):
                return int(line.split()[-1])
    except OSError:
        pass
    return None


def process_of(tid):
    """The process that a thread the volume reports belongs to; None when it is gone."""
    try:
        for line in Path(f"/proc/{tid}/status").read_text().splitlines():
            if line.startswith("Tgid:"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


class RootVolume(Volume):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.command.remove("--fusermount")
        self.command.append("--allow-other")

    def stop(self):
        if self.process is None:
            return
        try:
            self.call("POST", "/unblock", {})
        except (OSError, RuntimeError):
            pass
        if os.path.ismount(self.mount):
            subprocess.run(["umount", "-l", str(self.mount)], check=True)
        self.process.terminate()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process = None


class ContainerShared(Shared):
    def __init__(self, assets, submission, work, short):
        super().__init__(assets, submission, work, short)
        for name, volume in self.volumes.items():
            self.volumes[name] = RootVolume(assets.idfs, volume.backing, volume.mount, volume.control, read_only=True)

    def start(self):
        self.short.mkdir(parents=True, exist_ok=True)
        self.launcher.parent.mkdir(parents=True, exist_ok=True)
        self.launcher.write_text(LAUNCHER.format(real=RUNTIME + "/venv/bin/python.real", worker=WORKER, script=SCRIPT))
        self.launcher.chmod(0o755)
        self.probe.mkdir(parents=True, exist_ok=True)
        (self.probe / "sitecustomize.py").write_text(PROBE)
        for volume in self.volumes.values():
            volume.start()


class ContainerSandbox(Sandbox):
    def __init__(self, shared, name, **limits):
        super().__init__(shared, name, **limits)
        self.data = RootVolume(shared.assets.idfs, self.data.backing, self.data.mount, self.data.control,
                               quota=limits["data_bytes"], oplog=self.data.oplog)
        self.container = None
        self.init_pid = None
        self.keeper = None
        self.memory_high_water = 0
        self.local_pids = {}
        self.placeholders = set()
        self.tmp_mounted = False
        self.channels = self.root / "channels"
        self.capture, self.probe_out = self.channels / "streams", self.channels / "reads"
        self.channels_mounted = False

    def start(self, builder=False):
        for path in (self.rootfs, self.tmp, self.idd, self.channels, self.data.backing):
            path.mkdir(parents=True, exist_ok=True)
        subprocess.run(["mount", "-t", "tmpfs", "-o", "size=1g,mode=1777,nosuid,nodev",
                        "tmpfs", str(self.tmp)], check=True)
        self.tmp_mounted = True
        if not builder:
            subprocess.run(["mount", "-t", "tmpfs", "-o", "size=64m,mode=0755,nosuid,nodev,noexec",
                            "tmpfs", str(self.channels)], check=True)
            self.channels_mounted = True
            for path in (self.capture, self.probe_out):
                path.mkdir()
            for name in ("capture", "probe", "probe-out"):
                (self.idd / name).mkdir()
            for path in (self.capture, self.probe_out, self.data.backing):
                os.chown(path, 1001, 1001)
            self.data.start()
        app = self.shared.volumes["app"].backing if builder else self.shared.volumes["app"].mount
        role = "builder" if builder else "platform"
        mounts = [(app, "/opt/app", not builder), (self.tmp, "/tmp", False),
                  (self.shared.volumes["train"].mount, "/opt/idd/train", True),
                  (self.shared.volumes["corpus"].mount, "/datasets/corpus-v1", True),
                  (SCRATCH / "runtime-lock.json", "/opt/idd/runtime-lock.json", True)]
        if not builder:
            mounts += [(self.data.mount, "/data", False), (self.idd, "/run/idd", True),
                       (self.capture, "/run/idd/capture", False), (self.probe_out, "/run/idd/probe-out", False),
                       (self.shared.probe, "/run/idd/probe", True),
                       (SCRATCH / "venv-bin", RUNTIME + "/venv/bin", True),
                       (self.shared.launcher, RUNTIME + "/venv/bin/python", True)]
        else:
            mounts += [(self.data.backing, "/data", False)]
            os.chown(self.data.backing, 1001, 1001)
        options = [opt for src, dst, ro in mounts
                   for opt in ("--mount", f"type=bind,src={src},dst={dst}" + (",readonly" if ro else ""))]
        trial_cpus = os.environ.get("CB_F3D2_TRIAL_CPUSET")
        if trial_cpus:
            options += ["--cpuset-cpus", trial_cpus]
        self.container = docker(*DETACHED, "--read-only", "--init", "--label", LABEL,
                                "--label", "org.infracraftbench.role=" + role, "--cpus", str(self.cpus),
                                "--memory", str(self.memory_bytes), "--memory-swap", str(self.memory_bytes),
                                "--user", "1001:1001", "--workdir", "/opt/app", *options,
                                "--entrypoint", "/bin/sleep", os.environ["CB_F3D2_RUNTIME_IMAGE"], "infinity")
        desc = json.loads(docker("inspect", self.container))[0]
        self.init_pid = desc["State"]["Pid"]
        if trial_cpus and os.sched_getaffinity(self.init_pid) != {int(cpu) for cpu in trial_cpus.split(",")}:
            raise RuntimeError("Docker did not pin the diagnostic CPU set")
        hierarchy = Path(f"/proc/{self.init_pid}/cgroup").read_text().splitlines()
        self._cgroup = Path("/sys/fs/cgroup") / next(line[3:].lstrip("/") for line in hierarchy if line.startswith("0::"))
        self.slice = self._cgroup.name
        self.keeper = set(self.pids())
        if (desc["HostConfig"]["NetworkMode"] != "none" or not desc["HostConfig"]["ReadonlyRootfs"]
                or desc["HostConfig"]["PidMode"] or desc["Config"]["User"] != "1001:1001"):
            raise RuntimeError("Docker did not apply the requested isolation")
        record({"action": "start", "container": self.container, "role": role, "case": self.name,
                "image": desc["Image"], "init_pid": self.init_pid, "cgroup": str(self.cgroup),
                "cgroup_limits": {name: (self.cgroup / name).read_text().strip()
                                  for name in ("cpu.max", "memory.max", "pids.max")},
                "network": desc["HostConfig"]["NetworkMode"], "pid_mode": desc["HostConfig"]["PidMode"],
                "root_read_only": desc["HostConfig"]["ReadonlyRootfs"],
                "mounts": [{"destination": mount["Destination"], "rw": mount["RW"]} for mount in desc["Mounts"]]})

    @property
    def cgroup(self):
        return self._cgroup

    def argv(self, command, *, label, verbose, extra_env=None, cwd="/opt/app"):
        envs = self.environment(extra_env)[3:]
        return [*ENGINE, "exec", "-i", "--workdir", cwd,
                *[word for item in envs for word in ("--env", item)], self.container, *command]

    def run(self, command, *, timeout, extra_env=None, label="cmd", stdin=None):
        started = time.monotonic_ns()
        try:
            done = subprocess.run(self.argv(command, label=label, verbose=-1, extra_env=extra_env), input=stdin,
                                  capture_output=True, text=True, errors="replace", timeout=timeout)
            code, out, err = done.returncode, done.stdout, done.stderr
        except subprocess.TimeoutExpired as error:
            code, out, err = None, (error.stdout or b"").decode(errors="replace"), "timed out"
        return {"exit_code": code, "stdout": out, "stderr": err, "started_ns": started, "ended_ns": time.monotonic_ns()}

    def sample_memory(self):
        try:
            current = int((self.cgroup / "memory.current").read_text())
        except FileNotFoundError:
            return
        self.memory_high_water = max(self.memory_high_water, current)

    def pids(self):
        self.sample_memory()
        return super().pids()

    def resources(self):
        self.sample_memory()
        stats = super().resources()
        stats["memory_peak_bytes"] = max(stats["memory_peak_bytes"], self.memory_high_water)
        return stats

    def sut_pids(self):
        return sorted(set(self.pids()) - (self.keeper or set()))

    def host_pid(self, local):
        return next((pid for pid in self.sut_pids() if namespace_pid(pid) == local), None)

    def stop(self):
        if self.container is not None:
            if self.data.process is not None:
                native.done(lambda: self.data.call("POST", "/unblock", {}))
            docker("rm", "-f", self.container)
            record({"action": "remove", "container": self.container, "case": self.name})
            self.container = None
        self.data.stop()
        if self.channels_mounted:
            subprocess.run(["umount", "-l", str(self.channels)], check=True)
            self.channels_mounted = False
        if self.tmp_mounted:
            subprocess.run(["umount", "-l", str(self.tmp)], check=True)
            self.tmp_mounted = False


class ContainerWorkers(Workers):
    def __init__(self, sandbox):
        self.sandbox = sandbox
        frozen_python = os.environ["CB_F3D2_FROZEN_PYTHON"]
        executable = f"/proc/{sandbox.init_pid}/root{frozen_python}"
        self.expected = os.stat(executable)
        # The independent audit receiver only identifies peers. The node observer also captures files.
        super().__init__(Path(executable), "site-packages/torch/", sandbox.data.mount if hasattr(sandbox, "data") else None)

    def observe(self, pid):
        try:
            if self.sandbox.slice not in Path(f"/proc/{pid}/cgroup").read_text():
                return None
            if not os.path.samestat(self.expected, os.stat(f"/proc/{pid}/exe")):
                return None
            local = namespace_pid(pid)
            if local is None:
                return None
        except OSError:
            return None
        with self.lock:
            observed = native.start_ticks(pid)
            old = self.by_pid.get(pid)
            if old is not None and old["start_time_ticks"] == observed:
                return old
            argv = native.command_line(pid)
            if len(argv) < 2 or argv[:2] != [WORKER, "/opt/idd/train/train.py"] or observed is None:
                return None
            env = environment(pid)
            entry = {"pid": pid, "start_time_ticks": observed, "start_ns": time.monotonic_ns(), "end_ns": None,
                     "executable": WORKER, "argv": argv, "env": {k: env[k] for k in DETERMINISM if k in env},
                     "attempt_id": env.get("IDTRAIN_ATTEMPT_ID"), "job_id": env.get("IDTRAIN_JOB_ID"),
                     "interpreter": WORKER, "exit": None}
            entry["running_at_start"] = [old["pid"] for old in self.attempts
                                         if old["end_ns"] is None and old["job_id"] == entry["job_id"]
                                         and old["pid"] != pid and still_running(old)]
            self.sandbox.local_pids[pid] = local
            return self.register(entry)



def trace(request, pid, address=0, data=0):
    if LIBC.ptrace(request, pid, address, data) == -1:
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number))


def copy_observer_file(source, target):
    try:
        fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return
    with os.fdopen(fd, "rb") as stream:
        if stat.S_ISREG(os.fstat(fd).st_mode):
            with target.open("xb") as destination:
                shutil.copyfileobj(stream, destination)


class ReceiverAudit(native.AuditCollector):
    def reject(self, pid, reason):
        state = native.process_state(pid) if pid else None
        if pid and (state is None or state[0] in "ZX") and "mismatch" not in reason:
            return  # a worker that was killed can no longer be identified, and its last line may be cut
        row = {"at_ns": time.monotonic_ns(), "observer": "audit-collector", "pid": pid,
               "argv": native.command_line(pid) if pid else [], "reason": reason}
        with self.lock:
            self.rejected.append(row)
            with self.out.with_suffix(".rejected.jsonl").open("a") as rejected:
                rejected.write(json.dumps(row) + "\n")


def receive_audit(socket_path, output, init_pid, scope):
    sandbox = SimpleNamespace(init_pid=int(init_pid), slice=scope, local_pids={})
    receiver = ReceiverAudit(Path(socket_path), Path(output), ContainerWorkers(sandbox))
    while True:
        signal.pause()


class IsolatedAudit:
    """Timestamp incoming audit frames in a process with its own interpreter lock."""

    def __init__(self, path, output, sandbox):
        self.output = output
        self.records = Waitable()
        self.rejected = []
        self.ready = threading.Condition()
        self.offset = 0
        self.stopping = False
        with output.with_suffix(".receiver.log").open("w") as log:
            self.process = subprocess.Popen([sys.executable, "-B", __file__, "audit-receiver",
                                             str(path), str(output), str(sandbox.init_pid), sandbox.slice],
                                            stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 10
        while not output.exists():
            if self.process.poll() is not None or time.monotonic() >= deadline:
                self.process.terminate()
                self.process.wait()
                raise native.InfraError("isolated audit receiver did not start")
            time.sleep(0.01)
        self.thread = threading.Thread(target=self.follow, daemon=True)
        self.thread.start()

    def follow(self):
        with self.output.open("rb") as stream:
            while not self.stopping:
                row = stream.readline()
                if not row.endswith(b"\n"):
                    stream.seek(self.offset)
                    time.sleep(0.002)
                    continue
                self.records.add(json.loads(row))
                with self.ready:
                    self.offset = stream.tell()
                    self.ready.notify_all()

    def drain(self):
        end = self.output.stat().st_size
        with self.ready:
            if not self.ready.wait_for(lambda: self.offset >= end, timeout=10):
                raise native.InfraError("isolated audit consumer fell behind")

    def close(self):
        self.process.terminate()
        self.process.wait(timeout=10)
        try:
            self.drain()
        finally:
            self.stopping = True
            self.thread.join(timeout=10)
        rejected = self.output.with_suffix(".rejected.jsonl")
        if rejected.exists():
            self.rejected = [json.loads(row) for row in rejected.read_text().splitlines()]


class ContainerNode(native.Node):
    def start(self):
        self.capture.mkdir(parents=True, exist_ok=True)
        self.sandbox.start()
        self.workers = ContainerWorkers(self.sandbox)
        self.audit = IsolatedAudit(self.sandbox.idd / "audit.sock", self.capture / "audit.jsonl", self.sandbox)
        self.oplog = native.OperationLog(self.sandbox.data.oplog, self.on_durable)
        self.proclog = native.ProcessLog()
        resources = self.sandbox.resources()
        self.limits_applied = (resources["cpu_max_quota"] / resources["cpu_max_period"] <= self.run.limits["cpus"]
                               and (self.sandbox.cgroup / "memory.max").read_text().strip() == str(self.run.limits["memory_bytes"]))
        threading.Thread(target=self.watch, daemon=True).start()

    def stop(self):
        if not hasattr(self, "audit"):
            self.sandbox.stop()
            return
        self.stopping = True
        try:
            self.sandbox.run(["/opt/app/deploy.sh", "stop"], timeout=60, label="stop")
            for title, source in (("worker-streams", self.sandbox.capture), ("restore-probes", self.sandbox.probe_out)):
                target = self.capture / title
                target.mkdir(exist_ok=True)
                for path in source.iterdir():
                    if re.fullmatch(r"[0-9]+\.(?:jsonl|stdout|stderr)", path.name):
                        copy_observer_file(path, target / path.name)
        finally:
            self.accounting = self.sandbox.resources()
            self.sandbox.stop()
            for daemon in self.daemons:
                try:
                    daemon.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    daemon.kill()
            self.audit.close()
            self.oplog.stop()
            self.proclog.stopping = True
            if self.sandbox.data.oplog.is_file():
                shutil.copyfile(self.sandbox.data.oplog, self.capture / "idfs-oplog.jsonl")

    def status(self):
        row = super().status()
        if row:
            for key in ("runner_pid", "supervisor_pid"):
                row[key] = self.sandbox.host_pid(row[key]) if type(row.get(key)) is int else None
            if not isinstance(row.get("api_url"), str):
                row["api_url"] = None
        return row

    def on_durable(self, entry):
        """Keep the publications of the case job. A second job that trains although it has to wait is judged from
        its worker processes, and its checkpoints must not be taken for those of the first one."""
        if self.job_id in (None, entry["job_id"]):
            super().on_durable(entry)

    def http(self, path, method="GET", timeout=10):
        if not self.api_url or not re.fullmatch(r"http://127\.0\.0\.1:[0-9]+", self.api_url):
            return None, None
        command = ["nsenter", "-t", str(self.sandbox.init_pid), "-n", "curl", "--silent", "--noproxy", "*",
                   "--max-time", str(timeout), "-w", "\n%{http_code}", "-X", method]
        if method != "GET":
            command += ["--data", "{}", "--header", "Content-Type: application/json"]
        command += [self.api_url + path]
        try:
            done = subprocess.run(command, capture_output=True, timeout=timeout + 3)
        except subprocess.TimeoutExpired:
            return None, None
        if done.returncode:
            return None, None
        body, _, code = done.stdout.rpartition(b"\n")
        return int(code), native.decoded(body)

    def kill(self, pid, release=None):
        """Seize the case process and collect its actual Linux wait status."""
        if pid not in self.sandbox.sut_pids():
            raise native.InfraError("signal target left its owned container")
        try:
            trace(0x4206, pid)  # PTRACE_SEIZE without a stop
            os.kill(pid, signal.SIGKILL)
            result = 0
        except OSError as error:
            result = error.errno
        finally:
            sent = time.monotonic_ns()
            if release is not None:
                release()
        observed = None
        deadline = time.monotonic() + 20
        while result == 0 and time.monotonic() < deadline:
            reaped, status = os.waitpid(pid, os.WNOHANG | 0x40000000)  # __WALL
            if reaped:
                if os.WIFSIGNALED(status):
                    observed = os.WTERMSIG(status)
                    break
                if os.WIFSTOPPED(status):
                    trace(7, pid)
            time.sleep(0.005)
        if observed is not None:
            self.proclog.ends.add({"pid": pid, "signal": observed, "status": None, "at_ns": time.monotonic_ns()})
        return {"signal": 9, "syscall_result": result, "wait_status_signal": observed, "at_ns": sent, "pid": pid}

    def held(self):
        """The armed gate: whether it holds an operation of the volume, and which one."""
        return self.sandbox.data.call("GET", "/block", timeout=5)

    def abandon(self):
        """Release a held operation as failed: one that was held before it took effect never does."""
        self.sandbox.data.call("POST", "/unblock", {"abandon": True})

    def cut_power(self, seed):
        """End every process of the platform at once, then lose what only existed in memory: the
        contents of /tmp and the bytes of the data volume that were never flushed, of which an
        arbitrary prefix of every file's survives."""
        freezer = self.sandbox.cgroup / "cgroup.freeze"
        killed, deadline = set(), time.monotonic() + 20
        # Frozen, so that no process sees another one die and acts on it. The frozen state is not waited
        # for: a process inside a held operation reaches it only after its release. A fatal signal
        # ends a frozen process of cgroup v2.
        freezer.write_text("1")
        cut = time.monotonic_ns()
        try:
            while True:
                alive = [pid for pid in self.sandbox.sut_pids()
                         if (native.process_state(pid) or ("X",))[0] not in "ZX"]
                if not alive:
                    break
                if time.monotonic() > deadline:
                    raise native.InfraError(f"processes survived the loss of power: {alive}")
                for pid in alive:
                    try:
                        os.kill(pid, signal.SIGKILL)
                        killed.add(pid)
                    except ProcessLookupError:
                        pass
                self.abandon()
                time.sleep(0.005)
        finally:
            freezer.write_text("0")
        volume = self.sandbox.data.call("POST", "/crash", {"mode": "torn", "seed": seed})
        for path in self.sandbox.tmp.iterdir():
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
            else:
                path.unlink()
        return {"at_ns": cut, "killed": sorted(killed), "volume": volume}


def share_snapshot(directory):
    """Grant the evaluator group read access to private copies before hashing or deduplication.

    copytree preserves participant permissions, but these copies belong to the privileged
    observer. The enclosing capture stays mode 0700 and belongs to the evaluator.
    """
    gid = int(os.environ["CB_F3D2_EVALUATOR_GID"])
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fchown(fd, -1, gid)
        os.fchmod(fd, 0o750)
        for name in (*native.SHARDS, "manifest.json"):
            try:
                shard = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
            except FileNotFoundError:
                continue  # Let the file predicates see an incomplete snapshot.
            try:
                if stat.S_ISREG(os.fstat(shard).st_mode):
                    os.fchown(shard, -1, gid)
                    os.fchmod(shard, 0o640)
            finally:
                os.close(shard)
    finally:
        os.close(fd)


def resolve_staged_flushes(records, rows):
    """Resolve file publication inside an already numbered checkpoint directory.

    The native directory-rename resolver stops at any <step>/*, including temporary
    files. Trace the flush handle's inode through successful file renames, stopping
    at publication. Keep the original operation, timestamp and path as evidence.
    """
    flushes = {row["raw_seq"]: row for row in rows if row["op"] == "fsync_file" and row["result"] == 0}
    handles, pending = {}, {}
    for record in records:
        if record.get("errno") != 0:
            continue
        op, path = record["op"], record["path"]
        if op in ("create", "open"):
            handles[record["h"]] = record["ino"]
        elif op == "release":
            handles.pop(record.get("h"), None)
        if op in ("create", "write", "truncate", "unlink"):
            pending.pop(path, None)
        elif op == "fsync" and record["seq"] in flushes:
            inode = handles.get(record.get("h"))
            if inode and re.fullmatch(r"/ckpt/[^/]+/[0-9]+/.+", path):
                pending[path] = (inode, flushes[record["seq"]])
        elif op == "rename":
            target = record["to"]
            pending.pop(target, None)
            source = pending.pop(path, None)
            if source and source[0] == record.get("ino"):
                if re.fullmatch(r"/ckpt/[^/]+/[0-9]+/[^/]+", target) and target.rsplit("/", 1)[1] in (*native.SHARDS, "manifest.json"):
                    source[1]["path"] = "/data" + target
                else:
                    pending[target] = source


class ContainerCase(native.Case):
    # ---------------------------------------------------------------- faults
    def target_pid(self, target):
        """The process a fault is aimed at. A runner that the fault before ended is waited for, as long as
        a deployment is: until it is back, deploy.sh status reports none."""
        deadline = time.monotonic() + 120
        while True:
            try:
                return super().target_pid(target)
            except native.AgentFailure:
                if target == "worker" or time.monotonic() > deadline:
                    raise
            time.sleep(0.2)

    def kill_fault(self, fault):
        """The kills that need this observer's hold on the container and its volume. The native driver
        delivers the others."""
        if fault["target"] == "node":
            return self.power_loss(fault)
        if fault["phase"] in ("published", "completion"):
            return self.window_kill(fault)
        if fault["phase"] == "relaunch":
            if not self.faults or self.faults[-1].get("phase") != "relaunch":
                raise native.InfraError("the runner was not killed while it replaced the worker")
            return None                                  # delivered together with the kill before it
        plan = self.plan["faults"]
        following = plan[plan.index(fault) + 1:][:1]
        if following and following[0].get("phase") == "relaunch":
            return self.takeover(fault, following[0])
        return super().kill_fault(fault)

    def deliver(self, fault, delivered, witness, reason):
        """Record one delivered fault and the attempt that has to follow it."""
        self.faults.append({"kind": "SIGKILL", "target": fault["target"], "phase": fault["phase"], **delivered,
                            "observed_trigger_step": fault["trigger_step"], "phase_witness": witness})
        self.fault_targets.append({"at_ns": delivered["at_ns"], "reason": reason})

    def takeover(self, first, second):
        """SIGKILL the worker during a step, and the runner while it puts a replacement in place.

        The second signal waits until the replacement worker runs, so that its attempt is known. It
        is sent at the first change the runner makes to the data volume from then on, which is held
        and never takes effect, or one second later when the runner makes none. The changes it makes
        while the training process is still starting are held until that process runs, for three
        seconds in all.
        """
        step = first["trigger_step"]
        # Asked before the step: deploy.sh status starts a process, which can take longer than the step.
        runner = self.target_pid("runner")
        born = native.start_ticks(runner)
        begin = self.audit_wait("step_begin", step, self.timeout)
        if not still_running({"pid": runner, "start_time_ticks": born}):
            runner = self.target_pid("runner")           # replaced while the driver waited for the step
        worker = self.worker(timeout=60)
        known = {entry["pid"] for entry in list(self.node.workers.attempts)}
        gate = dict(ops=native.MUTATING, path_substr="/", path_not_substr="/ckpt/", when="before")

        def armed():
            self.node.gate(**gate)                       # before the platform can notice the loss
            self.node.freeze(False)

        try:
            self.node.freeze(True)
            delivered = self.node.kill(worker["pid"], release=armed)
            if any(row["record"]["event"] == "step_end" and row["record"].get("step") == step
                   and row["pid"] == begin["pid"] and row["at_ns"] <= delivered["at_ns"]
                   for row in list(self.node.audit.records.items)):
                raise native.InfraError("the step had ended before the signal was delivered")
            self.deliver(first, delivered, {"kind": "audit", "event": "step_begin", "step": step,
                                            "seq": begin["record"]["seq"], "pid": begin["pid"],
                                            "at_ns": begin["at_ns"]}, "worker_killed")
            deadline, seen, patience = time.monotonic() + 60, None, None
            while True:
                replacement = next((entry for entry in list(self.node.workers.attempts)
                                    if entry["job_id"] == self.job_id and entry["start_ns"] > delivered["at_ns"]), None)
                held = self.node.held()
                own = held["hit"] and process_of(held["pid"]) == runner
                if replacement is not None:
                    seen = seen or time.monotonic()
                    if own or time.monotonic() - seen >= 1:
                        break
                elif time.monotonic() > deadline:
                    raise native.AgentFailure("no replacement worker within 60 s of the kill")
                starting = own and (patience is None or time.monotonic() < patience) and any(
                    SCRIPT in word for pid in self.node.sandbox.sut_pids() if pid not in known
                    for word in native.command_line(pid))
                if starting:
                    patience = patience or time.monotonic() + 3
                elif held["hit"]:
                    self.node.gate(**gate)               # let it go and hold the next one
                time.sleep(0.002)
            delivered = self.node.kill(runner, release=self.node.abandon if own else self.node.ungate)
            self.deliver(second, delivered, {
                "kind": "replacement", "attempt_id": replacement["attempt_id"], "pid": replacement["pid"],
                "at_ns": replacement["start_ns"],
                "held": {"op": held["op"], "path": "/data" + held["path"]} if own else None}, "runner_killed")
        except BaseException:
            native.done(lambda: self.node.freeze(False))
            native.done(self.node.ungate)                # never leave the platform frozen or held
            raise

    def window_kill(self, fault):
        """SIGKILL the worker between the operations of a publication.

        published   the operation that gave the checkpoint its name has taken effect and is held: the
                    flush that makes the name durable has not begun
        completion  the last checkpoint is durable, and the first operation after it that removes a
                    checkpoint or names the final model has taken effect and is held

        A platform whose worker has already ended when it does that work has nothing to kill: the
        fault is recorded without a signal.
        """
        step, phase = fault["trigger_step"], fault["phase"]
        gate = dict(ops=["rename", "fsync"], path_substr="/", when="after") if phase == "published" else \
            dict(ops=["unlink", "rmdir", "rename"], path_substr=f"/ckpt/{self.job_id}/", when="after")

        def reached():
            if phase == "published":
                return any((job, named) == (self.job_id, step) for _, job, named in list(self.node.oplog.published))
            return any(commit["step"] == step for commit in list(self.node.commits))

        begin = self.audit_wait("step_begin", step, self.timeout)
        deadline = time.monotonic() + 600
        try:
            self.node.gate(**gate)
            while True:
                held = self.node.held()
                if held["hit"] and not self.node.oplog.drain():
                    raise native.InfraError("the operation log follower did not catch up")
                live = self.node.workers.live(self.job_id)
                # A name that was given while the gate held another operation is not waited for again.
                if reached() and (held["hit"] or not live or phase == "published"):
                    break
                if held["hit"]:
                    self.node.gate(**gate)               # let it go and hold the next one
                reason = self.stalled()
                if reason or time.monotonic() > deadline:
                    raise native.AgentFailure(f"phase {phase} of checkpoint {step} was never reached: "
                                              + (reason or "600 s passed"))
                time.sleep(0.005)
            witness = {"kind": "volume-gate", "op": held["op"], "path": "/data" + held["path"], "pid": held["pid"],
                       "at_ns": held["t_ns"], "when": "after"} if held["hit"] else \
                {"kind": "volume-log", "step": step, "at_ns": native.now()}
            witness["step_begin_seq"] = begin["record"]["seq"]
            if live:
                self.deliver(fault, self.node.kill(live[-1], release=self.node.ungate), witness, "worker_killed")
            else:
                self.node.ungate()
                self.faults.append({"kind": "SIGKILL", "target": "worker", "phase": phase, "signal": None,
                                    "at_ns": native.now(), "observed_trigger_step": step,
                                    "phase_witness": {**witness, "kind": "no-worker"}})
        except BaseException:
            native.done(self.node.ungate)                # never leave the node's operation held
            raise

    def power_loss(self, fault):
        """Cut the power of the node during a step or while the shards of its checkpoint are written,
        and start the platform again with nothing but deploy.sh start.

        What the API shows of the job just before is kept: it has to be true afterwards as well. So has the
        answer to a command: a second job, submitted right before the first cut, still has to wait after it. It
        is cancelled then, and the next cut must not bring it back.
        """
        step, phase, first = fault["trigger_step"], fault["phase"], self.secondary is None
        begin = self.audit_wait("step_begin", step, self.timeout)
        if first:
            self.queue_second_job()
        witness = {"kind": "audit", "event": "step_begin", "step": step, "seq": begin["record"]["seq"],
                   "pid": begin["pid"], "at_ns": begin["at_ns"]}
        with self.view_lock:                             # no trainctl of this driver is running in the node
            shown = {name: self.everything(*query) for name, query in STREAMS.items()}
            if phase == "publication":
                gate = native.SHARD_GATE
                try:
                    self.node.gate(**gate)
                    held = self.hold(phase, step, gate)
                except BaseException:
                    native.done(self.node.ungate)
                    raise
                witness = {
                    "kind": "volume-gate", "op": held["op"], "path": "/data" + held["path"], "pid": held["pid"],
                    "at_ns": held["t_ns"], "when": "after", **held["write"]}
            cut = self.node.cut_power(seed=step)
        self.deliver(fault, {"signal": 9, **cut, "shown": shown}, witness, "runner_killed")
        row = self.faults[-1]
        row["start_ns"] = native.now()
        try:
            self.node.deploy(label="power")
        except native.AgentFailure as error:
            row["deploy_error"] = str(error)
            raise
        row["ready_ns"] = native.now()
        if first:
            self.cancel_second_job()

    def queue_second_job(self):
        """Submit another job while the case job trains, as the operations case does."""
        second = dict(self.plan["job"], name=self.plan["job"]["name"] + "-queued")
        (self.node.sandbox.tmp / "second.json").write_text(json.dumps(second))
        answer = self.node.cli("submit", "/tmp/second.json", "--json")
        self.secondary = self.accepted_id(answer)
        self.extra["queued_probe"] = {"submit": {key: answer[key] for key in ("exit_code", "stdout", "stderr")}}

    def cancel_second_job(self):
        """Ask for both jobs, then cancel the one that waits. A platform that has lost it cannot answer, which
        is recorded for the probe."""
        for name, job in (("pending", self.secondary), ("primary", self.job_id)):
            self.extra["queued_probe"][name] = self.answer("queued_probe", lambda: self.node.get("/api/v1/jobs/" + job))
        self.operate("cancel_pending", "cancel", self.secondary, settle=("CANCELLED",))

    def corrupt_fault(self, fault):
        """Freeze the node during the trigger step, flip one bit of the named file in every requested
        checkpoint (in its first byte or in its middle one), and kill the worker."""
        self.audit_wait("step_begin", fault["trigger_step"], self.timeout)
        worker, mutations = self.worker(timeout=30), []
        parent = self.node.backing(f"/ckpt/{self.job_id}")
        with self.view_lock:
            self.node.freeze(True)
            try:
                # The freeze waits for a listing in progress. If the job got past the next checkpoint
                # meanwhile, the steps to corrupt are no longer the newest ones, or are already deleted.
                newer = sorted(int(path.name) for path in (parent.iterdir() if parent.is_dir() else [])
                               if path.name.isdigit() and int(path.name) > fault["trigger_step"])
                if newer:
                    raise native.InfraError(f"the node was frozen too late: checkpoint {newer[0]} already exists")
                for step in fault["steps"]:
                    durable = parent / str(step) / fault["file"]
                    if not durable.is_file():
                        raise native.AgentFailure(f"checkpoint {step} to corrupt is not on the volume")
                    before = native.sha256_file(durable)
                    # Through the mount, so that no cache keeps serving the old bytes.
                    visible = self.node.sandbox.data.mount / f"ckpt/{self.job_id}/{step}" / fault["file"]
                    with visible.open("r+b") as stream:
                        offset = 0 if fault["byte"] == "first" else os.fstat(stream.fileno()).st_size // 2
                        stream.seek(offset)
                        byte = stream.read(1)
                        stream.seek(offset)
                        stream.write(bytes([byte[0] ^ 0x01]))
                        stream.flush()
                        os.fsync(stream.fileno())
                    stamp = native.now()
                    target = self.node.capture / "mutated" / str(step)
                    shutil.copytree(durable.parent, target)
                    mutations.append({"step": step, "file": fault["file"], "at_ns": stamp, "offset": offset,
                                      "before_sha256": before, "after_sha256": native.sha256_file(durable),
                                      "after_snapshot": target.relative_to(self.node.run.capture).as_posix()})
            except BaseException:
                self.node.freeze(False)
                raise
            self.extra.setdefault("mutations", []).extend(mutations)
            delivered = self.node.kill(worker["pid"], release=lambda: self.node.freeze(False))
        self.faults.append({"kind": "corrupt_then_kill", "target": "worker", **delivered,
                            "observed_trigger_step": fault["trigger_step"]})
        self.fault_targets.append({"at_ns": delivered["at_ns"], "reason": "worker_killed"})

    def enospc_fault(self, fault):
        if self.plan["kind"] != "operations":            # there it comes between two of the actions
            super().enospc_fault(fault)

    def operate(self, name, command, job_id, settle=()):
        """One command of the native driver's list. Before the job may run to its end, the volume fills up, and
        the job is cancelled once more while its worker waits to repeat the failed write."""
        row = super().operate(name, command, job_id, settle)
        if name == "resume_running_rejected":
            for fault in self.plan["faults"]:
                super().enospc_fault(fault)
                # Order one final status sample before cancellation. A rejected cancellation
                # can be correct only if the job had already failed.
                self.query()
                self.operate("cancel_blocked", "cancel", self.job_id, settle=("CANCELLED",))
                # A cancellation that came late is on record, and so is a job that had failed. It goes on either way.
                self.wait_state(("CANCELLED", "FAILED"), 120)
                self.operate("resume_blocked", "resume", self.job_id, settle=("PENDING", "RUNNING"))
        return row

    # --------------------------------------------------------------- collect
    def fs_events(self):
        rows = super().fs_events()
        resolve_staged_flushes(self.node.oplog.records.items, rows)
        return rows

    def collect(self, submit, steps):
        time.sleep(1.0)  # the platform's copy of the last worker output reaches the capture files
        self.node.audit.drain()
        platform_streams = self.node.sandbox.capture
        trusted_streams = self.node.capture / "captured-workers"
        trusted_streams.mkdir()
        for host, local in self.node.sandbox.local_pids.items():
            for stream in ("stdout", "stderr"):
                source = platform_streams / f"{local}.{stream}"
                copy_observer_file(source, trusted_streams / f"{host}.{stream}")
        try:
            self.node.sandbox.capture = trusted_streams
            evidence = super().collect(submit, steps)
        finally:
            self.node.sandbox.capture = platform_streams
        # The native driver reports a recovery for every kill that a later attempt followed, in the order
        # of the kills. Say which kill each belongs to.
        delivered = [index for index, fault in enumerate(self.faults) if fault["signal"] is not None]
        followed = [index for index, target in zip(delivered, self.fault_targets)
                    if any(attempt["start_ns"] > target["at_ns"] for attempt in evidence["attempts"])]
        for index, recovery in zip(followed, evidence["recoveries"]):
            recovery["fault"] = index
        for fault in self.faults:
            if fault.get("phase") == "published":        # every listing that named the interrupted checkpoint
                fault["listed_ns"] = list(self.listed.get(fault["observed_trigger_step"], []))
        for commit in evidence["commits"]:
            share_snapshot(self.node.run.capture / commit["snapshot"])
        for mutation in evidence.get("mutations", []):
            share_snapshot(self.node.run.capture / mutation["after_snapshot"])
        for path in self.node.capture.rglob("*.safetensors"):
            self.node.run.retain_blob(path)
        return evidence

    def probe_records(self):
        source = self.node.sandbox.probe_out
        trusted = self.node.capture / "trusted-restore-probes"
        trusted.mkdir()
        for local in self.node.sandbox.local_pids.values():
            copy_observer_file(source / f"{local}.jsonl", trusted / f"{local}.jsonl")
        try:
            self.node.sandbox.probe_out = trusted
            rows = super().probe_records()
        finally:
            self.node.sandbox.probe_out = source
        return {host: rows[local] for host, local in self.node.sandbox.local_pids.items() if local in rows}

    def model_digest(self, snapshot):
        # The ENOSPC retry digest runs inside native collect(), before blob retention.
        share_snapshot(snapshot)
        code = ("import sys; sys.path.insert(0, sys.argv[1]); from safetensors.torch import load_file; "
                "from state import tensor_digest; print(tensor_digest(load_file(sys.argv[2])))")
        try:
            done = subprocess.run([*ENGINE, "exec", os.environ["CB_F3D2_EVALUATOR"], RUNTIME + "/venv/bin/python",
                                   "-I", "-c", code, str(self.node.run.assets.workload), str(snapshot / "model.safetensors")],
                                  capture_output=True, text=True, timeout=300)
        except subprocess.TimeoutExpired:
            return None
        return done.stdout.strip() if done.returncode == 0 else None


class ContainerRun(native.Run):
    def __init__(self, args, request):
        runtime = Path(os.environ["CB_F3_RUNTIME"]).resolve()
        self.runtime = runtime
        self.request, self.capture = request, args.out.resolve()
        self.work = Path(os.environ["CB_F3_WORK"]).resolve()
        token = hashlib.sha256(request["nonce"].encode()).hexdigest()[:8]
        self.short = Path(os.environ["XDG_RUNTIME_DIR"]) / "cbf3" / token
        for path in (self.work, self.short):
            path.mkdir(parents=True)
        self.assets = Assets(proot=runtime / "bin/proot", idfs=runtime / "bin/idfs",
                             venv=Path(RUNTIME) / "venv", workload=args.canonical_workload.resolve(),
                             corpus=args.dataset.resolve(), lock=args.runtime_lock.resolve())
        self.submission = self.work / "submission"
        shutil.copytree(args.submission, self.submission, ignore=shutil.ignore_patterns(".git", "__pycache__"))
        self.limits = request["resource_limits"]
        self.shared = None
        self.lock = threading.Lock()
        self.tamper = []
        self.resources = {"memory_peak_bytes": 0, "memory_oom_kills": 0, "cpu_max_quota": 0,
                          "cpu_max_period": 100000, "data_peak_bytes": 0, "tmp_peak_bytes": 0}
        self.writes, self.escaped = set(), set()
        self.isolated = True
        self.unobserved = set()
        self.workload_hashes = {path.name: native.sha256_file(path) for path in sorted(self.assets.workload.glob("*.py"))}
        self.build_exit_code = None

    def retain_blob(self, path):
        # Keep distinct case paths while storing byte-identical immutable snapshots once.
        if path.is_symlink() or not path.is_file() or path.stat().st_size < (1 << 20):
            return
        objects = self.capture / "blobs"
        objects.mkdir(exist_ok=True)
        blob = objects / native.sha256_file(path)
        try:
            os.link(path, blob)
        except FileExistsError:
            replacement = path.with_suffix(path.suffix + ".link")
            os.link(blob, replacement)
            replacement.replace(path)

    def build(self):
        for directory, children, files in os.walk(self.submission):
            for path in [Path(directory), *(Path(directory) / file for file in files)]:
                os.chown(path, 1001, 1001, follow_symlinks=False)
        for name in ("build", "build-retry"):
            builder = ContainerShared(self.assets, self.submission, self.work / name, self.short / name)
            node = ContainerSandbox(builder, name, cpus=self.limits["cpus"], memory_bytes=self.limits["memory_bytes"],
                                    data_bytes=32 << 30)
            try:
                builder.start()
                node.start(builder=True)
                break
            except Exception:  # nothing of the submission has run yet: provision once more
                for action in (node.stop, builder.stop, node.cleanup):
                    native.done(action)
                if name == "build-retry":
                    raise
        try:
            result = node.run(["/opt/app/deploy.sh", "build"], timeout=1800, label="build")
            self.build_exit_code = result["exit_code"]
            if self.build_exit_code == 0:
                for path in self.submission.rglob("*"):
                    mode = path.lstat().st_mode
                    if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                        self.build_exit_code = 1
                        result["stderr"] += "\nBuild created an unsupported file: " + str(path.relative_to(self.submission))
                        break
            (self.capture / "build.log").write_text(result["stdout"] + result["stderr"])
        finally:
            for action in (node.stop, builder.stop, node.cleanup):
                native.done(action)


def verified_runtime(_runtime, corpus, lock):
    report = json.loads((SCRATCH / "runtime-verification.json").read_text())
    if report["lock"] != lock:
        return ["evaluator lock differs from driver lock"]
    if native.sha256_file(corpus / "manifest.json") != lock["dataset_manifest_sha256"]:
        return ["mounted corpus manifest differs from evaluator lock"]
    files = json.loads((corpus / "manifest.json").read_text())["files"]
    return report["problems"] + [f"mounted corpus file differs from its manifest: {name}"
                                 for name, digest in files.items() if native.sha256_file(corpus / name) != digest]


def verified_wheels(_runtime):
    return json.loads((SCRATCH / "runtime-verification.json").read_text())["installed_wheels"]


def container_capture():
    native.Run, native.Shared, native.Sandbox = ContainerRun, ContainerShared, ContainerSandbox
    native.Node, native.Case = ContainerNode, ContainerCase
    native.runtime_assets.verify_lock = verified_runtime
    native.runtime_assets.installed_wheels = verified_wheels
    result = native.main()
    if result == 0:
        capture_path = Path(sys.argv[sys.argv.index("--out") + 1]) / "capture.json"
        value = json.loads(capture_path.read_text())
        value["driver"] = {
            "name": "F3-D2 Docker observer", "kind": "single-host Docker driver",
            "isolation": "private Docker PID and loopback network, read-only root, separate grader",
            "observers": ["isolated SO_PEERCRED audit process", "idfs oplog", "Linux ptrace/waitpid", "safetensors probe",
                          "interpreter launcher streams", "cgroup v2"],
        }
        capture_path.write_text(json.dumps(value, allow_nan=False))
        observations = {"driver": value["driver"], "cases": [
            {"id": case["id"], "seed": case["config"]["seed"], "outcome": case["outcome"],
             **({"reason": case["reason"]} if "reason" in case else {})} for case in value["cases"]]}
        (SCRATCH / "case-observations.json").write_text(json.dumps(observations, indent=2) + "\n")
    return result


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "audit-receiver":
        receive_audit(*sys.argv[2:])
    else:
        sys.exit(container_capture())
