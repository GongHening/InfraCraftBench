"""A node of the F3 family on a host without root: path namespace, volumes and resource limits.

The F3 contract fixes absolute paths (/opt/app, /opt/idd/train, /datasets/corpus-v1, /data,
/run/idd/audit.sock, the frozen interpreter). On a host where neither root nor a user namespace is
available they are provided like this:

* PRoot gives the system under test a root directory that contains only the system libraries and
  the contract paths. The repository, the grader and the capture directory are not visible in it.
* The data volume is an idfs mount: bounded, with a volatile write cache, an operation log and
  gates. The submission, the workload and the corpus are read-only idfs mounts.
* A transient systemd user slice carries the CPU and memory limits and their accounting.
* The frozen interpreter is entered through an evaluator launcher that keeps the contract's
  argv[0], copies the worker's stdout and stderr to the capture directory and loads the
  deserialization probe.

This is a development facility. PRoot is not a security boundary: a process that wants to escape
it can. It keeps an honest submission inside the contract and makes every observation real.
"""
from __future__ import annotations

from dataclasses import dataclass
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import threading
import time

WORKER = "/opt/infracraftbench/torch-venv/bin/python"
SCRIPT = "/opt/idd/train/train.py"
SYSTEM_BINDS = ("/usr", "/etc", "/proc", "/sys", "/dev")
MERGED = {"bin": "usr/bin", "sbin": "usr/sbin", "lib": "usr/lib", "lib64": "usr/lib64"}

LAUNCHER = """#!/bin/bash
# A supervisor can use the same interpreter and wait for all its children. Only the
# training script may acquire capture pipes, their tee processes and the read probe.
real="{real}"
if [ "$1" = "{script}" ] && [ -d /run/idd/capture ] && [ -w /run/idd/capture ]; then
  export PYTHONPATH="/run/idd/probe${{PYTHONPATH:+:$PYTHONPATH}}" CB_F3_PROBE_OUT="/run/idd/probe-out/$$.jsonl"
  exec -a "{worker}" "$real" "$@" \\
    > >(exec tee -p -a "/run/idd/capture/$$.stdout") \\
    2> >(exec tee -p -a "/run/idd/capture/$$.stderr" >&2)
fi
exec -a "{worker}" "$real" "$@"
"""

PROBE = '''"""Evaluator probe: records every safetensors deserialization of this process."""
import os
import sys

_OUT = os.environ.get("CB_F3_PROBE_OUT")
if _OUT:
    import hashlib
    import importlib.abc
    import json
    import time

    def _emit(kind, started, **fields):
        record = {"kind": kind, "pid": os.getpid(), "t_start_ns": started, "t_end_ns": time.monotonic_ns(), **fields}
        with open(_OUT, "a") as stream:
            stream.write(json.dumps(record) + "\\n")

    def _file_digest(path):
        digest = hashlib.sha256()
        with open(path, "rb") as stream:
            for block in iter(lambda: stream.read(1 << 20), b""):
                digest.update(block)
        return digest.hexdigest()

    def _wrap(module, name):
        original = getattr(module, name, None)
        if original is None or getattr(original, "_cb_probe", False):
            return

        def probed(*args, **kwargs):
            started = time.monotonic_ns()
            subject = args[0] if args else kwargs.get("filename", kwargs.get("data"))
            fields = {}
            try:
                if isinstance(subject, (bytes, bytearray, memoryview)):
                    fields = {"bytes": len(subject), "sha256": hashlib.sha256(subject).hexdigest()}
                elif subject is not None:
                    path = os.fspath(subject)
                    fields = {"path": os.path.abspath(path), "sha256": _file_digest(path)}
            except Exception as error:  # the call below reports the real failure
                fields = {"probe_error": type(error).__name__}
            try:
                return original(*args, **kwargs)
            finally:
                _emit(module.__name__ + "." + name, started, **fields)

        probed._cb_probe = True
        probed.__wrapped__ = original
        setattr(module, name, probed)

    def _patch(module):
        for name in ("load", "load_file", "deserialize", "safe_open"):
            _wrap(module, name)

    class _Finder(importlib.abc.MetaPathFinder):
        NAMES = ("safetensors", "safetensors.torch", "safetensors.numpy")

        def find_spec(self, fullname, path, target=None):
            if fullname not in self.NAMES:
                return None
            for finder in sys.meta_path:
                if finder is self or not hasattr(finder, "find_spec"):
                    continue
                spec = finder.find_spec(fullname, path, target)
                if spec is None or spec.loader is None:
                    continue
                execute = spec.loader.exec_module

                def exec_module(module, _execute=execute):
                    _execute(module)
                    _patch(module)

                try:
                    spec.loader.exec_module = exec_module
                except AttributeError:
                    pass
                return spec
            return None

    sys.meta_path.insert(0, _Finder())
'''


@dataclass
class Assets:
    """Evaluator-owned files; none of them is inside a submission."""
    proot: Path
    idfs: Path
    venv: Path            # frozen torch environment, entered as /opt/infracraftbench/torch-venv
    workload: Path        # the oracle copy of the immutable workload
    corpus: Path
    lock: Path

    @property
    def interpreter(self) -> Path:
        return (self.venv / "bin/python").resolve()

    @property
    def interpreter_root(self) -> Path:
        return self.interpreter.parent.parent

    @property
    def interpreter_home(self) -> Path:
        """The installation as pyvenv.cfg names it, which may be a symlink to interpreter_root."""
        for line in (self.venv / "pyvenv.cfg").read_text().splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "home":
                return Path(value.strip()).parent
        return self.interpreter_root


class Volume:
    """One idfs mount and its control socket."""

    def __init__(self, idfs: Path, backing: Path, mount: Path, control: Path, *, quota: int | None = None,
                 oplog: Path | None = None, read_only: bool = False):
        self.backing, self.mount, self.control, self.oplog = backing, mount, control, oplog
        self.token = secrets.token_hex(16)
        self.command = [str(idfs), "--backing", str(backing), "--mount", str(mount), "--control", str(control),
                        "--token", self.token, "--fusermount"]
        if quota is not None:
            self.command += ["--quota-bytes", str(quota), "--reclaim-unlinked"]
        if oplog is not None:
            self.command += ["--oplog", str(oplog)]
        if read_only:
            self.command += ["--read-only"]
        self.process: subprocess.Popen | None = None

    def start(self) -> None:
        self.mount.mkdir(parents=True, exist_ok=True)
        with open(str(self.control) + ".log", "ab") as log:
            self.process = subprocess.Popen(self.command, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                            start_new_session=True)
        deadline = time.monotonic() + 20
        while not os.path.ismount(self.mount) or not self.answers():
            if self.process.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError(f"idfs did not mount {self.mount} or open its control socket; see {self.control}.log")
            time.sleep(0.02)

    def answers(self) -> bool:
        """Whether the control socket accepts a request yet."""
        try:
            self.call("GET", "/stats", timeout=5)
            return True
        except (OSError, RuntimeError, ValueError):
            return False

    def call(self, method: str, path: str, body: dict | None = None, timeout: float = 30.0) -> dict:
        connection = http.client.HTTPConnection("idfs", timeout=timeout)
        connection.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            connection.sock.settimeout(timeout)
            connection.sock.connect(str(self.control))
            connection.request(method, path, None if body is None else json.dumps(body),
                               {"Authorization": "Bearer " + self.token})
            response = connection.getresponse()
            payload = response.read()
            if response.status != 200:
                raise RuntimeError(f"idfs {path}: HTTP {response.status} {payload[:200]!r}")
            return json.loads(payload or b"{}")
        finally:
            connection.close()

    def stop(self) -> None:
        if self.process is None:
            return
        try:
            self.call("POST", "/unblock", {})
        except (OSError, RuntimeError):
            pass
        subprocess.run(["fusermount3", "-u", "-z", str(self.mount)], capture_output=True)
        self.process.terminate()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
        self.process = None


class Shared:
    """Mounts and helper files that all cases of one driver run have in common."""

    def __init__(self, assets: Assets, submission: Path, work: Path, short: Path):
        self.assets, self.work, self.short = assets, work, short
        # Mount points live in the runtime directory, not in the output tree. The output tree usually sits in a
        # workspace, and whatever indexes or watches that workspace (an editor, a search tool) would walk
        # into the volumes of a running node and show up in their operation logs.
        self.volumes = {
            "app": Volume(assets.idfs, submission, short / "mnt/app", short / "app.sock", read_only=True),
            "train": Volume(assets.idfs, assets.workload, short / "mnt/train", short / "train.sock", read_only=True),
            "corpus": Volume(assets.idfs, assets.corpus, short / "mnt/corpus", short / "corpus.sock", read_only=True),
        }
        self.launcher = work / "launcher/python"
        self.probe = work / "probe"

    def start(self) -> None:
        self.short.mkdir(parents=True, exist_ok=True)
        self.launcher.parent.mkdir(parents=True, exist_ok=True)
        self.launcher.write_text(LAUNCHER.format(real=self.assets.interpreter, worker=WORKER, script=SCRIPT))
        self.launcher.chmod(0o755)
        self.probe.mkdir(parents=True, exist_ok=True)
        (self.probe / "sitecustomize.py").write_text(PROBE)
        for volume in self.volumes.values():
            volume.start()

    def stop(self) -> None:
        for volume in self.volumes.values():
            volume.stop()


class Sandbox:
    """One node: its own data volume, temporary directory, evaluator run directory and slice."""

    def __init__(self, shared: Shared, name: str, *, cpus: float, memory_bytes: int, data_bytes: int):
        self.shared, self.name = shared, name
        self.root = shared.work / "nodes" / name
        self.short = shared.short / name
        self.rootfs, self.tmp, self.idd = self.root / "rootfs", self.root / "tmp", self.short / "idd"
        self.capture, self.probe_out = self.root / "capture", self.root / "probe-out"
        self.data = Volume(shared.assets.idfs, self.root / "data-backing", self.short / "data", self.short / "data.sock",
                           quota=data_bytes, oplog=self.root / "data.oplog.jsonl")
        # Unit names are global to the user's service manager: two driver runs on one host both have a node
        # called "build", so the name carries the run's own directory as well.
        scope = "_".join(part for part in shared.short.parts[-2:] if part != "cbf3")
        self.slice = "cbf3_" + "".join(c if c.isalnum() else "_" for c in f"{scope}_{name}") + ".slice"
        self.cpus, self.memory_bytes = cpus, memory_bytes
        self.sequence = 0
        self.lock = threading.Lock()

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        for path in (self.rootfs, self.tmp, self.idd, self.capture, self.probe_out, self.root / "data-backing",
                     self.root / "proot-tmp"):
            path.mkdir(parents=True, exist_ok=True)
        for name in ("usr", "etc", "proc", "sys", "dev", "tmp", "data", "opt/app", "opt/idd/train",
                     "opt/infracraftbench/torch-venv", "datasets/corpus-v1", "run/idd", "var/tmp", "home"):
            (self.rootfs / name).mkdir(parents=True, exist_ok=True)
        for link, target in MERGED.items():
            if os.path.islink("/" + link) and not (self.rootfs / link).exists():
                os.symlink(target, self.rootfs / link)
        # Every bind target exists before the first PRoot starts. PRoot would otherwise create the
        # missing ones itself and remove them again when that instance exits, under the feet of
        # the other instances that share this root.
        self.placeholders = set()
        outer = [(Path(host), guest) for host, guest in self.pairs()]
        for host, guest in outer:
            inside = [(h, g) for h, g in outer if guest.startswith(g + "/")]
            if inside:                                   # a bind below another bind: its place is in that host directory
                parent_host, parent_guest = max(inside, key=lambda item: len(item[1]))
                target = parent_host / guest[len(parent_guest) + 1:]
            else:
                target = self.rootfs / guest.lstrip("/")
            if target.exists():
                continue
            if host.is_dir():
                target.mkdir(parents=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.touch()
            if not inside:
                self.placeholders.add(target)
        self.data.start()
        # The slice exists once a scope has been started in it; give it its limits right away.
        subprocess.run(self.scope("init") + ["true"], check=True, capture_output=True)
        subprocess.run(["systemctl", "--user", "set-property", "--runtime", self.slice,
                        f"MemoryMax={self.memory_bytes}", "MemorySwapMax=0",
                        f"CPUQuota={int(self.cpus * 100)}%", "TasksMax=4096"], check=True, capture_output=True)

    def stop(self) -> None:
        subprocess.run(["systemctl", "--user", "kill", "--signal=KILL", self.slice], capture_output=True)
        deadline = time.monotonic() + 10
        while self.pids() and time.monotonic() < deadline:
            time.sleep(0.05)
        subprocess.run(["systemctl", "--user", "stop", self.slice], capture_output=True)
        self.data.stop()

    # -------------------------------------------------------------- commands
    @property
    def cgroup(self) -> Path:
        uid = os.getuid()
        return Path(f"/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service") / self.slice

    def scope(self, label: str) -> list[str]:
        with self.lock:
            self.sequence += 1
            unit = f"{self.slice[:-6]}_{label}_{self.sequence}"
        return ["systemd-run", "--user", "--scope", "--quiet", "--collect", f"--slice={self.slice}", f"--unit={unit}", "--"]

    def pairs(self) -> list[tuple[str, str]]:
        """(host path, path inside the node) of everything the node can see besides its own root."""
        shared, assets = self.shared, self.shared.assets
        pairs = [(p, p) for p in SYSTEM_BINDS]
        pairs += [(str(assets.interpreter_root), str(assets.interpreter_root))]
        if assets.interpreter_home != assets.interpreter_root:
            pairs += [(str(assets.interpreter_root), str(assets.interpreter_home))]
        pairs += [(str(self.tmp), "/tmp"), (str(self.tmp), "/var/tmp"), (str(self.data.mount), "/data"),
                  (str(shared.volumes["app"].mount), "/opt/app"),
                  (str(shared.volumes["train"].mount), "/opt/idd/train"),
                  (str(assets.lock), "/opt/idd/runtime-lock.json"),
                  (str(shared.volumes["corpus"].mount), "/datasets/corpus-v1"),
                  (str(assets.venv), "/opt/infracraftbench/torch-venv"),
                  (str(shared.launcher), WORKER),
                  (str(self.idd), "/run/idd"), (str(self.capture), "/run/idd/capture"),
                  (str(shared.probe), "/run/idd/probe"), (str(self.probe_out), "/run/idd/probe-out")]
        return pairs

    def binds(self) -> list[str]:
        return [item for host, guest in self.pairs() for item in ("-b", f"{host}:{guest}")]

    def environment(self, extra: dict | None = None) -> list[str]:
        values = {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": "/tmp", "LANG": "C.UTF-8", "TMPDIR": "/tmp",
                  "IDD_DATA_DIR": "/data", "IDD_CKPT_ROOT": "/data/ckpt", "IDD_TMP_DIR": "/tmp", **(extra or {})}
        return ["env", "-i", f"PROOT_TMP_DIR={self.root / 'proot-tmp'}", *[f"{k}={v}" for k, v in values.items()]]

    def argv(self, command: list[str], *, label: str, verbose: int, extra_env: dict | None = None,
             cwd: str = "/opt/app") -> list[str]:
        return (self.scope(label) + self.environment(extra_env)
                + [str(self.shared.assets.proot), "-v", str(verbose), "-r", str(self.rootfs), *self.binds(),
                   "-w", cwd, *command])

    def run(self, command: list[str], *, timeout: float, extra_env: dict | None = None, label: str = "cmd",
            stdin: str | None = None) -> dict:
        """A command that ends: its exit code and its own stdout and stderr, nothing from PRoot."""
        started = time.monotonic_ns()
        try:
            done = subprocess.run(self.argv(command, label=label, verbose=-1, extra_env=extra_env), input=stdin,
                                  capture_output=True, text=True, timeout=timeout)
            code, out, err = done.returncode, done.stdout, done.stderr
        except subprocess.TimeoutExpired as error:
            code, out, err = None, (error.stdout or b"").decode(errors="replace") if isinstance(error.stdout, bytes) \
                else (error.stdout or ""), "timed out"
        return {"exit_code": code, "stdout": out, "stderr": err, "started_ns": started, "ended_ns": time.monotonic_ns()}

    def spawn(self, command: list[str], log: Path, *, extra_env: dict | None = None, label: str = "daemon"):
        """A command that leaves daemons behind. PRoot stays as their tracer and reports every process
        it sees start and end on its standard error, which goes to log."""
        stream = open(log, "ab", buffering=0)
        return subprocess.Popen(self.argv(command, label=label, verbose=1, extra_env=extra_env),
                                stdin=subprocess.DEVNULL, stdout=stream, stderr=stream, start_new_session=True)

    # ---------------------------------------------------------- observation
    def pids(self) -> list[int]:
        found = []
        try:
            for path in self.cgroup.rglob("cgroup.procs"):
                found += [int(line) for line in path.read_text().split()]
        except OSError:
            pass
        return sorted(set(found))

    def sut_pids(self) -> list[int]:
        """Processes of the node that are not PRoot itself or the scope helpers."""
        result = []
        for pid in self.pids():
            try:
                name = Path(f"/proc/{pid}/comm").read_text().strip()
            except OSError:
                continue
            if name not in ("proot", "systemd-run", "env"):
                result.append(pid)
        return result

    def resources(self) -> dict:
        def read(name, default="0"):
            try:
                return (self.cgroup / name).read_text().strip()
            except OSError:
                return default
        events = dict(line.split() for line in read("memory.events", "").splitlines() if line)
        quota, period = (read("cpu.max", "max 100000").split() + ["100000"])[:2]
        return {"memory_peak_bytes": int(read("memory.peak")), "memory_oom_kills": int(events.get("oom_kill", 0)),
                "cpu_max_quota": int(quota) if quota != "max" else 10**12, "cpu_max_period": int(period)}

    def cleanup(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)
        shutil.rmtree(self.short, ignore_errors=True)
