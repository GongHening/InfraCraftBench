"""Evaluator-controlled build and local multi-process deployment.

Every SUT process is launched individually through the participant's
`deploy.sh --inventory FILE --process ID` contract, each in its own process
group, so the evaluator itself can SIGKILL, SIGSTOP and SIGCONT it. Submission
code only ever runs in these subprocesses with a scrubbed environment.
"""
from http.client import HTTPException
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request

from common import InfraError, Violation
from ltp import Testee

ANYWHERE = {".git", "target", "__pycache__", ".pytest_cache"}
TOP_LEVEL = {"bin", "lib"}
TOOLCHAINS = ("bash", "cargo", "rustc", "go", "c++", "cc", "python3")
ARTIFACTS = ("bin/latkv", "bin/latmeta", "bin/chunkd", "bin/lattice-ctestee", "lib/liblattice.so")
PARAMS = {"lease_ms": 10000, "lease_grace_ms": 5000, "chunk_size": 4194304, "replication": 3, "shards": 4,
          "deadline_ms": 10000}
READY_WATCHDOG_S = 180.0


def source_digest(root):
    """SHA-256 over the clean source tree; rejects symlinks and special files."""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if ignored(relative.parts):
            continue
        if path.is_symlink():
            raise ValueError("submission contains a symlink: " + relative.as_posix())
        if path.is_dir():
            continue
        if not path.is_file():
            raise ValueError("submission contains a special file: " + relative.as_posix())
        name = relative.as_posix().encode()
        digest.update(len(name).to_bytes(8, "big") + name)
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def child_environment(work, src):
    env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOROOT")
           if key in os.environ}
    home = work / "home"
    tmp = work / "tmp"
    home.mkdir(parents=True, exist_ok=True)
    tmp.mkdir(parents=True, exist_ok=True)
    env.update({"HOME": str(home), "TMPDIR": str(tmp), "GOPROXY": "off", "GOSUMDB": "off", "GOFLAGS": "-mod=mod",
                "CARGO_NET_OFFLINE": "true", "GOCACHE": str(work / "go-cache"),
                "LATTICE_LIB": str(src / "lib" / "liblattice.so")})
    return env


def check_entrypoint(root, command):
    """A missing or non-executable submitted command is a contract failure."""
    path = Path(root) / command
    if not path.is_file() or not os.access(path, os.X_OK):
        raise Violation(f"missing or non-executable entrypoint: {command}")


def run(argv, cwd, env, log_path, timeout):
    """Run a submitted command in its own process group; report an expired watchdog as missing evidence."""
    if "/" in argv[0]:
        check_entrypoint(cwd, argv[0])
    with open(log_path, "ab") as log:
        proc = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=log,
                                stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
            raise InfraError(f"{argv[0]} watchdog expired before collecting its exit status") from None


def ignored(parts):
    """Build products and caches never enter the digest or the clean copy."""
    return any(part in ANYWHERE for part in parts) or (len(parts) > 1 and parts[0] in TOP_LEVEL)


def stage_source(source, destination):
    """Copy a submission with its internal links resolved; ValueError names the first entry SCORING.md rules out."""
    root = source.resolve()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if ignored(relative.parts):
            continue
        if path.is_symlink():
            if not path.exists():
                raise ValueError(f"dangling symbolic link {relative}")
            if root not in path.resolve().parents:
                raise ValueError(f"symbolic link {relative} leaves the tree")
        elif not path.is_dir() and not path.is_file():
            raise ValueError(f"special file {relative}")
    copy_clean(root, destination)


def copy_clean(source, destination):
    def skip(directory, names):
        top = Path(directory).resolve() == source.resolve()
        return {n for n in names if n in ANYWHERE or (top and n in TOP_LEVEL)}

    shutil.copytree(source, destination, symlinks=False, ignore=skip)


def free_ports(count):
    """Free loopback ports below the ephemeral range, so that no client socket holds one when a process restarts."""
    ports = []
    for port in random.sample(range(10000, 32000), 4000):
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
            except OSError:
                continue
        ports.append(port)
        if len(ports) == count:
            return ports
    raise InfraError("cannot allocate loopback ports")


def make_inventory(work, cluster_id):
    ports = iter(free_ports(40))
    procs = []
    for shard in range(4):
        for replica in range(3):
            procs.append({"id": f"kv-{shard}-{replica}", "role": "kv", "host": "127.0.0.1", "port": next(ports),
                          "http_port": next(ports), "data_dir": str(work / "kv" / f"{shard}-{replica}"),
                          "shard": shard, "replica": replica})
    for n in range(1, 4):
        procs.append({"id": f"meta-{n}", "role": "meta", "host": "127.0.0.1", "port": next(ports),
                      "http_port": next(ports), "data_dir": str(work / "meta" / str(n))})
    for n in range(1, 5):
        procs.append({"id": f"chunk-{n}", "role": "chunk", "host": "127.0.0.1", "port": next(ports),
                      "http_port": next(ports), "volume": str(work / "volumes" / f"chunk-{n}")})
    procs.append({"id": "gc-1", "role": "gc", "host": "127.0.0.1", "http_port": next(ports),
                  "data_dir": str(work / "gc")})
    return {"schema": "lattice-inventory-v1", "cluster_id": cluster_id, "params": dict(PARAMS), "processes": procs}


class Cluster:
    """One fresh 20-process deployment on loopback."""

    def __init__(self, src, work, env, cluster_id):
        self.src = src
        self.work = work
        self.env = env
        self.logs = work / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.inventory = make_inventory(work, cluster_id)
        self.inventory_path = work / "inventory.json"
        self.inventory_path.write_text(json.dumps(self.inventory, indent=2) + "\n")
        self.by_id = {p["id"]: p for p in self.inventory["processes"]}
        self.procs = {}
        self.testees = []
        self.events = []
        self.counter = 0

    @classmethod
    def observer(cls, processes):
        """Only the HTTP side of a deployment that somebody else started."""
        cluster = cls.__new__(cls)
        cluster.by_id = {p["id"]: p for p in processes}
        return cluster

    # ---- process control ----

    def launch(self, pid):
        check_entrypoint(self.src, "./deploy.sh")
        log = open(self.logs / f"{pid}.log", "ab")
        try:
            self.procs[pid] = subprocess.Popen(
                ["./deploy.sh", "--inventory", str(self.inventory_path), "--process", pid],
                cwd=self.src, env=self.env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True)
        finally:
            log.close()
        self.events.append({"t": time.monotonic(), "action": "launch", "process": pid})

    def ids(self, role=None):
        return [p["id"] for p in self.inventory["processes"] if role is None or p["role"] == role]

    def http(self, pid, path, timeout=2.0):
        proc = self.by_id[pid]
        url = f"http://{proc['host']}:{proc['http_port']}{path}"
        try:
            with urllib.request.urlopen(url, timeout=timeout) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()
        except HTTPException as exc:
            raise OSError(f"{pid} broke HTTP on {path}: {exc!r}") from exc

    def ready(self, pid):
        try:
            status, body = self.http(pid, "/healthz", timeout=1.0)
            return status == 200 and json.loads(body).get("ready") is True
        except (OSError, ValueError, AttributeError):
            return False

    def wait_ready(self, ids, deadline):
        waiting = list(ids)
        while waiting and time.monotonic() < deadline:
            waiting = [pid for pid in waiting if not self.ready(pid)]
            if waiting:
                time.sleep(0.2)
        return waiting

    def require_ready(self, ids):
        missing = self.wait_ready(ids, time.monotonic() + READY_WATCHDOG_S)
        if missing:
            exited = [pid for pid in missing if self.procs[pid].poll() is not None]
            if exited:
                raise Violation(f"processes exited before becoming ready: {exited}")
            raise InfraError(f"readiness observation watchdog expired: {missing}")

    def start(self):
        started = time.monotonic()
        for role in ("kv", "meta", "chunk", "gc"):
            for pid in self.ids(role):
                self.launch(pid)
        self.require_ready(self.ids())
        return time.monotonic() - started

    def signal(self, pid, sig):
        proc = self.procs.get(pid)
        if proc is None:
            return
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            pass

    def kill(self, pid):
        self.signal(pid, signal.SIGCONT)
        self.signal(pid, signal.SIGKILL)
        proc = self.procs.get(pid)
        if proc is not None:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired as exc:
                raise InfraError(f"{pid} survived SIGKILL") from exc
        self.events.append({"t": time.monotonic(), "action": "SIGKILL", "process": pid})

    def pause(self, pid):
        self.signal(pid, signal.SIGSTOP)
        self.events.append({"t": time.monotonic(), "action": "SIGSTOP", "process": pid})

    def resume(self, pid):
        self.signal(pid, signal.SIGCONT)
        self.events.append({"t": time.monotonic(), "action": "SIGCONT", "process": pid})

    def restart(self, pid, wait=True):
        if self.alive(pid):
            self.kill(pid)
        self.launch(pid)
        if wait:
            self.require_ready([pid])

    def recover(self):
        """Undo what a failed check left behind, so that the next check starts with 20 running processes."""
        for testee in self.testees:
            testee.kill()
        for pid in self.ids():
            self.resume(pid)
            if not self.alive(pid):
                self.launch(pid)
        self.wait_ready(self.ids(), time.monotonic() + 60)

    def alive(self, pid):
        proc = self.procs.get(pid)
        return proc is not None and proc.poll() is None

    def all_alive(self):
        return [pid for pid in self.ids() if not self.alive(pid)]

    def stop_all(self, timeout=15.0):
        """SIGTERM every process; returns the ids that had to be SIGKILLed."""
        for pid in self.ids():
            self.signal(pid, signal.SIGCONT)
            self.signal(pid, signal.SIGTERM)
        deadline = time.monotonic() + timeout
        stubborn = []
        for pid in self.ids():
            proc = self.procs.get(pid)
            if proc is None:
                continue
            try:
                proc.wait(timeout=max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                stubborn.append(pid)
                self.kill(pid)
        return stubborn

    def kv_leader(self, shard):
        """The replica claiming leadership with the highest term (only used to aim faults)."""
        best = None
        for replica in range(3):
            pid = f"kv-{shard}-{replica}"
            try:
                status, body = self.http(pid, "/status", timeout=1.0)
                info = json.loads(body) if status == 200 else {}
            except (OSError, ValueError):
                continue
            if isinstance(info, dict) and info.get("role") == "leader":
                term = info.get("term") if isinstance(info.get("term"), int) else -1
                if best is None or term > best[0]:
                    best = (term, pid)
        return best[1] if best else f"kv-{shard}-0"

    # ---- clients ----

    def spec(self, client, rotate=0, exclude=()):
        metas = [f"{p['host']}:{p['port']}" for p in self.inventory["processes"]
                 if p["role"] == "meta" and p["id"] not in exclude]
        rotate %= max(1, len(metas))
        metas = metas[rotate:] + metas[:rotate]
        chunks = ",".join(f"{p['id']}@{p['host']}:{p['port']}" for p in self.inventory["processes"] if p["role"] == "chunk")
        return f"meta={','.join(metas)};chunk={chunks};client={client};deadline_ms=10000;lease_ms=10000"

    def testee(self, kind="c", name=None, rotate=None):
        self.counter += 1
        name = name or f"{kind}{self.counter}"
        rotate = self.counter if rotate is None else rotate
        if kind == "c":
            argv = [str(self.src / "bin" / "lattice-ctestee"), "--spec", self.spec(name, rotate)]
        else:
            argv = ["./tools/testee-py", "--spec", self.spec(name, rotate)]
        check_entrypoint(self.src, argv[0])
        testee = Testee(argv, self.src, self.env, name, self.logs / f"testee-{name}.log")
        self.testees.append(testee)
        return testee

    # ---- evaluator-side observation ----

    def volumes(self):
        return {p["id"]: Path(p["volume"]) for p in self.inventory["processes"] if p["role"] == "chunk"}

    def kv_dir_bytes(self):
        out = {}
        for p in self.inventory["processes"]:
            if p["role"] != "kv":
                continue
            total = 0
            for path in Path(p["data_dir"]).rglob("*"):
                if path.is_file() and not path.is_symlink():
                    total += path.stat().st_size
            out[p["id"]] = total
        return out

    def scrape(self, pid):
        status, body = self.http(pid, "/metrics", timeout=5.0)
        if status != 200:
            raise Violation(f"{pid} /metrics returned HTTP {status}")
        return body.decode("utf-8", "replace")

    def teardown(self):
        for testee in self.testees:
            try:
                testee.kill()
            except Exception:  # noqa: BLE001 - cleanup must continue
                pass
        for pid in list(self.procs):
            self.signal(pid, signal.SIGCONT)
            self.signal(pid, signal.SIGKILL)
        for proc in self.procs.values():
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass


class SeedRun:
    """State shared by the checks of one (scenario, seed) deployment."""

    def __init__(self, src, work, env, scenario, seed):
        self.src = src
        self.work = work
        self.env = env
        self.scenario = scenario
        self.seed = seed
        self.rng = random.Random(f"s8:{scenario}:{seed}")
        self.notes = {}
        self.cluster = None

    def start(self):
        self.work.mkdir(parents=True, exist_ok=True)
        self.cluster = Cluster(self.src, self.work, self.env, f"s8-{self.scenario}-{self.seed}")
        self.notes["ready_s"] = self.cluster.start()
        return self.notes["ready_s"]

    def rng_for(self, label):
        return random.Random(f"s8:{self.scenario}:{self.seed}:{label}")

    def teardown(self, keep_volumes=False):
        if self.cluster is not None:
            self.cluster.teardown()
            (self.work / "events.json").write_text(json.dumps(self.cluster.events, indent=1) + "\n")
            if not keep_volumes:
                shutil.rmtree(self.work / "volumes", ignore_errors=True)
