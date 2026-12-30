"""Local evaluator topology: inventory, proxies, deployment control, observers.

Submitted programs run only in child processes started through the submission's
own deploy.sh/stop.sh with a scrubbed environment; this module never imports them.
"""
import hashlib
import http.client
import json
import os
import queue
import re
import secrets
import signal
import socket
import stat
import struct
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

from common import Clock, Missing, MODEL_LOCAL, WATCHDOG_S, Violation
from proxies import Faults, Proxy, Webhook

HERE = os.path.dirname(os.path.abspath(__file__))
HEX64 = re.compile(r"^[0-9a-f]{64}$")


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def call(method, url, body=None, headers=None, timeout=10):
    """Return status, bytes and headers. A watchdog timeout leaves required evidence missing."""
    data, merged = body, dict(headers or {})
    if isinstance(body, (dict, list)):
        data = json.dumps(body).encode()
        merged.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=data, method=method, headers=merged)
    try:
        try:
            response = urllib.request.urlopen(request, timeout=timeout)
        except urllib.error.HTTPError as error:
            response = error  # Read a real HTTP rejection under the same body watchdog.
        with response:
            return response.status, response.read(), dict(response.headers or {})
    except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
        if isinstance(error, TimeoutError) or isinstance(getattr(error, "reason", None), TimeoutError):
            raise Missing(f"{method} {url}: HTTP observation timed out") from error
        return 0, str(error).encode(), {}


def sample_get(url, timeout):
    """A periodic sampler can skip a timed-out observation and poll again."""
    try:
        return call("GET", url, timeout=timeout)
    except Missing as error:
        return None, str(error).encode(), {}


def as_json(raw):
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return None


def as_object(raw):
    """The JSON object in a body, or an empty one when the body holds anything else."""
    value = as_json(raw)
    return value if isinstance(value, dict) else {}


def run(argv, cwd, env, log_path, timeout):
    """Runs a submission entrypoint in its own process group; returns (rc, seconds)."""
    started = time.monotonic()
    with open(log_path, "ab") as log:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=log,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            rc = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            rc = None  # Separate watchdog expiry from an actual nonzero exit.
    return rc, time.monotonic() - started


def tree_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                info = os.lstat(os.path.join(root, name))
            except OSError:
                continue
            if not os.path.islink(os.path.join(root, name)):
                total += info.st_size
    return total


class Cluster:
    def __init__(self, build, work, env, seed, nodes=4, capacity=None, egress_cap=8_000_000):
        self.build, self.work, self.env, self.seed = build, work, env, seed
        self.clock = Clock()
        self.ids = ["n{:02d}".format(i + 1) for i in range(nodes)]
        os.makedirs(work, exist_ok=True)
        self.state_dir = os.path.join(work, "state")
        self.logs = os.path.join(work, "logs")
        os.makedirs(self.logs, exist_ok=True)
        self.token = secrets.token_hex(24)
        self.token_file = os.path.join(work, "admin.token")
        with open(self.token_file, "w", encoding="utf-8") as handle:
            handle.write(self.token + "\n")
        os.chmod(self.token_file, 0o600)
        self.origin_port, self.controller_port = free_port(), free_port()
        self.listen = {n: free_port() for n in self.ids}
        self.peer = {n: free_port() for n in self.ids}
        self.faults = Faults(seed)
        self.egress = Proxy("egress", self.clock, {"origin": ("127.0.0.1", self.origin_port)}, self.faults)
        self.fabric = Proxy("fabric", self.clock, {n: ("127.0.0.1", self.peer[n]) for n in self.ids}, self.faults)
        self.egress_ports = {n: self.egress.listen(n) for n in self.ids}
        self.fabric_ports = {n: self.fabric.listen(n) for n in self.ids}
        self.probe_port = self.fabric.listen("evaluator")
        self.webhook = Webhook(self.clock)
        self.cache = {n: os.path.join(work, "cache", n) for n in self.ids}
        self.capacity = {n: (capacity or {}).get(n, 2 * 1024 ** 3) for n in self.ids}
        nodes_doc = []
        for n in self.ids:
            os.makedirs(self.cache[n], exist_ok=True)
            nodes_doc.append({
                "id": n, "listen": "127.0.0.1:{}".format(self.listen[n]),
                "peer_listen": "127.0.0.1:{}".format(self.peer[n]), "cache_dir": self.cache[n],
                "capacity_bytes": self.capacity[n],
                "origin_url": "http://127.0.0.1:{}".format(self.egress_ports[n]),
                "controller_url": "http://127.0.0.1:{}".format(self.controller_port),
                "peers": {m: "http://127.0.0.1:{}/{}".format(self.fabric_ports[n], m) for m in self.ids if m != n}})
        for directory in ("origin", "controller"):
            os.makedirs(os.path.join(work, directory), exist_ok=True)
        self.cluster_id = "s9-{}-{}".format(seed, secrets.token_hex(3))
        self.egress_cap = egress_cap
        self.inventory = {
            "schema": "bramble-inventory-v1", "cluster_id": self.cluster_id, "admin_token_file": self.token_file,
            "origin": {"id": "origin", "listen": "127.0.0.1:{}".format(self.origin_port),
                       "data_dir": os.path.join(work, "origin"), "egress_bytes_per_second": egress_cap},
            "controller": {"id": "controller", "listen": "127.0.0.1:{}".format(self.controller_port),
                           "state_dir": os.path.join(work, "controller"),
                           "origin_url": "http://127.0.0.1:{}".format(self.origin_port),
                           "event_webhook": "http://127.0.0.1:{}/events".format(self.webhook.port)},
            "nodes": nodes_doc}
        self.inventory_path = os.path.join(work, "inventory.json")
        with open(self.inventory_path, "w", encoding="utf-8") as handle:
            json.dump(self.inventory, handle, indent=2)
        self.extra = {}      # component -> Popen of evaluator-initiated restarts
        self.deployed = False
        self.stopped = False

    # -- addresses ---------------------------------------------------------
    @property
    def origin(self):
        return "http://127.0.0.1:{}".format(self.origin_port)

    @property
    def controller(self):
        return "http://127.0.0.1:{}".format(self.controller_port)

    def node(self, n):
        return "http://127.0.0.1:{}".format(self.listen[n])

    def probe(self, dst):
        return "http://127.0.0.1:{}/{}".format(self.probe_port, dst)

    def admin(self):
        return {"X-Bramble-Admin-Token": self.token}

    # -- lifecycle ---------------------------------------------------------
    def deploy(self):
        rc, seconds = run(["bash", "deploy.sh", "--local", "--inventory", self.inventory_path,
                           "--state-dir", self.state_dir], self.build, self.env,
                          os.path.join(self.logs, "deploy.log"), WATCHDOG_S)
        self.deployed = rc == 0
        result = {"rc": rc, "seconds": seconds, "pids": {}, "ready": {}, "endpoints": None}
        try:
            with open(os.path.join(self.state_dir, "endpoints.json"), encoding="utf-8") as handle:
                result["endpoints"] = json.load(handle)
        except (OSError, ValueError):
            pass
        for ident in ["origin", "controller", *self.ids]:
            result["pids"][ident] = self.pid(ident)
        for ident, url in [("origin", self.origin), ("controller", self.controller)] + [(n, self.node(n)) for n in self.ids]:
            for _ in range(3):
                status, raw, _ = sample_get(url + "/healthz", timeout=3)
                if status is not None:
                    break
            # A different endpoint may still provide evidence of a real failure.
            result["ready"][ident] = None if status is None else status == 200 and as_object(raw).get("ready") is True
        return result

    def pid(self, ident):
        try:
            with open(os.path.join(self.state_dir, "pids", ident + ".pid"), encoding="utf-8") as handle:
                return int(handle.read().strip())
        except (OSError, ValueError):
            return None

    def listening(self, port):
        with socket.socket() as probe:
            probe.settimeout(0.3)
            return probe.connect_ex(("127.0.0.1", port)) == 0

    def component(self, ident):
        """Port, base URL and deploy.sh arguments of the controller or of a node."""
        if ident == "controller":
            return self.controller_port, self.controller, ["--role", "controller"]
        return self.listen[ident], self.node(ident), ["--role", "node", "--node", ident]

    def kill(self, ident):
        """SIGKILL the component's process named by the pid file (or our restart)."""
        port, _, _ = self.component(ident)
        restarted = self.extra.pop(ident, None)
        pid = restarted.pid if restarted is not None else self.pid(ident)
        t = self.clock.now()
        if pid is None:
            return {"t": t, "pid": None, "listener_down": False}
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        if restarted is not None:
            restarted.wait(timeout=10)
        deadline = time.monotonic() + 5
        down = False
        while time.monotonic() < deadline:
            if not self.listening(port):
                down = True
                break
            time.sleep(0.05)
        return {"t": t, "pid": pid, "listener_down": down}

    def start(self, ident):
        _, url, role = self.component(ident)
        log = open(os.path.join(self.logs, "restart-{}.log".format(ident)), "ab")
        process = subprocess.Popen(["bash", "deploy.sh", "--inventory", self.inventory_path, *role],
                                   cwd=self.build, env=self.env, stdin=subprocess.DEVNULL,
                                   stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        log.close()
        self.extra[ident] = process
        launched = self.clock.now()
        deadline = time.monotonic() + WATCHDOG_S
        while time.monotonic() < deadline:
            status, raw, _ = sample_get(url + "/healthz", timeout=1)
            if status == 200 and as_object(raw).get("ready") is True:
                return {"t_launch": launched, "t_ready": self.clock.now()}
            if process.poll() is not None:
                return {"t_launch": launched, "t_ready": None, "exit": process.returncode}
            time.sleep(0.1)
        raise Violation(f"{ident}: not ready within {WATCHDOG_S} s after its restart")

    def terminate(self, ident):
        """SIGTERM the role-mode process of our own restart, and time its exit."""
        process = self.extra.pop(ident)
        t = time.monotonic()
        os.kill(process.pid, signal.SIGTERM)
        try:
            rc = process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            rc = None
        return {"rc": rc, "seconds": time.monotonic() - t}

    def stop(self):
        if self.stopped:
            return {"rc": None}
        self.stopped = True
        rc, seconds = run(["bash", "stop.sh", "--state-dir", self.state_dir], self.build, self.env,
                          os.path.join(self.logs, "stop.log"), 40)
        for process in self.extra.values():
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                    process.wait(timeout=10)
                except (ProcessLookupError, subprocess.TimeoutExpired):
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
        ports = [self.origin_port, self.controller_port, *self.listen.values(), *self.peer.values()]
        leftover = [p for p in ports if self.listening(p)]
        return {"rc": rc, "seconds": seconds, "leftover_ports": leftover}

    def close(self):
        result = self.stop() if self.deployed else {"rc": None}
        for ident in ["origin", "controller", *self.ids]:
            pid = self.pid(ident)
            if pid:
                for kill in (lambda: os.killpg(pid, signal.SIGKILL), lambda: os.kill(pid, signal.SIGKILL)):
                    try:
                        kill()
                        break
                    except (ProcessLookupError, PermissionError):
                        continue
        self.egress.close()
        self.fabric.close()
        self.webhook.close()
        return result

    # -- origin admin --------------------------------------------------------
    def upload(self, release, version=None):
        version = version or release.version
        for name, data in sorted(release.files.items()):
            status, raw, _ = call("PUT", "{}/v1/models/{}/versions/{}/files/{}".format(self.origin, release.model, version, name),
                                  data, self.admin(), timeout=60)
            if status != 201:
                return {"stage": "upload", "file": name, "status": status, "body": raw[:300].decode("utf-8", "replace")}
        status, raw, _ = call("POST", "{}/v1/models/{}/versions/{}/seal".format(self.origin, release.model, version),
                              b"", self.admin(), timeout=60)
        return {"stage": "seal", "status": status, "body": as_json(raw)}

    def evidence(self):
        egress, egress_bins = self.egress.recorder.snapshot()
        fabric, fabric_bins = self.fabric.recorder.snapshot()
        return {"egress": egress, "egress_bins": egress_bins, "fabric": fabric, "fabric_bins": fabric_bins,
                "webhook": self.webhook.snapshot()}


class Engine:
    """Client of engine_host.py running in its own process."""

    def __init__(self, cluster, python=None):
        env = dict(cluster.env)
        env["BRAMBLE_NATIVE_LIB"] = os.path.join(cluster.build, "lib", "libbramble_native.so")
        env["PYTHONDONTWRITEBYTECODE"] = "1"
        self.process = subprocess.Popen([python or sys.executable, "-I", "-B", os.path.join(HERE, "engine_host.py"),
                                         "--loader-path", os.path.join(cluster.build, "loader")],
                                        cwd=cluster.work, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=open(os.path.join(cluster.logs, "engine-host.log"), "ab"),
                                        start_new_session=True)
        self.frames = queue.Queue()
        threading.Thread(target=self._reader, daemon=True).start()
        self.hello = self._next(30)

    def _reader(self):
        stream = self.process.stdout
        try:
            while True:
                head = stream.read(4)
                if len(head) < 4:
                    break
                header = json.loads(stream.read(struct.unpack(">I", head)[0]))
                remaining = header.get("payload", 0)
                if remaining:
                    digest = hashlib.sha256()
                    received = 0
                    while remaining:
                        block = stream.read(min(remaining, 1 << 20))
                        if not block:
                            break
                        digest.update(block)
                        received += len(block)
                        remaining -= len(block)
                    header["sha256"], header["received"] = digest.hexdigest(), received
                self.frames.put(header)
        except (OSError, ValueError, struct.error):
            pass
        self.frames.put(None)

    def _next(self, timeout):
        try:
            frame = self.frames.get(timeout=timeout)
        except queue.Empty:
            # A late answer would be read as the reply to the next command.
            self.kill()
            return {"ok": False, "error_type": "timeout", "code": None,
                    "message": "engine host did not answer within {} s".format(timeout)}
        if frame is None:
            return {"ok": False, "error_type": "engine-host-exited", "code": None,
                    "message": "engine host exited (rc={})".format(self.process.poll())}
        return frame

    def send(self, command, timeout=120):
        try:
            self.process.stdin.write((json.dumps(command) + "\n").encode())
            self.process.stdin.flush()
        except (BrokenPipeError, OSError):
            return {"ok": False, "error_type": "engine-host-exited", "code": None, "message": "stdin closed"}
        return self._next(timeout)

    def open(self, daemon, model, version=None, expected_root=None, handle="h", active=False, lease_ttl_ms=30000):
        return self.send({"cmd": "open", "daemon": daemon, "model": model, "version": version,
                          "expected_root": expected_root, "handle": handle, "active": active,
                          "lease_ttl_ms": lease_ttl_ms}, timeout=180)

    def stream(self, handle="h", timeout=300):
        files = {}
        while True:
            frame = self.send({"cmd": "stream", "handle": handle}, timeout) if not files else self._next(timeout)
            if not frame.get("ok"):
                return {"ok": False, "error": frame, "files": files}
            if frame.get("done"):
                return {"ok": True, "files": files}
            files[frame["file"]] = {"length": frame["length"], "sha256": frame.get("sha256"),
                                    "received": frame.get("received", 0)}

    def close_release(self, handle="h"):
        return self.send({"cmd": "close", "handle": handle}, 60)

    def kill(self):
        try:
            os.killpg(self.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.process.wait()

    def quit(self):
        if self.process.poll() is None:
            self.send({"cmd": "quit"}, 30)
            try:
                self.process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.kill()


class Observer(threading.Thread):
    """Samples controller status, active roots, release states, cache usage and
    published directories. Directory contents are verified against the oracle."""

    def __init__(self, cluster, oracles, interval=0.25, track_capacity=()):
        super().__init__(daemon=True)
        self.cluster, self.oracles, self.interval = cluster, oracles, interval
        self.track_capacity = set(track_capacity)
        self.rollout = None
        self.release_roots = {}          # node -> set(root) to poll via GET /v1/releases/{root}
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.controller = []
        self.active = []
        self.releases = []
        self.usage = []
        self.dirs = {n: {} for n in cluster.ids}
        self.foreign = []
        self.verify_queue = queue.Queue()
        threading.Thread(target=self._verifier, daemon=True).start()
        threading.Thread(target=self._dir_loop, daemon=True).start()

    def finish(self):
        self.stop_event.set()
        self.join(timeout=5)
        self.verify_queue.join()

    def run(self):
        c = self.cluster
        while not self.stop_event.is_set():
            t = c.clock.now()
            # The driver may switch rollouts during this GET. Label the
            # response with the ID used in the request, even if the body lies.
            rollout = self.rollout
            if rollout:
                status, raw, _ = sample_get("{}/v1/rollouts/{}".format(c.controller, rollout), timeout=2)
                with self.lock:
                    self.controller.append({"t": t, "t_done": c.clock.now(), "rollout": rollout,
                                            "status": status, "body": as_object(raw)})
            for n in c.ids:
                status, raw, _ = sample_get("{}/v1/models/{}/active".format(c.node(n), MODEL_LOCAL), timeout=2)
                body = as_object(raw) if status == 200 else {}
                if status is not None:
                    with self.lock:
                        self.active.append({"t": t, "node": n, "status": status,
                                            "root": body.get("root"), "previous_root": body.get("previous_root")})
                for root in sorted(self.release_roots.get(n, ())):
                    status, raw, _ = sample_get("{}/v1/releases/{}".format(c.node(n), root), timeout=2)
                    body = as_object(raw) if status == 200 else None
                    with self.lock:
                        self.releases.append({"t": t, "node": n, "root": root, "status": status, "body": body})
                if n in self.track_capacity:
                    with self.lock:
                        self.usage.append({"t": t, "node": n, "bytes": tree_bytes(c.cache[n])})
            self.stop_event.wait(self.interval)

    def _dir_loop(self):
        c = self.cluster
        last_stat = 0.0
        while not self.stop_event.is_set():
            t = c.clock.now()
            for n in c.ids:
                base = os.path.join(c.cache[n], "releases")
                try:
                    names = set(os.listdir(base))
                except OSError:
                    names = set()
                with self.lock:
                    known = self.dirs[n]
                    for name in names:
                        if name not in known:
                            known[name] = {"first_t": t, "verified": None, "detail": None, "gone_t": None,
                                           "changes": [], "stats": None}
                            if not HEX64.match(name):
                                self.foreign.append({"t": t, "node": n, "name": name})
                            self.verify_queue.put((n, name))
                    for name, entry in known.items():
                        if name not in names and entry["gone_t"] is None:
                            entry["gone_t"] = t
            if t - last_stat >= 0.5:
                last_stat = t
                self._restat(t)
            self.stop_event.wait(0.05)

    def _stats(self, path):
        stats = {}
        for name in sorted(os.listdir(path)):
            info = os.lstat(os.path.join(path, name))
            stats[name] = [info.st_ino, info.st_size, info.st_mtime_ns, not stat.S_ISREG(info.st_mode)]
        return stats

    def _restat(self, t):
        c = self.cluster
        with self.lock:
            targets = [(n, name, entry) for n in c.ids for name, entry in self.dirs[n].items()
                       if entry["stats"] is not None and entry["gone_t"] is None]
        for n, name, entry in targets:
            try:
                now = self._stats(os.path.join(c.cache[n], "releases", name))
            except OSError:
                continue
            if now != entry["stats"]:
                with self.lock:
                    entry["changes"].append({"t": t, "before": entry["stats"], "after": now})
                    entry["stats"] = now

    def _verifier(self):
        c = self.cluster
        while True:
            n, name = self.verify_queue.get()
            try:
                path = os.path.join(c.cache[n], "releases", name)
                verdict, detail, stats = self._verify(path, name)
                with self.lock:
                    entry = self.dirs[n][name]
                    entry.update(verified=verdict, detail=detail, stats=stats, t_verified=c.clock.now())
            except Exception as exc:  # noqa: BLE001 - recorded as an evaluator-side unknown
                with self.lock:
                    self.dirs[n][name].update(verified=None, detail="verifier error: {}".format(exc))
            finally:
                self.verify_queue.task_done()

    def _verify(self, path, name):
        release = self.oracles.get(name)
        try:
            stats = self._stats(path)
        except OSError as exc:
            return None, "vanished before verification: {}".format(exc), None
        if release is None:
            return False, "directory for unknown root", stats
        expected = {"MANIFEST.json", *release.files}
        if set(stats) != expected:
            return False, "entries {} != {}".format(sorted(stats), sorted(expected)), stats
        if any(v[3] for v in stats.values()):
            return False, "entry that is not a regular file in published directory", stats
        try:
            with open(os.path.join(path, "MANIFEST.json"), "rb") as handle:
                if handle.read() != release.v2_bytes:
                    return False, "MANIFEST.json differs from canonical v2 bytes", stats
            for file_name, data in release.files.items():
                digest = hashlib.sha256()
                with open(os.path.join(path, file_name), "rb") as handle:
                    for block in iter(lambda: handle.read(1 << 20), b""):
                        digest.update(block)
                if digest.hexdigest() != hashlib.sha256(data).hexdigest():
                    return False, "content of {} differs".format(file_name), stats
        except OSError as exc:
            return None, "vanished during verification: {}".format(exc), stats
        return True, "exact", stats

    def snapshot(self):
        with self.lock:
            return {"controller": list(self.controller), "active": list(self.active),
                    "daemon_releases": list(self.releases), "usage": list(self.usage),
                    "dirs": json.loads(json.dumps(self.dirs)), "foreign": list(self.foreign)}
