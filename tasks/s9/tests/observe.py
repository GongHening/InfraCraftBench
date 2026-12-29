"""Evaluator-side file watches, HTTP sampling and loader byte hashes."""
from concurrent.futures import ThreadPoolExecutor
import ctypes
import errno
import os
import queue
import stat
import struct
import subprocess
import json
import threading
import time

from cluster import Engine, as_object, sample_get
from roles import DOCKER, IMAGE, LABEL, RUN, UID, bind, docker

MODEL = "sim-70b"
CREATE = 0x100
MOVED_TO = 0x80
MOVED_FROM = 0x40
DELETE = 0x200
MODIFY = 0x2
ISDIR = 0x40000000
LOST = 0x4000
WATCHES = CREATE | MOVED_TO | MOVED_FROM | DELETE | MODIFY


class Publication(threading.Thread):
    def __init__(self, roles, release, initial):
        super().__init__(daemon=True)
        self.roles, self.release, self.initial = roles, release, initial
        self.clock = roles.clock
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.agent_checks, self.states, self.active_samples, self.events = [], [], [], []
        self.published, self.active = {}, {}
        self.failed = None      # the observer itself broke off
        self.events_lost = None  # only its record of directory changes has a gap
        self.watches = {}
        self.unwatched = {role: roles.hostpaths[role] / "releases" for role in initial}
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.fd = self.libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1")
        self.watch_all()

    def watch_all(self):
        """Watch every releases/ directory. A daemon may create its own late."""
        for role, path in list(self.unwatched.items()):
            if self.watch(role, path):
                del self.unwatched[role]

    def watch(self, role, path):
        watch = self.libc.inotify_add_watch(self.fd, os.fsencode(path), WATCHES)
        if watch >= 0:
            self.watches[watch] = role, path
            return True
        error = ctypes.get_errno()
        if error not in (errno.ENOENT, errno.ENOTDIR):  # not created yet, or renamed away again
            self.events_lost = self.events_lost or f"inotify_add_watch {path}: {os.strerror(error)}"
        return False

    def fs_events(self):
        while True:
            try:
                raw = os.read(self.fd, 65536)
            except BlockingIOError:
                return
            pos = 0
            while pos < len(raw):
                watch, mask, _, size = struct.unpack_from("iIII", raw, pos)
                pos += 16
                name = os.fsdecode(raw[pos:pos+size].split(b"\0")[0])
                pos += size
                if mask & LOST:
                    self.events_lost = self.events_lost or "inotify queue overflow"
                    continue
                if watch not in self.watches or not name:
                    continue
                role, base = self.watches[watch]
                path = base / name
                root = base.name if base.name != "releases" else name
                if base.name == "releases" and mask & ISDIR and mask & (CREATE | MOVED_TO) and not path.is_symlink() and path.is_dir():
                    self.watch(role, path)
                changes = ((CREATE, "create"), (MOVED_TO, "rename_in"), (MOVED_FROM, "rename_out"),
                           (MODIFY, "write"), (DELETE, "remove_dir" if mask & ISDIR else "unlink"))
                for flag, op in changes:
                    if mask & flag:
                        self.events.append(dict(t=self.clock.now(), node=role, root=root, op=op, path=str(path.relative_to(self.roles.hostpaths[role]))))

    def verify(self, node, first_seen, identity):
        import hashlib
        root = self.release.root
        path = self.roles.hostpaths[node] / "releases" / root
        start = self.clock.now()
        detail = "bytes and canonical manifest match"
        verified = False
        try:
            expected = {entry["name"]: entry for entry in self.release.manifest["files"]}
            dirfd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                opened = os.fstat(dirfd)
                if (opened.st_dev, opened.st_ino) != identity:
                    raise ValueError("published directory changed identity before hashing")
                actual = set(os.listdir(dirfd))
                if actual != set(expected) | {"MANIFEST.json"}:
                    raise ValueError(f"release entries differ: {actual}")

                def file(name, size):
                    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dirfd)
                    info = os.fstat(fd)
                    if not stat.S_ISREG(info.st_mode) or info.st_size != size:
                        os.close(fd)
                        raise ValueError(f"invalid type or length: {name}")
                    return os.fdopen(fd, "rb")

                with file("MANIFEST.json", len(self.release.v2_bytes)) as manifest:
                    if manifest.read() != self.release.v2_bytes:
                        raise ValueError("manifest differs")
                for name, info in expected.items():
                    with file(name, info["bytes"]) as stream:
                        digest = hashlib.sha256()
                        for block in iter(lambda: stream.read(1024**2), b""):
                            digest.update(block)
                        if digest.hexdigest() != info["sha256"]:
                            raise ValueError(f"content hash differs: {name}")
            finally:
                os.close(dirfd)
            verified = True
        except (OSError, ValueError) as exc:
            detail = str(exc)
        with self.lock:
            self.agent_checks.append(dict(t=first_seen, t_hash_started=start, t_done=self.clock.now(),
                                          node=node, root=root, device=identity[0], inode=identity[1],
                                          verified=verified, detail=detail))
            self.published[node] = first_seen, verified
        return verified

    def status(self, node, sample_release):
        t = self.clock.now()
        url = self.roles.url(node)
        status, raw, _ = sample_get(f"{url}/v1/models/{MODEL}/active", timeout=.6)
        root = as_object(raw).get("root") if status == 200 else None
        with self.lock:
            self.active_samples.append(dict(t=t, node=node, root=root, status=status))
            if root == self.release.root:
                self.active.setdefault(node, t)
        if sample_release:
            status, raw, _ = sample_get(f"{url}/v1/releases/{self.release.root}", timeout=.6)
            state = as_object(raw).get("state") if status == 200 else None
            with self.lock:
                self.states.append(dict(t=t, node=node, root=self.release.root, state=state, status=status))

    def run(self):
        submitted = set()
        last = 0
        try:
            with ThreadPoolExecutor(max_workers=8) as verification, ThreadPoolExecutor(max_workers=12) as status:
                while not self.stop_event.is_set():
                    self.watch_all()
                    self.fs_events()
                    for node in self.initial:
                        if node in submitted:
                            continue
                        path = self.roles.hostpaths[node] / "releases" / self.release.root
                        try:
                            info = path.lstat()
                        except OSError:
                            continue
                        if stat.S_ISDIR(info.st_mode):
                            first_seen = self.clock.now()
                            submitted.add(node)
                            verification.submit(self.verify, node, first_seen, (info.st_dev, info.st_ino))
                    sample_release = self.clock.now() > last + 1
                    if sample_release:
                        last = self.clock.now()
                    futures = [status.submit(self.status, n, sample_release) for n in self.initial]
                    for future in futures:
                        future.result()
                    self.stop_event.wait(.2)
                self.fs_events()
        except Exception as exc:
            self.failed = str(exc)
        finally:
            os.close(self.fd)

    def close(self):
        self.stop_event.set()
        self.join(timeout=60)
        if self.is_alive() or self.failed:
            raise RuntimeError(self.failed or "publication observer did not stop")

    def snapshot(self):
        return [dict(node=n, t_published=self.published.get(n, (None, False))[0],
                     verified=self.published.get(n, (None, False))[1], t_active=self.active.get(n))
                for n in self.initial]


class DockerEngine(Engine):
    """The submitted loader sees exactly one role's filesystem and private bridge."""

    def __init__(self, roles, node, mode):
        self.node = node
        name = f"{RUN}-s9-loader-{roles.trial}-{node}-{mode}"
        built = roles.platform.built
        host = roles.hostpaths[node]
        evaluator = roles.platform.grader
        args = ["run", "-d", "--name", name, "--label", LABEL,
                "--label", "org.infracraftbench.role=loader-" + node, "--network",
                roles.platform.networks[node], "--user", UID, "--read-only",
                "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                "--pids-limit", "64", "--memory", "512m", "--cpuset-cpus", roles.platform.workload_string, "--tmpfs", "/tmp:rw,noexec,size=16m",
                "--mount", bind(built, "/submission"), "--mount", bind(host, "/cache"),
                "--mount", bind(evaluator / "engine_host.py", "/engine_host.py"),
                "--env", "BRAMBLE_NATIVE_LIB=/submission/lib/libbramble_native.so", IMAGE,
                "sleep", "infinity"]
        for attempt in range(3):  # starting the container is the evaluator's own step
            try:
                self.container = docker(*args)
                break
            except Exception:
                subprocess.run([*DOCKER, "rm", "-f", name], capture_output=True, timeout=80)
                if attempt == 2:
                    raise
        try:
            self.launch(roles, node, mode)
        except Exception:
            self.remove()
            raise

    def launch(self, roles, node, mode):
        command = ["exec", "-i", self.container, "python3", "-I", "-B", "/engine_host.py",
                   "--loader-path", "/submission/loader"]
        with (roles.work / f"loader-{node}-{mode}.log").open("ab") as err:
            self.process = subprocess.Popen(DOCKER + command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=err, start_new_session=True)
        self.frames = queue.Queue()
        threading.Thread(target=self._reader, daemon=True).start()
        self.hello = self._next(60)
        inspection = json.loads(docker("inspect", "--format", "{{json .State}}", self.container))
        roles.platform.record({"trial": roles.trial, "role": "loader-" + node,
                               "mode": mode, "container": self.container, "inspection": inspection})

    def remove(self):
        docker("rm", "-f", self.container)
        if hasattr(self, "process"):
            self.process.wait(timeout=10)

    def quit(self):
        try:
            super().quit()
        finally:
            self.remove()


def read_release(engine, roles, release, phase, opener=True):
    started = roles.clock.now()
    open_response = None
    if opener:
        open_response = engine.open(roles.url(engine.node), MODEL, release.version, release.root, "held")
        opened = roles.clock.now()
    loaded = engine.stream("held") if open_response is None or open_response.get("ok") else {}
    if opener:
        engine.observed_root = open_response.get("root")
    return {"node": engine.node, "phase": phase, "t": started, "t_open": opened if opener else None,
            "done": roles.clock.now(),
            "open": open_response, "ok": loaded.get("ok", False), "root": engine.observed_root,
            "files": loaded.get("files", {}), "attempt": loaded}
