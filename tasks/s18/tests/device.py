# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Serve one shared checkpoint mount from the grader, outside all seven nodes."""
from collections import namedtuple
import ctypes as C
import errno
import os
from pathlib import Path
import re
import subprocess
import tempfile
import threading
import time

_CALLBACK = C.CFUNCTYPE(C.c_int, C.c_int, C.c_uint, C.c_char_p, C.c_char_p, C.c_char_p, C.c_long, C.c_int64)


# Run as the actual controller UID before starting any submission process.
# A bad mount must be an evaluator error, never a failed clean job.
VOLUME_PROBE = """
import errno, os, sys, tempfile
from pathlib import Path

root = Path(sys.argv[1])
for base in (root, root / "osprey", root / "osprey/ckpt"):
    with tempfile.TemporaryDirectory(dir=base) as directory:
        path = Path(directory) / "probe"
        with path.open("wb") as stream:
            stream.write(b"ok")
            stream.flush()
            os.fsync(stream.fileno())
        path = path.rename(path.with_name("ready"))
        if path.read_bytes() != b"ok":
            raise RuntimeError("shared volume readback failed")
        path.unlink()
try:
    with tempfile.TemporaryDirectory(dir=root / "osprey/import"):
        raise RuntimeError("writable evaluator imports")
except OSError as error:
    if error.errno not in (errno.EROFS, errno.EACCES):
        raise
"""


def library():
    with tempfile.TemporaryDirectory(prefix="s18-fuse-") as directory:
        target = Path(directory) / "checkpoint.so"
        subprocess.run(["gcc", "-O2", "-fPIC", "-shared", "-pthread", "-D_FILE_OFFSET_BITS=64",
                        str(Path(__file__).with_name("checkpoint_fs.c")), "-lfuse3", "-o", str(target)],
                       check=True, timeout=90)
        lib = C.CDLL(str(target))
    lib.checkpoint_mount.argtypes = [C.c_char_p, C.c_char_p, _CALLBACK]
    lib.checkpoint_mount.restype = C.c_void_p
    for func in (lib.checkpoint_loop, lib.checkpoint_stop, lib.checkpoint_free):
        func.argtypes = [C.c_void_p]
        func.restype = None
    lib.checkpoint_loop.restype = C.c_int
    return lib


# One storage action. `phase` is the request it acts on: read, write or fsync before the request is carried out,
# written or renamed after it. `path` is a regular expression for the whole path as the nodes see it, for a rename
# the new one. A kill waits up to CONTACT_SECONDS for the rule `after` to fire first. The platform need not reach an
# optional rule.
Rule = namedtuple("Rule", "mode phase path key ms after optional", defaults=(0, None, False))
CONTACT_SECONDS = 2


class Claims:
    """Keys of the rules that fired. The nodes share them, so a rule armed on several nodes fires once."""

    def __init__(self):
        self.keys, self.changed = set(), threading.Condition()

    def take(self, key):
        with self.changed:
            if key in self.keys:
                return False
            self.keys.add(key)
            self.changed.notify_all()
            return True

    def wait(self, key, seconds):
        with self.changed:
            return self.changed.wait_for(lambda: key in self.keys, seconds)


class Device:
    """The armed rules of one node and the journal of its actual FUSE requests."""

    def __init__(self, node, participants=(), claims=None):
        self.node, self.participants = node, participants
        self.claims = claims or Claims()
        self.rows = []
        self.pending = []
        self.prior_readers = ()
        self.lock = threading.Lock()

    def configure(self, rules, prior_readers=()):
        with self.lock:
            self.pending = list(rules)
            self.prior_readers = prior_readers

    def observe(self, op, path, other, size, pid, uid, offset=None):
        def emit(action, value, **detail):
            now = time.monotonic_ns()
            self.rows.append({**dict(ts=now, observed_ns=now, op=action, size=value, path=path,
                                     other=other, pid=pid, uid=uid, node=self.node), **detail})

        if op == "mkdir":
            emit(op, 0, ts=size)  # the filesystem sends the time of the request instead of a size
            return 0
        phase, subject = op.removeprefix("before-"), path
        if phase == op:
            emit(op, size, **({"offset": offset} if op == "write" else {}))
            if op not in ("write", "rename"):
                return 0
            phase, subject = ("written", path) if op == "write" else ("renamed", other)
        with self.lock:
            if phase == "read" and pid in self.prior_readers:
                return 0
            rule = next((r for r in self.pending if r.phase == phase and re.fullmatch(r.path, subject)), None)
            if rule is None:
                return 0
            self.pending.remove(rule)
        if not self.claims.take(rule.key):
            return 0
        fault = dict(fault=rule.key, phase=phase)
        ranks = [p for p in self.participants if p["job_id"] == subject.split("/")[4]]
        if rule.mode == "kill":
            # The rank is the target even when another process on its node writes the shard.
            from cluster import signal_rank
            if rule.after:
                self.claims.wait(rule.after, CONTACT_SECONDS)
            rank = next(p for p in reversed(ranks) if p["node"] == self.node)
            signal_rank(rank)
            emit("kill", rule.ms, **{**fault, "pid": rank["host_pid"]})
        elif rule.mode == "crash":
            from cluster import signal_rank
            newest = [p for p in ranks if p["attempt_id"] == ranks[-1]["attempt_id"]]
            for rank in newest:
                try:
                    signal_rank(rank)
                except (FileNotFoundError, ProcessLookupError):
                    pass  # it had already ended
            emit("crash", rule.ms, **fault, ranks=[p["host_pid"] for p in newest])
        elif rule.mode == "hold" and 0 < rule.ms <= 45000:
            emit("hold", rule.ms, **fault)
            time.sleep(rule.ms / 1000)
            emit("released", rule.ms, **fault)
        elif rule.mode == "eio":
            emit("eio", rule.ms, **fault)
            return -errno.EIO
        else:
            raise ValueError(f"invalid checkpoint fault {rule.mode}")
        return 0


class CheckpointFS:
    def __init__(self, lib, cluster, nodes):
        self.lib, self.cluster = lib, cluster
        claims = Claims()
        self.devices = {node: Device(node, cluster.participants, claims) for node in nodes}
        self.target = cluster.root / "volume"
        self.target.mkdir()
        self.failures = []
        self.callback = _CALLBACK(self.observe)
        self.handle = lib.checkpoint_mount(os.fsencode(cluster.shared), os.fsencode(self.target), self.callback)
        if not self.handle:
            raise RuntimeError("cannot mount S18 checkpoint volume (requires /dev/fuse and mount propagation)")
        self.thread = threading.Thread(target=self.serve, daemon=True)
        self.thread.start()

    def serve(self):
        if self.lib.checkpoint_loop(self.handle):
            self.failures.append("checkpoint filesystem loop failed")

    def observe(self, tid, uid, op, path, other, size, offset):
        # The kernel supplies the requesting thread, including for non-libc I/O.
        # Resolve its thread group for comparison with the rank audit connection.
        try:
            if uid != 65534 or tid <= 0:
                raise RuntimeError("unexpected checkpoint client")
            proc = Path("/proc") / str(tid)
            group = (proc / "cgroup").read_text().strip()
            node, = [name for name, value in self.cluster.groups.items() if value == group]
            pid = int((proc / "status").read_text().split("Tgid:", 1)[1].split()[0])
            return self.devices[node].observe(op.decode(), "/shared" + os.fsdecode(path),
                                              "/shared" + os.fsdecode(other) if other else "",
                                              size, pid, uid, offset)
        except Exception as exc:
            if not Path("/proc", str(tid)).exists():
                return -errno.EIO  # the requesting thread was killed, nobody receives this result
            self.failures.append(f"checkpoint observation failed: {exc!r}")
            return -errno.EIO

    def problems(self, since=0):
        """Requests that could not be observed or answered, after the first `since` of them."""
        stopped = [] if self.thread.is_alive() else ["checkpoint filesystem stopped"]
        return self.failures[since:] + stopped

    def close(self):
        self.lib.checkpoint_stop(self.handle)
        self.thread.join(15)
        if self.thread.is_alive():
            raise RuntimeError("checkpoint filesystem failed to stop")
        self.lib.checkpoint_free(self.handle)


def mask_legacy_tools():
    # The runtime image carries an in-node disk observer and the corpus generator. The evaluator observes the
    # volume from outside, so no role gets to see them.
    args = []
    for name in ("s18-disk.c", "s18-disk.so", "s18-preload", "s18-corpus.py"):
        args.extend(["--mount", f"type=bind,src=/dev/null,dst=/opt/infracraftbench/{name},readonly"])
    return args
