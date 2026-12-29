# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Serve one shared checkpoint mount from the grader, outside all seven nodes."""
import ctypes as C
import errno
import os
from pathlib import Path
import re
import subprocess
import tempfile
import threading
import time

_CALLBACK = C.CFUNCTYPE(C.c_int, C.c_int, C.c_uint, C.c_char_p, C.c_char_p, C.c_char_p, C.c_long)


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


class Device:
    """A node's private one-shot rules and the journal of actual FUSE requests."""

    def __init__(self, node, participants=()):
        self.node, self.participants = node, participants
        self.rows = []
        self.pending = {}
        self.lock = threading.Lock()

    def configure(self, rows):
        with self.lock:
            self.pending = {key: (mode, op, "/shared/osprey/ckpt" + prefix, ms)
                            for mode, op, prefix, key, ms in rows}

    def observe(self, op, path, other, size, pid, uid):
        def emit(action, value, **detail):
            now = time.monotonic_ns()
            self.rows.append({**dict(ts=now, observed_ns=now, op=action, size=value, path=path,
                                     other=other, pid=pid, uid=uid, node=self.node), **detail})

        if not op.startswith("before-"):
            emit(op, size)
            if op != "write":
                return 0
            phase = "written"
        else:
            phase = op.removeprefix("before-")
        if not re.fullmatch(r"shard-[0-9]{5}-of-[0-9]{5}\.[0-9a-f]{32}\.osd", os.path.basename(path)):
            return 0
        with self.lock:
            key = next((k for k, (_, operation, prefix, _) in self.pending.items()
                        if phase == operation and path.startswith(prefix)), None)
            if key is None:
                return 0
            mode, _, _, ms = self.pending.pop(key)
        if mode == "kill":
            # The rank is the target even when another process on its node writes the shard.
            from cluster import signal_rank
            job = path.split("/")[4]
            rank = next(p for p in reversed(self.participants) if p["node"] == self.node and p["job_id"] == job)
            signal_rank(rank)
            emit(mode, ms, fault=key, pid=rank["host_pid"])
        elif mode == "hold" and 0 < ms <= 45000:
            emit(mode, ms, fault=key)
            time.sleep(ms / 1000)
            emit("released", ms, fault=key)
        elif mode == "eio":
            emit(mode, ms, fault=key)
            return -errno.EIO
        else:
            raise ValueError(f"invalid checkpoint fault {mode}")
        return 0


class CheckpointFS:
    def __init__(self, lib, cluster, nodes):
        self.lib, self.cluster = lib, cluster
        self.devices = {node: Device(node, cluster.participants) for node in nodes}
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

    def observe(self, tid, uid, op, path, other, size):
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
                                              size, pid, uid)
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
    # The pinned runtime predates the external filesystem. Cover its unused
    # artifacts in every submission role until a fresh runtime is registered.
    args = []
    for name in ("s18-disk.c", "s18-disk.so", "s18-preload", "s18-corpus.py"):
        args.extend(["--mount", f"type=bind,src=/dev/null,dst=/opt/infracraftbench/{name},readonly"])
    return args
