"""Runtime resource and filesystem observations for an isolated node deployment."""
from __future__ import annotations

import ctypes
import errno
import json
import os
from pathlib import Path
import struct
import threading
import time

from .multinode_observe import identity
from .multinode_sandbox import APP_UID, UID_BASE

IN_MODIFY = 0x00000002
IN_ATTRIB = 0x00000004
IN_CLOSE_WRITE = 0x00000008
IN_MOVED_TO = 0x00000080
IN_CREATE = 0x00000100
IN_DELETE = 0x00000200
IN_ISDIR = 0x40000000
IN_Q_OVERFLOW = 0x00004000
IN_IGNORED = 0x00008000
EVENT = struct.Struct("iIII")
WATCH = IN_MODIFY | IN_ATTRIB | IN_CLOSE_WRITE | IN_MOVED_TO | IN_CREATE | IN_DELETE


def used_bytes(path):
    usage = os.statvfs(path)
    return (usage.f_blocks - usage.f_bfree) * usage.f_frsize


class WritablePaths:
    def __init__(self, path):
        self.path = Path(path)
        self.libc = ctypes.CDLL(None, use_errno=True)
        self.fd = self.libc.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "inotify_init1")
        self.paths = {}
        self.writes = set()
        self.log = self.path.open("x", buffering=1)

    def add(self, real, display, node):
        if not real.is_dir() or real.is_symlink():
            return
        result = self.libc.inotify_add_watch(self.fd, os.fsencode(real), WATCH)
        if result < 0:
            code = ctypes.get_errno()
            if code == errno.ENOENT:
                return
            raise OSError(code, "inotify_add_watch", str(real))
        self.paths[result] = real, display, node
        try:
            children = list(real.iterdir())
        except FileNotFoundError:
            return
        for child in children:
            if child.is_dir() and not child.is_symlink():
                self.add(child, display / child.name, node)

    def read(self):
        while True:
            try:
                payload = os.read(self.fd, 512 << 10)
            except BlockingIOError:
                return
            index = 0
            while index < len(payload):
                watch, mask, cookie, size = EVENT.unpack_from(payload, index)
                index += EVENT.size
                name = os.fsdecode(payload[index:index + size].partition(b"\0")[0])
                index += size
                if mask & IN_Q_OVERFLOW:
                    raise RuntimeError("filesystem observation queue overflowed")
                if mask & IN_IGNORED:
                    self.paths.pop(watch, None)
                    continue
                if watch not in self.paths:
                    continue
                real, display, node = self.paths[watch]
                visible = display / name
                self.writes.add(str(visible))
                self.log.write(json.dumps({"at_ns": time.monotonic_ns(), "path": str(visible),
                                           "node": node, "mask": mask, "cookie": cookie}) + "\n")
                if mask & IN_ISDIR and mask & (IN_CREATE | IN_MOVED_TO):
                    self.add(real / name, visible, node)

    def close(self):
        self.log.close()
        os.close(self.fd)


class DeploymentResources:
    def __init__(self, nodes, storage, output):
        self.nodes, self.storage = nodes, storage
        self.output = Path(output)
        self.done = threading.Event()
        self.peaks = {}
        self.shared_peak = 0
        self.escaped = set()
        self.error = None
        self.writable = None

    def __enter__(self):
        try:
            self.samples = (self.output / "resources.jsonl").open("x", buffering=1)
            self.writable = WritablePaths(self.output / "writes.jsonl")
            self.writable.add(self.storage.data, Path("/shared"), "shared")
            self.isolated = {}
            self.phase = time.monotonic()
            for node in self.nodes.values():
                proc = Path(f"/proc/{node.pid}")
                self.isolated[os.readlink(proc / "ns/pid")] = node
                for folder in ("data", "tmp"):
                    self.writable.add(proc / "root" / folder, Path("/") / folder, node.name)
            self.sample(scan=True)
            self.thread = threading.Thread(target=self.monitor, daemon=True)
            self.thread.start()
            return self
        except BaseException:
            if self.writable:
                self.writable.close()
            if hasattr(self, "samples"):
                self.samples.close()
            raise

    def sample(self, *, scan=False):
        sample = {}
        for node in self.nodes.values():
            proc = Path(f"/proc/{node.pid}")
            peak_file = node.cg / "memory.peak"
            use = peak_file if peak_file.is_file() else node.cg / "memory.current"
            memory = int(use.read_text())
            oom = dict(line.split() for line in (node.cg / "memory.events").read_text().splitlines())
            quota, period = map(int, (node.cg / "cpu.max").read_text().split())
            data, temporary = (used_bytes(proc / "root" / path) for path in ("data", "tmp"))
            row = {"memory_peak_bytes": memory, "memory_oom_kills": int(oom["oom_kill"]),
                   "cpu_max_quota": quota, "cpu_max_period": period, "data_peak_bytes": data,
                   "tmp_peak_bytes": temporary, "memory_observer": use.name}
            previous = self.peaks.get(node.name, row)
            self.peaks[node.name] = {key: max(value, previous[key]) if isinstance(value, int) else value
                                     for key, value in row.items()}
            sample[node.name] = row
        usage = used_bytes(self.storage.mount)
        self.shared_peak = max(self.shared_peak, usage)
        self.writable.read()
        if scan:
            for proc in Path("/proc").iterdir():
                if not proc.name.isdecimal():
                    continue
                try:
                    node = self.isolated.get(os.readlink(proc / "ns/pid"))
                    if node is not None and int(proc.name) not in node.pids() | {node.pid}:
                        identity(int(proc.name))
                        status = (proc / "status").read_text()
                        uid = next(line for line in status.splitlines() if line.startswith("Uid:"))
                        if int(uid.split()[2]) == UID_BASE + APP_UID:
                            actual = (proc / "cgroup").read_text().split("::")[1].strip()
                            if actual != "/" + str(node.cg.relative_to("/sys/fs/cgroup")):
                                self.escaped.add(int(proc.name))
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    continue
        self.samples.write(json.dumps({"at_ns": time.monotonic_ns(), "nodes": sample,
                                       "shared_bytes": usage, "escaped_pids": sorted(self.escaped)}) + "\n")

    def monitor(self):
        try:
            while not self.done.wait(.2):
                running = time.monotonic()
                scan = running - self.phase >= 2
                if scan:
                    self.phase = running
                self.sample(scan=scan)
        except Exception as error:
            self.error = error

    def finish(self):
        self.done.set()
        self.thread.join()
        if self.error:
            raise RuntimeError(f"deployment resources could not be observed continuously: "
                               f"{type(self.error).__name__}: {self.error}") from self.error
        self.sample(scan=True)
        return {"resources": self.peaks, "shared_peak_bytes": self.shared_peak,
                "escaped_pids": sorted(self.escaped), "writes": sorted(self.writable.writes)}

    def __exit__(self, *exc):
        self.done.set()
        self.thread.join()
        self.writable.close()
        self.samples.close()


def aggregate_deployment(out, deployment):
    """Combine the independently saved telemetry from every actual deployment."""
    files = [path for path in [out / "deployment.json", *out.glob("*/deployment.json")] if path.is_file()]
    if not files:
        return
    resources = {}
    escaped, writes = set(), set()
    stop_groups = [{"exit_code": 0, "remaining_pids": set()} for _ in range(2)]
    peak = 0
    for path in files:
        report = json.loads(path.read_text())
        for actual, combined in zip(report["stops"], stop_groups, strict=True):
            combined["exit_code"] = combined["exit_code"] or actual["exit_code"]
            combined["remaining_pids"].update(actual["remaining_pids"])
        if "error" in report:
            deployment.setdefault("resource_errors", []).append(f"{path.relative_to(out)}: {report['error']}")
            continue
        peak = max(peak, report["shared_peak_bytes"])
        escaped.update(report["escaped_pids"])
        writes.update(report["writes"])
        for name, row in report["resources"].items():
            existing = resources.setdefault(name, {})
            for key, value in row.items():
                existing[key] = max(value, existing.get(key, value)) if isinstance(value, int) else value
    for row in stop_groups:
        row["remaining_pids"] = sorted(row["remaining_pids"])
    deployment.update(resources=resources, shared_peak_bytes=peak, escaped_pids=sorted(escaped),
                      writes=sorted(writes), stops=stop_groups,
                      resource_trace_refs=[str(path.relative_to(out)) for path in files])
