"""Task-owned shared POSIX storage and independently revocable FUSE views."""
from __future__ import annotations

from contextlib import ExitStack
import json
from pathlib import Path
import os
import socket
import subprocess
import time

from .multinode_sandbox import APP_UID, UID_BASE, run


class PhaseGate:
    def __init__(self, link):
        self.link = link
        self.pending = False
        self.retired = False
        self.witness = None
        self.enospc_active = False

    def wait(self, timeout):
        self.link.settimeout(timeout)
        with self.link.makefile("rb") as stream:
            raw = stream.readline(256 * 1024)
        if not raw.endswith(b"\n"):
            raise RuntimeError("shared proxy did not provide a complete phase witness")
        self.witness = json.loads(raw)
        self.pending = True
        return self.witness

    def release(self, *, enospc=False):
        if not self.pending:
            raise RuntimeError("shared proxy gate has no pending operation")
        self.link.sendall(b"\2" if enospc else b"\1")
        self.pending = False
        self.retired = True
        self.enospc_active = enospc
        return time.monotonic_ns()

    def rearm_scan(self):
        if not self.pending or self.witness["op"] != "readdir":
            raise RuntimeError("no pending directory scan")
        self.link.sendall(b"\3")
        self.pending = False

    def disarm_scan(self):
        # The proxy consumes exactly one response for each witness. Queue a
        # normal response even if this node has not reached its scan yet.
        if not self.retired:
            self.link.sendall(b"\1")
            self.retired = True
            self.pending = False

    def restore_capacity(self):
        if not self.enospc_active:
            raise RuntimeError("shared proxy is not injecting ENOSPC")
        self.link.settimeout(3)
        self.link.sendall(b"\1")
        with self.link.makefile("rb") as stream:
            raw = stream.readline(4096)
        value = json.loads(raw)
        if value.get("capacity") != "available" or not isinstance(value.get("at_ns"), int):
            raise RuntimeError("shared proxy did not attest capacity restoration")
        self.enospc_active = False
        return value


class SharedStorage:
    def __init__(self, location, binary, *, capacity=2 << 30):
        self.location = Path(location).resolve()
        self.binary = Path(binary).resolve(strict=True)
        self.capacity = capacity
        self.clean = ExitStack()
        self.mapped_uid = UID_BASE + APP_UID
        self.keep_work_image = True
        self.image = self.location / "shared.ext4"
        self.mount = self.location / "volume"
        self.data = self.mount / "data"
        self.proxies = {}
        self.gates = {}

    def __enter__(self):
        try:
            self.location.mkdir(mode=0o700)
            self.mount.mkdir()
            # mkfs always receives the newly created regular file owned by this
            # scenario. It never receives a physical disk or caller-supplied path.
            with self.image.open("xb") as file:
                file.truncate(self.capacity)
            run(["mkfs.ext4", "-F", "-q", "-m", "0", self.image])
            run(["mount", "-t", "ext4", "-o", "loop,nodelalloc,nodev,nosuid,noexec", self.image, self.mount])
            self.clean.callback(self._unmount, self.mount)
            self.data.mkdir(mode=0o770)
            os.chown(self.data, self.mapped_uid, self.mapped_uid)
            return self
        except BaseException:
            self.clean.close()
            raise

    def _unmount(self, path):
        if run(["findmnt", "-rn", "--nocanonicalize", "--mountpoint", path], check=False).returncode == 0:
            run(["umount", path])

    def _bind(self, source, target):
        run(["mount", "--bind", source, target])
        self.clean.callback(self._unmount, target)
        run(["mount", "--make-private", target])

    def _stop(self, process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)

    def add_proxy(self, node, *, gate=None):
        if not node or node in self.proxies or Path(node).name != node or node in (".", ".."):
            raise ValueError("invalid or duplicate shared proxy node name")
        jail = self.location / node
        jail.mkdir()
        mount = jail / "mount"
        backing = jail / "backing"
        device = jail / "dev" / "fuse"
        for path in (mount, backing, device.parent):
            path.mkdir()
        device.touch()
        self._bind(self.data, backing)
        self._bind("/dev/fuse", device)
        log = self.clean.enter_context((self.location / (node + "-fuse.log")).open("xb"))
        with ExitStack() as spawn:
            command = [str(self.binary), "--jail", str(jail), "--debug"]
            passed = ()
            if gate:
                read, write = socket.socketpair()
                self.clean.callback(read.close)
                spawn.callback(write.close)
                passed = (write.fileno(),)
                command += ["--gate-fd", str(write.fileno()), "--gate-op", gate["op"], "--gate-path", gate["path"]]
                if "min_offset" in gate:
                    command += ["--gate-min-offset", str(gate["min_offset"])]
                if "commit" in gate:
                    command += ["--gate-commit", str(gate["commit"])]
                if gate.get("payload"):
                    command.append("--gate-payload")
                self.gates[node] = PhaseGate(read)
            process = subprocess.Popen(command, pass_fds=passed, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        self.clean.callback(self._unmount, mount)
        self.clean.callback(self._stop, process)
        deadline = time.monotonic() + 10
        while process.poll() is None and time.monotonic() < deadline:
            if run(["mountpoint", "-q", mount], check=False).returncode == 0:
                mount.stat()
                self.proxies[node] = (process, mount)
                return mount
            time.sleep(.025)
        raise RuntimeError(f"{node}: shared proxy failed to mount, see {log.name}")

    def revoke(self, node):
        process, mount = self.proxies[node]
        if process.poll() is not None:
            raise RuntimeError(node + ": proxy died before the requested fault")
        at_ns = time.monotonic_ns()
        process.kill()
        signal_status = process.wait(timeout=2)
        return {"node": node, "pid": process.pid, "at_ns": at_ns, "exit_code": signal_status,
                "mount": str(mount)}

    def __exit__(self, *exc):
        self.clean.close()
        if not self.keep_work_image:
            self.image.unlink()
