"""Task-owned shared POSIX storage and independently revocable FUSE views."""
from __future__ import annotations

from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import os
import shutil
import socket
import stat
import subprocess
import time

from .multinode_sandbox import APP_UID, UID_BASE, run


class PhaseGate:
    """One operation of a shared-volume view that waits for the evaluator: one witness, one answer."""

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

    def disarm(self):
        # The proxy consumes exactly one response for each witness. Queue a
        # normal response even if the operation has not been reached yet.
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


def _digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for data in iter(lambda: source.read(1 << 20), b""):
            digest.update(data)
    return digest.hexdigest()


def restore_contents(backing, flushed, mount):
    """Recover the bytes of each live local inode after every user of the mount has exited.

    Keep the current names. A file without a completed flush can survive as an empty file.
    Check the result through the same FUSE view that the restarted platform will see.
    """
    def scan_error(error):
        raise error

    if not flushed.is_dir():
        raise RuntimeError("local flush images are unavailable")
    seen, restored, synced = set(), [], 0
    for parent, _, files in os.walk(backing, onerror=scan_error):
        for name in files:
            path = Path(parent) / name
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_ino in seen:
                continue
            seen.add(info.st_ino)
            image = flushed / str(info.st_ino)
            present = image.is_file()
            synced += int(present)
            expected = _digest(image) if present else hashlib.sha256(b"").hexdigest()
            before = _digest(path)
            if before == expected:
                continue
            if present:
                shutil.copyfile(image, path)
            else:
                path.write_bytes(b"")
            relative = path.relative_to(backing)
            after = _digest(mount / relative)
            if after != expected:
                raise RuntimeError(f"local rollback did not reach the node: {relative}")
            restored.append({"path": str(Path("/data") / relative), "inode": info.st_ino,
                             "before_sha256": before, "flushed_sha256": expected, "after_sha256": after})
    return {"checked_ns": time.monotonic_ns(), "files": len(seen), "flushed": synced, "restored": restored}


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
        self.gates = []  # In the order of the planned faults; None for a fault that needs no gate.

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

    def restore_local(self, node):
        label = node + "-data"
        process, mount = self.proxies[label]
        log = self.location / (label + "-fuse.log")
        if process.poll() is not None or b"local snapshot failed:" in log.read_bytes():
            raise RuntimeError(f"{node}: lost local flush observations")
        jail = self.location / label
        return restore_contents(jail / "backing", jail / "flushed", mount)

    def add_proxy(self, node, *, gates=(), local=False):
        if local:
            node += "-data"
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
        if local:
            # Local and shared space are separate, as in a normal deployment.
            run(["mount", "-t", "tmpfs", "-o", "size=4g,mode=1777,nosuid,nodev", "tmpfs", backing])
            self.clean.callback(self._unmount, backing)
            flushed = jail / "flushed"
            flushed.mkdir(mode=0o700)
            self.clean.callback(shutil.rmtree, flushed)
        else:
            self._bind(self.data, backing)
        self._bind("/dev/fuse", device)
        log = self.clean.enter_context((self.location / (node + "-fuse.log")).open("xb"))
        with ExitStack() as spawn:
            command = [str(self.binary), "--jail", str(jail), "--local" if local else "--debug"]
            passed = []
            for gate in gates:
                if gate is None:
                    self.gates.append(None)
                    continue
                read, write = socket.socketpair()
                self.clean.callback(read.close)
                spawn.callback(write.close)
                passed.append(write.fileno())
                command += ["--gate", json.dumps({"fd": write.fileno(), **gate})]
                self.gates.append(PhaseGate(read))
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
