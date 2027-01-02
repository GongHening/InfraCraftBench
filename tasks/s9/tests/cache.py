"""Private idfs writes, fsyncs and a proven drop-mode power cut."""
import http.client
import json
import os
import secrets
import socket
import subprocess
import time


def unmount(path):
    """A just-removed container can hold its mount for a moment. Detach it at the latest on the third try."""
    for options in ((), (), ("-l",)):
        result = subprocess.run(["sudo", "-n", "umount", *options, str(path)], text=True, capture_output=True, timeout=10)
        if result.returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError(f"umount {path}: {result.stderr.strip()}")


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("idfs", timeout=2)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(str(self.path))


class PowerCache:
    def __init__(self, mount, backing, trial, limit, binary):
        self.mount = mount
        self.control = trial / ".power.sock"
        self.token = secrets.token_urlsafe(24)
        self.trace = trial / "power-write-trace.jsonl"
        self.trace.touch(mode=0o600)
        self.log = trial / "power-device.log"
        with self.log.open("wb") as stream:
            self.process = subprocess.Popen(
                ["sudo", "-n", str(binary), "--mount", str(mount), "--backing", str(backing),
                 "--control", str(self.control), "--token", self.token, "--quota-bytes", str(limit),
                 "--allow-other", "--reclaim-unlinked", "--oplog", str(self.trace), "--log-write-hashes"],
                stdout=stream, stderr=subprocess.STDOUT,
                start_new_session=True)
        try:
            for _ in range(100):
                if self.control.is_socket() and self.mount.is_mount():
                    break
                if self.process.poll() is not None:
                    raise RuntimeError(f"idfs launch failed: {self.log.read_text()}")
                time.sleep(.05)
            else:
                raise RuntimeError("idfs did not mount and open its controller")
            subprocess.run(["sudo", "-n", "chown", str(os.getuid()), str(self.control)], check=True, timeout=5)
            if self.stats()["quota_bytes"] != limit:
                raise RuntimeError("idfs effective quota differs from its profile")
        except Exception:
            self.close()
            raise

    def call(self, method, path, body=None):
        client = UnixHTTP(self.control)
        try:
            headers = {"Authorization": "Bearer " + self.token}
            if body is not None:
                headers["Content-Type"] = "application/json"
            client.request(method, path, json.dumps(body) if body is not None else None, headers)
            response = client.getresponse()
            raw = response.read()
            if response.status != 200:
                raise RuntimeError(f"virtual cache {method} {path}: {response.status} {raw!r}")
            return json.loads(raw)
        finally:
            client.close()

    def stats(self):
        return self.call("GET", "/stats")

    def name_changes(self):
        """Every new name and every sync of a directory so far, in order.

        The disk keeps a name without a sync, so a forgotten sync shows only in this log.
        """
        rows = []
        with self.trace.open(errors="replace") as log:
            for line in log:
                try:
                    row = json.loads(line)
                except ValueError:
                    continue  # the line that is being written
                if row["op"] in ("create", "mkdir", "link", "rename", "fsyncdir") and row["errno"] == 0:
                    rows.append({key: row[key] for key in ("op", "path", "to") if key in row})
        return rows

    def file_operations(self, origin):
        """Successful file operations in idfs completion order, relative to the trial clock."""
        rows = []
        with self.trace.open() as log:
            for index, line in enumerate(log):
                if not line.endswith("\n"):
                    break  # only a trailing operation still being appended can be incomplete
                row = json.loads(line)
                if row["seq"] != index or row["t_ns"] <= 0:
                    raise ValueError("incomplete idfs operation history")
                op = row["op"]
                if row["errno"] or op not in ("open", "create", "link", "rename", "unlink", "write", "fsync"):
                    continue
                out = {k: row[k] for k in ("op", "path", "to", "h", "off", "len", "sha256") if k in row}
                out["t"] = row["t_ns"] / 1e9 - origin
                if op in ("open", "create"):
                    out["sync"] = bool(row["flags"] & (os.O_SYNC | os.O_DSYNC))
                rows.append(out)
        return rows

    def arm(self):
        # The gate holds a real fsync before it commits. That sync may be for
        # a private journal or a weight file, depending on the implementation.
        return self.call("POST", "/arm", {"op": "fsync", "when": "before", "nth": 1})

    def wait_dirty(self):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            snapshot = self.stats()
            if snapshot["armed_hit"] and snapshot["dirty_bytes"] > 0:
                break
            time.sleep(.02)
        # A daemon that never reaches an fsync here loses its unsynced bytes in the same way.
        return snapshot

    def discard(self, seed):
        before = self.stats()
        dropped = self.call("POST", "/crash", {"mode": "drop", "seed": seed})
        after = self.stats()
        if after["dirty_bytes"] or after["crashes"] != before["crashes"] + 1:
            raise RuntimeError(f"private cache did not discard dirty pages: {before}, {dropped}, {after}")
        return {"observer": "idfs POSIX file cache", "pre_cut": before, "operation": dropped,
                "post_cut": after, "trace": self.trace.name}

    def release(self):
        """Let a held fsync go, so that its process can exit."""
        if self.control.is_socket() and self.stats()["armed"]:
            self.call("POST", "/crash", {"mode": "drop", "seed": 0})

    def close(self):
        if self.mount.is_mount():
            unmount(self.mount)
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            subprocess.run(["sudo", "-n", "kill", "-TERM", "--", str(-self.process.pid)], check=True, timeout=5)
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired as exc:
                raise RuntimeError("private idfs process did not exit after unmount") from None
        if self.control.exists():
            self.control.unlink()
