"""Evaluator side of LTP/1 (task/interfaces/testee.md).

Times are taken on the evaluator's monotonic clock at the pipe boundary. The
testee is participant code and runs in its own process group so that it can be
paused or killed as a client fault; nothing it prints is trusted beyond the
reply it gives to each request.
"""
import os
import select
import signal
import subprocess
import threading
import time
import urllib.parse

from common import Violation

SAFE = "/._~-"
AMBIGUOUS_ERRNO = {"ETIMEDOUT"}


def enc(value):
    if isinstance(value, int):
        value = str(value)
    if isinstance(value, str):
        value = value.encode("utf-8", "surrogateescape")
    return urllib.parse.quote_from_bytes(value, safe=SAFE)


def dec(field):
    return urllib.parse.unquote_to_bytes(field).decode("utf-8", "surrogateescape")


class Reply:
    __slots__ = ("op", "args", "invoke", "ret", "ok", "values", "errname", "errno", "errclass", "lost")

    def __init__(self, op, args, invoke, ret, ok=False, values=(), errname=None, errno=None, errclass=None, lost=False):
        self.op, self.args, self.invoke, self.ret = op, list(args), invoke, ret
        self.ok, self.values = ok, list(values)
        self.errname, self.errno, self.errclass, self.lost = errname, errno, errclass, lost

    @property
    def outcome(self):
        if self.ok:
            return "ok"
        if self.lost or self.errname in AMBIGUOUS_ERRNO:
            return "info"
        return "err"

    @property
    def elapsed(self):
        return self.ret - self.invoke

    def describe(self):
        if self.ok:
            return f"{self.op}{tuple(self.args)} -> ok {self.values[:6]}"
        if self.lost:
            return f"{self.op}{tuple(self.args)} -> no reply"
        return f"{self.op}{tuple(self.args)} -> {self.errname}({self.errno}) {self.errclass or ''}".rstrip()

    def payload(self):
        """Model payload: ino for mkdir/create/clone, (ino,type,nlink) for stat, listing for readdir, errname for errors."""
        if not self.ok:
            return self.errname
        if self.op in ("mkdir", "create", "clone"):
            return int(self.values[0])
        if self.op in ("stat", "fstat"):
            return int(self.values[0]), self.values[1], int(self.values[2])
        if self.op == "readdir":
            count = int(self.values[0])
            rows = self.values[1:]
            if len(rows) != 3 * count:
                raise Violation(f"readdir reply has {len(rows)} fields for {count} entries")
            listing = [(rows[3 * i].encode("utf-8", "surrogateescape"), int(rows[3 * i + 1]), rows[3 * i + 2])
                       for i in range(count)]
            return tuple(sorted(listing))
        return None


class Testee:
    """One participant testee process speaking LTP/1."""

    def __init__(self, argv, cwd, env, name, log_path):
        self.name = name
        self.log = open(log_path, "ab")
        self.proc = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=self.log, start_new_session=True)
        self.fd = self.proc.stdout.fileno()
        self.buffer = b""
        self.next_id = 1
        self.dead = False
        self.lock = threading.Lock()

    def _readline(self, deadline):
        while b"\n" not in self.buffer:
            left = deadline - time.monotonic()
            if left <= 0:
                return None
            ready, _, _ = select.select([self.fd], [], [], left)
            if not ready:
                return None
            chunk = os.read(self.fd, 1 << 16)
            if not chunk:
                return None
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        return line

    def call(self, op, *args, timeout=16.0, after_send=None):
        with self.lock:
            rid = str(self.next_id)
            self.next_id += 1
            invoke = time.monotonic()
            if self.dead:
                return Reply(op, args, invoke, invoke, lost=True)
            line = " ".join([rid, enc(op)] + [enc(a) for a in args]) + "\n"
            try:
                self.proc.stdin.write(line.encode())
                self.proc.stdin.flush()
            except OSError:
                self.dead = True
                return Reply(op, args, invoke, time.monotonic(), lost=True)
            # Fault injection is synchronized with the evaluator pipe, independent
            # of the implementation's internal protocol and log messages.
            if after_send is not None:
                after_send()
            raw = self._readline(invoke + timeout)
            ret = time.monotonic()
            if raw is None:
                self.dead = True
                return Reply(op, args, invoke, ret, lost=True)
            fields = raw.decode("ascii", "replace").split(" ")
            if len(fields) < 2 or fields[0] != rid:
                raise Violation(f"testee {self.name} broke LTP/1 framing: {raw[:120]!r}")
            if fields[1] == "ok":
                return Reply(op, args, invoke, ret, ok=True, values=[dec(f) for f in fields[2:]])
            if fields[1] == "err" and len(fields) >= 4:
                try:
                    number = int(fields[3])
                except ValueError:
                    raise Violation(f"testee {self.name} sent a non-numeric errno: {raw[:120]!r}") from None
                return Reply(op, args, invoke, ret, errname=fields[2], errno=number,
                             errclass=fields[4] if len(fields) > 4 else None)
            raise Violation(f"testee {self.name} sent an invalid reply: {raw[:120]!r}")

    def signal(self, sig):
        try:
            os.killpg(self.proc.pid, sig)
        except ProcessLookupError:
            pass

    def pause(self):
        self.signal(signal.SIGSTOP)

    def resume(self):
        self.signal(signal.SIGCONT)

    def kill(self):
        self.signal(signal.SIGCONT)
        self.signal(signal.SIGKILL)
        self.dead = True
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass

    def close(self):
        if not self.dead and self.proc.poll() is None:
            try:
                self.call("quit", timeout=5)
            except Violation:
                pass
        self.kill()
        for stream in (self.proc.stdin, self.proc.stdout):
            try:
                stream.close()
            except OSError:
                pass
        self.log.close()
