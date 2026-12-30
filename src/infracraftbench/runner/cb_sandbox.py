"""A separate Docker participant for native CLI, SDK and local-cluster checks.

The adapter starts both containers. Only the evaluator sees the grading tree
and output. The participant owns a private PID namespace. It accepts process
requests over a root-only socket in an anonymous volume, never over TCP.
"""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import select
import signal
import socket
import socketserver
import stat
import subprocess
import sys
import threading
import time
import uuid
from types import SimpleNamespace

CONTROL = "/run/cb-process"
SOCKET = CONTROL + "/control"
SCRIPT = "/opt/cb-runner/cb_sandbox.py"
LIMIT = 128 * 1024


@contextmanager
def participant(engine, image, label, role, *, options=(), exchange=None,
                scratch=None, name=None, network="none", loopback=True, channel=CONTROL,
                executable="python3"):
    """Yield only evaluator flags. options are the participant's mount allowlist and limits."""
    if exchange is not None and scratch is not None:
        raise ValueError("use only one participant workspace")
    name = name or "cb-participant-" + uuid.uuid4().hex[:16]
    helper = ["-v", f"{Path(__file__).resolve()}:{SCRIPT}:ro"]
    work = ["-v", f"{exchange}:/candidate:rw"] if exchange else []
    private = []
    if scratch:
        private = ["--mount", "type=volume,dst=/candidate,volume-driver=local,"
                   f"volume-opt=type=tmpfs,volume-opt=device=tmpfs,volume-opt=o=size={scratch}"]
    command = [*engine, "run", "--pull=never", "--init", "-d", "--name", name,
               "--label", label, "--label", "org.infracraftbench.role=" + role,
               "--network", network, "--read-only", "--security-opt", "no-new-privileges",
               "--user", "0:0", "--cap-drop", "ALL", "--cap-add", "SETUID", "--cap-add", "SETGID",
               "--cap-add", "KILL", "--tmpfs", "/tmp:rw,nosuid,nodev,size=1g,mode=1777",
               "-v", CONTROL, *helper, *work, *private, *options, "--entrypoint", executable, image, "-I", "-B", SCRIPT]
    try:
        subprocess.run(command, capture_output=True, check=True, timeout=60)
        info = subprocess.run([*engine, "inspect", name], capture_output=True, check=True, timeout=20)
        volumes = {m["Destination"]: m["Name"] for m in json.loads(info.stdout)[0]["Mounts"]
                   if m["Type"] == "volume"}
        flags = [*work, "-v", f"{volumes[CONTROL]}:{channel}:ro"]
        if channel == CONTROL:
            flags += helper
        if scratch:
            flags += ["-v", f"{volumes['/candidate']}:/candidate:rw"]
        if loopback:
            flags += ["--network", "container:" + name]
        yield flags
    finally:
        removed = subprocess.run([*engine, "rm", "-fv", name], capture_output=True, timeout=30)
        if removed.returncode and sys.exc_info()[0] is None:
            removed.check_returncode()


def _socket(channel):
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    # docker run -d can return before Python has bound the socket.
    for _ in range(100):
        try:
            connection.connect(channel + "/control")
            return connection
        except (FileNotFoundError, ConnectionRefusedError):
            time.sleep(0.05)
    connection.close()
    raise RuntimeError("participant process service unavailable")


def _status(pid, uid):
    if type(pid) is not int or pid <= 1:
        raise ProcessLookupError(pid)
    path = Path(f"/proc/{pid}/status")
    try:
        status = path.read_text()
    except (FileNotFoundError, ProcessLookupError):
        raise ProcessLookupError(pid) from None
    if next(line.split()[1] for line in status.splitlines() if line.startswith("Uid:")) != str(uid):
        raise ProcessLookupError(pid)
    return status


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        conn = self.request
        raw, fds, flags, _ = socket.recv_fds(conn, LIMIT, 3, socket.MSG_CMSG_CLOEXEC)
        try:
            if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
                raise ValueError("truncated process request")
            req = json.loads(raw)
            uid = req["uid"]
            if type(uid) is not int or not 1 <= uid <= 65534:
                raise ValueError("invalid participant uid")
            if "pid" in req:
                status = _status(req["pid"], uid)
                if "signal" in req:
                    send = os.killpg if req["group"] else os.kill
                    send(req["pid"], req["signal"])
                conn.send(status.encode())
                return
            stdin, stdout, stderr = fds
            process = subprocess.Popen(req["argv"], cwd=req["cwd"], env=req["env"],
                                       stdin=stdin, stdout=stdout, stderr=stderr, start_new_session=True,
                                       user=uid, group=uid, extra_groups=())
        except (ProcessLookupError, PermissionError):
            conn.send(b"missing")
            return
        except (OSError, ValueError) as error:
            conn.send(f"error: {error}".encode())
            return
        finally:
            for fd in fds:
                os.close(fd)
        try:
            conn.send(str(process.pid).encode())
            pidfd = os.pidfd_open(process.pid)
            try:
                if conn in select.select([conn, pidfd], [], [])[0]:
                    return
            finally:
                os.close(pidfd)
            conn.send(str(process.wait()).encode())
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()


class Server(socketserver.ThreadingUnixStreamServer):
    socket_type = socket.SOCK_SEQPACKET
    daemon_threads = True
    request_queue_size = 128


def _copy_log(source, dest):
    with os.fdopen(source, "rb", buffering=0) as reader:
        while chunk := reader.read(65536):
            while chunk:
                chunk = chunk[os.write(dest, chunk):]


def _proxy(request, ready, channel):
    # Pass protocol pipes directly, but keep open evidence files entirely
    # inside the evaluator. Log writers cannot seek or truncate them.
    streams, pumps = [0, 1, 2], []
    for fd in streams.copy():
        mode = os.fstat(fd).st_mode
        if stat.S_ISFIFO(mode) or stat.S_ISCHR(mode):
            continue
        if not fd or not stat.S_ISREG(mode):
            raise ValueError("unexpected participant standard stream")
        source, streams[fd] = os.pipe()
        thread = threading.Thread(target=_copy_log, args=(source, fd), daemon=True)
        thread.start()
        pumps.append(thread)
    with _socket(channel) as conn:
        socket.send_fds(conn, [request.encode()], streams)
        for fd in streams:
            os.close(fd)
        reply = conn.recv(4096)
        os.write(ready, reply)
        os.close(ready)
        if not reply.isdigit():
            return 125
        code = int(conn.recv(32))
        for thread in pumps:
            thread.join(0.2)
        if code < 0:
            os.kill(os.getpid(), -code)
        return code


class Processes:
    """Replace subprocess and signal calls in modules that launch participants."""
    def __init__(self, uid, channel=CONTROL):
        self.uid = uid
        self.channel = channel

    def _uid(self):
        return self.uid() if callable(self.uid) else self.uid

    def _command(self, pid, **options):
        with _socket(self.channel) as conn:
            conn.send(json.dumps(dict(pid=pid, uid=self._uid(), **options)).encode())
            data = conn.recv(LIMIT)
            if data == b"missing":
                raise ProcessLookupError(pid)
            if not data or data.startswith(b"error:"):
                raise RuntimeError(f"participant control failed: {data!r}")
            return data.decode()

    def status(self, pid):
        return self._command(pid)

    def kill(self, pid, sig):
        self._command(pid, signal=sig, group=False)

    def killpg(self, pid, sig):
        self._command(pid, signal=sig, group=True)

    def Popen(self, argv, *, cwd, env=None, start_new_session=True, **kwargs):
        request = json.dumps(dict(argv=list(map(os.fspath, argv)), cwd=os.fspath(cwd),
                                  env=None if env is None else {k: str(v) for k, v in env.items()},
                                  uid=self._uid()))
        return Child(self, request, **kwargs)

    def install(self, *modules):
        for module in modules:
            # Fail closed if a new check introduces another subprocess API.
            module.subprocess = SimpleNamespace(Popen=self.Popen, PIPE=subprocess.PIPE,
                                                DEVNULL=subprocess.DEVNULL, STDOUT=subprocess.STDOUT,
                                                TimeoutExpired=subprocess.TimeoutExpired)
            module.os = _Override(os, kill=self.kill, killpg=self.killpg)


class _Override:
    def __init__(self, original, **overrides):
        self.original = original
        vars(self).update(overrides)

    def __getattr__(self, key):
        return getattr(self.original, key)


class Child:
    """Keep normal Popen pipes, timeouts and communicate, with a participant PID."""
    def __init__(self, processes, request, **kwargs):
        self.processes = processes
        read, write = os.pipe()
        try:
            try:
                self.proxy = subprocess.Popen([sys.executable, "-I", "-B", SCRIPT, request, str(write), processes.channel],
                                              pass_fds=(write,), **kwargs)
            finally:
                os.close(write)
            if not select.select([read], [], [], 30)[0]:
                self.proxy.kill()
                self.proxy.wait()
                raise RuntimeError("participant launch timed out")
            reply = os.read(read, 4096)
            if not reply.isdigit():
                self.proxy.wait()
                raise OSError(f"participant launch failed: {reply!r}")
            self.pid = int(reply)
        finally:
            os.close(read)

    def __getattr__(self, key):
        return getattr(self.proxy, key)

    def status(self):
        return self.processes.status(self.pid)

    def send_signal(self, sig):
        self.processes.kill(self.pid, sig)

    def terminate(self):
        self.send_signal(signal.SIGTERM)

    def kill(self):
        self.send_signal(signal.SIGKILL)


if __name__ == "__main__":
    if len(sys.argv) > 1:
        sys.exit(_proxy(sys.argv[1], int(sys.argv[2]), sys.argv[3]))
    os.chmod(CONTROL, 0o700)
    with Server(SOCKET, Handler) as server:
        os.chmod(SOCKET, 0o600)
        server.serve_forever()
