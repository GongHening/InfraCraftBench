"""Run each SDK adapter in a sidecar without evaluator mounts."""
import json
import os
from pathlib import Path
import socketserver
import struct
import subprocess
import tempfile
import threading

ROOT = Path("/app/.idd-build")
LANGUAGES = {"go", "python", "typescript"}


def receive(sock, length):
    result = bytearray()
    while len(result) < length:
        chunk = sock.recv(length - len(result))
        if not chunk:
            raise EOFError
        result.extend(chunk)
    return bytes(result)


def message(sock):
    header = receive(sock, 4)
    size = struct.unpack(">I", header)[0]
    if size > 2097152:
        raise ValueError("adapter message exceeds frame bound")
    return header + receive(sock, size)


def read_file(stream, size):
    value = stream.read(size)
    if len(value) != size:
        raise EOFError
    return value


class Session(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(12)
        with self.server.slots, tempfile.TemporaryDirectory() as work:
            proc = None
            try:
                request = json.loads(message(self.request)[4:])
                if request["language"] not in LANGUAGES or request["token"] != self.server.token:
                    return
                exe = ROOT / self.server.executables[request["language"]]
                if not exe.resolve().is_relative_to(ROOT):
                    return
                config = Path(work) / "endpoints.json"
                config.write_text(json.dumps(request["endpoints"]))
                proc = subprocess.Popen(
                    [exe, "--endpoints", config], cwd=work, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    start_new_session=True,
                )
                while True:
                    proc.stdin.write(message(self.request))
                    proc.stdin.flush()
                    header = read_file(proc.stdout, 4)
                    length = struct.unpack(">I", header)[0]
                    if length > 2097152:
                        raise ValueError("adapter response exceeds frame bound")
                    self.request.sendall(header + read_file(proc.stdout, length))
            except (EOFError, OSError, ValueError, KeyError):
                return
            finally:
                if proc is not None and proc.poll() is None:
                    try:
                        os.killpg(proc.pid, 9)
                    except ProcessLookupError:
                        pass
                    proc.wait(timeout=2)


with socketserver.ThreadingTCPServer(("0.0.0.0", 9090), Session) as server:
    server.daemon_threads = True
    server.slots = threading.BoundedSemaphore(4)
    auth = json.loads(Path("/sdk-auth.json").read_text())
    server.token = auth["token"]
    server.executables = {
        row["language"]: row["executable"] for row in json.loads((ROOT / "sdk/manifest.json").read_text())["sdks"]
    }
    server.serve_forever()
