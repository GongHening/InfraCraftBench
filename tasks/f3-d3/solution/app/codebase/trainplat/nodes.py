# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""One local training slot. Only the authoritative controller can allocate or fence it."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
from urllib.request import build_opener, ProxyHandler, Request

from . import runner
from .store import ckpt_root, data_dir, tmp_dir

AGENT_PORT = 18720
CONTROL_PORT = 18721
http = build_opener(ProxyHandler({}))


def topology():
    return json.loads(Path(os.environ["IDD_TOPOLOGY_FILE"]).read_text())["nodes"]


def address(node):
    return node["address"]


def post(url, record, timeout=5):
    request = Request(url, data=json.dumps(record, allow_nan=False).encode(),
                      headers={"Content-Type": "application/json"}, method="POST")
    with http.open(request, timeout=timeout) as response:
        return json.load(response)


class Slot:
    def __init__(self):
        self.lock = threading.RLock()
        self.process = None
        self.pump = None
        self.attempt = None
        self.reader = None
        self.identity = data_dir() / "run" / "slot.json"
        # A local agent restart must fence its previous child's kernel identity.
        if self.identity.exists():
            old = json.loads(self.identity.read_text())
            pid = old["pid"]
            if runner.process_ticks(pid) == old["ticks"] and old["ticks"] is not None:
                os.kill(pid, signal.SIGKILL)
                while runner.process_ticks(pid) == old["ticks"]:
                    threading.Event().wait(.02)
            self.identity.unlink()

    def launch(self, request):
        with self.lock:
            attempt = request["attempt"]
            if self.attempt == attempt:
                return self.status(request)
            retired = data_dir() / "run" / "fenced" / attempt
            if retired.exists():
                raise ValueError("attempt already fenced")
            if self.process is not None and self.process.poll() is None:
                raise RuntimeError("slot is occupied")
            job_id, rank, spec = request["job"], request["rank"], request["spec"]
            script = request.get("script", runner.SCRIPT)
            if script not in (runner.SCRIPT, "/opt/idd/train/loader_probe.py"):
                raise ValueError("unsupported immutable worker entrypoint")
            job_file = data_dir() / "jobs" / job_id / "job.json"
            runner.write_atomic(job_file, json.dumps(spec))
            env = {**runner.DETERMINISM, "IDTRAIN_JOB_ID": job_id, "IDTRAIN_ATTEMPT_ID": attempt,
                   "IDTRAIN_RANK": str(rank), "IDTRAIN_WORLD_SIZE": str(spec["world_size"]),
                   "IDTRAIN_JOB_SPEC": str(job_file), "IDTRAIN_CONTROL": request["control"],
                   "IDTRAIN_RDZV": request["rendezvous"], "IDD_DATA_DIR": str(data_dir()),
                   "IDD_CKPT_ROOT": str(ckpt_root()), "IDD_TMP_DIR": str(tmp_dir()),
                   "IDD_TOPOLOGY_FILE": os.environ["IDD_TOPOLOGY_FILE"],
                   "IDD_NODE_ID": os.environ["IDD_NODE_ID"], "IDD_NODE_ROLE": "worker",
                   "PYTHONPATH": str(runner.CODEBASE), "PYTHONDONTWRITEBYTECODE": "1",
                   "TMPDIR": str(tmp_dir()), "HOME": str(tmp_dir()), "PATH": os.defpath}
            if os.environ.get("GLOO_SOCKET_IFNAME"):
                env["GLOO_SOCKET_IFNAME"] = os.environ["GLOO_SOCKET_IFNAME"]
            self.reader = job_file.parent / (attempt + ".log")
            pipes = [os.pipe(), os.pipe()]
            try:
                reads, writes = zip(*pipes)
                self.pump = subprocess.Popen([sys.executable, "-B", "-m", "trainplat.logpump",
                                              str(self.reader), *(str(fd) for fd in reads)],
                                             pass_fds=reads, cwd=runner.CODEBASE,
                                             stdin=subprocess.DEVNULL, start_new_session=True)
                self.process = subprocess.Popen([runner.WORKER, script, "--job", str(job_file)],
                                                cwd=tmp_dir(), env=env, stdin=subprocess.DEVNULL,
                                                stdout=writes[0], stderr=writes[1], start_new_session=True)
            finally:
                for pipe in pipes:
                    for fd in pipe:
                        os.close(fd)
            self.attempt = attempt
            runner.write_atomic(self.identity, json.dumps({"pid": self.process.pid,
                                "ticks": runner.process_ticks(self.process.pid)}))
            return self.status(request)

    def status(self, request):
        with self.lock:
            if self.attempt != request["attempt"] or self.process is None:
                return {"launched": False, "exit": None, "rows": []}
            code = self.process.poll()
            if code is not None and self.pump:
                self.pump.wait(timeout=5)
            position = request.get("position", 0)
            rows = []
            if self.reader.is_file():
                with self.reader.open("rb") as stream:
                    stream.seek(position)
                    for line in stream:
                        if not line.endswith(b"\n"):
                            break
                        rows.append({"position": position, **json.loads(line)})
                        position += len(line)
                        if len(rows) >= 500:
                            break
            return {"launched": True, "exit": code, "rows": rows, "position": position}

    def fence(self, request):
        with self.lock:
            attempt = request["attempt"]
            path = data_dir() / "run" / "fenced" / attempt
            if not path.exists():
                runner.write_atomic(path, "")
            if self.attempt == attempt and self.process is not None:
                if self.process.poll() is None:
                    self.process.kill()
                self.process.wait()
            return self.status(request)


def dispatch(slot, controller):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, status, value):
            data = json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path in ("/healthz", "/readyz"):
                self.reply(200, {"ok": True})
            else:
                self.reply(404, {})

        def do_POST(self):
            action = self.path.strip("/")
            if self.client_address[0] != controller or action not in ("launch", "status", "fence"):
                return self.reply(403, {})
            try:
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                return self.reply(200, getattr(slot, action)(data))
            except (OSError, RuntimeError, ValueError, KeyError) as error:
                return self.reply(409, {"error": str(error)})
    return Handler


def serve():
    slot = Slot()
    controller = next(n for n in topology() if n["role"] == "controller")
    local = next(n for n in topology() if n["id"] == os.environ["IDD_NODE_ID"])
    server = ThreadingHTTPServer((address(local), AGENT_PORT), dispatch(slot, address(controller)))
    def stop(*_):
        if slot.attempt:
            slot.fence({"attempt": slot.attempt})
        os._exit(0)
    signal.signal(signal.SIGTERM, stop)
    runner.write_atomic(runner.RUN_DIR / "endpoints.json", json.dumps({
        "api_url": f"http://{address(local)}:{AGENT_PORT}", "runner_pid": os.getpid()}))
    server.serve_forever()
