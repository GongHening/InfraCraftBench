"""Private node-agent subset needed by the Halyard deployer."""
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit

sys.path.insert(0, "/opt/cb-runner")
from cb_sandbox import Processes

participant = Processes(65534)
APP = Path("/app")
TOKEN = Path("/agent-token").read_text()
SERVICES = {}
LOCK = threading.RLock()


class Service:
    def __init__(self, spec):
        self.spec = spec
        self.stopped = False
        self.released = threading.Event()  # Cleared while the evaluator holds a killed service down.
        self.released.set()
        self.starts = []
        self.process = None
        self.log = (Path("/logs") / (spec["name"] + ".log")).open("ab")
        self.start()
        threading.Thread(target=self.supervise, daemon=True).start()

    def start(self):
        keys = ("PATH", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "INFRACRAFTBENCH_LIB_DIR",
                "HALYARD_SIMTOK_MERGES", "PYTHONDONTWRITEBYTECODE")
        env = {key: os.environ[key] for key in keys if key in os.environ}
        env.update(HOME="/tmp", IDD_DATA_DIR="/data", IDD_APP_DIR="/app",
                   HALYARD_CATALOG="/app/.halyard-build/catalog/release-catalog.json")
        env.update(self.spec["env"])
        self.process = participant.Popen(self.spec["command"], cwd=APP, env=env, stdin=subprocess.DEVNULL,
                                        stdout=self.log, stderr=self.log, start_new_session=True)
        self.starts.append({"pid": self.process.pid, "unix_ms": time.time_ns() / 1e6})

    def supervise(self):
        while True:
            rc = self.process.wait()
            if rc and self.spec.get("restart") == "on-failure":
                time.sleep(0.2)
            self.released.wait()
            with LOCK:
                if self.stopped or not rc or self.spec.get("restart") != "on-failure":
                    return
                self.start()

    def kill(self, hold):
        """SIGKILL the main process. With hold, it is started again only after a release."""
        process = self.process
        if process.poll() is not None:
            raise ValueError("service already stopped")
        if hold:
            self.released.clear()
        at = time.time_ns() / 1e6
        process.kill()
        return {"pid": process.pid, "unix_ms": at}

    def terminate(self):
        self.stopped = True
        self.released.set()
        process = self.process
        at = time.time_ns() / 1e6
        if process.poll() is None:
            participant.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(5)
            except subprocess.TimeoutExpired:
                participant.killpg(process.pid, signal.SIGKILL)
                process.wait()
        return {"pid": process.pid, "unix_ms": at}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send(self, code, body):
        raw = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def serve(self):
        if not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + TOKEN):
            return self.send(401, {})
        path = urlsplit(self.path).path
        name = path.removeprefix("/v1/services/")
        with LOCK:
            try:
                if self.command == "POST" and path == "/v1/services":
                    size = int(self.headers["Content-Length"])
                    if size > 65536:
                        return self.send(413, {})
                    spec = json.loads(self.rfile.read(size))
                    name = spec["name"]
                    if not re.fullmatch(r"[a-z][a-z0-9-]{0,40}", name) or name in SERVICES:
                        return self.send(409, {})
                    SERVICES[name] = Service(spec)
                    return self.send(201, {"state": "running"})
                name, _, action = name.partition("/")
                service = SERVICES.get(name)
                if service is None:
                    return self.send(404, {})
                if self.command == "POST" and action in ("kill", "hold"):
                    return self.send(200, service.kill(hold=action == "hold"))
                if self.command == "POST" and action == "release":
                    service.released.set()
                    return self.send(200, {})
                if self.command == "DELETE":
                    return self.send(200, service.terminate())
                if self.command == "GET":
                    return self.send(200, {"state": "running" if service.process.poll() is None else "stopped",
                                           "starts": service.starts})
            except (OSError, KeyError, ValueError, TypeError) as error:
                return self.send(400, {"detail": str(error)})
        return self.send(404, {})

    do_GET = do_POST = do_DELETE = serve


ThreadingHTTPServer(("0.0.0.0", 8765), Handler).serve_forever()
