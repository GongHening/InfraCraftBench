# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The authoritative runner daemon: job queue, worker supervision, read-only API and control port.

One training job runs at a time. The runner never trains; the worker process does, through idtrain.
Everything the runner knows is in the job store. It can therefore be killed at any point, and it ends
itself on an error it does not expect: the supervisor starts another one, which ends the old worker
and goes on with the job.
"""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import threading
import time
import traceback
from urllib.parse import parse_qs, unquote, urlsplit
import uuid

from . import ckpt, files, processes, rundir, spec
from .registry import Registry
from .store import STATES, Store

DETERMINISM = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
               "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
CANCEL_GRACE_SECONDS = 20.0
MAX_IDLE_RESTARTS = 8      # worker losses in a row without a completed step before the job is failed
PORTS = (8080, 0)          # of the API and of the control port; 0 is any free one


class ApiError(Exception):
    STATUS = {"INVALID_SPEC": 400, "INVALID_ARGUMENT": 400, "NOT_FOUND": 404, "INVALID_STATE": 409,
              "UNAVAILABLE": 503, "INTERNAL": 500}

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code, self.message = code, message

    def body(self) -> dict:
        return {"error": {"code": self.code, "message": self.message, "retryable": self.code == "UNAVAILABLE"}}


class Runner:
    def __init__(self):
        self.local = threading.local()
        self.lock = threading.RLock()          # what happens next with the active job, and self.worker
        self.wake = threading.Event()          # there may be a job to start
        self.stopping = False
        self.worker: subprocess.Popen | None = None
        self.verified: dict[str, dict[int, tuple]] = {}

    @property
    def store(self) -> Store:
        if not hasattr(self.local, "store"):
            self.local.store = Store()
        return self.local.store

    # ------------------------------------------------------------- attempts
    def recover(self) -> None:
        """Take over from an earlier runner: end the processes it left behind, then go on with its job."""
        with self.lock:
            for job in self.store.jobs():
                processes.end_attempt(job)
            for job in self.store.jobs("RUNNING"):
                if job["cancel_requested"]:
                    self.conclude(job, "CANCELLED", "cancelled")
                elif job["worker"] is None:
                    self.launch(job["job_id"], job["attempt_id"])      # begun, but no process of it ever trained
                else:
                    self.replace(job, "runner_killed")

    def schedule(self) -> None:
        """Start the job that has waited longest, when none is active."""
        with self.lock:
            if self.worker is None:
                for job in self.store.jobs("PENDING")[:1]:
                    self.begin(job["job_id"])

    def begin(self, job_id: str, lost: str | None = None) -> None:
        attempt_id = uuid.uuid4().hex
        if self.store.begin_attempt(job_id, attempt_id, lost):
            self.launch(job_id, attempt_id)

    def launch(self, job_id: str, attempt_id: str) -> None:
        """Start the worker of an attempt. It is on record before the training program runs, so that no
        runner can fail to find it."""
        environment = {**DETERMINISM, "IDTRAIN_JOB_ID": job_id, "IDTRAIN_ATTEMPT_ID": attempt_id,
                       "IDTRAIN_JOB_SPEC": str(job_file(job_id)), "IDD_DATA_DIR": str(files.data_dir()),
                       "IDD_CKPT_ROOT": str(files.ckpt_root()), "IDD_TMP_DIR": str(files.tmp_dir()),
                       "TMPDIR": str(files.tmp_dir()), "PYTHONPATH": str(processes.CODEBASE),
                       "PYTHONDONTWRITEBYTECODE": "1", "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                       "HOME": str(files.tmp_dir())}
        (out_read, out_write), (err_read, err_write), (gate_read, gate_write) = os.pipe(), os.pipe(), os.pipe()
        try:
            # The pump owns the read ends and outlives a killed runner, so no worker output is lost.
            pump = processes.spawn("logpump", job_id, str(out_read), str(err_read), pass_fds=(out_read, err_read),
                                   start_new_session=True)
            worker = subprocess.Popen([sys.executable, "-I", "-B", str(processes.CODEBASE / "trainplat/stage.py"),
                                       str(job_file(job_id)), str(gate_read)], pass_fds=(gate_read,),
                                      env=environment, cwd=files.tmp_dir(), stdin=subprocess.DEVNULL,
                                      stdout=out_write, stderr=err_write, start_new_session=True)
            self.store.register(job_id, attempt_id, processes.name_of(worker.pid), processes.name_of(pump.pid))
            os.write(gate_write, b"+")
        except OSError as error:
            # A job whose worker cannot be started must not stay RUNNING without a process.
            self.conclude(self.store.job(job_id), "FAILED", "failed", f"worker could not be started: {error}")
            return
        finally:
            for fd in (out_read, out_write, err_read, err_write, gate_read, gate_write):
                os.close(fd)
        self.worker = worker
        threading.Thread(target=self.watch, args=(worker, job_id), daemon=True).start()

    def watch(self, worker: subprocess.Popen, job_id: str) -> None:
        try:
            code = worker.wait()
            with self.lock:
                if self.stopping:
                    return
                self.worker = None
                self.settle(self.store.job(job_id), code)
            self.wake.set()
        except Exception:
            traceback.print_exc()
            os._exit(1)                                    # the next runner finds the job as it is in the store

    def settle(self, job, code: int) -> None:
        """Decide what follows the end of a worker."""
        processes.end_attempt(job)                         # what it printed is stored before anything else happens
        if job["state"] != "RUNNING":
            return                                         # the worker has failed the job itself (disk-full policy)
        if job["cancel_requested"]:
            self.conclude(job, "CANCELLED", "cancelled")
        elif code < 0:
            self.replace(job, "worker_killed")
        elif code == 0 and job["final_ready"] and job["current_step"] == json.loads(job["spec"])["max_steps"] - 1:
            self.conclude(job, "SUCCEEDED", "succeeded")
        else:
            self.conclude(job, "FAILED", "failed", f"worker exited with status {code}")

    def replace(self, job, lost: str) -> None:
        if lost == "worker_killed" and job["idle_restarts"] >= MAX_IDLE_RESTARTS:
            self.conclude(job, "FAILED", "failed", "worker keeps dying before it completes a step")
        else:
            self.begin(job["job_id"], lost)

    def conclude(self, job, state: str, event: str, failure: str | None = None) -> None:
        """End a job. No later worker puts its checkpoints in order, so that is done here."""
        keep_last = json.loads(job["spec"])["checkpoint"]["keep_last"]
        registry = Registry(self.store, job["job_id"], job["attempt_id"], keep_last)
        registry.recover()
        registry.retain()
        self.store.transition(job["job_id"], state, event, expect=("RUNNING",),
                              details={"code": "INTERNAL"} if failure else None,
                              error={"code": "INTERNAL", "message": failure} if failure else None)

    # ------------------------------------------------------------- control
    def submit(self, text: str) -> dict:
        try:
            job = spec.parse(text)
        except spec.InvalidSpec as error:
            raise ApiError("INVALID_SPEC", str(error)) from error
        job_id = "job-" + secrets.token_hex(8)
        files.make_dirs(job_file(job_id).parent)
        files.replace(job_file(job_id), json.dumps(job).encode())
        self.store.submit(job_id, job)
        self.wake.set()
        return {"job_id": job_id, "state": "PENDING"}

    def cancel(self, job_id: str) -> dict:
        self.existing(job_id)
        if not self.store.transition(job_id, "CANCELLED", "cancelled", expect=("PENDING",)):
            self.store.request_cancel(job_id)              # of no effect unless the job is RUNNING
            job = self.leaving(job_id, "RUNNING", CANCEL_GRACE_SECONDS)
            if job["state"] == "RUNNING":
                processes.end(job["worker"])               # it does not react; watch() does the rest
                self.leaving(job_id, "RUNNING", 8)
        job = self.store.job(job_id)
        if job["state"] == "RUNNING":
            raise ApiError("UNAVAILABLE", "the worker is still being stopped")
        if job["state"] != "CANCELLED":
            raise ApiError("INVALID_STATE", f"job is {job['state']}")
        return self.store.job_view(job)

    def resume(self, job_id: str) -> dict:
        job = self.existing(job_id)
        if not self.store.resume(job_id):
            raise ApiError("INVALID_STATE", f"job is {job['state']}")
        self.wake.set()
        return self.store.job_view(self.leaving(job_id, "PENDING", 5))     # usually RUNNING at once

    def leaving(self, job_id: str, state: str, seconds: float):
        """The job once it is no longer in a state, or as it is when the time is up."""
        deadline = time.monotonic() + seconds
        while (job := self.store.job(job_id))["state"] == state and time.monotonic() < deadline:
            time.sleep(0.05)
        return job

    # -------------------------------------------------------------- queries
    def existing(self, job_id: str):
        job = self.store.job(job_id)
        if job is None:
            raise ApiError("NOT_FOUND", "unknown job")
        return job

    def checkpoints(self, job_id: str) -> dict:
        """The recorded checkpoints whose bytes verify."""
        self.existing(job_id)
        items, seen, verified = [], self.verified.get(job_id, {}), {}
        for row in self.store.checkpoints(job_id):
            step, files_now = row["step"], ckpt.fingerprint(job_id, row["step"])
            if row["status"] != "valid" or files_now is None:
                continue
            mark = (row["attempt_id"], row["manifest_sha256"], files_now)
            if seen.get(step) != mark:                     # new, or its bytes may have changed: read them again
                try:
                    manifest, digest = ckpt.verify(job_id, step)
                except (ckpt.Corrupt, OSError):
                    continue
                if (manifest["attempt_id"], digest) != mark[:2]:
                    continue
            verified[step] = mark
            items.append({"step": step, "attempt_id": row["attempt_id"], "path": str(ckpt.directory(job_id, step)),
                          "manifest_sha256": row["manifest_sha256"], "committed_at_ms": row["committed_at_ms"]})
        self.verified[job_id] = verified
        return {"items": items}

    def prometheus(self) -> str:
        lines = ["# TYPE train_steps_total counter", "# TYPE train_step_duration_seconds gauge",
                 "# TYPE train_checkpoints_total counter", "# TYPE train_restarts_total counter",
                 "# TYPE train_jobs gauge"]
        jobs = self.store.jobs()
        for job in jobs:
            job_id, label = job["job_id"], json.dumps(job["job_id"])
            lines.append(f"train_steps_total{{job={label}}} {self.store.step_count(job_id)}")
            if job["step_seconds"] is not None:
                lines.append(f'train_step_duration_seconds{{job={label},rank="0"}} {job["step_seconds"]!r}')
            for result in ("committed", "failed"):
                value = self.store.counter(job_id, "checkpoints_" + result)
                lines.append(f'train_checkpoints_total{{job={label},result="{result}"}} {value}')
            for reason in ("worker_killed", "runner_killed"):
                value = self.store.counter(job_id, "restarts_" + reason)
                lines.append(f'train_restarts_total{{job={label},reason="{reason}"}} {value}')
        for state in STATES:
            lines.append(f'train_jobs{{state="{state}"}} {sum(job["state"] == state for job in jobs)}')
        return "\n".join(lines) + "\n"

    # ------------------------------------------------------------- shutdown
    def request_stop(self, *_) -> None:
        self.stopping = True                               # all a signal handler may do; main() looks at it

    def stop(self) -> None:
        """End the worker. Its job stays RUNNING in the store, and the next runner goes on with it."""
        with self.lock:
            if self.worker is not None:
                self.worker.kill()
                self.worker.wait()


def job_file(job_id: str) -> Path:
    return files.data_dir() / "jobs" / job_id / "job.json"


def integer(query: dict, name: str, default: int, low: int, high: int) -> int:
    values = query.get(name, [str(default)])
    if len(values) != 1 or not re.fullmatch(r"-?[0-9]{1,19}", values[0]) or not low <= int(values[0]) <= high:
        raise ApiError("INVALID_ARGUMENT", f"{name} must be an integer in [{low}, {high}]")
    return int(values[0])


def handler(runner: Runner, token: str | None):
    """token None serves the public read-only API; otherwise the private control port."""
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def reply(self, status: int, body, content_type="application/json", headers=()):
            payload = body.encode() if isinstance(body, str) else json.dumps(body, allow_nan=False).encode()
            self.send_response(status)
            for name, value in (("Content-Type", content_type), ("Content-Length", str(len(payload))), *headers):
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(payload)

        def guarded(self, action):
            try:
                action()
            except ApiError as error:
                self.reply(ApiError.STATUS[error.code], error.body())
            except BrokenPipeError:
                pass
            except Exception as error:  # never let a query take the runner down
                try:
                    self.reply(500, ApiError("INTERNAL", type(error).__name__ + ": " + str(error)).body())
                except OSError:
                    pass

        def do_GET(self):
            self.guarded(self.get if token is None else self.refuse)

        def do_POST(self):
            self.guarded(self.refuse if token is None else self.post)

        do_PUT = do_DELETE = do_PATCH = lambda self: self.guarded(self.refuse)

        def refuse(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.reply(405, ApiError("INVALID_ARGUMENT", "method not allowed").body(),
                       headers=[("Allow", "GET" if token is None else "POST")])

        def get(self):
            url = urlsplit(self.path)
            parts = [unquote(p) for p in url.path.split("/") if p]
            query = parse_qs(url.query, keep_blank_values=True)
            if parts in (["healthz"], ["readyz"]):
                return self.reply(200, {"ok": True})
            if parts == ["metrics"]:
                return self.reply(200, runner.prometheus(), "text/plain; version=0.0.4")
            if len(parts) not in (4, 5) or parts[:3] != ["api", "v1", "jobs"]:
                raise ApiError("NOT_FOUND", "unknown path")
            job_id = parts[3]
            job = runner.existing(job_id)
            if len(parts) == 4:
                return self.reply(200, runner.store.job_view(job))
            if parts[4] == "checkpoints":
                return self.reply(200, runner.checkpoints(job_id))
            if parts[4] == "events":
                return self.reply(200, runner.store.events(job_id, integer(query, "after_seq", -1, -1, 2**62),
                                                           integer(query, "limit", 100, 1, 1000)))
            if parts[4] == "metrics":
                return self.reply(200, runner.store.metrics(job_id, integer(query, "from_step", 0, 0, 2**62),
                                                            integer(query, "limit", 100, 1, 1000)))
            if parts[4] == "logs":
                return self.reply(200, runner.store.logs(job_id, integer(query, "after_offset", -1, -1, 2**62),
                                                         integer(query, "limit", 100, 1, 1000)))
            raise ApiError("NOT_FOUND", "unknown path")

        def post(self):
            if not secrets.compare_digest(self.headers.get("Authorization", ""), "Bearer " + token):
                raise ApiError("INVALID_ARGUMENT", "control token required")
            length = int(self.headers.get("Content-Length") or 0)
            request = json.loads(self.rfile.read(length) or b"{}")
            action = self.path.rsplit("/", 1)[-1]
            if action == "submit":
                return self.reply(200, runner.submit(request["text"]))
            if action == "cancel":
                return self.reply(200, runner.cancel(request["job_id"]))
            if action == "resume":
                return self.reply(200, runner.resume(request["job_id"]))
            raise ApiError("NOT_FOUND", "unknown control action")

    return Handler


class Server(ThreadingHTTPServer):
    allow_reuse_address = daemon_threads = True
    request_queue_size = 128


def serve(runner: Runner, token: str | None, port: int) -> int:
    """Answer on the given port, or on any free one if it is taken; returns the port."""
    try:
        server = Server(("127.0.0.1", port), handler(runner, token))
    except OSError:
        server = Server(("127.0.0.1", 0), handler(runner, token))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server.server_address[1]


def main() -> int:
    rundir.take("runner", wait=True)
    # A restarted runner keeps its addresses when it can, so clients need not look them up again.
    ports = rundir.read("runner").get("ports", PORTS)
    rundir.announce("runner", ports=ports)                 # without an address: at work, but not ready
    files.make_dirs(files.data_dir() / "jobs")
    files.make_dirs(files.ckpt_root())
    Store.create()
    runner = Runner()
    signal.signal(signal.SIGTERM, runner.request_stop)
    runner.recover()
    token = secrets.token_hex(24)
    ports = [serve(runner, None, ports[0]), serve(runner, token, ports[1])]
    rundir.announce("runner", ports=ports, api_url=f"http://127.0.0.1:{ports[0]}",
                    control_url=f"http://127.0.0.1:{ports[1]}", token=token)
    while not runner.stopping:
        runner.schedule()
        runner.wake.wait(0.5)
        runner.wake.clear()
    runner.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
