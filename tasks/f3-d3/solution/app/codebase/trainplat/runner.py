# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Controller job API, persistence and rank process launch constants."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler
import json
import os
from pathlib import Path
import secrets
import sys
import threading
import time
from urllib.parse import parse_qs, unquote, urlsplit

from . import ckpt, spec
from .store import Store, data_dir

WORKER = "/opt/infracraftbench/torch-venv/bin/python"
SCRIPT = "/opt/idd/train/train.py"
DETERMINISM = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
               "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
FENCED_EXIT, FAILED_EXIT, CANCELLED_EXIT = 76, 75, 74
CODEBASE = Path(__file__).resolve().parent.parent
RUN_DIR = data_dir() / "run"
MAX_IDLE_RESTARTS = 8      # restarts in a row that completed no step before the job is failed


class ApiError(Exception):
    STATUS = {"INVALID_SPEC": 400, "INVALID_ARGUMENT": 400, "NOT_FOUND": 404, "INVALID_STATE": 409,
              "UNAVAILABLE": 503, "INTERNAL": 500}

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code, self.message = code, message

    def body(self) -> dict:
        return {"error": {"code": self.code, "message": self.message, "retryable": self.code == "UNAVAILABLE"}}


def process_ticks(pid: int) -> int | None:
    try:
        text = Path(f"/proc/{pid}/stat").read_text()
        fields = text[text.rfind(")") + 2:].split()
        return None if fields[0] == "Z" else int(fields[19])
    except (OSError, ValueError, IndexError):
        return None


def write_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with open(temporary, "w") as stream:
        stream.write(text)
        stream.flush()
        os.fsync(stream.fileno())
    os.rename(temporary, path)
    ckpt.fsync_dir(path.parent)


class Runner:
    def __init__(self):
        self.local = threading.local()
        self.lock = threading.RLock()          # scheduling decisions and the worker handle
        self.wake = threading.Event()
        self.stopping = False
        self.verified: dict[tuple[str, int, str], tuple] = {}

    @property
    def store(self) -> Store:
        if not hasattr(self.local, "store"):
            self.local.store = Store()
        return self.local.store

    def restart(self, job_id: str, reason: str) -> None:
        row = self.store.job(job_id)
        progressed = row["current_step"]
        idle = self.store.counter(job_id, "idle_restarts")
        last = self.store.counter(job_id, "restart_step")
        with self.store.tx() as db:
            self.store._bump(db, job_id, "restarts_" + reason)
            self.store._emit(db, job_id, "restart", {"reason": reason, "previous_attempt_id": row["attempt_id"]},
                             row["attempt_id"])
            # Remember the progress seen at this restart to detect an attempt that never completes a step.
            db.execute("INSERT INTO counters VALUES(?,?,?) ON CONFLICT(job_id,name) DO UPDATE SET value=excluded.value",
                       (job_id, "restart_step", progressed + 1))
            db.execute("INSERT INTO counters VALUES(?,?,?) ON CONFLICT(job_id,name) DO UPDATE SET value=excluded.value",
                       (job_id, "idle_restarts", idle + 1 if last == progressed + 1 else 0))
        if idle + 1 > MAX_IDLE_RESTARTS and last == progressed + 1:
            self.store.transition(job_id, "FAILED", event="failed", expect=("RUNNING",), worker_pid=None,
                                  worker_ticks=None, details={"code": "INTERNAL"},
                                  error={"code": "INTERNAL", "message": "worker keeps dying before completing a step"})
            return
        self.launch(job_id, first=False)

    # ------------------------------------------------------------- control
    def submit(self, text: str) -> dict:
        try:
            job = spec.parse(text)
        except spec.InvalidSpec as error:
            raise ApiError("INVALID_SPEC", str(error)) from error
        job_id = "job-" + secrets.token_hex(8)
        write_atomic(data_dir() / "jobs" / job_id / "job.json", json.dumps(job))
        view = self.store.submit(job_id, job)
        self.wake.set()
        return {"job_id": view["job_id"], "state": view["state"]}

    def cancel(self, job_id: str) -> dict:
        row = self.existing(job_id)
        if row["state"] in ("SUCCEEDED", "FAILED"):
            raise ApiError("INVALID_STATE", f"job is {row['state']}")
        if row["state"] == "PENDING":
            with self.lock:   # the scheduler must not start it at the same moment
                self.store.transition(job_id, "CANCELLED", event="cancelled", expect=("PENDING",))
        with self.lock:
            row = self.store.job(job_id)
            if row["state"] == "RUNNING":
                self.store.update(job_id, cancel_requested=1)
                self.fence(row)
                self.store.transition(job_id, "CANCELLED", event="cancelled", expect=("RUNNING",))
        self.wake.set()
        return self.store.job_view(self.store.job(job_id))

    def resume(self, job_id: str) -> dict:
        row = self.existing(job_id)
        if row["state"] not in ("FAILED", "CANCELLED"):
            raise ApiError("INVALID_STATE", f"job is {row['state']}")
        moved = self.store.transition(job_id, "PENDING", event="resumed", expect=("FAILED", "CANCELLED"),
                                      cancel_requested=0, final_ready=0)
        if not moved:
            raise ApiError("INVALID_STATE", "job state changed")
        self.wake.set()
        deadline = time.monotonic() + 5      # usually RUNNING by the time the caller looks
        while self.store.job(job_id)["state"] == "PENDING" and time.monotonic() < deadline:
            time.sleep(0.05)
        return self.store.job_view(self.store.job(job_id))

    # -------------------------------------------------------------- queries
    def existing(self, job_id: str):
        row = self.store.job(job_id)
        if row is None:
            raise ApiError("NOT_FOUND", "unknown job")
        return row

    def checkpoints(self, job_id: str) -> dict:
        self.existing(job_id)
        rows = self.store.db.execute("SELECT * FROM checkpoints WHERE job_id=? AND status='valid' ORDER BY step",
                                     (job_id,)).fetchall()
        items = []
        for row in rows:
            directory = ckpt.job_dir(job_id) / str(row["step"])
            key = (job_id, row["step"], row["attempt_id"])
            mark = ckpt.fingerprint(directory)
            if mark is None:
                continue
            if self.verified.get(key) != mark:      # new, or its bytes may have changed: read them again
                try:
                    manifest, digest = ckpt.verify(directory, job_id, row["step"])
                except (ckpt.Corrupt, OSError):
                    self.verified.pop(key, None)
                    continue
                if manifest["attempt_id"] != row["attempt_id"] or digest != row["manifest_sha256"]:
                    continue
                self.verified[key] = mark
            items.append({"step": row["step"], "attempt_id": row["attempt_id"], "path": str(directory),
                          "manifest_sha256": row["manifest_sha256"], "committed_at_ms": row["committed_at_ms"]})
        return {"items": items}

    def logs(self, job_id: str, after_offset: int, limit: int) -> dict:
        self.existing(job_id)
        rows = self.store.db.execute(
            "SELECT seq AS offset,attempt_id,rank,stream,text FROM durable_logs WHERE job_id=? AND seq>? ORDER BY seq LIMIT ?",
            (job_id, after_offset, limit + 1)).fetchall()
        items = [dict(row) for row in rows[:limit]]
        return {"items": items, "next_offset": items[-1]["offset"] if len(rows) > limit else None}

    def prometheus(self) -> str:
        lines = ["# TYPE train_steps_total counter", "# TYPE train_step_duration_seconds gauge",
                 "# TYPE train_checkpoints_total counter", "# TYPE train_restarts_total counter",
                 "# TYPE train_jobs gauge"]
        rows = self.store.jobs()
        for row in rows:
            job = json.dumps(row["job_id"])
            lines.append(f"train_steps_total{{job={job}}} {self.store.step_count(row['job_id'])}")
            clocks = self.store.db.execute(
                "SELECT s.rank,s.step,s.duration,s.end_ns FROM rank_steps s JOIN metrics m USING(job_id,step,attempt_id) "
                "WHERE s.job_id=? ORDER BY s.step DESC,s.rank", (row["job_id"],)).fetchall()
            last = {}
            ends = {}
            for clock in clocks:
                last.setdefault(clock["rank"], clock["duration"])
                ends[clock["step"]] = max(ends.get(clock["step"], 0), clock["end_ns"])
                if len(ends) > 30:
                    ends.pop(clock["step"])
                    break
            for rank, duration in sorted(last.items()):
                lines.append(f'train_step_duration_seconds{{job={job},rank="{rank}"}} {duration!r}')
            throughput = 0.0
            if len(ends) > 1:
                throughput = 32 * (len(ends) - 1) * 1e9 / (ends[max(ends)] - ends[min(ends)])
            lines.append(f'train_samples_per_second{{job={job}}} {throughput!r}')
            for result in ("committed", "failed"):
                value = self.store.counter(row["job_id"], "checkpoints_" + result)
                lines.append(f'train_checkpoints_total{{job={job},result="{result}"}} {value}')
            for reason in ("worker_killed", "runner_killed", "worker_unavailable"):
                value = self.store.counter(row["job_id"], "restarts_" + reason)
                lines.append(f'train_restarts_total{{job={job},reason="{reason}"}} {value}')
        for state in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"):
            lines.append(f'train_jobs{{state="{state}"}} {sum(r["state"] == state for r in rows)}')
        return "\n".join(lines) + "\n"

def integer(query: dict, name: str, default: int, low: int, high: int) -> int:
    values = query.get(name)
    if values is None:
        return default
    if len(values) != 1 or not values[0].lstrip("-").isdigit() or not low <= int(values[0]) <= high:
        raise ApiError("INVALID_ARGUMENT", f"{name} must be an integer in [{low}, {high}]")
    return int(values[0])


def handler(runner: Runner, token: str | None):
    """token None serves the public read-only API; otherwise the private control port."""
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def reply(self, status: int, body, content_type="application/json"):
            payload = body.encode() if isinstance(body, str) else json.dumps(body, allow_nan=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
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
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            self.send_response(405)
            self.send_header("Allow", "GET" if token is None else "POST")
            payload = json.dumps(ApiError("INVALID_ARGUMENT", "method not allowed").body()).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def get(self):
            url = urlsplit(self.path)
            parts = [unquote(p) for p in url.path.split("/") if p]
            query = parse_qs(url.query, keep_blank_values=True)
            if parts in (["healthz"], ["readyz"]):
                return self.reply(200, {"ok": True})
            if parts == ["metrics"]:
                return self.reply(200, runner.prometheus(), "text/plain; version=0.0.4")
            if len(parts) < 4 or parts[:3] != ["api", "v1", "jobs"] or len(parts) > 5:
                raise ApiError("NOT_FOUND", "unknown path")
            job_id = parts[3]
            if len(parts) == 4:
                return self.reply(200, runner.store.job_view(runner.existing(job_id)))
            runner.existing(job_id)
            if parts[4] == "checkpoints":
                return self.reply(200, runner.checkpoints(job_id))
            if parts[4] == "events":
                return self.reply(200, runner.store.events(job_id, integer(query, "after_seq", -1, -1, 2**62),
                                                           integer(query, "limit", 100, 1, 1000)))
            if parts[4] == "metrics":
                return self.reply(200, runner.store.metrics(job_id, integer(query, "from_step", 0, 0, 2**62),
                                                            integer(query, "limit", 100, 1, 1000)))
            if parts[4] == "logs":
                return self.reply(200, runner.logs(job_id, integer(query, "after_offset", -1, -1, 2**62),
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


def main() -> int:
    from . import gang, nodes
    if os.environ["IDD_NODE_ROLE"] == "worker":
        return nodes.serve()
    return gang.serve()

if __name__ == "__main__":
    sys.exit(main())
