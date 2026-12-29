# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Coordinate rank cohorts. A job owns its worker allocation until the last rank exits."""
from collections import Counter
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import signal
import sys
import threading
import time
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from osprey_format import parity, shards
from osprey_format.common import Invalid, manifest_at
from osprey_format.layout import BLOCK, WORLDS, layout, ownership

REASONS = ("uncommitted", "invalid_manifest", "layout_mismatch", "job_state_invalid", "shard_missing",
           "shard_size_mismatch", "shard_checksum_mismatch", "shard_header_invalid", "unsupported_encoding",
           "block_checksum_mismatch")
BUCKETS = ("0.5", "1", "2", "5", "10", "30", "60", "120", "+Inf")


def now_ms():
    return time.time_ns() // 1_000_000


class Error(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code = status, code


def check(ok, status, code, detail):
    if not ok:
        raise Error(status, code, detail)


def integer(x, lo, hi):
    return type(x) is int and lo <= x <= hi


def validate(spec, workers):
    required = {"name", "seed", "world_size", "max_steps", "model", "checkpoint"}
    valid = (isinstance(spec, dict) and required <= set(spec) <= required | {"init_from"}
             and isinstance(spec["name"], str) and re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", spec["name"])
             and integer(spec["seed"], 0, 2**31 - 1) and integer(spec["max_steps"], 1, 100000))
    check(valid, 400, "invalid_job", "invalid submission fields")
    model, checkpoint = spec["model"], spec["checkpoint"]
    fields = {"interval_steps", "keep_last"}
    check(isinstance(model, dict) and set(model) == {"memory_log2_rows", "memory_warmup_steps"}
          and integer(model["memory_log2_rows"], 12, 20) and integer(model["memory_warmup_steps"], 0, 1000)
          and isinstance(checkpoint, dict) and fields <= checkpoint.keys() <= fields | {"parity"}
          and ("parity" not in checkpoint or checkpoint["parity"] == parity.SCHEME)
          and integer(checkpoint["interval_steps"], 1, 10000) and integer(checkpoint["keep_last"], 1, 100),
          400, "invalid_job", "invalid model or checkpoint")
    check(type(spec["world_size"]) is int and spec["world_size"] in WORLDS,
          400, "invalid_world_size", "world size must divide 12")
    check(spec["world_size"] <= workers, 409, "insufficient_workers", "worker capacity")
    source = spec.get("init_from")
    if source is not None:
        formats = ["osprey-ckpt-v1", "osprey-ckpt-v2"]
        if checkpoint.get("parity") == parity.SCHEME:
            formats.append(parity.FORMAT)
        check(isinstance(source, dict) and set(source) == {"format", "path"} and isinstance(source["path"], str)
              and 1 <= len(source["path"]) <= 4096 and source["format"] in formats,
              400, "invalid_job", "invalid import")
        path = Path(source["path"])
        root = Path("/shared/osprey/import")
        check("\0" not in source["path"] and path.is_absolute() and path.resolve() != root
              and path.resolve().is_relative_to(root), 400, "invalid_init_from", "import is outside the import root")


def agent(node, endpoint, body=None):
    raw = None if body is None else json.dumps(body).encode()
    port = node.get("agent_port", 8081)
    url = f"http://{node['address']}:{port}/{endpoint}"
    with urlopen(Request(url, raw, {"Content-Type": "application/json"}), timeout=12) as res:
        return json.load(res)


class Job:
    def __init__(self, spec, root):
        self.spec, self.id = spec, "j-" + secrets.token_hex(6)
        self.root = root / self.id
        self.root.mkdir(parents=True)
        self.lease = root / (".attempt-" + self.id)
        self.state, self.attempt, self.world = "QUEUED", None, spec["world_size"]
        self.restarts, self.created, self.step = 0, now_ms(), -1
        self.loss, self.tokens, self.bytes, self.reshards = 0.0, 0, 0, 0
        self.times, self.rejected = [], Counter()
        self.events, self.catalog = [], {}
        self.exits, self.resize, self.cancel, self.import_error = {}, None, False, None
        self.start_count, self.active = 0, []
        self.cv = threading.Condition()
        self.event("submitted", dict(world_size=self.world))

    def event(self, kind, detail):
        msg = dict(seq=len(self.events) + 1, type=kind, at_unix_ms=now_ms(), detail=detail)
        if self.attempt:
            msg["attempt_id"] = self.attempt["id"]
        self.events.append(msg)

    def view(self):
        return dict(id=self.id, state=self.state, spec=self.spec, world_size=self.resize or self.world,
                    attempt=self.attempt, last_completed_step=self.step, last_committed_step=max(self.catalog, default=-1),
                    restarts=self.restarts, created_unix_ms=self.created)

    def fence(self, attempt):
        with self.lease.open("a+") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            stream.seek(0)
            stream.truncate()
            stream.write(attempt)
            stream.flush()
            os.fsync(stream.fileno())

    def recover_step(self):
        for step in sorted(self.catalog, reverse=True):
            path = Path(self.catalog[step]["path"])
            try:
                m = manifest_at(path)
                shards.metadata(path, m)
                shards.verify_files(path, m)
                return step
            except Invalid as error:
                entry = self.catalog.pop(step)
                target = self.root / (".quarantine-" + secrets.token_hex(16))
                if path.exists():
                    path.rename(target)
                    import shutil
                    shutil.rmtree(target)
                self.rejected[error.code] += 1
                self.event("checkpoint_rejected", dict(step=step, reason=error.code,
                                                        transaction_id=entry["transaction_id"]))
        source = self.spec.get("init_from")
        if source:
            try:
                path = Path(source["path"])
                incoming = manifest_at(path)
                if incoming.get("format") != source["format"]:
                    raise Invalid("invalid_manifest", "import format mismatch")
                if incoming["format"] == parity.FORMAT:
                    # Never pass an unvalidated import step to the worker launch protocol.
                    # Rank zero validates the stripes before the cohort applies any data.
                    shards.metadata(path, incoming)
                return incoming["step"]
            except (Invalid, OSError, KeyError) as error:
                reason = error.code if isinstance(error, Invalid) else "invalid_manifest"
                self.event("import_rejected", dict(reason=reason))
                raise
        return None

    def update(self, action, msg):
        if not self.attempt or msg.get("attempt_id") != self.attempt["id"]:
            return
        if action == "exits":
            self.exits[msg["rank"]] = msg
            self.cv.notify_all()
        elif action == "metrics":
            step = msg["step"]
            if step > self.step:
                self.tokens += 6144
                self.step = step
                self.loss = msg["metrics"]["loss_global"]
        elif action == "events":
            kind, detail = msg["type"], msg["detail"]
            if kind == "checkpoint_committed":
                step = detail["step"]
                if self.catalog.get(step, {}).get("transaction_id") == detail["transaction_id"]:
                    return
                self.catalog[step] = dict(step=step, world_size=self.world,
                                          format=shards.save_format(self.spec["checkpoint"]),
                                          path=str(self.root / f"step-{step:08d}"), transaction_id=detail["transaction_id"],
                                          committed_unix_ms=now_ms())
                keep = self.spec["checkpoint"]["keep_last"]
                for old in sorted(self.catalog, reverse=True)[keep:]:
                    del self.catalog[old]
                self.times.append(detail["seconds"])
                self.bytes += detail["bytes"]
            elif kind == "checkpoint_rejected":
                self.catalog.pop(detail["step"], None)
                self.rejected[detail["reason"]] += 1
            elif kind == "import_rejected":
                self.import_error = detail["reason"]
            self.event(kind, detail)

    def signal_workers(self, endpoint):
        payload = dict(job_id=self.id, attempt_id=self.attempt["id"])
        for node in self.active:
            agent(node, endpoint, payload)

    def supervise(self, platform):
        try:
            with platform.allocation:
                self.train(platform)
        except Exception as error:
            self.fence("")
            if self.attempt:
                try:
                    self.signal_workers("v1/kill")
                except OSError:
                    pass
            with self.cv:
                self.state = "FAILED"
                self.event("failed", dict(reason=str(error)))

    def train(self, platform):
        while True:
            with self.cv:
                if self.cancel:
                    self.state = "CANCELLED"
                    self.event("cancelled", dict(reason="user requested cancellation"))
                    return
                resume = self.recover_step()
                old_world = self.world
                if self.resize:
                    self.world = self.resize
                self.active = platform.workers[:self.world]
                self.start_count += 1
                token = f"a{self.start_count}-{secrets.token_hex(4)}"
                self.attempt = dict(id=token, world_size=self.world, resume_step=resume,
                                    nodes=[x["id"] for x in self.active], started_unix_ms=now_ms())
                self.step, self.exits, self.state = (-1 if resume is None else resume), {}, "RUNNING"
                self.fence(token)
                self.event("attempt_started", {k: self.attempt[k] for k in ("world_size", "resume_step", "nodes")})
                port = platform.port()
                for rank, node in enumerate(self.active):
                    job = {**self.spec, "job_id": self.id, "attempt_id": token, "world_size": self.world}
                    agent(node, "v1/launch", dict(job_id=self.id, attempt_id=token, rank=rank, world_size=self.world,
                                                  master_addr=self.active[0]["address"], master_port=port,
                                                  resume_step=resume, job=job))
                if self.resize:
                    self.resize = None
                    self.reshards += 1
                    self.event("resize_completed", {"from": old_world, "to": self.world, "resumed_step": resume})
                self.cv.wait_for(lambda: any(p["exit_code"] or p["signal"] for p in self.exits.values())
                                 or len(self.exits) == self.world)
                bad = next((p for p in self.exits.values() if p["exit_code"] or p["signal"]), None)
            self.fence("")
            if bad:
                self.signal_workers("v1/kill")
                with self.cv:
                    self.event("attempt_failed", dict(rank=bad["rank"], reason=bad["signal"] or str(bad["exit_code"])))
                    if not self.cv.wait_for(lambda: len(self.exits) == self.world, timeout=30):
                        raise RuntimeError("cohort did not exit")
                    if self.import_error or self.restarts >= 3:
                        raise RuntimeError(self.import_error or "restart budget exhausted")
                    self.restarts += 1
            else:
                with self.cv:
                    if not self.resize and not self.cancel:
                        last = self.spec["max_steps"] - 1
                        if last not in self.catalog:
                            raise RuntimeError("cohort exited before terminal checkpoint")
                        self.state = "COMPLETED"
                        self.event("completed", dict(final_step=last))
                        return


class Platform:
    def __init__(self, inventory, root):
        self.workers, self.root = inventory["workers"], root
        self.current_port = inventory.get("rendezvous_port", 29500)
        self.jobs, self.lock, self.allocation = {}, threading.Lock(), threading.Lock()

    def port(self):
        self.current_port = 29400 + (self.current_port + 1 - 29400) % 200
        return self.current_port

    def submit(self, spec):
        validate(spec, len(self.workers))
        with self.lock:
            job = Job(spec, self.root)
            self.jobs[job.id] = job
            view = job.view()
        threading.Thread(target=job.supervise, args=(self,), daemon=True).start()
        return view


def metrics(jobs):
    types = dict(train_step="gauge", train_loss="gauge", train_tokens_total="counter", world_size="gauge",
                 optimizer_state_bytes="gauge", checkpoint_last_committed_step="gauge", checkpoint_commits_total="counter",
                 checkpoint_rejected_total="counter", checkpoint_bytes_total="counter", checkpoint_save_seconds="histogram",
                 reshard_total="counter")
    lines = [f"# TYPE osprey_{name} {kind}" for name, kind in types.items()]
    for job in jobs:
        with job.cv:
            if not job.attempt:
                continue
            def emit(name, value, **extra):
                labels = ",".join(f'{key}="{v}"' for key, v in {"job": job.id, **extra}.items())
                lines.append(f"osprey_{name}{{{labels}}} {value}")
            emit("train_step", job.step)
            emit("train_loss", repr(job.loss))
            emit("train_tokens_total", job.tokens)
            emit("world_size", job.world)
            blocks = layout(job.spec["model"]["memory_log2_rows"])["num_blocks"]
            for rank in range(job.world):
                first, end = ownership(blocks, job.world, rank)
                emit("optimizer_state_bytes", (end - first) * BLOCK * 8, rank=rank)
            emit("checkpoint_last_committed_step", max(job.catalog, default=-1))
            emit("checkpoint_commits_total", len(job.times))
            emit("checkpoint_bytes_total", job.bytes)
            emit("reshard_total", job.reshards)
            for reason in REASONS:
                emit("checkpoint_rejected_total", job.rejected[reason], reason=reason)
            for bound in BUCKETS:
                emit("checkpoint_save_seconds_bucket", sum(t <= float(bound) for t in job.times), le=bound)
            emit("checkpoint_save_seconds_sum", sum(job.times))
            emit("checkpoint_save_seconds_count", len(job.times))
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def dispatch(self, method):
        platform = self.server.platform
        url = urlsplit(self.path)
        parts = url.path.strip("/").split("/")
        body = None
        if method == "POST":
            try:
                raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                def strict_pairs(items):
                    value = dict(items)
                    if len(value) != len(items):
                        raise ValueError("duplicate key")
                    return value
                body = json.loads(raw, object_pairs_hook=strict_pairs) if raw else {}
            except (TypeError, ValueError):
                code = "invalid_world_size" if parts[-1] == "resize" else "invalid_job"
                raise Error(400, code, "malformed JSON")
        if method == "GET" and parts == ["readyz"]:
            return 200, dict(ok=True)
        if method == "GET" and parts == ["metrics"]:
            with platform.lock:
                jobs = list(platform.jobs.values())
            return 200, metrics(jobs)
        if parts == ["v1", "jobs"]:
            if method == "POST":
                return 201, platform.submit(body)
            with platform.lock:
                jobs = list(platform.jobs.values())
            views = []
            for job in jobs:
                with job.cv:
                    views.append(job.view())
            return 200, dict(jobs=views)
        check(len(parts) in (3, 4) and parts[0] in ("internal", "v1") and parts[1] == "jobs",
              404, "not_found", "unknown route")
        with platform.lock:
            job = platform.jobs.get(parts[2])
        check(job is not None, 404, "job_not_found", "unknown job")
        with job.cv:
            if parts[0] == "internal" and method == "POST" and len(parts) == 4:
                check(parts[3] in ("exits", "metrics", "events"), 404, "not_found", "unknown route")
                job.update(parts[3], body)
                return 200, dict(ok=True)
            action = parts[3] if len(parts) == 4 else "status"
            if method == "GET" and action == "status":
                return 200, job.view()
            if method == "GET" and action == "events":
                after = int(parse_qs(url.query).get("after", [0])[0])
                return 200, dict(events=[event for event in job.events if event["seq"] > after])
            if method == "GET" and action == "checkpoints":
                return 200, dict(checkpoints=[job.catalog[k] for k in sorted(job.catalog)])
            if method == "POST" and action == "resize":
                check(isinstance(body, dict) and set(body) == {"world_size"} and type(body["world_size"]) is int
                      and body["world_size"] in WORLDS, 400, "invalid_world_size", "world size must divide 12")
                world = body["world_size"]
                check(job.state == "RUNNING", 409, "job_not_running", "job must be running")
                check(world != job.world, 409, "same_world_size", "size already active")
                check(world <= len(platform.workers), 409, "insufficient_workers", "worker capacity")
                check(job.resize is None, 409, "resize_in_progress", "resize pending")
                job.resize = world
                change = {"from": job.world, "to": world}
                job.event("resize_requested", change)
                job.signal_workers("v1/stop")
                return 202, {"accepted": True, **change}
            if method == "POST" and action == "cancel":
                accepted = job.state in ("QUEUED", "RUNNING")
                if accepted:
                    job.cancel = True
                    if job.attempt:
                        job.signal_workers("v1/stop")
                return 200, dict(accepted=accepted, state=job.state)
        raise Error(404, "not_found", "unknown route")

    def serve(self, method):
        try:
            status, body = self.dispatch(method)
        except Error as error:
            status, body = error.status, dict(error=error.code, detail=str(error))
        except (ValueError, TypeError, KeyError) as error:
            status, body = 400, dict(error="invalid_job", detail=str(error))
        text = isinstance(body, str)
        raw = body.encode() if text else (json.dumps(body, separators=(",", ":"), allow_nan=False) + "\n").encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; version=0.0.4" if text else "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        self.serve("GET")

    def do_POST(self):
        self.serve("POST")


if __name__ == "__main__":
    inv = json.loads(Path(os.environ.get("OSPREY_INVENTORY", "/etc/osprey/inventory.json")).read_bytes())
    platform = Platform(inv, Path(os.environ.get("OSPREY_CKPT_ROOT", "/shared/osprey/ckpt")))
    server = ThreadingHTTPServer(("", inv["controller"]["api_port"]), Handler)
    server.platform = platform
    server.serve_forever()
