# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The job API of jobs.md, /metrics, and the reports of ranks and agents."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import PurePosixPath
import posixpath
import re
from urllib.parse import parse_qs, urlsplit

from osprey_format import parity
from osprey_format.common import Invalid, strict_json
from osprey_format.layout import WORLDS
from . import agents
from .job import TERMINAL, Job
from .metrics import exposition

IMPORT_ROOT = PurePosixPath("/shared/osprey/import")
MAX_BODY = 1024 * 1024


class Refused(Exception):
    def __init__(self, status, code, detail):
        super().__init__(detail)
        self.status, self.code = status, code


def require(condition, detail, status=400, code="invalid_job"):
    if not condition:
        raise Refused(status, code, detail)


def mapping(value, required, optional=()):
    return isinstance(value, dict) and set(required) <= value.keys() <= {*required, *optional}


def within(value, low, high):
    return type(value) is int and low <= value <= high


def validate_submission(spec, workers):
    require(mapping(spec, ("name", "seed", "max_steps", "world_size", "model", "checkpoint"), ("init_from",)),
            "a job has other fields")
    require(isinstance(spec["name"], str) and re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", spec["name"]), "invalid name")
    require(within(spec["seed"], 0, 2**31 - 1), "invalid seed")
    require(within(spec["max_steps"], 1, 100000), "invalid max_steps")
    require(type(spec["world_size"]) is int, "invalid world_size")
    model, checkpoint, source = spec["model"], spec["checkpoint"], spec.get("init_from")
    require(mapping(model, ("memory_log2_rows", "memory_warmup_steps")) and within(model["memory_log2_rows"], 12, 20)
            and within(model["memory_warmup_steps"], 0, 1000), "invalid model")
    require(mapping(checkpoint, ("interval_steps", "keep_last"), ("parity",))
            and within(checkpoint["interval_steps"], 1, 10000) and within(checkpoint["keep_last"], 1, 100)
            and checkpoint.get("parity", parity.SCHEME) == parity.SCHEME, "invalid checkpoint settings")
    if source is not None:
        formats = ("osprey-ckpt-v1", "osprey-ckpt-v2", *((parity.FORMAT,) if "parity" in checkpoint else ()))
        require(mapping(source, ("format", "path")) and source["format"] in formats
                and isinstance(source["path"], str) and 1 <= len(source["path"]) <= 4096, "invalid init_from")
        # Links cannot lead out of the import root, the volume has none.
        path = PurePosixPath(posixpath.normpath(source["path"]))
        require("\0" not in source["path"] and IMPORT_ROOT in path.parents, f"the import is not below {IMPORT_ROOT}",
                code="invalid_init_from")
    require(spec["world_size"] in WORLDS, "world_size must divide 12", code="invalid_world_size")
    require(spec["world_size"] <= workers, f"there are {workers} workers", 409, "insufficient_workers")


def resize(job, body, workers):
    require(mapping(body, ("world_size",)) and type(body["world_size"]) is int and body["world_size"] in WORLDS,
            "world_size must divide 12", code="invalid_world_size")
    world = body["world_size"]
    require(job.state == "RUNNING", f"the job is {job.state}", 409, "job_not_running")
    require(world != job.world, f"the job runs with {world} ranks", 409, "same_world_size")
    require(world <= workers, f"there are {workers} workers", 409, "insufficient_workers")
    require(job.resize is None, f"the job is being resized to {job.resize} ranks", 409, "resize_in_progress")
    change = {"from": job.world, "to": world}
    job.resize = world
    job.event("resize_requested", change)
    return 202, {"accepted": True, **change}


def cancel(job):
    accepted = job.state not in TERMINAL
    if accepted:
        job.cancelled = True
        if job.attempt is None:
            job.finish("CANCELLED", reason="cancelled before it started")
    return 200, dict(accepted=accepted, state=job.state)


def report(job, kind, body):
    """What a rank or an agent tells about the current attempt."""
    require(job.attempt and body["attempt_id"] == job.attempt["id"] and job.state not in TERMINAL,
            "the attempt is over", 409, "stale_attempt")
    if kind == "metrics":
        job.progress(body["step"], body["loss"])
    elif kind == "commits":
        details = {name: body[name] for name in ("step", "world_size", "transaction_id", "bytes")}
        job.commit(details, body["attempt_id"], body["seconds"])
    else:
        status = f"exit status {body['exit_code']}" if body["exit_code"] else None
        job.exited(body["rank"], body["signal"] or status)
    return 200, dict(ok=True)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    wbufsize = -1       # headers and body leave in one segment
    timeout = 60        # an idle connection gives its thread back

    def log_message(self, format, *args):
        pass

    def body(self):
        """Read the request body, which has to happen before any answer on a persistent connection."""
        length = self.headers.get("Content-Length", "0")
        if "Transfer-Encoding" in self.headers or not length.isdecimal() or int(length) > MAX_BODY:
            self.close_connection = True
            raise Refused(400, "invalid_job", f"expected a Content-Length of at most {MAX_BODY}")
        return self.rfile.read(int(length))

    def route(self, raw):
        platform = self.server.platform
        url = urlsplit(self.path)
        route = (self.command, *url.path.strip("/").split("/"))
        # A slow or restarting agent must not block job progress, status queries or other reports.
        match route:
            case ("POST", "v1", "jobs") | ("POST", "v1", "jobs", _, "resize"):
                workers = agents.healthy_count(platform.workers)
        with platform.update():
            match route:
                case "GET", "readyz":
                    return 200, dict(pid=os.getpid())
                case "GET", "metrics":
                    return 200, exposition(platform.jobs.values())
                case "GET", "v1", "jobs":
                    return 200, dict(jobs=[job.view() for job in platform.jobs.values()])
                case "POST", "v1", "jobs":
                    spec = strict_json(raw, "invalid_job")
                    validate_submission(spec, workers)
                    job = Job(spec, platform.root)
                    platform.jobs[job.id] = job
                    return 201, job.view()
                case method, "v1" | "internal" as scope, "jobs", job_id, *action:
                    require(job_id in platform.jobs, job_id, 404, "job_not_found")
                    job = platform.jobs[job_id]
                    match method, scope, *action:
                        case "GET", "v1":
                            return 200, job.view()
                        case "GET", "v1", "checkpoints":
                            return 200, dict(checkpoints=job.checkpoints())
                        case "GET", "v1", "events":
                            after = parse_qs(url.query).get("after", ["0"])[0]
                            require(after.isdecimal(), "after is a sequence number", code="invalid_request")
                            return 200, dict(events=job.events[int(after):])
                        case "POST", "v1", "resize":
                            return resize(job, strict_json(raw, "invalid_world_size"), workers)
                        case "POST", "v1", "cancel":
                            return cancel(job)
                        case "POST", "internal", ("metrics" | "commits" | "exits") as kind:
                            return report(job, kind, json.loads(raw))
        raise Refused(404, "not_found", f"{self.command} {url.path}")

    def answer(self):
        try:
            status, reply = self.route(self.body())
        except Refused as error:
            status, reply = error.status, dict(error=error.code, detail=str(error))
        except Invalid as error:
            status, reply = 400, dict(error=error.code, detail=str(error))
        text = isinstance(reply, str)
        raw = (reply if text else json.dumps(reply, separators=(",", ":")) + "\n").encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; version=0.0.4" if text else "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = answer


class Server(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, address, platform):
        super().__init__(address, Handler)
        self.platform = platform
