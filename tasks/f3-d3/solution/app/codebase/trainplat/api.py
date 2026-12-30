# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What the controller answers over HTTP: the public read-only API, the control port of trainctl, and the calls of
the ranks. The controller itself is in controller.py."""
from __future__ import annotations

import re
import secrets
import traceback
from urllib.parse import parse_qs, unquote, urlsplit

from . import registry, web
from .store import Fenced


class ApiError(Exception):
    STATUS = {"INVALID_SPEC": 400, "INVALID_ARGUMENT": 400, "NOT_FOUND": 404, "INVALID_STATE": 409,
              "UNAVAILABLE": 503, "INTERNAL": 500}

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code, self.message = code, message

    def body(self) -> dict:
        return {"error": {"code": self.code, "message": self.message, "retryable": self.code == "UNAVAILABLE"}}


def integer(query: dict, name: str, default: int, low: int, high: int) -> int:
    values = query.get(name, [str(default)])
    if len(values) != 1 or not re.fullmatch(r"-?[0-9]{1,19}", values[0]) or not low <= int(values[0]) <= high:
        raise ApiError("INVALID_ARGUMENT", f"{name} must be an integer in [{low}, {high}]")
    return int(values[0])


class ApiHandler(web.Handler):
    """Turns what goes wrong with a request into the documented error object. Requests of another method than the
    one that is served are refused."""
    served = "GET"

    def serve(self) -> None:
        raise NotImplementedError

    def guarded(self, action) -> None:
        try:
            action()
        except ApiError as error:
            self.reply(ApiError.STATUS[error.code], error.body())
        except ConnectionError:
            raise                                        # the client has gone
        except Exception as error:                       # no request may take the controller down
            traceback.print_exc()
            self.reply(500, ApiError("INTERNAL", type(error).__name__ + ": " + str(error)).body())

    def refuse(self) -> None:
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.reply(405, ApiError("INVALID_ARGUMENT", "method not allowed").body(), headers=[("Allow", self.served)])

    def do_GET(self):
        self.guarded(self.serve if self.served == "GET" else self.refuse)

    def do_POST(self):
        self.guarded(self.serve if self.served == "POST" else self.refuse)

    def do_PUT(self):
        self.guarded(self.refuse)

    do_DELETE = do_PATCH = do_PUT


def public_handler(controller) -> type[ApiHandler]:
    """The read-only API (task/interfaces/jobs.yaml and metrics.yaml)."""
    class Handler(ApiHandler):
        def serve(self):
            url = urlsplit(self.path)
            parts = [unquote(part) for part in url.path.split("/") if part]
            query = parse_qs(url.query, keep_blank_values=True)
            if parts in (["healthz"], ["readyz"]):
                return self.reply(200, {"ok": True})
            if parts == ["metrics"]:
                return self.reply(200, controller.prometheus(), "text/plain; version=0.0.4")
            if len(parts) not in (4, 5) or parts[:3] != ["api", "v1", "jobs"]:
                raise ApiError("NOT_FOUND", "unknown path")
            store, job = controller.store, controller.existing(parts[3])
            job_id, kind = job["job_id"], parts[4] if len(parts) == 5 else None
            if kind is None:
                return self.reply(200, store.job_view(job))
            if kind == "checkpoints":
                return self.reply(200, {"items": registry.listing(store, job)})
            if kind == "events":
                return self.reply(200, store.events(job_id, integer(query, "after_seq", -1, -1, 2**62),
                                                    integer(query, "limit", 100, 1, 1000)))
            if kind == "metrics":
                return self.reply(200, store.metrics(job_id, integer(query, "from_step", 0, 0, 2**62),
                                                     integer(query, "limit", 100, 1, 1000)))
            if kind == "logs":
                return self.reply(200, store.logs(job_id, integer(query, "after_offset", -1, -1, 2**62),
                                                  integer(query, "limit", 100, 1, 1000)))
            raise ApiError("NOT_FOUND", "unknown path")

    return Handler


def control_handler(controller, token: str) -> type[ApiHandler]:
    """The port on which trainctl submits, cancels and resumes. Only this node can reach it."""
    class Handler(ApiHandler):
        served = "POST"

        def serve(self):
            request = self.message()
            if not secrets.compare_digest(self.headers.get("Authorization", ""), "Bearer " + token):
                raise ApiError("INVALID_ARGUMENT", "control token required")
            action = self.path.rsplit("/", 1)[-1]
            if action == "submit":
                return self.reply(200, controller.submit(request["text"]))
            if action == "cancel":
                return self.reply(200, controller.cancel(request["job_id"]))
            if action == "resume":
                return self.reply(200, controller.resume(request["job_id"]))
            raise ApiError("NOT_FOUND", "unknown control action")

    return Handler


def rank_handler(controller) -> type[web.Handler]:
    """The calls of the ranks (participant.py)."""
    class Handler(web.Handler):
        def do_POST(self):
            request = self.message()
            try:
                answer = controller.rank_call(request)
            except Fenced:
                answer = {"fenced": True}
            except Exception as error:
                traceback.print_exc()
                answer = {"error": repr(error)}
            self.reply(200, answer)

    return Handler
