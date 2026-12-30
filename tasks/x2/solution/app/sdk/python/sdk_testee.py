#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The Quarry SDK for Python behind the testee protocol of task/interfaces/sdk.md."""
from __future__ import annotations

from contextlib import closing
import http.client
import json
import secrets
import socket
import struct
import sys
import time
from uuid import uuid4

from quarry_client import RawClient, TransportError

MAX_FRAME = 16 << 20
SDK_VERSION = "1.0.0"


def read_exact(stream, size):
    data = bytearray()
    while len(data) < size:
        part = stream.read(size - len(data))
        if not part:
            raise EOFError("stdin closed")
        data += part
    return bytes(data)


def read_frame(stream):
    (size,) = struct.unpack(">I", read_exact(stream, 4))
    if size > MAX_FRAME:
        raise ValueError("frame too large")
    return json.loads(read_exact(stream, size).decode("utf-8"))


def write_frame(stream, value):
    data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    stream.write(struct.pack(">I", len(data)) + data)
    stream.flush()


class DeadlineSocket(socket.socket):
    """A connected socket whose operations all end at one deadline. A socket timeout would start again with every byte
    of a slow response."""

    def __init__(self, connected, deadline):
        super().__init__(fileno=connected.detach())
        self.deadline = deadline

    def limit(self):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("deadline exceeded")
        self.settimeout(remaining)

    def sendall(self, *args):
        self.limit()
        return super().sendall(*args)

    def recv_into(self, *args):
        self.limit()
        return super().recv_into(*args)


class DeadlineConnection(http.client.HTTPConnection):
    def __init__(self, host, port, deadline):
        super().__init__(host, port, timeout=max(.001, deadline - time.monotonic()))
        self.deadline = deadline

    def connect(self):
        super().connect()
        self.sock = DeadlineSocket(self.sock, self.deadline)


class DeadlineClient(RawClient):
    """The raw client with a deadline (in monotonic time) for each request instead of a timeout per socket operation."""

    deadline = 0.

    def _connect(self):
        return DeadlineConnection(self.host, self.port, self.deadline)


class Client:
    def __init__(self, config):
        self.timeout_ms = config.get("timeout_ms", 10000)
        self.raw = DeadlineClient(config["base_url"], config["api_key"])
        self.session_enabled = config.get("session", True)
        self.session = None
        self.max_retries = config.get("max_retries", 2)
        self.backoff_base = config.get("backoff_base_ms", 100)
        self.backoff_max = config.get("backoff_max_ms", 2000)
        self.jitter = config.get("jitter_seed", secrets.randbelow(0xffffffff) + 1)

    def backoff(self, attempt, after):
        self.jitter ^= (self.jitter << 13) & 0xffffffff
        self.jitter ^= self.jitter >> 17
        self.jitter ^= (self.jitter << 5) & 0xffffffff
        return max(after, self.jitter * min(self.backoff_max, self.backoff_base * 2**(attempt-1)) // 2**32)

    def stream(self, args, headers, attempt):
        stream = self.raw.answer_stream(headers=headers, **args)
        with closing(stream):
            _, response = next(stream)
            if not response.ok:
                return response, None
            self.update_session(response)
            tokens, meta, done = [], None, None
            try:
                for kind, data in stream:
                    if kind == "meta" and meta is None and not tokens:
                        meta = data
                    elif kind == "token" and meta is not None and done is None and data["index"] == len(tokens):
                        tokens.append(data["text"])
                    elif kind == "done" and meta is not None and done is None:
                        done = data
                    else:
                        raise ValueError("unexpected SSE event")
                if done is None:
                    raise ValueError("missing done event")
                return response, dict(answer="".join(tokens), token_events=tokens, citations=meta["citations"],
                                      template_version=meta["template_version"], **done,
                                      **({"view":meta["view"]} if "view" in meta else {}))
            except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError) as error:
                raise SdkError("stream_error", "", False, attempt) from error

    def update_session(self, response):
        if self.session_enabled and response.header("X-Quarry-Session") is not None:
            self.session = response.header("X-Quarry-Session")

    def call(self, operation, args):
        args = dict(args)
        if operation == "session_get":
            return {"token": self.session}, 0
        if operation in ("session_set", "session_clear"):
            self.session = args.get("token") if operation == "session_set" else None
            return {"token": self.session}, 0
        if operation == "compare_versions":
            left, right = int(args["a"]), int(args["b"])
            return {"order": (left > right) - (left < right)}, 0
        if operation == "citation_text":
            raw, start, end = args["text"].encode(), args["start"], args["end"]
            if not 0 <= start <= end <= len(raw):
                raise SdkError("invalid_offsets", "", False, 0)
            try:
                raw[:start].decode()
                return {"text": raw[start:end].decode()}, 0
            except UnicodeDecodeError as error:
                raise SdkError("invalid_offsets", "", False, 0) from error

        methods = {
            "ingest": self.raw.put_document,
            "delete": self.raw.delete_document,
            "get": self.raw.get_document,
            "retrieve": self.raw.retrieve,
            "usage": self.raw.usage,
            "answer": self.raw.answer,
        }
        if operation not in methods:
            raise SdkError("protocol", "", False, 0)
        self.raw.deadline = deadline = time.monotonic() + self.timeout_ms / 1000
        headers = {
            "X-Quarry-Request-Id": args.pop("request_id", None) or str(uuid4()),
            "X-Quarry-Deadline-Ms": str(time.time_ns() // 1_000_000 + self.timeout_ms),
        }
        if operation in ("ingest", "delete", "retrieve", "answer"):
            headers["Idempotency-Key"] = args.pop("idempotency_key", None) or str(uuid4())
        if self.session_enabled and self.session is not None:
            headers["X-Quarry-Session"] = self.session
        if operation == "usage":
            args = {"from_s": args["from"], "to_s": args["to"]}
        stream = operation == "answer" and args.pop("stream", False)
        for attempt in range(1, self.max_retries + 2):
            if time.monotonic() >= deadline:
                raise SdkError("timeout", "", False, attempt - 1)
            after = 0
            try:
                if stream:
                    response, value = self.stream(args, headers, attempt)
                else:
                    response = methods[operation](headers=headers, **args)
                    value = None
            except TransportError as error:
                if isinstance(error.__cause__, TimeoutError):
                    raise SdkError("timeout", "", False, attempt) from error
                failure = SdkError("connection", "", False, attempt)
                retry = True
            except TimeoutError as error:
                raise SdkError("timeout", "", False, attempt) from error
            except (OSError, http.client.HTTPException) as error:
                raise SdkError("protocol", "", False, attempt) from error
            else:
                if response.ok:
                    self.update_session(response)
                    try:
                        if not stream:
                            value = response.json()
                            if operation == "answer":
                                value["token_events"] = None
                    except (ValueError, TypeError) as error:
                        raise SdkError("protocol", "", False, attempt) from error
                    return value, attempt
                error = response.error or {}
                code = error.get("code", "")
                kinds = {400: "invalid_session" if code == "INVALID_SESSION" else "invalid_request",
                         401: "authentication", 403: "permission", 404: "not_found",
                         409: "quota_exceeded" if code == "QUOTA_EXCEEDED" else "conflict",
                         413: "payload_too_large", 429: "rate_limited", 500: "internal",
                         502: "unavailable", 503: "unavailable", 504: "timeout"}
                definite_retry = error.get("definite") is True and error.get("retryable") is True
                retry = definite_retry or not error and response.status in (502, 503)
                kind = kinds.get(response.status, "protocol") if error or retry else "protocol"
                failure = SdkError(kind, code, definite_retry, attempt)
                wait = response.header("Retry-After-Ms", "0")
                after = int(wait) if wait.isascii() and wait.isdigit() else 0
            if not retry or attempt > self.max_retries:
                raise failure
            delay = self.backoff(attempt, after) / 1000
            if time.monotonic() + delay >= deadline:
                raise failure
            time.sleep(delay)


class SdkError(Exception):
    def __init__(self, kind, code, retryable, attempts):
        super().__init__(kind)
        self.kind, self.code, self.retryable, self.attempts = kind, code, retryable, attempts


def main():
    stdin, stdout = sys.stdin.buffer, sys.stdout.buffer
    client = None
    while True:
        try:
            frame = read_frame(stdin)
        except (EOFError, ValueError, UnicodeDecodeError):
            return 0
        cmd = frame.get("cmd")
        if cmd == "hello":
            write_frame(stdout, {"lang": "python", "sdk_version": SDK_VERSION, "features": ["ingest", "delete", "get", "retrieve", "usage", "answer", "session", "citation_text", "compare_versions"]})
        elif cmd == "connect":
            client = Client(frame["config"])
            write_frame(stdout, {"result": "ok"})
        elif cmd == "op":
            try:
                if client is None:
                    raise SdkError("protocol", "", False, 0)
                value, attempts = client.call(frame.get("op"), frame.get("args") or {})
                write_frame(stdout, {"id": frame.get("id"), "result": "ok", "attempts": attempts, "value": value})
            except SdkError as error:
                write_frame(stdout, {"id": frame.get("id"), "result": "error", "kind": error.kind,
                                     "code": error.code, "retryable": error.retryable, "attempts": error.attempts})
        elif cmd in ("close", "bye"):
            client = None
            write_frame(stdout, {"result": "ok"})
            if cmd == "bye":
                return 0
        else:
            write_frame(stdout, {"result": "error", "kind": "protocol", "code": "", "retryable": False, "attempts": 0})


if __name__ == "__main__":
    raise SystemExit(main())
