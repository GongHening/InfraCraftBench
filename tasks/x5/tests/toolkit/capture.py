"""Private, content-addressed HTTP observations on the evaluator's monotonic clock."""
from __future__ import annotations

import hashlib
import http.client
import json
import os
import socket
import tempfile
import threading
import time
import urllib.parse
import uuid
from pathlib import Path


class Artifacts:
    def __init__(self, directory):
        self.root = Path(directory)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.blobs = self.root / "artifacts"
        self.blobs.mkdir(mode=0o700, exist_ok=True)
        self.lock = threading.Lock()

    def put(self, data):
        sha = hashlib.sha256(data).hexdigest()
        target = self.blobs / sha
        if not target.is_file():
            with tempfile.NamedTemporaryFile(dir=self.blobs, delete=False) as out:
                temp = Path(out.name)
                try:
                    out.write(data)
                    out.flush()
                    os.link(temp, target)
                except FileExistsError:
                    pass
                finally:
                    temp.unlink(missing_ok=True)
        return {"path": "artifacts/" + sha, "sha256": sha, "bytes": len(data)}

    def append(self, name, record):
        path = self.root / name
        line = json.dumps(record, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode() + b"\n"
        with self.lock:
            fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o600)
            with os.fdopen(fd, "ab") as out:
                out.write(line)


def observe(artifacts, *, base, client, region, method, path, headers, body=None, timeout_s=30):
    """Issue one HTTP/1.1 exchange and store its complete or partial outcome; never retry implicitly."""
    endpoint = urllib.parse.urlsplit(base)
    if endpoint.scheme != "http" or endpoint.path not in ("", "/"):
        raise ValueError("the evaluator expects an HTTP origin")
    headers = dict(headers)
    if body is not None and not any(k.lower() == "content-length" for k in headers):
        headers["Content-Length"] = str(len(body))
    headers.setdefault("Host", endpoint.netloc)
    headers.setdefault("Accept-Encoding", "identity")
    headers.setdefault("Connection", "close")
    record = {"id": uuid.uuid4().hex, "client": client, "region": region, "method": method, "path": path,
              "request_headers": {k.lower():v for k,v in headers.items()}, "response_headers": {},
              "request_body": artifacts.put(body) if body else None, "response_body": None,
              "status": None, "transport": None, "send_ns": time.monotonic_ns(), "first_byte_ns": None}
    conn = http.client.HTTPConnection(endpoint.hostname, endpoint.port or 80, timeout=timeout_s)
    received = bytearray()
    sent = False
    timed_out = threading.Event()

    def deadline():
        timed_out.set()
        if conn.sock is not None:
            try:
                conn.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    timer = threading.Timer(timeout_s, deadline)
    timer.daemon = True
    timer.start()
    try:
        conn.connect()
        conn.putrequest(method, path, skip_host=True, skip_accept_encoding=True)
        for key,value in headers.items():
            conn.putheader(key, value)
        sent = True    # endheaders may transmit a prefix before raising
        conn.endheaders(body)
        peek = conn.sock.recv(1, socket.MSG_PEEK)
        if not peek:
            raise ConnectionResetError("peer closed before response")
        record["first_byte_ns"] = time.monotonic_ns()
        response = conn.getresponse()
        record["status"] = response.status
        record["response_headers"] = {k.lower():v for k,v in response.getheaders()}
        while True:
            chunk = response.read(64 * 1024)
            if not chunk:
                break
            received.extend(chunk)
        if response.length not in (0, None):
            raise http.client.IncompleteRead(b"", response.length)
    except (TimeoutError, OSError, http.client.HTTPException) as exc:
        if isinstance(exc, http.client.IncompleteRead):
            received.extend(exc.partial)
        if timed_out.is_set() or isinstance(exc, TimeoutError):
            record["transport"] = "timeout"
        elif record["first_byte_ns"] is not None:
            record["transport"] = "partial"
        else:
            record["transport"] = "lost" if sent else "refused"
    finally:
        record["end_ns"] = time.monotonic_ns()
        timer.cancel()
        conn.close()
    if received:
        record["response_body"] = artifacts.put(received)
    artifacts.append("http.jsonl", record)
    return record, bytes(received)
