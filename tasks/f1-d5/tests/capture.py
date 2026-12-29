"""Append independent request/reply records around the unchanged authored probes."""
import base64
from contextlib import contextmanager
import hashlib
import json
import threading
import time
from unittest.mock import patch

import probes
from probes import Probe


def serial(value):
    if isinstance(value, bytes):
        if len(value) > 8192:
            return {"sha256": hashlib.sha256(value).hexdigest(), "length": len(value)}
        return {"base64": base64.b64encode(value).decode()}
    if isinstance(value, set):
        return sorted(value)
    raise TypeError(f"unrecognized observation type: {type(value)}")


@contextmanager
def observe(path, endpoints, inventory, seed):
    real_http = probes.http
    lock = threading.Lock()
    with path.open("w") as stream:
        def save(row):
            with lock:
                stream.write(json.dumps(row, default=serial) + "\n")

        def http(addr, route, method="GET", body=None, timeout=10, redirects=0):
            started = time.monotonic_ns()
            response = None
            try:
                response = real_http(addr, route, method, body, timeout, redirects)
                return response
            finally:
                save({"kind": "admin", "address": addr, "route": route, "method": method,
                      "request": body, "response": response, "start_ns": started, "end_ns": time.monotonic_ns()})

        class TracedProbe(Probe):
            record = staticmethod(save)

            def call(self, operation, fields, flags=(), addr=None):
                started = time.monotonic_ns()
                response = None
                try:
                    response = super().call(operation, fields, flags, addr)
                    return response
                finally:
                    save({"kind": "kvp", "address": addr or self.e["kv"][0], "operation": operation,
                          "request": fields, "flags": flags, "start_ns": started, "end_ns": time.monotonic_ns(),
                          "response": None if response is None else {
                              "fields": response.fields, "status": response.status, "request_id": response.request_id}})

        class TracedConn(probes.wire.Conn):
            def send(self, data):
                started = time.monotonic_ns()
                super().send(data)
                save({"kind": "wire_send", "address": self.addr, "request_bytes": data,
                      "start_ns": started, "end_ns": time.monotonic_ns()})

            def recv_response(self, timeout=None):
                started = time.monotonic_ns()
                response = super().recv_response(timeout)
                save({"kind": "wire_receive", "address": self.addr, "id": response.request_id, "message": response.message,
                      "status": response.status, "fields": response.fields, "start_ns": started,
                      "end_ns": time.monotonic_ns()})
                return response

            def wait_closed(self, timeout=5.0):
                started = time.monotonic_ns()
                closed = super().wait_closed(timeout)
                save({"kind": "wire_close", "address": self.addr, "peer_closed": closed,
                      "start_ns": started, "end_ns": time.monotonic_ns()})
                return closed

        with patch.object(probes, "http", http), patch.object(probes.wire, "Conn", TracedConn):
            yield TracedProbe(endpoints, inventory, seed)
