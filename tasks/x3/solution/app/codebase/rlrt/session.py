# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Authenticated controller RPC and OTLP export for workload processes."""
from __future__ import annotations

import http.client
import json
import os
from pathlib import Path
import queue
import secrets
import threading
import time

from .storage import request


def canonical(value):
    return json.dumps(value, separators=(',', ':'), sort_keys=True, allow_nan=False).encode()


def rpc(op, **payload):
    """Call the controller. The call is repeated until it is answered, so every operation has to tolerate repetition."""
    body = canonical({'op': op, **payload})
    url = os.environ['RLPOST_CONTROLLER'] + '/internal'
    token = Path(os.environ['RLPOST_RPC_TOKEN_FILE']).read_text().strip()
    headers = {'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'}
    while True:
        try:
            # A replaced control Pod has another address. Do not keep waiting for a connection to the old one.
            status, _, raw = request(url, 'POST', body, headers, timeout=15, connect_timeout=2)
        except (OSError, http.client.HTTPException):
            status = 503
        if status == 200:
            return json.loads(raw)
        if status not in (502, 503, 504):
            raise RuntimeError(f'controller rejected {op}: HTTP {status}')
        time.sleep(0.2)


class Span:
    def __init__(self, name, attributes, parent=None, links=()):
        self.trace_id = parent.trace_id if parent else secrets.token_hex(16)
        self.span_id = secrets.token_hex(8)
        self.value = {'name': name, 'traceId': self.trace_id, 'spanId': self.span_id, 'startTimeUnixNano': str(time.time_ns()),
                      'attributes': [], 'links': list(links)}
        if parent:
            self.value['parentSpanId'] = parent.span_id
        self.attributes = attributes.copy()

    def finish(self):
        self.value['endTimeUnixNano'] = str(time.time_ns())
        self.value['attributes'] = [{'key': k, 'value': {'intValue': str(v)} if type(v) is int else {'stringValue': v}}
                                    for k, v in self.attributes.items()]
        return self.value

    def link(self):
        return {'traceId': self.trace_id, 'spanId': self.span_id}


class Exporter:
    """Deliver finished spans from a background thread: sampling and training never wait for the collector."""

    CAPACITY = 10000
    BATCH = 500

    def __init__(self, url):
        self.url, self.queue = url, queue.Queue(self.CAPACITY)
        threading.Thread(target=self.run, daemon=True).start()

    def add(self, span):
        try:
            self.queue.put_nowait(span)
        except queue.Full:
            pass    # the collector has been away for long; losing traces is better than losing the job

    def flush(self, timeout):
        """Give the spans added so far this long to arrive, before the process exits."""
        marker = threading.Event()
        self.add(marker)
        marker.wait(timeout)

    def run(self):
        while True:
            batch = [self.queue.get()]
            while len(batch) < self.BATCH and not self.queue.empty():
                batch.append(self.queue.get())
            spans = [item for item in batch if not isinstance(item, threading.Event)]
            if spans:
                self.send(spans)
            for item in batch:
                if isinstance(item, threading.Event):
                    item.set()

    def send(self, spans):
        body = canonical({'resourceSpans': [{'resource': {}, 'scopeSpans': [{'scope': {'name': 'rlpost'}, 'spans': spans}]}]})
        delay = 0.1
        while True:
            try:
                status, _, _ = request(self.url, 'POST', body, {'Content-Type': 'application/json'}, timeout=5)
                if status != 429 and status < 500:
                    return
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(delay)
            delay = min(2, 2 * delay)
