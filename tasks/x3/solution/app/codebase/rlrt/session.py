"""Authenticated controller RPC and OTLP export for workload processes."""
from __future__ import annotations

import http.client
import json
import os
from pathlib import Path
import secrets
import time

from .storage import request


def canonical(value):
    return json.dumps(value, separators=(',', ':'), sort_keys=True, allow_nan=False).encode()


def rpc(op, **payload):
    body = canonical({'op': op, **payload})
    url = os.environ['RLPOST_CONTROLLER'] + '/internal'
    headers = {'Authorization': 'Bearer ' + Path(os.environ['RLPOST_RPC_TOKEN_FILE']).read_text().strip(), 'Content-Type': 'application/json'}
    while True:
        try:
            status, _, raw = request(url, 'POST', body, headers, timeout=15)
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


def export(url, spans):
    body = canonical({'resourceSpans': [{'resource': {}, 'scopeSpans': [{'scope': {'name': 'rlpost'}, 'spans': spans}]}]})
    for i in range(5):
        try:
            status, _, _ = request(url, 'POST', body, {'Content-Type': 'application/json'}, timeout=2)
            if 200 <= status < 300:
                return
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(0.1 * (i+1))
    raise RuntimeError('trace exporter unavailable')
