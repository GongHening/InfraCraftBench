#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Tenant HTTP API, worker RPC and metrics for the X3 control pod."""
from __future__ import annotations

import base64
import hmac
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import signal
import sys
import threading
import traceback
from urllib.parse import parse_qs, unquote, urlencode, urlsplit

from coordinator import INT64_MAX, ApiError, Coordinator, validate_idempotency_key
from rlrt.storage import ObjectStore, StorageError, give_up_after, request


MAX_BODY_BYTES = 8 * 1024 * 1024
# A Generate holds its client this long at most. Reading LATEST for it may take only a small part of that.
GENERATE_TIMEOUT_S = 120
STORE_PATIENCE_S = 10
# Deletions that failed are repeated after this pause.
GC_RETRY_S = 5


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate key')
        result[key] = value
    return result


def reject_constant(name):
    raise ValueError('not a JSON number: ' + name)


def encode_cursor(index, tenant, secret):
    data = json.dumps([tenant, index], separators=(',', ':')).encode()
    return base64.b64encode(hmac.digest(secret, data, 'sha256') + data).decode()


def decode_cursor(text, tenant, secret):
    try:
        raw = base64.b64decode(text, validate=True)
        mac, data = raw[:32], raw[32:]
        if not hmac.compare_digest(mac, hmac.digest(secret, data, 'sha256')):
            raise ValueError('cursor was not issued here')
        owner, index = json.loads(data)
        if owner != tenant or type(index) is not int or index < 0:
            raise ValueError('cursor belongs to another list')
        return index
    except (ValueError, TypeError):
        raise ApiError('INVALID_ARGUMENT', 'cursor') from None


def query_integer(query, name, default, low, high):
    if name not in query:
        return default
    text = query[name][0]
    if not re.fullmatch('-?[0-9]{1,19}', text) or not low <= int(text) <= high:
        raise ApiError('INVALID_ARGUMENT', name)
    return int(text)


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *_):
        pass

    def reply(self, status, data, headers):
        if not isinstance(data, bytes):
            data = json.dumps(data, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()
        self.send_response(status)
        for name, value in ({'Content-Type': 'application/json', 'Content-Length': len(data)} | headers).items():
            self.send_header(name, str(value))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= MAX_BODY_BYTES:
                raise ValueError('body missing or too large')
            text = self.rfile.read(size).decode('utf-8')
            return json.loads(text, object_pairs_hook=unique, parse_constant=reject_constant)
        except ValueError:
            raise ApiError('INVALID_ARGUMENT', '') from None

    def billed(self, j):
        """Only the reward service knows its bill: a response can be lost after the charge."""
        if not j['started']:
            return 0
        model = self.server.model
        url = model.inv['reward_url'] + '/v1/usage?' + urlencode({'job_id': j['job_id']})
        credential = model.tenants[j['tenant']]['reward_credential']
        try:
            status, _, data = request(url, headers={'Authorization': 'Bearer ' + credential}, timeout=2)
        except (OSError, http.client.HTTPException):
            status = 0
        if status != 200:
            raise ApiError('UNAVAILABLE')
        return json.loads(data)['billed']

    def job(self, j, billed=None):
        doc = self.server.model.public(j)
        doc['usage'] = dict(doc['usage'], reward_evaluations=self.billed(j) if billed is None else billed)
        return doc

    def pages(self, kind, tenant, j, query):
        after = {'jobs': 'cursor', 'versions': 'after', 'checkpoints': 'after', 'events': 'after_seq'}[kind]
        for name, values in query.items():
            if name not in (after, 'limit') or len(values) != 1:
                raise ApiError('INVALID_ARGUMENT', name)
        limit, model = query_integer(query, 'limit', 20, 1, 100), self.server.model
        if kind == 'jobs':
            start = decode_cursor(query[after][0], tenant, self.server.key) if after in query else 0
            jobs = model.call(model.jobs, tenant)
            items, end = [self.job(x) for x in jobs[start:start + limit]], min(start + limit, len(jobs))
            return {'items': items, 'next_cursor': encode_cursor(end, tenant, self.server.key) if end < len(jobs) else None}
        position = query_integer(query, after, 0 if kind == 'events' else -1, -1, INT64_MAX)
        if kind == 'events':
            sql, key = 'SELECT data item FROM events WHERE job=? AND seq>? ORDER BY seq LIMIT ?', 'seq'
        else:
            sql, key = f'SELECT item FROM {kind} WHERE job=? AND ver>? ORDER BY ver LIMIT ?', 'version'
        items = [json.loads(row['item']) for row in model.call(model.items, sql, j['job_id'], position, limit + 1)]
        return {'items': items[:limit], 'next_' + after: items[limit - 1][key] if len(items) > limit else None}

    def usage(self, tenant):
        jobs = self.server.model.call(self.server.model.jobs, tenant)
        running = [j for j in jobs if j['state'] == 'RUNNING']
        return {'tenant': tenant, 'active_jobs': sum(j['state'] in ('PENDING', 'RUNNING') for j in jobs),
                'rollout_workers': sum(len(j['slots']) for j in running),
                'buffered_samples_reserved': sum(j['spec']['buffer']['max_samples'] for j in running),
                'reward_evaluations': sum(self.billed(j) for j in jobs)}

    def generate(self, tenant, job):
        model = self.server.model
        pending = model.call(model.admit, tenant, job, self.body())
        try:
            publication = None
            if pending.wanted == 'latest' or not model.call(model.version, job, pending.wanted):
                # LATEST itself says what is published: its writer can die before it reports a write that took effect.
                store = ObjectStore(model.inv['ostore_url'], model.tenants[tenant], give_up_after(STORE_PATIENCE_S))
                try:
                    publication = store.latest(job)
                except (OSError, StorageError):
                    raise ApiError('UNAVAILABLE') from None
            model.call(model.bind, pending, publication)
            if not pending.done.wait(GENERATE_TIMEOUT_S):
                raise ApiError('UNAVAILABLE')
            if pending.response is None:    # the job is ending
                raise ApiError('FAILED_PRECONDITION')
            return 200, pending.response, {'X-Policy-Version': pending.version}
        finally:
            model.call(model.withdraw, pending)

    def dispatch(self):
        """Serve one request. Returns the status, the body and extra headers."""
        model, channel, method = self.server.model, self.server.channel, self.command
        url = urlsplit(self.path)
        segments = [unquote(part) for part in url.path.strip('/').split('/')]
        if url.path in ('/healthz', '/readyz') and method == 'GET':
            return 200, {'ready': True}, {}
        authorization = self.headers.get('Authorization', '')
        token = authorization[7:] if authorization.startswith('Bearer ') else ''
        if url.path == '/internal' and method == 'POST' and channel == 'rpc':
            if not hmac.compare_digest(token.encode(), self.server.key):
                raise ApiError('UNAUTHENTICATED')
            return 200, model.call(model.rpc, self.body()), {}
        kind, tenant = self.server.tokens.get(token, (None, None))
        if kind is None:
            raise ApiError('UNAUTHENTICATED')
        if channel == 'rpc':
            raise ApiError('PERMISSION_DENIED')
        if url.path == '/metrics':
            if kind != 'metrics':
                raise ApiError('PERMISSION_DENIED')
            if channel != 'metrics' or method != 'GET':
                raise ApiError('NOT_FOUND')
            return 200, model.call(model.metrics), {'Content-Type': 'text/plain; version=0.0.4'}
        if channel != 'api':
            raise ApiError('PERMISSION_DENIED')
        if segments[:2] == ['v1', 'admin']:
            if kind != 'admin':
                raise ApiError('PERMISSION_DENIED')
            if len(segments) == 5 and segments[2] == 'tenants' and segments[4] == 'quota':
                name = segments[3]
                if method == 'GET':
                    return 200, dict(model.call(model.quota, name), tenant=name), {}
                if method == 'PUT':
                    return 200, model.call(model.set_quota, name, self.body()), {}
            raise ApiError('NOT_FOUND')
        if kind != 'tenant':
            raise ApiError('PERMISSION_DENIED')
        if url.path == '/v1/tenants/self/usage' and method == 'GET':
            return 200, self.usage(tenant), {}
        if segments[:2] != ['v1', 'jobs'] or len(segments) > 4:
            raise ApiError('NOT_FOUND')
        query = parse_qs(url.query, keep_blank_values=True)
        if len(segments) == 2:
            if method == 'POST':
                return *model.call(model.submit, tenant, self.headers.get('Idempotency-Key'), self.body()), {}
            if method == 'GET':
                return 200, self.pages('jobs', tenant, None, query), {}
            raise ApiError('NOT_FOUND')
        job = segments[2]
        j = model.call(model.get, job, tenant)
        if len(segments) == 3:
            if method == 'GET':
                return 200, self.job(j), {}
            raise ApiError('NOT_FOUND')
        return self.operate(segments[3], method, tenant, job, j, query)

    def operate(self, op, method, tenant, job, j, query):
        model = self.server.model
        if op in ('events', 'versions', 'checkpoints') and method == 'GET':
            return 200, self.pages(op, tenant, j, query), {}
        if op in ('cancel', 'resume') and method == 'POST':
            if self.body() != {}:
                raise ApiError('INVALID_ARGUMENT', '')
            if op == 'cancel':
                return 200, self.job(model.call(model.cancel, tenant, job)), {}
            # Resume cannot be repeated, so everything that can fail comes first. The bill of a stopped job is final.
            billed = self.billed(j)
            return 200, self.job(model.call(model.resume, tenant, job), billed), {}
        if op == 'staleness' and method == 'PUT':
            key = self.headers.get('Idempotency-Key')
            # Resolve ownership first, then check the key even if the JSON is malformed.
            validate_idempotency_key(key)
            return 200, model.call(model.decide, tenant, job, key, self.body()), {}
        if op == 'generate' and method == 'POST':
            return self.generate(tenant, job)
        raise ApiError('NOT_FOUND')

    def serve(self):
        try:
            status, body, headers = self.dispatch()
        except Exception as error:
            if not isinstance(error, ApiError):
                traceback.print_exc()
                error = ApiError('INTERNAL')
            status, body = error.status, error.body
            headers = {'Retry-After': 1} if body['error']['code'] == 'RATE_LIMITED' else {}
            self.close_connection = True    # the request body may still be unread
        try:
            self.reply(status, body, headers)
        except (BrokenPipeError, ConnectionResetError):
            pass

    do_GET = do_POST = do_PUT = do_DELETE = serve


def collect_garbage(model):
    """Delete what the coordinator has discarded. One failing deletion delays neither the others nor the next ones."""
    while True:
        model.trash.wait(GC_RETRY_S)
        model.trash.clear()
        for row in model.call(model.items, 'SELECT * FROM trash ORDER BY rowid'):
            tenant = model.tenants[model.call(model.get, row['job'])['tenant']]
            store = ObjectStore(model.inv['ostore_url'], tenant, give_up_after(STORE_PATIENCE_S))
            try:
                store.remove(json.loads(row['keys_']))
            except (OSError, StorageError):
                continue
            model.call(model.db.execute, 'DELETE FROM trash WHERE job=? AND kind=? AND ver=?',
                       (row['job'], row['kind'], row['ver']))


class Server(ThreadingHTTPServer):
    # Accept bursts of concurrent clients at once. With the default listen backlog of 5, an overflowing handshake
    # waits for the kernel's one-second retransmission, so a burst request could reach admission only after earlier
    # Generate requests had finished.
    daemon_threads = True
    request_queue_size = 256


def main():
    # PID 1 of a container ignores SIGTERM unless it installs a handler, and would use up the whole grace period.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit())
    inventory = json.loads(Path(os.environ['RLPOST_INVENTORY']).read_text())
    key = Path(os.environ['RLPOST_RPC_TOKEN_FILE']).read_bytes().strip()
    schema = json.loads((Path(__file__).parent / 'job.schema.json').read_text())
    dataset = json.loads((Path(inventory['mounts']['dataset']) / 'manifest.json').read_text())
    model = Coordinator(inventory, os.environ.get('RLPOST_DB', '/state/jobs.sqlite3'), schema, dataset['prompt_count'])
    tokens = {token: ('admin', None) for token in inventory['admin_tokens']}
    tokens |= {token: ('metrics', None) for token in inventory['metrics_tokens']}
    for tenant in inventory['tenants']:
        tokens |= {token: ('tenant', tenant['name']) for token in tenant['api_tokens']}
    for channel, port in [('api', 8080), ('metrics', 9090), ('rpc', 8081)]:
        server = Server(('0.0.0.0', port), Handler)
        server.channel, server.tokens, server.model, server.key = channel, tokens, model, key
        threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Thread(target=collect_garbage, args=(model,), daemon=True).start()
    threading.Event().wait()


if __name__ == '__main__':
    main()
