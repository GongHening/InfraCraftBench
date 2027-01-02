# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Cinder SDK. One Client owns the retry budget of all its concurrent calls."""
from collections import deque
import http.client
import io
import json
import secrets
import socket
import threading
import time
import urllib.parse
import uuid


def classify(status):
    return {401: 'authentication', 403: 'permission', 404: 'not_found', 408: 'timeout',
            409: 'conflict', 413: 'payload_too_large', 429: 'rate_limited', 503: 'overloaded'}.get(
                status, 'internal' if status >= 500 else 'invalid_request')


def usage(value):
    if value is not None:
        return {key: str(value[key]) for key in ('prompt_tokens', 'completion_tokens', 'total_tokens')}


def failure(code, attempts, retryable=False):
    return dict(result='error', code=code, retryable=retryable, attempts=attempts)


class StreamError(Exception):
    pass


class DeadlineReader(io.RawIOBase):
    """Cap every socket read, including those hidden inside header and chunk parsing."""
    def __init__(self, raw, sock, deadline):
        self.raw, self.sock, self.deadline = raw, sock, deadline

    def readable(self):
        return True

    def readinto(self, buffer):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError()
        self.sock.settimeout(remaining)
        return self.raw.readinto(buffer)

    def close(self):
        self.raw.close()
        super().close()


class Client:
    def __init__(self, config):
        self.config = config
        self.lock = threading.Lock()
        self.starts, self.retries = deque(), deque()
        self.pending_retries = 0
        self.rng = config.get('jitter_seed') or (secrets.randbits(32) or 1)

    def budget(self, phase, deadline=None):
        with self.lock:
            now = time.monotonic()
            for queue in (self.starts, self.retries):
                while queue and queue[0] <= now - 60:
                    queue.popleft()
            if phase == 'start':
                self.starts.append(now)
                return True
            if phase == 'reserve':
                if len(self.retries) + self.pending_retries >= len(self.starts) // 10:
                    return False
                self.pending_retries += 1
                return True
            self.pending_retries -= 1
            if now >= deadline or len(self.retries) >= len(self.starts) // 10:
                return False
            self.retries.append(now)
            return True

    def wait_ms(self, hint):
        with self.lock:
            state = self.rng
            state ^= (state << 13) & 0xffffffff
            state ^= state >> 17
            state ^= (state << 5) & 0xffffffff
            self.rng = state
        cap = min(self.config.get('backoff_max_ms', 8000), self.config.get('backoff_base_ms', 100))
        return max(1000 * hint, state / 2**32 * cap)

    def connect(self, base, deadline):
        def response(sock, **options):
            reply = http.client.HTTPResponse(sock, **options)
            reply.fp = io.BufferedReader(DeadlineReader(reply.fp.detach(), sock, deadline))
            return reply

        parts = urllib.parse.urlsplit(base)
        client = http.client.HTTPSConnection if parts.scheme == 'https' else http.client.HTTPConnection
        conn = client(parts.hostname, parts.port, timeout=max(.001, deadline-time.monotonic()))
        conn.response_class = response
        return conn, parts.path.rstrip('/')

    def chat(self, args):
        timeout = self.config.get('timeout_ms', 10000)
        deadline, epoch = time.monotonic() + timeout / 1000, int(time.time() * 1000) + timeout
        self.budget('start')
        body = {k: v for k, v in args.items() if k not in ('idempotency_key', 'request_id', 'include_usage', 'traffic_class')}
        if 'seed' in body:
            body['seed'] = int(body['seed'])
        if args.get('include_usage'):
            body['stream_options'] = {'include_usage': True}
        payload = json.dumps(body, separators=(',', ':')).encode()
        key = args.get('idempotency_key') or str(uuid.uuid4())
        headers = {'Authorization': 'Bearer ' + self.config['api_key'], 'Content-Type': 'application/json',
                   'X-IDD-Class': args.get('traffic_class', 'interactive'), 'Idempotency-Key': key,
                   'X-IDD-Request-Id': args.get('request_id') or str(uuid.uuid4()),
                   'X-IDD-Deadline-Ms': str(epoch), 'X-IDD-Retry-Remaining': '0'}
        attempts, cursor = 0, -1
        events, finish, billed = [], None, None
        while time.monotonic() < deadline:
            attempts += 1
            conn, prefix = self.connect(self.config['base_url'], deadline)
            active = False
            try:
                conn.request('POST', prefix + '/v1/chat/completions', payload, headers)
                with conn.getresponse() as response:
                    if response.status != 200:
                        code = classify(response.status)
                        retryable = (response.status in (409, 429, 500, 503) and
                                     response.getheader('X-IDD-Definite', '').lower() == 'true')
                        hint = response.getheader('Retry-After', '0')
                        response.read()
                        if 'X-IDD-Stream-Id' in headers and response.status in (503, 502):
                            time.sleep(min(.05, max(0, deadline - time.monotonic())))
                            continue
                        if not retryable or attempts != 1 or self.config.get('max_retries', 1) < 1:
                            return failure(code, attempts, retryable)
                        # Hold a credit across the wait so competing calls cannot
                        # all wait on capacity that only one of them can use.
                        if not self.budget('reserve'):
                            return failure(code, attempts, retryable)
                        wait = self.wait_ms(int(hint) if hint.isascii() and hint.isdigit() else 0) / 1000
                        remaining = deadline - time.monotonic()
                        # A saturated service needs time to execute after the
                        # cooldown. Surface overload when waiting would spend
                        # at least half the remaining operation budget.
                        if wait >= remaining or response.status == 503 and wait * 2 >= remaining:
                            self.budget('finish', 0)
                            return failure(code, attempts, retryable)
                        time.sleep(wait)
                        if not self.budget('finish', deadline):
                            return failure(code, attempts, retryable)
                        continue
                    if not args.get('stream'):
                        obj = json.load(response)
                        choice = obj['choices'][0]
                        value = dict(text=choice['message']['content'], finish_reason=choice['finish_reason'],
                                     usage=usage(obj.get('usage')), token_events=None, idempotency_key=key)
                        if time.monotonic() >= deadline:
                            return failure('timeout', attempts)
                        return dict(result='ok', attempts=attempts, value=value)
                    active = True
                    stream_id, release = response.getheader('X-IDD-Stream-Id'), response.getheader('X-IDD-Release')
                    if stream_id and release:
                        if stream_id != headers.get('X-IDD-Stream-Id', stream_id) or release != headers.get('X-IDD-Release', release):
                            return failure('protocol', attempts)
                        headers.update({'X-IDD-Stream-Id': stream_id, 'X-IDD-Release': release})
                    # Dispatch only complete SSE events. An interrupted final line or
                    # missing blank separator leaves the cursor at the prior event.
                    line_id, fields = None, []
                    while time.monotonic() < deadline:
                        line = response.readline()
                        if not line.endswith(b'\n'):
                            raise StreamError()
                        if line.startswith(b'id:'):
                            line_id = line[3:].strip()
                        if line.startswith(b'data:'):
                            fields.append(line[5:].strip())
                        if line not in (b'\n', b'\r\n'):
                            continue
                        data, fields = b'\n'.join(fields), []
                        if not data:
                            line_id = None
                            continue
                        if time.monotonic() >= deadline:
                            return failure('timeout', attempts)
                        if data == b'[DONE]':
                            if finish is None:
                                return failure('stream_error', attempts)
                            return dict(result='ok', attempts=attempts,
                                        value=dict(text=''.join(events), finish_reason=finish, usage=billed,
                                                   token_events=events, idempotency_key=key))
                        event = json.loads(data)
                        if 'error' in event:
                            return failure('stream_error', attempts)
                        if event.get('usage'):
                            billed = usage(event['usage'])
                        for choice in event.get('choices', []):
                            if 'content' in choice.get('delta', {}):
                                if stream_id and line_id != str(cursor + 1).encode():
                                    return failure('protocol', attempts)
                                cursor += 1
                                events.append(choice['delta']['content'])
                            finish = choice.get('finish_reason') or finish
                        line_id = None
                    return failure('timeout', attempts)
            except (socket.timeout, TimeoutError):
                return failure('timeout', attempts)
            except (StreamError, OSError, http.client.HTTPException):
                if 'X-IDD-Stream-Id' not in headers:
                    return failure('stream_error' if active else 'connection', attempts)
                headers['Last-Event-ID'] = str(cursor)
                time.sleep(min(.05, max(0, deadline - time.monotonic())))
            except (ValueError, KeyError, TypeError, IndexError, UnicodeError):
                return failure('protocol', attempts)
            finally:
                conn.close()
        return failure('timeout', attempts)

    def billing(self, args):
        deadline = time.monotonic() + self.config.get('timeout_ms', 10000) / 1000
        conn, prefix = self.connect(self.config.get('billing_url', self.config['base_url']), deadline)
        try:
            conn.request('GET', prefix + '/v1/billing/usage?' + urllib.parse.urlencode(args),
                         headers={'Authorization': 'Bearer ' + self.config['api_key']})
            with conn.getresponse() as response:
                if response.status != 200:
                    return failure(classify(response.status), 1)
                rows = json.load(response)['data']
            for row in rows:
                for key in ('requests', 'prompt_tokens', 'completion_tokens', 'total_tokens'):
                    row[key] = str(row[key])
            if time.monotonic() >= deadline:
                return failure('timeout', 1)
            return dict(result='ok', attempts=1, value=rows)
        except (socket.timeout, TimeoutError):
            return failure('timeout', 1)
        except (OSError, http.client.HTTPException):
            return failure('connection', 1)
        except (ValueError, KeyError, TypeError):
            return failure('protocol', 1)
        finally:
            conn.close()
