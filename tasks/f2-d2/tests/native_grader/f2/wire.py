"""HTTP/SSE capture and strict response verification using grader timestamps."""
from dataclasses import dataclass, field
import http.client
import json
import socket
import threading
import time
import queue

from native_grader.context import TestFailure


def require(predicate, detail):
    if not predicate:
        raise TestFailure(detail)


@dataclass
class Response:
    status: int = 0
    headers: dict = field(default_factory=dict)
    raw: bytes = b''
    events: list = field(default_factory=list)
    event_ns: list = field(default_factory=list)
    sent_ns: int = 0
    body_sent_ns: int = 0
    header_ns: int = 0
    ended_ns: int = 0
    error: str | None = None
    cancelled: bool = False
    body: dict = field(default_factory=dict)
    tag: str = ''
    scheduled_ns: int = 0
    tenant: str = ''
    expected: dict = field(default_factory=dict)
    traceparent: str = ''
    lag_ns: list = field(default_factory=list)

    def json(self):
        try:
            return json.loads(self.raw)
        except (ValueError, RecursionError) as exc:
            raise TestFailure(f'invalid response JSON: {exc}') from exc


class Interrupt:
    """Stop an outstanding read even while the server sends no events or trickles bytes."""
    def __init__(self):
        self.sock = None
        self.at_ns = 0

    def close(self):
        if self.sock is not None:
            self.at_ns = time.monotonic_ns()
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass   # the response already ended


def request(address, path, body=None, *, method='POST', headers=(), timeout=120,
            cancel_after=None, on_event=None, on_sent=None, raw=None, pool=None, cancel_event=None, tag='',
            interrupt=None, deadline_ns=None):
    """Accept header pairs so duplicate-header tests are possible; bound response memory."""
    result = Response(body=body or {}, tag=tag)
    conn = pool.take(address, timeout) if pool else http.client.HTTPConnection(address, timeout=timeout)
    data = raw if raw is not None else json.dumps(body, ensure_ascii=True, separators=(',', ':')).encode() if body is not None else b''
    timer = None
    try:
        conn.putrequest(method, path)
        for k, v in [('Content-Type', 'application/json'), ('Content-Length', str(len(data))), *headers]:
            conn.putheader(k, v)
        result.sent_ns = time.monotonic_ns()
        try:
            conn.endheaders(data)
            result.body_sent_ns = time.monotonic_ns()
            if deadline_ns is not None:
                interrupt = Interrupt()
            if interrupt is not None:
                interrupt.sock = conn.sock
            if deadline_ns is not None:
                timer = threading.Timer(max(0, (deadline_ns-time.monotonic_ns())/1e9), interrupt.close)
                timer.start()
            if on_sent is not None:
                on_sent(result.body_sent_ns)
        except (BrokenPipeError, ConnectionResetError):
            # A complete 413 may arrive before a server consumes the request body.
            # Read that response before deciding that a reset means no response.
            pass
        response = conn.getresponse()
        result.header_ns = time.monotonic_ns()
        result.status = response.status
        result.headers = {k.lower(): v for k, v in response.getheaders()}
        if result.status == 200 and body and body.get('stream'):
            require(result.headers.get('content-type', '').split(';')[0].strip() == 'text/event-stream',
                    'stream response must use text/event-stream')
            total = 0
            while True:
                line = response.readline(1 << 20)
                if not line:
                    break
                total += len(line)
                require(total <= 64 << 20, 'stream exceeds verifier response limit')
                require(line.startswith(b'data: ') and line.endswith(b'\n') and not line.endswith(b'\r\n'),
                        'SSE event must be one data line terminated by LF')
                require(response.readline(3) == b'\n', 'SSE event must end with an empty LF line')
                payload = line[6:-1].decode('utf-8', errors='strict')
                event = '[DONE]' if payload == '[DONE]' else json.loads(payload)
                require(isinstance(event, dict) or event == '[DONE]', 'SSE data must be a JSON object or [DONE]')
                result.events.append(event)
                result.event_ns.append(time.monotonic_ns())
                if on_event is not None:
                    on_event(result)
                if ((cancel_after is not None and len(result.events) >= cancel_after)
                        or (cancel_event is not None and cancel_event.is_set())):
                    result.cancelled = True
                    break
        else:
            result.raw = response.read((64 << 20) + 1)
            require(len(result.raw) <= 64 << 20, 'response exceeds verifier limit')
    except (OSError, http.client.HTTPException) as exc:
        result.error = f'{type(exc).__name__}: {exc}'
    except (ValueError, RecursionError, TestFailure) as exc:
        if interrupt is None or not interrupt.at_ns:   # a local shutdown can cut a data line in half
            if isinstance(exc, TestFailure):
                raise
            raise TestFailure(f'invalid SSE encoding: {exc}') from exc
    finally:
        result.ended_ns = time.monotonic_ns()
        if timer is not None:
            timer.cancel()
        if interrupt is not None and interrupt.at_ns and interrupt.at_ns <= result.ended_ns:
            result.cancelled = True
            result.ended_ns = interrupt.at_ns
        if pool and not result.error and not result.cancelled and result.status:
            pool.put(address, conn)
        else:
            conn.close()
    return result


class ConnectionPool:
    """Workers bound concurrency; idle connections are reused per endpoint."""
    def __init__(self):
        self.idle = {}

    def take(self, address, timeout):
        slots = self.idle.setdefault(address, queue.SimpleQueue())
        try:
            conn = slots.get_nowait()
            conn.timeout = timeout
            if conn.sock:
                conn.sock.settimeout(timeout)
            return conn
        except queue.Empty:
            return http.client.HTTPConnection(address, timeout=timeout)

    def put(self, address, conn):
        self.idle.setdefault(address, queue.SimpleQueue()).put(conn)

    def close(self):
        for slots in self.idle.values():
            while not slots.empty():
                slots.get_nowait().close()


def error_response(response, code, error_type=None, error_code=None):
    require(response.status == code, f'expected HTTP {code}, got {response.status}: {response.raw[:200]!r}')
    require(not response.error, f'truncated error response: {response.error}')
    doc = response.json()
    require(isinstance(doc, dict) and set(doc) == {'error'}, 'error response must have exactly one error object')
    e = doc['error']
    require(isinstance(e, dict) and set(e) == {'message', 'type', 'param', 'code'}, 'invalid error fields')
    require(isinstance(e['message'], str) and isinstance(e['type'], str), 'error message/type must be strings')
    require(e['param'] is None or isinstance(e['param'], str), 'invalid error param')
    require(e['code'] is None or isinstance(e['code'], str), 'invalid error code')
    if error_type is not None:
        require(e['type'] == error_type, f'wrong error type: {e["type"]}')
    require(e['code'] == error_code, f'wrong error code: {e["code"]}, expected {error_code}')
    if code == 401:
        require(response.headers.get('www-authenticate', '').startswith('Bearer'), 'missing WWW-Authenticate')
    if code in (429, 503) or (code==409 and error_code=='idempotency_key_in_use'):
        value = response.headers.get('retry-after', '')
        require(value.isdigit() and int(value) >= 1, 'missing/invalid Retry-After')


def usage(actual, expected):
    require(isinstance(actual, dict), 'missing usage object')
    want = {'prompt_tokens': expected['prompt_tokens'], 'completion_tokens': expected['completion_tokens'],
            'total_tokens': expected['prompt_tokens'] + expected['completion_tokens']}
    require(set(actual) == set(want) and all(type(actual[k]) is int and actual[k] == v for k, v in want.items()),
            f'usage mismatch: {actual}, expected {want}')


def completion(response, expected, event_texts, *, depth=2, validate=None):
    require(response.status == 200, f'expected completion HTTP 200, got {response.status}: {response.raw[:200]!r}')
    require(not response.error and not response.cancelled, f'incomplete completion: {response.error}')
    body = response.body
    if body.get('stream'):
        events = response.events
        require(len(events) >= 4 and events[-1] == '[DONE]', 'truncated stream or missing [DONE]')
        require(all(isinstance(e, dict) for e in events[:-1]), 'premature or duplicated [DONE]')
        fixed = None
        contents, finish, used = [], None, None
        for i, event in enumerate(events[:-1]):
            if validate:
                validate(event, 'ChatCompletionChunk')
            require('error' not in event, 'successful completion contains an error event')
            identity = tuple(event.get(k) for k in ('id', 'created', 'model', 'object'))
            require(isinstance(identity[0], str) and identity[0] and type(identity[1]) is int,
                    'invalid stream identity')
            require(identity[2] == body['model'] and identity[3] == 'chat.completion.chunk', 'wrong stream model/object')
            fixed = identity if fixed is None else fixed
            require(identity == fixed, 'stream identity changed between events')
            choices = event.get('choices')
            if depth >= 6:
                require(event.get('system_fingerprint') == response.headers.get('x-idd-served-model-version'),
                        'event release does not match served release header')
            if not choices:
                require(choices == [] and finish is not None and used is None and i == len(events) - 2,
                        'usage must occur exactly once after the finish event')
                used = event.get('usage')
                continue
            require(isinstance(choices, list) and len(choices) == 1 and choices[0].get('index') == 0,
                    'expected exactly one choice at index 0')
            choice = choices[0]
            delta = choice.get('delta')
            require(isinstance(delta, dict), 'missing delta')
            if i == 0:
                require(delta.get('role') == 'assistant' and delta.get('content', '') == '' and
                        choice.get('finish_reason') is None, 'invalid initial role event')
            elif choice.get('finish_reason') is not None:
                require(finish is None and used is None and delta in ({}, {'content': ''}), 'invalid finish event')
                finish = choice['finish_reason']
            else:
                require(finish is None and used is None and set(delta) == {'content'} and isinstance(delta['content'], str),
                        'invalid or out-of-order token event')
                contents.append(delta['content'])
            if depth >= 6:
                require(event.get('system_fingerprint') == response.headers.get('x-idd-served-model-version'),
                        'event release does not match served release header')
        require(contents == event_texts, 'token event count/order/text differs from the device/tokenizer')
        require(''.join(contents) == expected['text'] and finish == expected['finish_reason'], 'stream output differs from oracle')
        wants_usage = bool((body.get('stream_options') or {}).get('include_usage'))
        require((used is not None) == wants_usage, 'unexpected/missing usage event')
        if wants_usage:
            usage(used, expected)
    else:
        require(response.headers.get('content-type', '').split(';')[0].strip() == 'application/json', 'wrong JSON content type')
        doc = response.json()
        if validate:
            validate(doc, 'ChatCompletion')
        require(doc.get('model') == body['model'] and doc.get('object') == 'chat.completion', 'wrong model/object')
        choices = doc.get('choices')
        require(isinstance(choices, list) and len(choices) == 1, 'exactly one choice required')
        choice = choices[0]
        require(choice.get('index') == 0 and choice.get('message') == {'role': 'assistant', 'content': expected['text']},
                'completion text differs from oracle')
        require(choice.get('finish_reason') == expected['finish_reason'], 'wrong finish_reason')
        usage(doc.get('usage'), expected)
        if depth >= 6:
            require(doc.get('system_fingerprint') == response.headers.get('x-idd-served-model-version'),
                    'body release does not match served release header')
    if depth >= 6:
        require(bool(response.headers.get('x-idd-served-model-version')), 'missing served release header')
