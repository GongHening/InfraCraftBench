# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Shared HTTP plumbing, disk barriers, and Prometheus text encoding."""
import collections
import http.client
import json
import os
import tempfile
import threading
import traceback
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from bramble_loader.manifest import canonical

HOLD_S = 10  # the controller answers a request for orders after this time even if nothing has changed
TEMPORARY = '.tmp'


class ApiError(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code
        super().__init__(code)


def require(value, status=400, code='INVALID_ARGUMENT'):
    if not value:
        raise ApiError(status, code)


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def durable(path, data):
    """Replaces a file. After a crash it holds either the old or the new content."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, suffix=TEMPORARY, delete=False) as f:
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            os.replace(f.name, path)
            fsync_dir(path.parent)
        finally:
            if os.path.exists(f.name):
                os.unlink(f.name)


def request(method, url, body=None, headers=None, timeout=8):
    wire = canonical(body) if isinstance(body, dict) else body
    req = urllib.request.Request(url, method=method, data=wire, headers={'Content-Type':'application/json', **(headers or {})})
    try:
        res = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        res = e
    with res:
        return res.status, res.read()


def call(method, url, body=None, timeout=8):
    """A request to the controller. Every way in which it can fail is an OSError."""
    try:
        status, data = request(method, url, body, timeout=timeout)
        if status == 200:
            return json.loads(data)
    except (ValueError, http.client.HTTPException) as exc:
        raise OSError(f'{method} {url}: {exc}') from exc
    raise OSError(f'{method} {url}: HTTP {status}')


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.series = collections.defaultdict(dict)

    def set(self, family, metric_type, value, **labels):
        with self.lock:
            self.series[family, metric_type][tuple(sorted(labels.items()))] = value

    def declare(self, family, metric_type):
        """A family has its TYPE line even when it has no sample yet."""
        with self.lock:
            self.series.setdefault((family, metric_type), {})

    def add(self, family, value=1, **labels):
        key = tuple(sorted(labels.items()))
        with self.lock:
            group = self.series[family,'counter']
            group[key] = group.get(key, 0) + value

    def render(self):
        lines = []
        with self.lock:
            for (name, kind), values in sorted(self.series.items()):
                lines.append(f'# TYPE {name} {kind}')
                for labels, value in sorted(values.items()):
                    label = '{' + ','.join(k+'='+json.dumps(str(v)) for k,v in labels) + '}' if labels else ''
                    lines.append(f'{name}{label} {value}')
        return ('\n'.join(lines)+'\n').encode()


class Server(ThreadingHTTPServer):
    request_queue_size = 128
    daemon_threads = True

    def __init__(self, address, app, peer=False):
        host, port = address.rsplit(':',1)
        self.app, self.peer = app, peer
        super().__init__((host,int(port)), Handler)


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    timeout = 120  # seconds without progress, so that a vanished client does not keep its thread

    def log_message(self, *_):
        pass

    def json_body(self):
        length = int(self.headers.get('Content-Length', 0))
        require(0 <= length <= 2**20)
        body = json.loads(self.rfile.read(length) or b'{}')
        require(isinstance(body, dict))
        return body

    def reply(self, status, body=None, content_type='application/json', headers=None):
        wire = body if isinstance(body, bytes) else (canonical(body) if body is not None else b'')
        self.start(status, len(wire), content_type, headers)
        self.write_body(wire)

    def start(self, status, length, content_type, headers=None):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(length))
        for k,v in (headers or {}).items():
            self.send_header(k, str(v))
        self.end_headers()
        self.status = status

    def write_body(self, data):
        self.server.app.write(self, data)

    def dispatch(self):
        url = urllib.parse.urlsplit(self.path)
        p = [urllib.parse.unquote(x) for x in url.path.strip('/').split('/')]
        self.node = self.headers.get('X-Bramble-Node','unknown')
        self.route = 'other'
        self.status = None
        try:
            self.server.app.handle(self,p,urllib.parse.parse_qs(url.query))
        except ApiError as e:
            self.fail(e.status, e.code, e.code.lower().replace('_',' '))
        except (ValueError, KeyError, TypeError) as e:
            self.fail(400, 'INVALID_ARGUMENT', str(e))
        except (ConnectionError, TimeoutError):
            self.close_connection = True  # the client is gone
        except Exception:
            traceback.print_exc()
            self.fail(500, 'INTERNAL', 'internal error')
        finally:
            if hasattr(self.server.app, 'observed') and self.status is not None:
                self.server.app.observed(self)

    def fail(self, status, code, message):
        self.close_connection = True
        if self.status is None:  # an answer that has started can only be cut off
            self.reply(status, {'code': code, 'message': message})

    do_GET = do_PUT = do_POST = do_DELETE = dispatch


class App:
    def write(self, handler, data):
        # Blocks, because the time limit of a socket covers one whole write.
        view = memoryview(data)
        for start in range(0, len(view), 2**18):
            handler.wfile.write(view[start:start+2**18])
