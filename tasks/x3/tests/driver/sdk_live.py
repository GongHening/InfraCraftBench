"""Exercise the built SDKs and CLI through a recorded, socket-only route to the live API."""
from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
import http.client
from http.server import BaseHTTPRequestHandler
import json
import os
from pathlib import Path
import secrets
import selectors
from socketserver import ThreadingMixIn, UnixStreamServer
import struct
import subprocess
from tempfile import TemporaryDirectory
from threading import Event, Lock, Thread
import time
from urllib.parse import urlsplit

from probes import traverse


PORT = 38112
ENDPOINT = f'http://127.0.0.1:{PORT}'
LANGUAGES = ('python', 'go', 'rust', 'java', 'cpp', 'javascript', 'typescript')
MAX_FRAME = 4_194_304


def b64(data):
    return base64.b64encode(data).decode()


class Proxy(ThreadingMixIn, UnixStreamServer):
    daemon_threads = True

    def __init__(self, path, host, port, token, exchanges):
        super().__init__(str(path), Handler)
        path.chmod(0o666)
        self.host, self.port, self.token = host, port, token
        self.exchanges = exchanges
        self.scope, self.ids = None, []
        self.lock = Lock()

    def associate(self, scope):
        with self.lock:
            self.scope, self.ids = scope, []

    def new_exchange(self):
        with self.lock:
            if self.scope is None:
                raise RuntimeError('SDK proxy received HTTP outside a recorded operation')
            identifier = f'{self.scope}.{len(self.ids)}'
            self.ids.append(identifier)
            return identifier

    def emit(self, row):
        with self.lock, self.exchanges.open('a') as log:
            log.write(json.dumps(row) + '\n')


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def forward(self):
        target = urlsplit(self.path)
        if target.scheme or target.netloc or not target.path.startswith('/v1/'):
            self.send_error(404)
            return
        length = self.headers.get('Content-Length', '0')
        if not length.isascii() or not length.isdigit() or int(length) > MAX_FRAME:
            self.send_error(400)
            return
        body = self.rfile.read(int(length))
        headers = {key: value for key, value in self.headers.items()
                   if key.lower() not in ('host', 'connection', 'transfer-encoding')}
        redacted = dict(headers)
        for key, value in redacted.items():
            if key.lower() == 'authorization':
                redacted[key] = 'orchid' if value == 'Bearer ' + self.server.token else 'invalid'
        row = {'id': self.server.new_exchange(), 'start_ns': time.monotonic_ns(),
               'request': {'method': self.command, 'target': self.path, 'headers': redacted, 'body_b64': b64(body)},
               'response': None, 'error': None}
        upstream = http.client.HTTPConnection(self.server.host, self.server.port, timeout=30)
        response_headers = {}
        payload = b''
        try:
            upstream.request(self.command, self.path, body or None, headers)
            response = upstream.getresponse()
            payload = response.read()
            response_headers = dict(response.getheaders())
            row['response'] = {'status': response.status, 'headers': response_headers, 'body_b64': b64(payload)}
        except (OSError, http.client.HTTPException) as error:
            row['error'] = str(error)
        finally:
            upstream.close()
            row['end_ns'] = time.monotonic_ns()
            self.server.emit(row)
        if not row['response']:
            self.close_connection = True
            return
        self.send_response(row['response']['status'])
        for name, value in response_headers.items():
            if name.lower() not in ('content-length', 'transfer-encoding', 'connection', 'server', 'date'):
                self.send_header(name, value)
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = do_PUT = do_DELETE = forward


def stage_node(builder, work, out):
    source = subprocess.check_output(['docker', 'create', '--network=none', '--label', 'infracraftbench.task=X3',
                                      builder, '/bin/true'], text=True, timeout=120).strip()
    node = work / 'node'
    try:
        subprocess.run(['docker', 'cp', '-L', f'{source}:/usr/local/bin/node', str(node)], check=True, timeout=120)
    finally:
        subprocess.run(['docker', 'rm', source], check=True, stdout=subprocess.DEVNULL, timeout=120)
    node.chmod(0o555)
    with node.open('rb') as binary, (out / 'sdk-node-execution.json').open('w') as receipt:
        json.dump({'builder_image': builder, 'node_sha256': sha256(binary.read()).hexdigest(),
                   'mode': oct(node.stat().st_mode & 0o777)}, receipt, indent=2)
        receipt.write('\n')
    return node


@contextmanager
def offline_sdk(out, sdk_dir, builder, http, token, spec):
    # Keep the actual socket address within the Linux AF_UNIX path limit.
    with TemporaryDirectory(prefix='cbx3-sdk-', dir='/tmp') as temp:
        work = Path(temp)
        token_path = work / 'token'
        token_path.write_text(token + '\n')
        token_path.chmod(0o444)
        spec_path = work / 'job.json'
        spec_path.write_text(json.dumps(spec))
        spec_path.chmod(0o444)
        node = stage_node(builder, work, out)
        socket_path = work / 'live.sock'
        relay = Path(__file__).with_name('sdk_relay.py').resolve()
        name = 'cbx3-sdk-live-' + secrets.token_hex(8)
        with Proxy(socket_path, http.host, http.port, token, http.path) as proxy:
            serving = Thread(target=proxy.serve_forever)
            serving.start()
            started = False
            try:
                mounts = []
                for src, dst in [(sdk_dir, '/sdk'), (socket_path, '/x3-proxy.sock'), (relay, '/relay.py'),
                                 (token_path, '/x3-token'), (spec_path, '/x3-job.json'),
                                 (node, '/usr/local/bin/node')]:
                    mounts.extend(['--mount', f'type=bind,src={src},dst={dst},readonly'])
                subprocess.run(['docker', 'run', '-d', '--name', name, '--network=none', '--user=x3build',
                                '--label', 'infracraftbench.task=X3',
                                '--read-only', '--security-opt=no-new-privileges', '--cap-drop=ALL',
                                '--pids-limit=128', '--memory=1g', '--cpus=1', '--tmpfs', '/tmp:rw,mode=1777',
                                '-e', 'HOME=/tmp', '-e', 'PYTHONDONTWRITEBYTECODE=1', *mounts, builder,
                                'python3', '/relay.py', '/x3-proxy.sock', str(PORT)], check=True,
                               stdout=subprocess.DEVNULL, timeout=60)
                started = True
                ready = ['docker', 'exec', name, 'python3', '-c',
                         f'import socket; socket.create_connection(("127.0.0.1", {PORT}), 1).close()']
                for _ in range(50):
                    if subprocess.run(ready, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                        break
                    time.sleep(0.1)
                else:
                    raise RuntimeError('offline SDK relay never became ready')
                yield proxy, name
            finally:
                try:
                    if started:
                        subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, check=True, timeout=30)
                finally:
                    proxy.shutdown()
                    serving.join(timeout=10)


def pack(document):
    payload = json.dumps(document, separators=(',', ':'), allow_nan=False).encode()
    return struct.pack('>I', len(payload)) + payload


def read_exact(pipe, size, deadline):
    chunks = bytearray()
    with selectors.DefaultSelector() as selector:
        selector.register(pipe, selectors.EVENT_READ)
        while len(chunks) < size:
            if not selector.select(max(0, deadline - time.monotonic())):
                raise TimeoutError('SDK frame read exceeded deadline')
            data = os.read(pipe.fileno(), size - len(chunks))
            if not data:
                raise EOFError('SDK closed stdout before the response frame was complete')
            chunks.extend(data)
    return bytes(chunks)


def substitute(value, replacements):
    if isinstance(value, str):
        for key, replacement in replacements.items():
            value = value.replace(key, replacement)
        return value
    if isinstance(value, list):
        return [substitute(item, replacements) for item in value]
    if isinstance(value, dict):
        return {key: substitute(item, replacements) for key, item in value.items()}
    return value


def drive_sdk(container, proxy, out, language, plan, token, deadline):
    sent, received, errors = [out / f'{language}.{name}' for name in ('sent', 'received', 'stderr')]
    replacements = {'{proxy}': ENDPOINT, '{token:orchid}': token, '{language}': language}
    ids, submitted = [], None
    with sent.open('xb') as requests, received.open('xb') as replies, errors.open('xb') as err:
        process = subprocess.Popen(['docker', 'exec', '-i', '-w', f'/sdk/{language}', container,
                                    f'/sdk/{language}/sdk-testee'], stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=err, bufsize=0)
        try:
            for entry in plan['frames']:
                frame = substitute({key: value for key, value in entry.items() if key != 'repeat_until'}, replacements)
                repeat = entry.get('repeat_until')
                end = min(deadline, time.monotonic() + (repeat['max_s'] if repeat else 30))
                while True:
                    proxy.associate(f'sdk.{language}.{len(ids)}')
                    raw = pack(frame)
                    requests.write(raw)
                    process.stdin.write(raw)
                    head = read_exact(process.stdout, 4, end)
                    size, = struct.unpack('>I', head)
                    if not 0 < size <= MAX_FRAME:
                        raise RuntimeError(f'{language} emitted an invalid SDK frame size {size}')
                    payload = read_exact(process.stdout, size, end)
                    replies.write(head + payload)
                    ids.append(list(proxy.ids))
                    value = json.loads(payload).get('value', {})
                    if frame.get('op') == 'submit':
                        replacements['{job}'] = value['job_id']
                        submitted = {'job_id': value['job_id'], 'tenant': 'orchid', 'symbol': 'SDK-' + language,
                                     'spec': plan['job'] | {'name': plan['job']['name'] + '-' + language}}
                    if not repeat or value.get('state') == repeat['state']:
                        break
                    if time.monotonic() >= end:
                        raise TimeoutError(f'{language} SDK job did not reach {repeat["state"]}')
                    time.sleep(repeat['every_s'])
            process.stdin.close()
            code = process.wait(timeout=10)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            process.stdin.close()
            process.stdout.close()
    return submitted, {'language': language, 'exit_code': code, 'frames_sent': sent.name, 'frames_received': received.name,
                       'http_ids': ids}


def drive_cli(container, proxy, out, plan, http, deadline):
    results = []
    job = None
    for step in plan:
        name = step['id']
        minimum = step.get('when', {}).get('published_at_least')
        if minimum:
            version = job['spec']['initial_version'] + minimum - 1
            for index in range(1200):
                if time.monotonic() >= deadline:
                    raise TimeoutError('CLI job did not publish the planned versions')
                status, body = http.request(f'wait.cli.version.{index}', 'GET', '/v1/jobs/' + job['job_id'], 'orchid')
                latest = body.get('latest_published_version') if status == 200 else None
                if latest is not None and latest >= version:
                    break
                time.sleep(1)
            else:
                raise TimeoutError('CLI job did not publish the planned versions')
        endpoint = f'http://127.0.0.1:{PORT + 1}' if step.get('endpoint') == 'closed' else ENDPOINT
        replacements = {'{spec_file}': '/x3-job.json', '{job:cli}': job['job_id'] if job else ''}
        args = ['/sdk/cli/rlpostctl', '--endpoint', endpoint, '--token-file', '/x3-token',
                *substitute(step['argv'], replacements)]
        proxy.associate('cli.' + name)
        result = subprocess.run(['docker', 'exec', '-i', '-w', '/sdk/cli', container, *args], capture_output=True, timeout=60)
        stdout, stderr = out / f'cli.{name}.stdout', out / f'cli.{name}.stderr'
        stdout.write_bytes(result.stdout)
        stderr.write_bytes(result.stderr)
        results.append({'id': name, 'argv': args, 'exit_code': result.returncode, 'stdout': stdout.name,
                        'stderr': stderr.name, 'http_ids': list(proxy.ids)})
        if name == 'submit':
            if result.returncode != 0:
                raise RuntimeError(f'live CLI submit exited {result.returncode}')
            job = {'job_id': json.loads(result.stdout)['job_id'], 'tenant': 'orchid', 'symbol': 'CLI', 'spec': step['spec']}
    return job, results


def run_live(out, sdk_dir, lock, http, metrics, plan, token, deadline):
    runtime = json.loads(lock.read_text())
    sdk, cli, jobs = [], [], []
    case = plan['sdk_live']
    if sdk_dir is None or sdk_dir.is_symlink() or not sdk_dir.is_dir():
        raise RuntimeError('missing or unsafe offline SDK build directory')
    available = [lang for lang in LANGUAGES if (sdk_dir / lang / 'sdk-testee').is_file()]
    if not available:
        raise RuntimeError('offline SDK build contains no sdk-testee')
    stopped = Event()

    def scrape():
        index = 0
        while not stopped.is_set() and time.monotonic() < deadline:
            metrics.request(f'metrics.periodic.{index}', 'GET', '/metrics', 'metrics', decode_json=False)
            index += 1
            stopped.wait(10)

    with ThreadPoolExecutor(max_workers=1) as pool:
        watching = pool.submit(scrape)
        try:
            with offline_sdk(out, sdk_dir, runtime['builder_image_digest'], http, token, case['cli'][0]['spec']) as (proxy, container):
                for language in available:
                    job, result = drive_sdk(container, proxy, out, language, case, token, deadline)
                    jobs.append(job)
                    sdk.append(result)
                job, cli = drive_cli(container, proxy, out, case['cli'], http, deadline)
                jobs.append(job)
        finally:
            stopped.set()
            watching.result(timeout=65)
    remaining = set(j['job_id'] for j in jobs)
    index = 0
    while remaining and time.monotonic() < deadline:
        index += 1
        for job in sorted(remaining):
            status, body = http.request(f'poll.{job}.{index}', 'GET', '/v1/jobs/' + job, 'orchid')
            if status == 200 and body['state'] in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
                remaining.remove(job)
        if remaining:
            time.sleep(1)
    if remaining:
        raise TimeoutError('live SDK jobs remained active at the case deadline')
    if time.monotonic() + 60 > deadline:
        raise TimeoutError('live SDK jobs did not leave time for quiescent observations')
    for index in range(60):
        if index % 10 == 0:
            metrics.request(f'metrics.quiescent.{index}', 'GET', '/metrics', 'metrics', decode_json=False)
        for job in jobs:
            job_id = job['job_id']
            http.request(f'poll.{job_id}.quiet.{index}', 'GET', '/v1/jobs/' + job_id, job['tenant'])
        time.sleep(1)
    for job in jobs:
        job_id = job['job_id']
        endpoint = '/v1/jobs/' + job_id
        http.request('final.job.' + job_id, 'GET', endpoint, job['tenant'])
        for kind, cursor in [('versions', 'after'), ('checkpoints', 'after'), ('events', 'after_seq')]:
            traverse(http, f'final.{kind}.{job_id}', f'{endpoint}/{kind}?limit=100', job['tenant'], cursor, 'next_' + cursor)
    with (out / 'sdk-live-runs.json').open('x') as stream:
        json.dump({'sdk_runs': sdk, 'cli_runs': cli, 'jobs': jobs}, stream, indent=2)
        stream.write('\n')
