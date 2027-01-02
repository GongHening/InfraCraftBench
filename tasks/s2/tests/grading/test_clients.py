# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reference clients against a slow response and a stream broken inside an event."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import runpy
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import sdk_checks
from sdk_checks import Driver, completion

TASK = Path(__file__).resolve().parents[2]
REFERENCE = TASK / 'solution/app/task/codebase/sdk'
STARTER = TASK / 'environment/app/task/codebase/sdk'


class Origin(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        self.server.cursors.append(self.headers.get('Last-Event-ID'))
        if self.server.mode == 'slow':
            raw = json.dumps(completion()).encode()
            time.sleep(.3)
            self.send_response(200)
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            try:
                for offset in range(0, len(raw), 80):
                    time.sleep(.3)
                    self.wfile.write(raw[offset:offset+80])
            except OSError:
                pass  # the client closed at the original total deadline
            return
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('X-IDD-Stream-Id', 'one')
        self.send_header('X-IDD-Release', 'sim-7b-v1')
        self.end_headers()
        second = 'id: 1\r\ndata: {"choices":[{"delta":{"content":"雪"}}]}\r\n\r\n'.encode()
        if len(self.server.cursors) == 1:
            self.wfile.write(b'id: 0\ndata: {"choices":[{"delta":{"content":"A"}}]}\n\n')
            end = second.index('雪'.encode()) + 1 if self.server.mode == 'utf8' else len(second)-2
            self.wfile.write(second[:end])
        else:
            self.wfile.write(second + b'data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n'
                             b'data: {"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}\n\n'
                             b'data: [DONE]\n\n')


class ClientTest(unittest.TestCase):
    def exercise(self, lang):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            if lang == 'python':
                shutil.copy(REFERENCE / lang / 'cinder.py', root)
                shutil.copy(STARTER / lang / 'driver.py', root)
                command = [sys.executable, '-B', 'driver.py']
            else:
                for source in (REFERENCE / lang / 'client.ts', STARTER / lang / 'driver.ts'):
                    shutil.copy(source, root)
                subprocess.run(['tsc', '--target', 'es2022', '--module', 'commonjs', '--strict', '--lib', 'es2022,dom',
                                'driver.ts', 'client.ts'], cwd=root, check=True)
                command = ['node', 'driver.js']
            testee = root / 'sdk-testee'
            testee.write_text('#!/bin/sh\nexec ' + shlex.join(command) + '\n')
            testee.chmod(0o755)
            driver = Driver(testee, root, dict(os.environ), root / 'driver.log')
            with ThreadingHTTPServer(('127.0.0.1', 0), Origin) as server:
                thread = threading.Thread(target=server.serve_forever, args=(.02,), daemon=True)
                thread.start()
                try:
                    for mode in ('slow', 'utf8', 'separator'):
                        with self.subTest(mode=mode):
                            server.mode, server.cursors = mode, []
                            config = dict(base_url=f'http://127.0.0.1:{server.server_port}', api_key='test',
                                          timeout_ms=500 if mode == 'slow' else 2000)
                            driver.call(dict(cmd='connect', config=config))
                            args = dict(model='sim-7b-v1', stream=mode != 'slow', include_usage=mode != 'slow')
                            started = time.monotonic()
                            result = driver.call(dict(cmd='op', id=1, op='chat', args=args))
                            if mode == 'slow':
                                self.assertEqual(result.get('code'), 'timeout', result)
                                self.assertLess(time.monotonic() - started, 1.5)
                            else:
                                self.assertEqual(server.cursors, [None, '0'])
                                self.assertEqual(result['value']['token_events'], ['A', '雪'])
                                self.assertEqual(result['attempts'], 2)
                finally:
                    driver.close()
                    server.shutdown()
                    thread.join()

    def test_python(self):
        self.exercise('python')

    @unittest.skipUnless(shutil.which('node') and shutil.which('tsc'), 'requires Node and TypeScript')
    def test_typescript(self):
        self.exercise('typescript')


class JitterTest(unittest.TestCase):
    def test_successive_draws_on_one_client(self):
        client = runpy.run_path(str(REFERENCE / 'python/cinder.py'))['Client']

        class RepeatedDraw(client):
            def wait_ms(self, hint):
                self.rng = self.config['jitter_seed']
                return super().wait_ms(hint)

        class LocalDriver:
            def __init__(self, path, *_):
                self.lang = path.parent.name
            def call(self, command, timeout=15):
                if command['cmd'] == 'hello':
                    return dict(lang=self.lang, optional_features=['billing_usage'], sdk_version='test')
                if command['cmd'] == 'connect':
                    self.client = RepeatedDraw(command['config'])
                if command['cmd'] == 'op':
                    operation = self.client.chat if command['op'] == 'chat' else self.client.billing
                    return operation(command['args'])
                return dict(result='ok')
            def close(self):
                pass

        with tempfile.TemporaryDirectory() as directory, patch.object(sdk_checks, 'CASES', ('retry',)), \
                patch.object(sdk_checks, 'Driver', LocalDriver):
            result = sdk_checks.run(Path(directory), Path(directory), {}, 82021)
        self.assertEqual([name for name, row in result.items() if row['status'] == 'FAIL'], ['S2-SDK-001'])


if __name__ == '__main__':
    unittest.main()
