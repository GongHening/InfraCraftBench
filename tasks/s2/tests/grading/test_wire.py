# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Loopback and dispatch regressions for the independent HTTP recorder."""
import base64
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from driver.wire import Capture, ConnectionWorkers


class CaptureTest(unittest.TestCase):
    def test_acknowledgment_clock_starts_with_the_loss(self):
        capture = Capture(None, 0, '.')
        first = dict(id='a', layer='settlement', method='POST', path='/internal/usage', sent_ms=50, ended_ms=100,
                     status=200, request_body='{"tenant":"bench","key":"unit"}', ack_suppressed=True)
        second = dict(first, id='b', sent_ms=15100, ended_ms=15101, ack_suppressed=False)
        capture.rows.extend([first, second])
        with patch.object(capture, 'elapsed', return_value=60_000):
            self.assertIn('bench', capture.settlement_replays(['bench']))
            second['sent_ms'] += .001
            self.assertEqual(capture.settlement_replays(['bench']), {})

    def test_finish_includes_records_arriving_after_idle_before_shutdown(self):
        with patch.object(sys, 'path', [str(Path(__file__).parent / 'driver'), *sys.path]):
            import capture_process

        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            capture = Capture(None, 0, out, journal=True)
            capture.start = Mock()
            capture.front_url = capture.billing_url = 'unused'
            pipe = Mock()
            pipe.recv.side_effect = [('finish', None), ('close', None)]

            def last_requests():
                for layer in ('backend', 'settlement'):
                    capture.record({'id': layer, 'layer': layer}, {}, {}, 1)

            server = Mock()
            server.shutdown.side_effect = last_requests
            capture.servers.append((server, Mock()))
            with patch.object(capture_process, 'Capture', return_value=capture), \
                    patch.object(capture_process.os, 'sched_setaffinity'):
                capture_process.capture_worker(pipe, None, out, [])
            server.shutdown.assert_called_once()
            status, receipt = pipe.send.call_args.args[0]
            self.assertEqual(status, 'ok')
            self.assertEqual(receipt['records'], 2)
            for name in ('incident-wire.jsonl', 'settlement-wire.jsonl'):
                self.assertEqual(len((out / name).read_bytes().splitlines()), 1)
            self.assertFalse(capture.wire_files)

    def test_idle_limit_does_not_limit_active_streams(self):
        workers = ConnectionWorkers(max_idle=1)
        release = threading.Event()
        self.addCleanup(workers.close)
        self.addCleanup(release.set)
        seen = []

        def serve(started, address):
            seen.append(threading.current_thread())
            started.set()
            release.wait(5)

        server = SimpleNamespace(process_request_thread=serve)
        for _ in range(2):
            started = threading.Event()
            workers.dispatch(server, started, None, time.monotonic_ns())
            self.assertTrue(started.wait(2))
        self.assertIsNot(seen[0], seen[1])
        release.set()
        limit = time.monotonic() + 2
        while not workers.idle and time.monotonic() < limit:
            time.sleep(.001)
        self.assertEqual(len(workers.idle), 1)
        started = threading.Event()
        workers.dispatch(server, started, None, time.monotonic_ns())
        self.assertTrue(started.wait(2))
        self.assertIn(seen[2], seen[:2])
        workers.close()
        self.assertFalse(workers.threads)
        self.assertFalse(workers.idle)

    def test_an_outage_refuses_and_records_every_settlement(self):
        seen = []

        class Billing(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                seen.append(self.rfile.read(int(self.headers['Content-Length'])))
                self.send_response_only(200)
                self.end_headers()

        with tempfile.TemporaryDirectory() as directory:
            upstream = ThreadingHTTPServer(('127.0.0.1', 0), Billing)
            listener = threading.Thread(target=upstream.serve_forever, args=(.02,), daemon=True)
            listener.start()
            capture = Capture(SimpleNamespace(gateway='127.0.0.1'), time.monotonic_ns(), Path(directory))
            try:
                port = capture.proxy('settlement', 'gw', f'127.0.0.1:{upstream.server_port}')

                def deliver(body):
                    client = http.client.HTTPConnection('127.0.0.1', port, timeout=3)
                    try:
                        client.request('POST', '/internal/usage', body, {'X-IDD-Request-Id': 'one'})
                        return client.getresponse().status
                    except (OSError, http.client.HTTPException):
                        return None
                    finally:
                        client.close()

                capture.hold_settlement()
                self.assertEqual([deliver(b'first'), deliver(b'second')], [None, None])
                self.assertEqual(capture.release_settlement(), 2)
                self.assertEqual((deliver(b'second'), seen), (200, [b'second']))
                capture.await_idle(3)
            finally:
                capture.close()
                upstream.shutdown()
                upstream.server_close()
                listener.join()
            self.assertEqual([(row['status'], row.get('refused', False)) for row in capture.rows], [(0, True), (0, True), (200, False)])
            self.assertEqual(capture.errors, [])

    @unittest.skipUnless(sys.platform.startswith('linux'), 'requires Linux SO_TIMESTAMPNS')
    def test_nested_proxy_preserves_stream_and_audit(self):
        release = threading.Event()
        class Origin(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers['Content-Length']))
                self.send_response_only(200)
                self.end_headers()
                self.wfile.write(b'first\n')
                release.wait(5)
                self.wfile.write(b'last\n')

        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            upstream = ThreadingHTTPServer(('127.0.0.1', 0), Origin)
            listener = threading.Thread(target=upstream.serve_forever, args=(.02,), daemon=True)
            listener.start()
            capture = Capture(SimpleNamespace(gateway='127.0.0.1'), time.monotonic_ns(), out, journal=True)
            capture.epoch_offset_ns = time.time_ns() - time.monotonic_ns()
            try:
                backend = capture.proxy('backend', 'n1', f'127.0.0.1:{upstream.server_port}')
                front = capture.proxy('sdk', 'gw', f'127.0.0.1:{backend}')
                client = http.client.HTTPConnection('127.0.0.1', front, timeout=3)
                with capture.journal_lock:
                    # A busy archive must not stop dispatch, attribution or streaming.
                    client.request('POST', '/generate', b'{}', {'X-IDD-Request-Id': 'one'})
                    response = client.getresponse()
                    self.assertEqual(response.read(6), b'first\n')
                    with self.assertRaises(TimeoutError):
                        capture.await_idle(.01)
                release.set()
                self.assertEqual(response.read(), b'last\n')
                response.close()
                client.close()
                capture.await_idle(3)
                receipt = capture.flush_journal()
                self.assertEqual((receipt['records'], receipt['dropped'], receipt['errors']), (2, 0, []))
            finally:
                release.set()
                capture.close()
                upstream.shutdown()
                upstream.server_close()
                listener.join()
            self.assertFalse(capture.workers.threads)
            wire = [json.loads(line) for line in (out / 'incident-wire.jsonl').read_text().splitlines()]
            headers = [json.loads(line) for line in (out / 'http-headers.jsonl').read_text().splitlines()]
            self.assertEqual(len(wire), 2)
            self.assertEqual([r['id'] for r in wire], [h['id'] for h in headers])
            sdk = next(r for r in wire if r['layer'] == 'sdk')
            child = next(r for r in wire if r['layer'] == 'backend')
            self.assertEqual(child['parent'], sdk['id'])
            self.assertEqual(child['tag'], 's2:' + child['id'])
            for row, header in zip(wire, headers):
                self.assertEqual(row['logical_id'], 'one')
                pieces = [base64.b64decode(c['data_b64']) for c in row['chunks']]
                self.assertGreaterEqual(len(pieces), 2)
                self.assertEqual(b''.join(pieces), b'first\nlast\n')
                self.assertEqual(base64.b64decode(row['body_b64']), b''.join(pieces))
                stamp = header['first_byte_realtime_ns'] - capture.epoch_offset_ns - capture.origin_ns
                self.assertEqual(round(row['sent_ms'] * 1e6), stamp)
                self.assertLessEqual(header['accepted_ns'], header['handler_ns'])
                self.assertLessEqual(header['handler_ns'], header['forward_ns'])
