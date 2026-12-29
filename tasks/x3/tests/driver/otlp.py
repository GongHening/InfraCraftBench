"""Record raw OTLP/HTTP JSON requests with evaluator timestamps."""
import argparse
import base64
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Lock
import time


class Collector(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != '/v1/traces':
            self.send_error(404)
            return
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= 16 * 1024 * 1024:
                raise ValueError()
        except ValueError:
            self.send_error(400)
            return
        body = self.rfile.read(size)
        record = {'received_ns': time.monotonic_ns(), 'received_unix_ns': time.time_ns(),
                  'body_b64': base64.b64encode(body).decode()}
        with self.server.lock:
            self.server.stream.write(json.dumps(record) + '\n')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(b'{}')

    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--log', required=True)
    args = parser.parse_args()
    with open(args.log, 'x', buffering=1) as stream:
        server = ThreadingHTTPServer(('0.0.0.0', 4318), Collector)
        server.lock, server.stream = Lock(), stream
        server.serve_forever()


if __name__ == '__main__':
    main()
