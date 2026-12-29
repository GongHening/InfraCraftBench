"""Relay loopback HTTP connections to the evaluator socket inside an offline SDK container."""
from __future__ import annotations

import selectors
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer
import sys


def bridge(first, second, timeout=30):
    with selectors.DefaultSelector() as selector:
        for source, target in ((first, second), (second, first)):
            source.settimeout(timeout)
            selector.register(source, selectors.EVENT_READ, target)
        try:
            while selector.get_map():
                ready = selector.select(timeout=timeout)
                if not ready:
                    return
                for key, _ in ready:
                    data = key.fileobj.recv(65536)
                    if data:
                        key.data.sendall(data)
                    else:
                        selector.unregister(key.fileobj)
                        key.data.shutdown(socket.SHUT_WR)
        except (BrokenPipeError, ConnectionResetError):
            return


class Relay(BaseRequestHandler):
    def handle(self):
        with socket.socket(socket.AF_UNIX) as upstream:
            upstream.settimeout(5)
            upstream.connect(sys.argv[1])
            bridge(self.request, upstream, int(sys.argv[3]) if len(sys.argv) > 3 else 30)


if __name__ == '__main__':
    with ThreadingTCPServer(('127.0.0.1', int(sys.argv[2])), Relay) as server:
        server.daemon_threads = True
        server.serve_forever()
