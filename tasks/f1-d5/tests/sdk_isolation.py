"""Keep the native SDK assertions while moving untrusted processes to a sidecar."""
import json
from pathlib import Path
import socket
import socketserver
import struct
import threading

import sdk_probe
from model import require

OriginalPeer = sdk_probe.Peer


def proxy(source, target):
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    finally:
        try:
            target.shutdown(socket.SHUT_WR)
        except OSError:
            pass


class Forward(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port):
        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                with socket.create_connection(("127.0.0.1", port), timeout=10) as upstream:
                    thread = threading.Thread(target=proxy, args=(self.request, upstream), daemon=True)
                    thread.start()
                    proxy(upstream, self.request)
        super().__init__(("0.0.0.0", 0), Handler)
        threading.Thread(target=self.serve_forever, daemon=True).start()


class Peer(OriginalPeer):
    def __init__(self, case):
        super().__init__(case)
        address = socket.gethostbyname(socket.gethostname())
        self.transports = [Forward(self.tcp.server_address[1]), Forward(self.http.server_port)]
        self.address = f"{address}:{self.transports[0].server_address[1]}"
        self.control = f"{address}:{self.transports[1].server_address[1]}"

    def endpoints(self):
        result = super().endpoints()
        result["services"]["control"] = [self.control]
        return result

    def close(self):
        from concurrent.futures import ThreadPoolExecutor

        def stop(server):
            server.shutdown()
            server.server_close()

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(stop, [*self.transports, self.tcp, self.http]))


class Adapter:
    def __init__(self, executable, endpoints, directory):
        config = json.loads(Path("/sdk-auth.json").read_text())
        self.sock = socket.create_connection((config["alias"], 9090), timeout=7)
        self.send({"token": config["token"], "language": executable.parent.name, "endpoints": endpoints})

    def send(self, value):
        raw = json.dumps(value).encode()
        self.sock.sendall(struct.pack(">I", len(raw)) + raw)

    def request(self, command, timeout=7):
        self.sock.settimeout(timeout)
        self.send(command)
        size = struct.unpack(">I", sdk_probe.receive(self.sock, 4))[0]
        require(size <= 2097152, "SDK adapter response bound")
        return json.loads(sdk_probe.receive(self.sock, size))

    def close(self):
        self.sock.close()


def run(output, endpoints, inventory):
    sdk_probe.Peer = Peer
    sdk_probe.Adapter = Adapter
    return sdk_probe.run(Path("/app"), output, endpoints, inventory)
