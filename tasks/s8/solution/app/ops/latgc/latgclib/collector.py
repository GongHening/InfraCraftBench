# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Consume durable reclamation records created by metadata transactions."""
import json
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .clients import LCP_NOT_FOUND, LCP_OK, SHARDS, AdminError, MetaAdmin, chunk_clients, load_inventory, meta_endpoints

DEFAULTS = {"interval_s": 5.0}

class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.cycles = {"ok": 0, "error": 0}
        self.deleted_bytes = 0
        self.last_cycle = 0.0
        self.retained_files = 0
        self.orphan_bytes = 0

    def text(self):
        with self.lock:
            lines = ["# TYPE lattice_gc_cycles_total counter"]
            for result, value in sorted(self.cycles.items()):
                lines.append(f'lattice_gc_cycles_total{{result="{result}"}} {value}')
            lines += ["# TYPE lattice_gc_reclaimed_bytes_total counter",
                      f"lattice_gc_reclaimed_bytes_total {self.deleted_bytes}",
                      "# TYPE lattice_gc_retained_files gauge",
                      f"lattice_gc_retained_files {self.retained_files}",
                      "# TYPE lattice_gc_orphan_bytes gauge",
                      f"lattice_gc_orphan_bytes {self.orphan_bytes}"]
        return "\n".join(lines) + "\n"


class Collector:
    def __init__(self, inventory, options=None):
        self.options = dict(DEFAULTS, **(options or {}))
        self.meta = MetaAdmin(meta_endpoints(inventory))
        self.chunks = chunk_clients(inventory)
        self.stats = Stats()

    def cycle(self):
        retained = 0
        orphan_bytes = 0
        for shard in range(SHARDS):
            for item in self.meta.scan_all(shard, "i/"):
                inode = json.loads(item["value"])
                if inode["type"] == "f" and inode["nlink"] == 0 and inode.get("open_count"):
                    retained += 1
            for item in self.meta.scan_all(shard, "g/"):
                pending, remaining = self.collect_tombstone(json.loads(item["value"]))
                orphan_bytes += remaining
                if not pending:
                    self.meta.delete(shard, item["key"], item["version"])
        with self.stats.lock:
            self.stats.retained_files = retained
            self.stats.orphan_bytes = orphan_bytes

    def collect_tombstone(self, tomb):
        pending = False
        remaining = 0
        for chunk in tomb.get("chunks") or []:
            for node in chunk.get("chain") or []:
                client = self.chunks.get(node)
                length = chunk.get("len", 0)
                if client is not None:
                    try:
                        status, meta = client.stat(chunk["id"])
                        if status == LCP_OK:
                            length = meta["len"]
                        status = client.delete(chunk["id"])
                        if status == LCP_OK:
                            with self.stats.lock:
                                self.stats.deleted_bytes += length
                            continue
                        if status == LCP_NOT_FOUND:
                            continue
                    except (OSError, AdminError) as exc:
                        print(f"latgc: reclaim {chunk['id']} on {node}: {exc}", file=sys.stderr)
                pending = True
                remaining += length
        return pending, remaining


def _serve(port, host, collector, process_id):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path == "/healthz":
                body, ctype = json.dumps({"ready": True}), "application/json"
            elif path == "/status":
                body, ctype = json.dumps({"id": process_id, "role": "gc", "last_cycle": collector.stats.last_cycle}), "application/json"
            elif path == "/metrics":
                body, ctype = collector.stats.text(), "text/plain; version=0.0.4"
            else:
                self.send_error(404)
                return
            data = body.encode()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def run_daemon(inventory_path, process_id, once=False):
    inventory = load_inventory(inventory_path)
    me = next((p for p in inventory["processes"] if p["id"] == process_id and p["role"] == "gc"), None)
    if me is None:
        print(f"latgc: {process_id} is not a gc process", file=sys.stderr)
        return 2
    collector = Collector(inventory, inventory.get("gc"))
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    if not once:
        _serve(int(me["http_port"]), me["host"], collector, process_id)
    while not stop.is_set():
        try:
            collector.cycle()
            result = "ok"
        except (OSError, AdminError, ValueError, KeyError) as exc:
            print(f"latgc: cycle failed: {exc}", file=sys.stderr)
            result = "error"
        with collector.stats.lock:
            collector.stats.cycles[result] += 1
            collector.stats.last_cycle = time.time()
        if once:
            return 0 if result == "ok" else 1
        stop.wait(float(collector.options["interval_s"]))
    return 0
