# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The collector loop: tombstones, session records and (optionally) orphan sweeps."""
import json
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .clients import SHARDS, AdminError, MetaAdmin, chunk_clients, load_inventory, meta_endpoints

DEFAULTS = {
    "interval_s": 10.0,
    # The orphan sweep deleted fresh chunks during the 2023-07 rollout; it stays
    # off until the age guard is trusted. Tombstones cover unlinked files.
    "orphan_sweep": False,
    "orphan_min_age_s": 7 * 24 * 3600,
}


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.cycles = {"ok": 0, "error": 0}
        self.deleted_chunks = 0
        self.deleted_bytes = 0
        self.last_cycle = 0.0

    def text(self):
        with self.lock:
            lines = ["# TYPE lattice_gc_runs_total counter"]
            for result, value in sorted(self.cycles.items()):
                lines.append(f'lattice_gc_runs_total{{result="{result}"}} {value}')
            lines += ["# TYPE lattice_gc_deleted_chunks_total counter",
                      f"lattice_gc_deleted_chunks_total {self.deleted_chunks}",
                      "# TYPE lattice_gc_deleted_bytes_total counter",
                      f"lattice_gc_deleted_bytes_total {self.deleted_bytes}",
                      "# TYPE lattice_gc_last_run_seconds gauge",
                      f"lattice_gc_last_run_seconds {self.last_cycle:.3f}"]
        return "\n".join(lines) + "\n"


class Collector:
    def __init__(self, inventory, options=None):
        self.options = dict(DEFAULTS, **(options or {}))
        self.meta = MetaAdmin(meta_endpoints(inventory))
        self.chunks = chunk_clients(inventory)
        self.stats = Stats()

    def cycle(self):
        self.collect_tombstones()
        self.expire_sessions()
        if self.options["orphan_sweep"]:
            self.sweep_orphans()

    def collect_tombstones(self):
        for shard in range(SHARDS):
            for item in list(self.meta.scan_all(shard, "g/")):
                tomb = json.loads(item["value"])
                for chunk in tomb.get("chunks") or []:
                    for node in chunk.get("chain") or []:
                        client = self.chunks.get(node)
                        if client is None:
                            continue
                        try:
                            if client.delete(chunk["id"]) == 0:
                                with self.stats.lock:
                                    self.stats.deleted_chunks += 1
                                    self.stats.deleted_bytes += int(chunk.get("len", 0))
                        except (OSError, AdminError) as exc:
                            print(f"latgc: delete {chunk['id']} on {node}: {exc}", file=sys.stderr)
                self.meta.delete(shard, item["key"], item["version"])

    def expire_sessions(self):
        now = time.time()
        for shard in range(SHARDS):
            for item in list(self.meta.scan_all(shard, "s/")):
                record = json.loads(item["value"])
                expires = record.get("renewed_unix_ms", 0) / 1000 + record.get("lease_ms", 0)
                if expires < now:
                    self.meta.delete(shard, item["key"], item["version"])

    def sweep_orphans(self):
        referenced = set()
        for shard in range(SHARDS):
            for item in self.meta.scan_all(shard, "i/"):
                node = json.loads(item["value"])
                for chunk in node.get("chunks") or []:
                    referenced.add(chunk["id"])
        cutoff = time.time() - float(self.options["orphan_min_age_s"])
        for node_id, client in self.chunks.items():
            try:
                listing = list(client.list_all())
            except (OSError, AdminError) as exc:
                print(f"latgc: list {node_id}: {exc}", file=sys.stderr)
                continue
            for chunk_id, length, _sealed, mtime_ms in listing:
                if chunk_id in referenced or mtime_ms / 1000 >= cutoff:
                    continue
                if client.delete(chunk_id) == 0:
                    with self.stats.lock:
                        self.stats.deleted_chunks += 1
                        self.stats.deleted_bytes += length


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
