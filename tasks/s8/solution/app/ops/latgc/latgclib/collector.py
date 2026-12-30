# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Delete the replicas of chunks that have lost their last owner.

The collector never decides that a chunk is garbage. The metadata transaction that takes away the last owner writes a
tombstone, and no later transaction can use the chunk again. Deleting its replicas is therefore right at any time,
also after the collector was stopped, and it may be repeated.
"""
import json
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .clients import LCP_NOT_FOUND, LCP_OK, SHARDS, AdminError, MetaAdmin, chunk_clients, load_inventory, meta_endpoints

INTERVAL_S = 0.5
WORKERS = 8
CHUNK_TIMEOUT_S = 3.0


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
    def __init__(self, inventory):
        self.meta = MetaAdmin(meta_endpoints(inventory))
        self.chunks = chunk_clients(inventory, CHUNK_TIMEOUT_S)
        self.stats = Stats()
        # Replicas that are already deleted, by tombstone, while an unreachable server keeps the tombstone open.
        self.partial = {}

    def cycle(self):
        tombstones = [(shard, item) for shard in range(SHARDS) for item in self.meta.scan_all(shard, "g/")]
        retained = sum(1 for shard in range(SHARDS) for _ in self.meta.scan_all(shard, "retained/"))
        unreachable = set()
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            pending = sum(pool.map(lambda tombstone: self.collect(*tombstone, unreachable), tombstones))
        with self.stats.lock:
            self.stats.retained_files = retained
            self.stats.orphan_bytes = pending

    def collect(self, shard, item, unreachable):
        """Delete the replicas of one tombstone and then the tombstone. Returns the bytes that are left."""
        chunks = json.loads(item["value"])["chunks"]
        replicas = {(node, chunk["id"]): chunk["len"] for chunk in chunks for node in chunk["chain"]}
        deleted = self.partial.pop(item["key"], set())
        for replica in replicas.keys() - deleted:
            if self.delete_replica(*replica, unreachable):
                deleted.add(replica)
        left = replicas.keys() - deleted
        if left:
            self.partial[item["key"]] = deleted
        else:
            self.meta.delete(shard, item["key"], item["version"])
        return sum(replicas[replica] for replica in left)

    def delete_replica(self, node, chunk_id, unreachable):
        """Returns whether the replica is gone. A server that fails is left alone for the rest of the cycle."""
        if node in unreachable:
            return False
        try:
            status, freed = self.chunks[node].delete(chunk_id)
        except (OSError, AdminError) as exc:
            unreachable.add(node)
            print(f"latgc: cannot delete replicas on {node}: {exc}", file=sys.stderr)
            return False
        with self.stats.lock:
            self.stats.deleted_bytes += freed
        return status in (LCP_OK, LCP_NOT_FOUND)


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
    collector = Collector(inventory)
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
        stop.wait(INTERVAL_S)
    return 0
