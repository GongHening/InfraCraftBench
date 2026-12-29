# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Wren plan, durable ownership, telemetry and lineage HTTP service."""
import argparse
import hashlib
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from wrenloader.dataplan import (REVISION_ROOT, build, canonical, documents, revision_manifest,
                                 validate_revision)
from wrenloader.order import Order


def save(path, value):
    pending = path.with_suffix(".tmp")
    with pending.open("wb") as stream:
        stream.write(canonical(value))
        stream.flush()
        os.fsync(stream.fileno())
    pending.replace(path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Coordinator:
    def __init__(self, dataset, state_dir, *, revision_root=REVISION_ROOT):
        self.dataset, self.directory = dataset, state_dir
        self.revision_root = revision_root
        state_dir.mkdir(exist_ok=True, parents=True)
        raw = (dataset / "dataset.json").read_bytes()
        manifest = json.loads(raw)
        self.identity = [hashlib.sha256(raw).hexdigest(), manifest["tokenizer"]["vocab_sha256"],
                         manifest["tokenizer"]["normalization"]]
        self.names = [s["name"] for s in manifest["sources"]]
        self.keys = [(i, h) for i, s in enumerate(manifest["sources"]) for h in range(len(s["shards"]))]
        self.progress = 0
        self.lock = threading.RLock()
        self.plan, self.lineage = None, None
        self.manifest = manifest
        self.publication_lock = threading.Lock()
        self.publication_file = state_dir / "revision.json"
        self.publication, self.next_plan, self.next_lineage = None, None, None
        self.file = state_dir / "registry.json"
        if self.file.exists():
            self.state = json.loads(self.file.read_bytes())
            if self.state["identity"] != self.identity:
                raise ValueError("state directory belongs to another dataset")
            self.state["restarts"] += 1
            self.event("coordinator_recovered")
        else:
            self.state = {"identity": self.identity, "workers": {}, "owners": [None] * len(self.keys),
                          "events": [], "restarts": 0, "reassign": dict.fromkeys(("worker_lost", "worker_slow", "drain", "rebalance"), 0),
                          "clients": {}, "fallback": dict.fromkeys(self.names, 0), "wait": 0, "batches": 0}
        save(self.file, self.state)
        self.beats = dict.fromkeys(self.state["workers"], time.monotonic())
        self.plan_error = None

    def event(self, kind, worker=None, key=None, detail=""):
        rows = self.state["events"]
        source, shard = key or (None, None)
        rows.append({"seq": len(rows) + 1, "at_unix_ms": time.time_ns() // 10**6, "kind": kind, "worker": worker,
                     "source": source, "shard": shard, "detail": detail})

    def build_plan(self):
        plan_file = self.directory / "plan.json"
        try:
            if plan_file.exists():
                result, lineage = json.loads(plan_file.read_bytes())
            else:
                result, lineage = build(self.dataset, lambda n: setattr(self, "progress", n))
                save(plan_file, [result, lineage])
            revision = (None, None, None)
            if self.publication_file.exists():
                revision = json.loads(self.publication_file.read_bytes())
                publication, revised, _ = revision
                if (publication["plan_id"] != revised["plan_id"]
                        or publication["revision"]["manifest_sha256"] != revised["plan"]["dataset_manifest_sha256"]
                        or hashlib.sha256(canonical(revised["plan"])).hexdigest() != revised["plan_id"]):
                    raise ValueError("inconsistent durable revision")
            with self.lock:
                self.plan, self.lineage = result, lineage
                self.publication, self.next_plan, self.next_lineage = revision
                if not any(e["kind"] == "plan_complete" for e in self.state["events"]):
                    self.event("plan_complete")
                    save(self.file, self.state)
        except Exception as error:
            self.plan_error = str(error)
            raise

    def publish(self, spec):
        validate_revision(spec)
        # Serialize writers, but keep A, heartbeats and registry updates available
        # while the new shard is indexed and the durable snapshot is flushed.
        with self.publication_lock:
            with self.lock:
                if self.plan is None:
                    return 503, {"error": "PLAN_BUILDING"}
                if self.publication is not None:
                    if self.publication["revision"] != spec:
                        return 409, {"error": "REVISION_CONFLICT"}
                    return 200, self.publication
            try:
                revision_manifest(self.revision_root, spec, self.manifest)
                plan, lineage = build(self.revision_root, previous=(self.plan, self.lineage))
            except OSError as error:
                raise ValueError("revision files unavailable") from error
            if (plan["plan"]["dataset_manifest_sha256"] != spec["manifest_sha256"]
                    or plan["plan_id"] == self.plan["plan_id"]
                    or any(not sum(h["samples"] for h in s["shards"]) for s in plan["plan"]["sources"])):
                raise ValueError("invalid revised plan")
            publication = {"revision": spec, "plan_id": plan["plan_id"]}
            save(self.publication_file, [publication, plan, lineage])
            with self.lock:
                self.publication, self.next_plan, self.next_lineage = publication, plan, lineage
            return 200, publication

    def assign(self, reason):
        workers = sorted(w for w, v in self.state["workers"].items() if v["state"] == "up")
        if not workers:
            return
        for index, old in enumerate(self.state["owners"]):
            if old in workers and reason != "rebalance":
                continue
            new = workers[index % len(workers)]
            if old != new:
                self.state["owners"][index] = new
                if old is not None:
                    self.state["reassign"][reason] += 1
                    self.event("shard_reassigned", old, self.keys[index], f"{reason} to {new}")

    def heartbeat(self, msg):
        w = msg["id"]
        matches = [msg["manifest"], msg["vocab_sha256"], msg["normalization"]] == self.identity
        status = ("slow" if msg["capacity"] < .25 else "up") if matches else "rejected"
        workers = self.state["workers"]
        old = workers.get(w)
        row = {"id": w, "addr": msg["addr"], "state": status, "reason": None if matches else "TOKENIZER_MISMATCH"}
        self.beats[w] = time.monotonic()
        if old != row:
            workers[w] = row
            kind = {"up": "worker_registered", "slow": "worker_slow", "rejected": "worker_rejected"}[status]
            self.event(kind, w)
            self.assign({"up": "rebalance", "slow": "worker_slow", "rejected": "drain"}[status])
            save(self.file, self.state)
        reply = {"accepted": matches}
        if matches and self.publication:
            reply["revision_plan_id"] = self.publication["plan_id"]
        return (200 if matches else 409), reply

    def expire(self):
        with self.lock:
            for w, last in self.beats.items():
                worker = self.state["workers"][w]
                if worker["state"] in ("up", "slow") and time.monotonic() - last > 4:
                    worker["state"] = "lost"
                    self.event("worker_lost", w)
                    self.assign("worker_lost")
                    save(self.file, self.state)

    def clients(self, report):
        # Cumulative per-instance counts make a lost reply safe to retry.
        key, counts = report["instance"], report["fallback"]
        old = self.state["clients"].get(key, {"fallback": {}, "wait": 0, "batches": 0})
        if report["batches"] < old["batches"] or any(counts[n] < old["fallback"].get(n, 0) for n in self.names):
            return
        for name in self.names:
            diff = counts[name] - old["fallback"].get(name, 0)
            self.state["fallback"][name] += diff
            if diff and not any(old["fallback"].values()):
                self.event("fallback_engaged", detail=name)
        self.state["wait"] += max(0, report["wait"] - old["wait"])
        self.state["batches"] += report["batches"] - old["batches"]
        self.state["clients"][key] = report
        save(self.file, self.state)

    def metrics(self):
        s, workers = self.state, self.state["workers"]
        lines = []
        def emit(name, kind, data):
            lines.append(f"# TYPE wren_{name} {kind}")
            for labels, value in data:
                labels = ",".join(f'{k}="{v}"' for k,v in labels.items())
                suffix = "{" + labels + "}" if labels else ""
                lines.append(f"wren_{name}{suffix} {value}")
        inventory = sorted(set(workers) | {f"data-{i}" for i in range(4)})
        emit("worker_up", "gauge", [({"worker": w}, int(workers.get(w, {}).get("state") in ("up","slow"))) for w in inventory])
        emit("plan_ready", "gauge", [({}, int(self.plan is not None))])
        sources = self.plan["plan"]["sources"] if self.plan else []
        emit("plan_samples", "gauge", [({"source": src["name"]}, sum(sh["samples"] for sh in src["shards"])) for src in sources])
        emit("dedup_documents_total", "counter",
             [({"source": src["name"], "decision": label}, sum(h[key] for h in src["shards"])) for src in sources
              for label,key in (("keeper","keepers"), ("duplicate","duplicates"), ("empty","empty"))])
        emit("shard_reassignments_total","counter",[({"reason": k},v) for k,v in s["reassign"].items()])
        emit("fallback_samples_total","counter",[({"source": k},v) for k,v in s["fallback"].items()])
        emit("coordinator_restarts_total","counter",[({},s["restarts"])])
        lines.extend(["# TYPE wren_client_data_wait_seconds histogram",
                      f'wren_client_data_wait_seconds_bucket{{le="+Inf"}} {s["batches"]}',
                      f'wren_client_data_wait_seconds_sum {s["wait"]}', f'wren_client_data_wait_seconds_count {s["batches"]}'])
        return ("\n".join(lines)+"\n").encode()

    def request(self, method, path, query, body):
        if path == "/healthz":
            return 200, b"ok\n"
        if path == "/readyz":
            ready = self.plan is not None and any(w["state"] in ("up", "slow") for w in self.state["workers"].values())
            return (200 if ready else 503), (b"ok\n" if ready else b"building\n")
        if path == "/v1/workers/register" and method == "POST":
            return self.heartbeat(body)
        if path == "/v1/client-report" and method == "POST":
            self.clients(body)
            return 200, {}
        if path == "/metrics":
            return 200, self.metrics()
        if path == "/v1/events":
            after = int(query.get("after", ["0"])[0])
            return 200, {"events": self.state["events"][max(0, after):], "next": len(self.state["events"])}
        if path == "/v1/workers":
            return 200, {"workers": [{**row, "shards": self.state["owners"].count(w)}
                                     for w,row in sorted(self.state["workers"].items())]}
        if self.plan is None:
            return 503, {"error":"PLAN_BUILDING", "progress":{"indexed_shards":self.progress,"packed_shards":self.progress,
                                                             "total_shards":len(self.keys)}}
        if path == "/v1/revision" and method == "GET":
            if self.publication is None:
                return 404, {"error": "UNKNOWN_REVISION"}
            return 200, self.publication
        if path == "/v1/plan" or (path.startswith("/v1/samples/") and path.endswith("/documents")):
            selector = query.get("plan", [self.plan["plan_id"]])
            if selector == [self.plan["plan_id"]]:
                plan, lineage = self.plan, self.lineage
            elif self.next_plan and selector == [self.next_plan["plan_id"]]:
                plan, lineage = self.next_plan, self.next_lineage
            else:
                return 404, {"error": "UNKNOWN_PLAN"}
            if path == "/v1/plan":
                return 200, (plan if query.get("include") == ["keepers"] else {k: plan[k] for k in ("plan_id", "plan")})
            try:
                return 200, documents(plan, lineage, int(path.split("/")[3]))
            except (ValueError, KeyError, IndexError):
                return 404, {"error": "UNKNOWN_SAMPLE"}
        if path == "/v1/routes":
            return 200, {"owners": self.state["owners"], "workers": self.state["workers"]}
        if path == "/v1/resolve" and method == "POST":
            start, count = body["from_position"], body["count"]
            if type(start) is not int or type(count) is not int or start < 0 or not 1 <= count <= 4096:
                raise ValueError("invalid range")
            if "revision" in body:
                validate_revision(body["revision"])
                if not self.publication or body["revision"] != self.publication["revision"]:
                    return 404, {"error": "UNKNOWN_REVISION"}
            order = Order(self.plan, body["seed"], body["mixture"], body.get("revision"), self.next_plan)
            return 200, {"plan_id": self.plan["plan_id"], "samples": [order.sample(p) for p in range(start, start + count)]}
        return 404, {"error":"NOT_FOUND"}


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        url = urlsplit(self.path)
        try:
            n = int(self.headers.get("Content-Length", "0"))
            if not 0 <= n <= 1 << 20:
                raise ValueError("invalid size")
            body = json.loads(self.rfile.read(n)) if n else {}
            coordinator = self.server.coordinator
            if self.command == "POST" and url.path == "/v1/revision":
                status, payload = coordinator.publish(body)
            else:
                with coordinator.lock:
                    query = parse_qs(url.query, keep_blank_values=True)
                    status, payload = coordinator.request(self.command, url.path, query, body)
        except (ValueError, KeyError, TypeError) as error:
            status, payload = 400, {"error": "INVALID_REQUEST", "message": str(error)}
        text = isinstance(payload, bytes)
        data = payload if text else canonical(payload)
        self.send_response(status)
        self.send_header("Content-Type","text/plain" if text else "application/json")
        self.send_header("Content-Length",str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = handle_request

    def log_message(self, fmt, *args):
        pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", required=True)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--weights")
    args = parser.parse_args()
    c = Coordinator(args.dataset, args.state_dir)
    host, port = args.listen.rsplit(":",1)
    server = ThreadingHTTPServer((host, int(port)), Handler)
    server.coordinator = c
    threading.Thread(target=c.build_plan, daemon=True).start()
    def expire_workers():
        while True:
            c.expire()
            time.sleep(.5)
    threading.Thread(target=expire_workers, daemon=True).start()
    server.serve_forever()
