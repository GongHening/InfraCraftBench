# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The coordinator service: immutable plans, the durable registry of workers and shards, and telemetry."""
import argparse
import hashlib
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from wrenloader.dataplan import (REVISION_ROOT, build, canonical, documents, revision_manifest,
                                 validate_revision)
from wrenloader.durable import save
from wrenloader.order import Order

LOST_S = 4          # without a heartbeat, which workers send every second
VIEW_S = 5          # how long the report of a trainer counts as evidence
MIN_CAPACITY = .25  # CPUs that a worker needs, a throttled one has less

# What the event log and the reassignment counter call the change to a state.
EVENTS = {"up": "worker_registered", "slow": "worker_slow", "lost": "worker_lost", "rejected": "worker_rejected"}
REASONS = {"up": "rebalance", "slow": "worker_slow", "lost": "worker_lost", "rejected": "drain"}


class Coordinator:
    """`base` and `revised` hold the published plans. They are set once, never change and are read without a lock.

    `lock` guards the registry: worker states, shard owners, events and counters. A change is on disk before the lock is
    free again, so no answer shows anything that a crash could take back.
    """

    def __init__(self, dataset, state_dir, inventory=(), *, revision_root=REVISION_ROOT):
        self.dataset, self.revision_root, self.inventory = dataset, revision_root, inventory
        state_dir.mkdir(parents=True, exist_ok=True)
        self.plan_file = state_dir / "plan.json"
        self.revision_file = state_dir / "revision.json"
        self.registry_file = state_dir / "registry.json"
        raw = (dataset / "dataset.json").read_bytes()
        self.manifest = json.loads(raw)
        tokenizer = self.manifest["tokenizer"]
        self.identity = {"manifest": hashlib.sha256(raw).hexdigest(), "vocab_sha256": tokenizer["vocab_sha256"],
                         "normalization": tokenizer["normalization"]}
        self.names = [source["name"] for source in self.manifest["sources"]]
        self.shards = [(i, h) for i, source in enumerate(self.manifest["sources"])
                       for h in range(len(source["shards"]))]

        self.progress = 0
        self.base = None  # (plan, lineage) of A
        self.revised = None  # (publication, plan, lineage) of B
        self.publishing = threading.Lock()

        self.lock = threading.Lock()
        if self.registry_file.exists():
            self.state = json.loads(self.registry_file.read_bytes())
            if self.state["identity"] != self.identity:
                raise ValueError("state directory belongs to another dataset")
            self.state["restarts"] += 1
            self._event("coordinator_recovered")
        else:
            self.state = {"identity": self.identity, "workers": {}, "owners": [None] * len(self.shards), "events": [],
                          "restarts": 0, "reassigned": dict.fromkeys(REASONS.values(), 0), "clients": {},
                          "fallback": dict.fromkeys(self.names, 0), "wait": 0, "batches": 0}
        save(self.registry_file, self.state)
        # Not durable: evidence about the present, which a restarted coordinator collects again.
        self.checked = time.monotonic()
        self.beats = dict.fromkeys(self.state["workers"], self.checked)
        self.capacity = {}  # CPUs of the workers that this process has heard from
        # Loader instance -> (time of its report, {worker: late, timely or undecided}). The first entry is undecided
        # about everybody, so that slow workers stay slow until the trainers have reported to the new process.
        self.views = {None: (self.checked, {})}
        self.late = {name for name, row in self.state["workers"].items() if row["state"] == "slow"}

    # --- plans ---------------------------------------------------------------

    def load(self):
        """Read or build plan A, then serve it with whatever was published before the last stop."""
        if self.plan_file.exists():
            base = tuple(json.loads(self.plan_file.read_bytes()))
        else:
            base = build(self.dataset, self._indexed)
            save(self.plan_file, base)
        if self.revision_file.exists():
            publication, plan, lineage = json.loads(self.revision_file.read_bytes())
            if (publication["plan_id"] != plan["plan_id"]
                    or publication["revision"]["manifest_sha256"] != plan["plan"]["dataset_manifest_sha256"]
                    or hashlib.sha256(canonical(plan["plan"])).hexdigest() != plan["plan_id"]):
                raise ValueError("inconsistent durable revision")
            self.revised = publication, plan, lineage
        # Last, because an answer that shows plan A promises that the publication state is known as well.
        self.base = base
        with self.lock:
            if not any(event["kind"] == "plan_complete" for event in self.state["events"]):
                self._event("plan_complete")
                save(self.registry_file, self.state)

    def _indexed(self, shards):
        self.progress = shards

    def publish(self, spec):
        validate_revision(spec)
        # One proposal at a time: the first valid one wins, and the others find it complete. Heartbeats and jobs that
        # only need A do not wait for this lock while B is indexed and written.
        with self.publishing:
            if self.base is None:
                return self._building()
            if self.revised is not None:
                publication = self.revised[0]
                if publication["revision"] != spec:
                    return 409, {"error": "REVISION_CONFLICT"}
                return 200, publication
            try:
                revision_manifest(self.revision_root, spec, self.manifest)
                plan, lineage = build(self.revision_root, previous=self.base)
            except OSError as error:
                raise ValueError("revision files unavailable") from error
            samples = [sum(shard["samples"] for shard in source["shards"]) for source in plan["plan"]["sources"]]
            if (plan["plan"]["dataset_manifest_sha256"] != spec["manifest_sha256"]
                    or plan["plan_id"] == self.base[0]["plan_id"] or not all(samples)):
                raise ValueError("invalid revised plan")
            publication = {"revision": spec, "plan_id": plan["plan_id"]}
            # A single file, so that a crash leaves the whole publication or nothing of it.
            save(self.revision_file, [publication, plan, lineage])
            self.revised = publication, plan, lineage
            return 200, publication

    def _building(self):
        return 503, {"error": "PLAN_BUILDING", "progress": {
            "indexed_shards": self.progress, "packed_shards": self.progress, "total_shards": len(self.shards)}}

    def resolve(self, body, plan, revised):
        start, count = body["from_position"], body["count"]
        if type(start) is not int or type(count) is not int or start < 0 or not 1 <= count <= 4096:
            raise ValueError("invalid range")
        if "revision" in body:
            validate_revision(body["revision"])
            if revised is None or body["revision"] != revised[0]["revision"]:
                return 404, {"error": "UNKNOWN_REVISION"}
            order = Order(plan, body["seed"], body["mixture"], body["revision"], revised[1])
        else:
            order = Order(plan, body["seed"], body["mixture"])
        return 200, {"plan_id": plan["plan_id"], "samples": [order.sample(p) for p in range(start, start + count)]}

    # --- registry, with the lock held ----------------------------------------

    def _event(self, kind, worker=None, shard=None, detail=""):
        source, index = shard or (None, None)
        self.state["events"].append({
            "seq": len(self.state["events"]) + 1, "at_unix_ms": time.time_ns() // 10**6, "kind": kind,
            "worker": worker, "source": source, "shard": index, "detail": detail})

    def _assign(self, reason):
        """Give every shard an owner that is up. Only a rebalance takes shards away from one that is."""
        up = sorted(name for name, row in self.state["workers"].items() if row["state"] == "up")
        if not up:
            return
        for index, owner in enumerate(self.state["owners"]):
            target = up[index % len(up)]
            if owner == target or owner in up and reason != "rebalance":
                continue
            self.state["owners"][index] = target
            if owner is not None:
                self.state["reassigned"][reason] += 1
                self._event("shard_reassigned", owner, self.shards[index], f"{reason} to {target}")

    def _change(self, worker, **fields):
        row = self.state["workers"].setdefault(worker, {"id": worker, "addr": None, "state": None, "reason": None})
        if fields.items() <= row.items():
            return
        row.update(fields)
        self._event(EVENTS[row["state"]], worker)
        self._assign(REASONS[row["state"]])
        save(self.registry_file, self.state)

    def _condition(self, worker):
        """Whether a registered worker is up or slow. A throttled one can still answer in time, and one with all of its
        CPU can sit behind a slow path, so both kinds of evidence count."""
        return "slow" if self.capacity[worker] < MIN_CAPACITY or worker in self.late else "up"

    def _weigh_views(self):
        """A worker is late when every trainer finds it late, and no longer when one gets timely answers.

        One trainer alone can be the reason for late answers itself. A trainer that has not decided changes nothing.
        """
        now = time.monotonic()
        self.views = {key: view for key, view in self.views.items() if now - view[0] < VIEW_S}
        for worker in self.state["workers"]:
            verdicts = [view[1].get(worker) for view in self.views.values()]
            if not verdicts or False in verdicts:
                self.late.discard(worker)
            elif None not in verdicts:
                self.late.add(worker)

    # --- registry ------------------------------------------------------------

    def heartbeat(self, message):
        worker, address, capacity = message["id"], message["addr"], float(message["capacity"])
        matches = all(message[key] == value for key, value in self.identity.items())
        with self.lock:
            self.beats[worker] = time.monotonic()
            self.capacity[worker] = capacity
            self._weigh_views()
            self._change(worker, addr=address, state=self._condition(worker) if matches else "rejected",
                         reason=None if matches else "TOKENIZER_MISMATCH")
        if not matches:
            return 409, {"error": "TOKENIZER_MISMATCH"}
        # The plans that the worker can load now.
        base, revised = self.base, self.revised
        offer = {"plan_id": base[0]["plan_id"]} if base else {}
        if base and revised:
            offer["revision_plan_id"] = revised[0]["plan_id"]
        return 200, offer

    def expire(self):
        with self.lock:
            now = time.monotonic()
            if now - self.checked > LOST_S / 2:
                # This process was held up itself, and the heartbeats of that time may still be waiting for it.
                self.beats = dict.fromkeys(self.beats, now)
            self.checked = now
            for worker, last in self.beats.items():
                if now - last > LOST_S and self.state["workers"][worker]["state"] in ("up", "slow"):
                    self._change(worker, state="lost")

    def watch(self):
        while True:
            self.expire()
            time.sleep(.5)

    def report(self, message):
        """Take the cumulative numbers and the view of one loader. A repeated or late report counts nothing twice."""
        instance, late = message["instance"], dict(message["late"])
        numbers = {key: message[key] for key in ("fallback", "wait", "batches")}
        with self.lock:
            self.views[instance] = time.monotonic(), late
            self._weigh_views()
            for worker in self.capacity:
                if self.state["workers"][worker]["state"] in ("up", "slow"):
                    self._change(worker, state=self._condition(worker))
            last = self.state["clients"].get(
                instance, {"fallback": dict.fromkeys(self.names, 0), "wait": 0, "batches": 0})
            packed = {name: numbers["fallback"][name] - last["fallback"][name] for name in self.names}
            waited, batches = numbers["wait"] - last["wait"], numbers["batches"] - last["batches"]
            if numbers != last and min(waited, batches, *packed.values()) >= 0:
                if any(packed.values()) and not any(last["fallback"].values()):
                    self._event("fallback_engaged", detail=", ".join(name for name in self.names if packed[name]))
                for name in self.names:
                    self.state["fallback"][name] += packed[name]
                self.state["wait"] += waited
                self.state["batches"] += batches
                self.state["clients"][instance] = numbers
                save(self.registry_file, self.state)
            return {"owners": list(self.state["owners"]),
                    "workers": {name: row["state"] for name, row in self.state["workers"].items()}}

    def workers(self):
        with self.lock:
            return {"workers": [{**row, "shards": self.state["owners"].count(name)}
                                for name, row in sorted(self.state["workers"].items())]}

    def events(self, after):
        with self.lock:
            return {"events": self.state["events"][max(0, after):], "next": len(self.state["events"])}

    def ready(self):
        with self.lock:
            return self.base is not None and any(
                row["state"] in ("up", "slow") for row in self.state["workers"].values())

    def metrics(self):
        lines = []

        def family(name, kind, series):
            lines.append(f"# TYPE wren_{name} {kind}")
            for labels, value in series:
                text = ",".join(f'{key}="{label}"' for key, label in labels.items())
                lines.append(f"wren_{name}{{{text}}} {value}" if text else f"wren_{name} {value}")

        base = self.base
        sources = base[0]["plan"]["sources"] if base else []
        family("plan_ready", "gauge", [({}, int(base is not None))])
        family("plan_samples", "gauge", [
            ({"source": source["name"]}, sum(shard["samples"] for shard in source["shards"])) for source in sources])
        decisions = {"keeper": "keepers", "duplicate": "duplicates", "empty": "empty"}
        family("dedup_documents_total", "counter", [
            ({"source": source["name"], "decision": decision}, sum(shard[field] for shard in source["shards"]))
            for source in sources for decision, field in decisions.items()])
        with self.lock:
            state, workers = self.state, self.state["workers"]
            family("worker_up", "gauge", [
                ({"worker": name}, int(name in workers and workers[name]["state"] in ("up", "slow")))
                for name in sorted({*workers, *self.inventory})])
            family("shard_reassignments_total", "counter", [({"reason": k}, n) for k, n in state["reassigned"].items()])
            family("fallback_samples_total", "counter", [({"source": k}, n) for k, n in state["fallback"].items()])
            family("coordinator_restarts_total", "counter", [({}, state["restarts"])])
            family("client_data_wait_seconds", "histogram", [])
            lines.append(f'wren_client_data_wait_seconds_bucket{{le="+Inf"}} {state["batches"]}')
            lines.append(f'wren_client_data_wait_seconds_sum {state["wait"]}')
            lines.append(f'wren_client_data_wait_seconds_count {state["batches"]}')
        return ("\n".join(lines) + "\n").encode()

    # --- HTTP ----------------------------------------------------------------

    def request(self, method, path, query, body):
        if path == "/healthz":
            return 200, b"ok\n"
        if path == "/readyz":
            return (200, b"ok\n") if self.ready() else (503, b"building\n")
        if path == "/metrics":
            return 200, self.metrics()
        if path == "/v1/workers":
            return 200, self.workers()
        if path == "/v1/events":
            return 200, self.events(int(query.get("after", ["0"])[0]))
        if path == "/v1/workers/register" and method == "POST":
            return self.heartbeat(body)
        if path == "/v1/client-report" and method == "POST":
            return 200, self.report(body)
        if path == "/v1/revision" and method == "POST":
            return self.publish(body)
        if self.base is None:
            return self._building()
        (plan, lineage), revised = self.base, self.revised
        if path == "/v1/revision":
            return (404, {"error": "UNKNOWN_REVISION"}) if revised is None else (200, revised[0])
        if path == "/v1/resolve" and method == "POST":
            return self.resolve(body, plan, revised)
        if path == "/v1/plan" or (path.startswith("/v1/samples/") and path.endswith("/documents")):
            selected = query.get("plan", [plan["plan_id"]])
            if selected != [plan["plan_id"]]:
                if revised is None or selected != [revised[1]["plan_id"]]:
                    return 404, {"error": "UNKNOWN_PLAN"}
                _, plan, lineage = revised
            if path == "/v1/plan":
                full = query.get("include") == ["keepers"]
                return 200, plan if full else {key: plan[key] for key in ("plan_id", "plan")}
            try:
                return 200, documents(plan, lineage, int(path.split("/")[3]))
            except (ValueError, LookupError):
                return 404, {"error": "UNKNOWN_SAMPLE"}
        return 404, {"error": "NOT_FOUND"}


class Handler(BaseHTTPRequestHandler):
    def respond(self):
        url = urlsplit(self.path)
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 <= size <= 1 << 20:
                raise ValueError("invalid size")
            body = json.loads(self.rfile.read(size)) if size else {}
            query = parse_qs(url.query, keep_blank_values=True)
            status, payload = self.server.coordinator.request(self.command, url.path, query, body)
        except (ValueError, LookupError, TypeError) as error:
            status, payload = 400, {"error": "INVALID_REQUEST", "message": str(error)}
        text = isinstance(payload, bytes)
        data = payload if text else canonical(payload)
        self.send_response(status)
        self.send_header("Content-Type", "text/plain" if text else "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = respond

    def log_message(self, fmt, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128  # Workers, trainers and probes can all connect in the same moment.


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", required=True)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--workers", default="", help="ids of all deployed workers, separated by commas")
    args = parser.parse_args()
    coordinator = Coordinator(args.dataset, args.state_dir, [name for name in args.workers.split(",") if name])
    host, port = args.listen.rsplit(":", 1)
    server = Server((host, int(port)), Handler)
    server.coordinator = coordinator
    threading.Thread(target=coordinator.load, daemon=True).start()
    threading.Thread(target=coordinator.watch, daemon=True).start()
    server.serve_forever()


if __name__ == "__main__":
    main()
