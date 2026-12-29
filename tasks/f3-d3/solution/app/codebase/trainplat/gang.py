# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Persistent single-job controller, whole-attempt scheduling and participant management RPC."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import secrets
import signal
import threading
import time
import uuid

from . import ckpt, nodes, runner
from .store import data_dir, now_ms


def rendezvous_port(job_id: str, attempt_number: int) -> int:
    # Keep TCPStore below the worker's ephemeral port range (32768 and up).
    # Each job has a random hex suffix and a durable, increasing attempt count.
    return 20000 + (int(job_id[-8:], 16) + attempt_number) % 12000


class Coordinator(runner.Runner):
    def __init__(self):
        super().__init__()
        topology = nodes.topology()
        self.slots = sorted((n for n in topology if n["role"] == "worker" and n["slots"] > 0),
                            key=lambda node: node["id"])
        self.host = next(nodes.address(n) for n in topology if n["role"] == "controller")
        self.active = None

    def contact(self, node, action, msg):
        return nodes.post(f'http://{nodes.address(node)}:{nodes.AGENT_PORT}/{action}', msg, timeout=1.5)

    def absorb(self, row, rank, result):
        items = result["rows"]
        if items:
            with self.store.tx() as db:
                db.executemany("INSERT OR IGNORE INTO durable_logs(job_id,attempt_id,rank,position,stream,text) "
                               "VALUES(?,?,?,?,?,?)",
                               [(row["job_id"], row["attempt_id"], rank, item["position"], item["stream"],
                                 item["text"]) for item in items])

    def fence(self, row):
        # Fence even a node that never acknowledged launch. A delayed request cannot resurrect it.
        for rank, slot in enumerate(self.slots[:json.loads(row["spec"])["world_size"]]):
            offset = 0
            while True:
                result = self.contact(slot, "fence", {"attempt": row["attempt_id"], "position": offset})
                self.absorb(row, rank, result)
                if len(result["rows"]) < 500:
                    break
                offset = result["position"]
        self.active = None

    def recover(self):
        for row in self.store.jobs("RUNNING"):
            self.fence(row)
            if row["cancel_requested"]:
                self.store.transition(row["job_id"], "CANCELLED", event="cancelled", expect=("RUNNING",))
            else:
                self.restart(row["job_id"], "runner_killed")

    def launch(self, job_id, *, first):
        row = self.store.job(job_id)
        spec = json.loads(row["spec"])
        attempt = uuid.uuid4().hex
        params = dict(attempt_id=attempt, attempts=row["attempts"] + 1, final_ready=0)
        if first:
            if not self.store.transition(job_id, "RUNNING", event="running", expect=("PENDING",), **params):
                return
        else:
            self.store.update(job_id, **params)
        self.active = {"job": job_id, "attempt": attempt, "spec": spec,
                       "deadline": time.monotonic() + 57, "joined": set(), "registered": set(),
                       "offsets": {}, "flags": {}, "fail": None}
        ckpt.job_dir(job_id).mkdir(exist_ok=True, parents=True)

    def fail(self, row, error):
        self.fence(row)
        self.store.transition(row["job_id"], "FAILED", event="failed", expect=("RUNNING",),
                              details=error, error=error)

    def tick(self):
        g = self.active
        if g is None:
            rows = self.store.jobs("PENDING")
            # A freshly acknowledged queued job remains observable on the
            # read API before the scheduler grants its first gang launch.
            if rows and now_ms() - rows[0]["created_at_ms"] >= 200:
                self.launch(rows[0]["job_id"], first=True)
            return
        world = g["spec"]["world_size"]
        row = self.store.job(g["job"])
        if g["fail"]:
            return self.fail(row, g["fail"])
        if len(g["joined"]) < world and time.monotonic() >= g["deadline"]:
            return self.fail(row, {"code": "RENDEZVOUS_TIMEOUT", "message": "worker rendezvous deadline expired"})
        if len(self.slots) < world:
            return
        master = nodes.address(self.slots[0])
        port = rendezvous_port(g["job"], row["attempts"])
        exits = []
        for rank, slot in enumerate(self.slots[:world]):
            msg = {"job": g["job"], "attempt": g["attempt"], "rank": rank, "spec": g["spec"],
                   "position": g["offsets"].get(rank, 0), "control": f"http://{self.host}:{nodes.CONTROL_PORT}/rank",
                   "rendezvous": f"tcp://{master}:{port}"}
            result = self.contact(slot, "status", msg)
            if not result["launched"]:
                result = self.contact(slot, "launch", msg)
            self.absorb(row, rank, result)
            g["offsets"][rank] = result["position"]
            exits.append(result["exit"])
        if any(code not in (0, None) for code in exits):
            reason = "worker_killed" if any(code is not None and code < 0 for code in exits) else "worker_unavailable"
            self.fence(row)
            return self.restart(row["job_id"], reason)
        if all(code == 0 for code in exits):
            if (row["final_ready"] and row["current_step"] == g["spec"]["max_steps"] - 1
                    and (ckpt.job_dir(g["job"]) / "final.safetensors").is_file()):
                self.store.transition(g["job"], "SUCCEEDED", event="succeeded", expect=("RUNNING",))
                self.active = None
            else:
                self.fail(row, {"code": "INTERNAL", "message": "cohort exited without a complete final model"})

    def schedule(self):
        while not self.stopping:
            try:
                with self.lock:
                    self.tick()
            except OSError as error:
                # A held node may not yet accept launches. Its startup deadline continues running.
                print(f"node management: {error}", flush=True)
            self.wake.wait(.15)
            self.wake.clear()

    def rank_call(self, req, peer):
        with self.lock:
            g, rank, action = self.active, req["rank"], req["action"]
            if g is None or g["attempt"] != req["attempt"] or g["job"] != req["job"]:
                return {"fenced": True}
            world, job, attempt = g["spec"]["world_size"], g["job"], g["attempt"]
            if type(rank) != int or not 0 <= rank < world or nodes.address(self.slots[rank]) != peer:
                raise ValueError("rank request from wrong node")
            if action in ("register", "joined"):
                ranks = g["registered" if action == "register" else "joined"]
                ranks.add(rank)
                return {"complete": len(ranks) == world}
            if action == "flag":
                return {"ready": req["name"] in g["flags"], "value": g["flags"].get(req["name"])}
            if action == "owned":
                return {"cancel": bool(self.store.job(job)["cancel_requested"])}
            if action == "log":
                self.measure(job, attempt, rank, world, req)
                return {}
            if rank != 0:
                raise ValueError("rank zero must perform this operation")
            if action == "publish_flag":
                g["flags"][req["name"]] = req["value"]
            elif action == "permit":
                for slot in self.slots[:world]:
                    status = self.contact(slot, "status", {"attempt": attempt, "position": 0})
                    if not status["launched"] or status["exit"] is not None:
                        return {"fenced": True}
            elif action == "commit":
                self.store.record_commit(job, req["owner"], req["step"], req["digest"])
            elif action == "known":
                return {"known": self.store.checkpoint_row(job, req["step"], req["owner"]) is not None}
            elif action == "corrupt":
                self.store.record_corrupt(job, attempt, req["step"], req["owner"], req["path"])
            elif action == "removed":
                self.store.record_removed(job, req["step"], req["owner"])
            elif action == "recovery":
                if self.store.job(job)["attempts"] > 1:
                    self.store.emit(job, "recovery", {"from_step": req["step"], "next_step": req["next_step"]}, attempt)
            elif action == "enospc":
                policy = g["spec"]["on_checkpoint_error"]
                self.store.record_failed_write(job, attempt, req["step"], policy)
                if policy == "fail":
                    g["fail"] = {"code": "NO_SPACE", "step": req["step"], "message": "checkpoint volume full"}
            elif action == "final":
                self.store.update(job, final_ready=1)
            else:
                raise ValueError("unknown rank action")
            return {}

    def measure(self, job, attempt, rank, world, req):
        step, end = req["step"], time.monotonic_ns()
        with self.store.tx() as db:
            db.execute("INSERT OR REPLACE INTO rank_steps VALUES(?,?,?,?,?,?,?)", (
                job, attempt, step, rank, end, req["duration"], json.dumps(req["metrics"], allow_nan=False)))
            rows = db.execute("SELECT rank,metrics,duration FROM rank_steps WHERE job_id=? AND attempt_id=? "
                              "AND step=? ORDER BY rank", (job, attempt, step)).fetchall()
        if len(rows) == world:
            self.store.log_step(job, attempt, step, json.loads(rows[0]["metrics"]), rows[0]["duration"])


def rank_handler(controller):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            if self.path != "/rank":
                return self.send_error(404)
            try:
                req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                data = json.dumps(controller.rank_call(req, self.client_address[0])).encode()
            except (OSError, KeyError, ValueError) as error:
                return self.send_error(409, str(error))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
    return Handler


def serve():
    coordinator = Coordinator()
    token = secrets.token_hex(24)
    public = ThreadingHTTPServer((coordinator.host, 8080), runner.handler(coordinator, None))
    control = ThreadingHTTPServer(("127.0.0.1", 0), runner.handler(coordinator, token))
    ranks = ThreadingHTTPServer((coordinator.host, nodes.CONTROL_PORT), rank_handler(coordinator))
    coordinator.recover()
    def stop(*_):
        coordinator.stopping = True
        if coordinator.active:
            coordinator.fence(coordinator.store.job(coordinator.active["job"]))
        os._exit(0)
    signal.signal(signal.SIGTERM, stop)
    for service in (public, control, ranks):
        threading.Thread(target=service.serve_forever, daemon=True).start()
    runner.write_atomic(runner.RUN_DIR / "endpoints.json", json.dumps({
        "api_url": f"http://{coordinator.host}:8080",
        "control_url": f"http://127.0.0.1:{control.server_port}", "token": token, "runner_pid": os.getpid()}))
    coordinator.schedule()
    return 0
