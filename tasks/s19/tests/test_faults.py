# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""When the planned faults are delivered and what the request proxy does. No Docker and no signals."""
from contextlib import redirect_stdout
from http.server import ThreadingHTTPServer
import io
import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.request import ProxyHandler, Request, build_opener

from evaluator import plan
from faults import Faults, NS
import management_proxy

JOB = "j-0123456789ab"


def stage(pid, rank, attempt, start_ns=0):
    return {"pid": pid, "role": "stage", "node": f"worker-{rank}", "start_ns": start_ns, "end_ns": None,
            "env": {"HERON_STAGE": str(rank), "HERON_ATTEMPT_ID": f"{JOB}-a{attempt}"}}


class Delivery(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.now = 100
        self.enterContext(patch("faults.signal_registered", return_value=True))
        self.enterContext(patch("faults.time.monotonic_ns", side_effect=lambda: self.now))
        answer = {"at_ns": 1, "status": 200, "body": {"state": "CANCELLED"}}
        cluster = SimpleNamespace(shared=self.root, controls=self.root, http=Mock(return_value=answer),
                                  deploy=Mock(side_effect=lambda *_: {"started_ns": self.now, "at_ns": self.now,
                                                                      "exit_code": 0}))
        self.obs = SimpleNamespace(cluster=cluster, lock=threading.Lock(), processes={}, hooks=[], audit=[],
                                   process=lambda row: True, controller=lambda: {"pid": 9},
                                   checkpoint_inventory=Mock())

    def faults(self, *planned):
        return Faults({"faults": [{"id": f"f{n}", **fault} for n, fault in enumerate(planned)]}, self.obs, JOB)

    def run_stage(self, process, step=None):
        self.now += 1
        self.obs.processes[process["pid"]] = process
        if step is not None:
            self.obs.audit.append({"pid": process["pid"], "at_ns": self.now,
                                   "record": {"event": "fwd_begin", "step": step}})

    def visit(self, faults, *events):
        """The kinds of the faults that this visit delivers."""
        self.now += 1
        before = len(faults.rows)
        faults.visit([{"type": kind} for kind in events])
        return [row["kind"] for row in faults.rows[before:]]

    def test_a_fault_waits_for_the_reaction_to_the_kill(self):
        for when, started, events in (("failure_reported", None, ["worker_failed"]), ("stage_started", (1, 1), []),
                                      ("attempt_started", (3, 2), [])):
            with self.subTest(when=when):
                self.obs.processes.clear()
                self.obs.audit.clear()
                faults = self.faults(plan.stage_kill(1, trigger_step=4), plan.controller_kill(when=when))
                self.run_stage(stage(1, 1, 1), 3)
                self.assertEqual(self.visit(faults), [])
                self.run_stage(stage(1, 1, 1), 4)
                self.assertEqual(self.visit(faults), ["SIGKILL"])
                self.assertEqual(self.visit(faults), [])
                if started:
                    self.run_stage(stage(2, *started, start_ns=self.now + 1))
                self.assertEqual(self.visit(faults, *events), ["controller_kill"])

    def test_a_step_counts_from_the_previous_fault(self):
        faults = self.faults(*(plan.stage_kill(0, trigger_step=2, attempt=n) for n in (1, 2)))
        first = stage(1, 0, 1)
        self.run_stage(first, 2)
        self.assertEqual(self.visit(faults), ["SIGKILL"])
        self.assertEqual(self.visit(faults), [])
        first["end_ns"] = self.now
        self.run_stage(stage(2, 0, 2), 2)
        self.assertEqual(self.visit(faults), ["SIGKILL"])

    def test_cancel_overtakes_delayed_requests_and_waits_for_the_controller(self):
        faults = self.faults({"kind": "management_delay", "stage": 3, "trigger_step": 4, "delay_seconds": 6,
                              "window_seconds": 60}, plan.stage_kill(1, after_seconds=0),
                             plan.cancel(when="failure_reported"), plan.controller_kill(after_seconds=0),
                             plan.cancel(after_seconds=2))
        rule = lambda: json.loads((self.root / "management.json").read_text())
        self.run_stage(stage(1, 1, 1))
        self.run_stage(stage(3, 3, 1), 4)
        self.assertEqual(self.visit(faults), ["management_delay"])
        self.assertEqual((rule()["node"], rule()["delay"], rule()["ends"] > time.monotonic()), ("worker-3", 6, True))
        self.assertEqual(self.visit(faults), ["SIGKILL"])
        self.assertEqual(self.visit(faults), [])
        self.assertEqual(self.visit(faults, "worker_failed"), ["api_cancel"])
        self.assertEqual(rule()["ends"], 0)
        self.assertEqual(self.visit(faults), ["controller_kill"])
        self.now += 3 * NS
        self.assertEqual(self.visit(faults), [])
        faults.controller_restart = 0
        self.assertEqual(self.visit(faults), [])
        self.now += 2 * NS
        self.assertEqual(self.visit(faults), ["api_cancel"])
        self.assertEqual([row["op"] for row in faults.operations],
                         ["cancel", "controller_kill", "controller_start", "cancel"])

    def test_damage_waits_for_the_manifest_and_for_the_copy(self):
        faults = self.faults({"kind": "byte_flip", "stage": 2, "checkpoint_step": 7, "file": "optim.safetensors",
                              "trigger_step": 8},
                             {"kind": "truncation", "stage": 3, "checkpoint_step": 5, "file": "model.safetensors",
                              "after_seconds": 0})
        self.run_stage(stage(3, 3, 1))
        self.run_stage(stage(2, 2, 1), 8)
        self.assertEqual(self.visit(faults), [])
        data = (16).to_bytes(8, "little") + bytes(16) + bytes(range(256)) * 40
        job = self.root / "ckpt" / JOB
        (job / "manifests").mkdir(parents=True)
        targets = []
        for step, rank, name in ((7, 2, "optim"), (5, 3, "model")):
            directories = [f"shards/{step:08d}/a/stage-{n}" for n in range(4)]
            targets.append(job / directories[rank] / f"{name}.safetensors")
            targets[-1].parent.mkdir(parents=True)
            targets[-1].write_bytes(data)
            (job / f"manifests/{step:08d}.json").write_text(json.dumps({"shards": [{"dir": d} for d in directories]}))
        for kind, target in zip(("byte_flip", "truncation"), targets):
            self.obs.checkpoint_inventory.side_effect = lambda _: self.assertEqual(target.read_bytes(), data)
            self.assertEqual(self.visit(faults), [kind])
        self.assertEqual(self.obs.checkpoint_inventory.call_count, 2)
        flipped, cut = (target.read_bytes() for target in targets)
        self.assertEqual([n for n, (a, b) in enumerate(zip(data, flipped, strict=True)) if a != b], [8 + 16 + 4096])
        self.assertEqual(cut, data[:-4096])


class Answer(io.BytesIO):
    status, headers = 200, {}


class Proxy(unittest.TestCase):
    def setUp(self):
        self.controls = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.multiple(management_proxy, CONTROLS=self.controls, DELIVERED=[], deliver=self.deliver))
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.arrived, self.arrival = [], []
        server = ThreadingHTTPServer(("127.0.0.1", 0), management_proxy.Proxy)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.opener = build_opener(ProxyHandler({"http": f"http://127.0.0.1:{server.server_port}"}))

    def deliver(self, url, data, method):
        self.arrival.append(time.monotonic())
        self.arrived.append((url, data, method))
        return Answer(b"{}")

    def ask(self, path, body=None, **options):
        with self.opener.open(Request("http://worker-1:7401" + path, data=body), **options) as response:
            return response.read()

    def test_a_delayed_request_arrives_without_its_sender(self):
        started = time.monotonic()
        (self.controls / "management.json").write_text(json.dumps(
            {"node": "worker-1", "delay": 0.5, "ends": started + 60}))
        with self.assertRaises(OSError):
            self.ask("/launch", b"1", timeout=0.1)
        for _ in range(500):
            if self.arrived:
                break
            time.sleep(0.01)
        self.assertEqual(self.arrived, [("http://worker-1:7401/launch", b"1", "POST")])
        self.assertGreaterEqual(self.arrival[0], started + 0.5)
        self.assertEqual(json.loads(self.output.getvalue())["event"], "delayed")

    def test_every_delivered_post_request_is_repeated_once(self):
        posts = [("/launch", b"1"), ("/stop", b"1"), ("/launch", b"2")]
        for path, body in (*posts, ("/readyz", None), posts[0]):
            self.assertEqual(self.ask(path, body), b"{}")
        self.assertEqual(self.output.getvalue(), "")
        self.arrived.clear()
        (self.controls / "redeliver.json").write_text('{"at_ns": 1}')
        management_proxy.redeliver()
        self.assertEqual(self.arrived, [("http://worker-1:7401" + path, body, "POST") for path, body in posts])
        rows = [json.loads(line) for line in self.output.getvalue().splitlines()]
        self.assertEqual([(row["event"], row["node"], row["path"], row["status"]) for row in rows],
                         [("redelivered", "worker-1", path, 200) for path, _ in posts])


if __name__ == "__main__":
    unittest.main()
