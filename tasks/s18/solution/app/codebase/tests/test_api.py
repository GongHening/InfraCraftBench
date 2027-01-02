# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Requests to the HTTP server of the controller, all of a test over one connection."""
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import sys
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from coordinator.api import Server
from coordinator.job import Platform

SPEC = dict(name="test", seed=5, max_steps=20, world_size=4, model=dict(memory_log2_rows=12, memory_warmup_steps=2),
            checkpoint=dict(interval_steps=5, keep_last=2))


class ApiTest(unittest.TestCase):
    def setUp(self):
        self.unavailable = set()

        def processes(worker, endpoint, timeout):
            if worker["id"] in self.unavailable:
                raise ConnectionRefusedError("agent restarting")
            return []

        probe = patch("coordinator.agents.call", side_effect=processes)
        probe.start()
        self.addCleanup(probe.stop)
        self.platform = Platform([dict(id=f"worker-{i}") for i in range(4)], "/nowhere")
        server = Server(("127.0.0.1", 0), self.platform)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.connection = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        self.addCleanup(self.connection.close)

    def request(self, method, path, body=None):
        self.connection.request(method, path, body if body is None or type(body) is bytes else json.dumps(body))
        response = self.connection.getresponse()
        text = response.read().decode()
        return response.status, text if path == "/metrics" else json.loads(text)

    def refusal(self, method, path, body=None):
        status, reply = self.request(method, path, body)
        return status, reply.get("error")

    def submit(self):
        status, view = self.request("POST", "/v1/jobs", SPEC)
        self.assertEqual((status, view["state"], view["spec"], view["attempt"]), (201, "QUEUED", SPEC, None))
        return self.platform.jobs[view["id"]]

    def begin(self, job):
        with self.platform.update():
            job.begin(None, self.platform.workers)
        return job.attempt["id"]

    def test_an_invalid_submission_creates_no_job(self):
        parity = dict(SPEC["checkpoint"], parity="xor-v1")
        for change, status, code in (
                (dict(seed=-1), 400, "invalid_job"), (dict(max_steps=True), 400, "invalid_job"),
                (dict(name="A"), 400, "invalid_job"), (dict(priority=1), 400, "invalid_job"),
                (dict(world_size="4"), 400, "invalid_job"),
                (dict(checkpoint=dict(parity, parity="xor-v2")), 400, "invalid_job"),
                (dict(init_from=dict(format="osprey-ckpt-v3", path="/shared/osprey/import/a")), 400, "invalid_job"),
                (dict(checkpoint=parity, init_from=dict(format="osprey-ckpt-v3", path="/shared/osprey/import/../ckpt")),
                 400, "invalid_init_from"),
                (dict(world_size=5), 400, "invalid_world_size"), (dict(world_size=6), 409, "insufficient_workers")):
            self.assertEqual(self.refusal("POST", "/v1/jobs", {**SPEC, **change}), (status, code), change)
        for raw in (b"", b"[]", b"{", b'{"name":"a","name":"b"}', b"\xff"):
            self.assertEqual(self.refusal("POST", "/v1/jobs", raw), (400, "invalid_job"), raw)
        self.assertEqual(self.request("GET", "/v1/jobs"), (200, dict(jobs=[])))

    def test_unknown_routes_and_jobs(self):
        self.assertEqual(self.request("GET", "/readyz"), (200, dict(pid=os.getpid())))
        self.assertEqual(self.refusal("GET", "/v1/job"), (404, "not_found"))
        self.assertEqual(self.refusal("DELETE", "/v1/jobs"), (404, "not_found"))
        self.assertEqual(self.refusal("GET", "/v1/jobs/j-000000000000/events"), (404, "job_not_found"))

    def test_admission_uses_live_agents_during_replacement(self):
        self.platform.workers.extend(dict(id=f"worker-{i}") for i in (4, 5))
        self.unavailable.add("worker-5")
        denied = (409, "insufficient_workers")
        self.assertEqual(self.refusal("POST", "/v1/jobs", dict(SPEC, world_size=6)), denied)
        self.assertEqual(self.platform.jobs, {})
        job = self.submit()
        self.begin(job)
        path = f"/v1/jobs/{job.id}/resize"
        events = list(job.events)
        self.assertEqual(self.refusal("POST", path, dict(world_size=6)), denied)
        self.assertEqual(job.events, events)
        self.assertIsNone(job.resize)
        self.unavailable.clear()
        self.assertEqual(self.request("POST", path, dict(world_size=6)), (202, {"accepted": True, "from": 4, "to": 6}))
        self.assertEqual(self.request("POST", "/v1/jobs", dict(SPEC, world_size=6))[0], 201)

    def test_resize_and_cancel(self):
        job = self.submit()
        path = f"/v1/jobs/{job.id}"
        self.assertEqual(self.refusal("POST", f"{path}/resize", dict(world_size=2)), (409, "job_not_running"))
        self.begin(job)
        for body, status, code in ((dict(world_size=5), 400, "invalid_world_size"), ({}, 400, "invalid_world_size"),
                                   (dict(world_size=4), 409, "same_world_size"),
                                   (dict(world_size=6), 409, "insufficient_workers")):
            self.assertEqual(self.refusal("POST", f"{path}/resize", body), (status, code), body)
        self.assertEqual(self.request("POST", f"{path}/resize", dict(world_size=2)),
                         (202, {"accepted": True, "from": 4, "to": 2}))
        self.assertEqual(self.refusal("POST", f"{path}/resize", dict(world_size=3)), (409, "resize_in_progress"))
        self.assertEqual(self.request("GET", path)[1]["world_size"], 2)
        self.assertEqual(self.request("POST", f"{path}/cancel"), (200, dict(accepted=True, state="RUNNING")))

        waiting = f"/v1/jobs/{self.submit().id}"
        self.assertEqual(self.request("POST", f"{waiting}/cancel"), (200, dict(accepted=True, state="CANCELLED")))
        self.assertEqual(self.request("POST", f"{waiting}/cancel"), (200, dict(accepted=False, state="CANCELLED")))
        events = self.request("GET", f"{waiting}/events?after=1")[1]["events"]
        self.assertEqual([(event["seq"], event["type"]) for event in events], [(2, "cancelled")])

    def test_reports_of_an_old_attempt_change_nothing(self):
        job = self.submit()
        old = self.begin(job)
        with self.platform.update():
            job.fail("killed", 1)
        self.begin(job)
        for kind in ("metrics", "commits", "exits"):
            self.assertEqual(self.refusal("POST", f"/internal/jobs/{job.id}/{kind}", dict(attempt_id=old)),
                             (409, "stale_attempt"))
        self.assertEqual((job.step, job.catalog, job.exits), (-1, {}, {}))

    def test_metrics_follow_the_reports(self):
        job = self.submit()
        attempt, path = self.begin(job), f"/internal/jobs/{job.id}"
        self.assertIn(f'osprey_train_step{{job="{job.id}"}} -1\n', self.request("GET", "/metrics")[1])
        for step, loss in ((0, 8.5), (2, 8.25)):        # the report of step 1 was lost
            self.request("POST", f"{path}/metrics", dict(attempt_id=attempt, step=step, loss=loss))
        commit = dict(attempt_id=attempt, step=2, world_size=4, transaction_id="ab" * 16, bytes=100, seconds=1.5)
        for _ in range(2):
            self.assertEqual(self.request("POST", f"{path}/commits", commit)[0], 200)
        text = self.request("GET", "/metrics")[1]
        self.assertEqual(text.count("# TYPE "), 11)
        for name, labels, value in (("train_step", "", 2), ("train_loss", "", 8.25), ("train_tokens_total", "", 18432),
                                    ("checkpoint_commits_total", "", 1), ("checkpoint_bytes_total", "", 100),
                                    ("checkpoint_save_seconds_bucket", ',le="1"', 0),
                                    ("checkpoint_save_seconds_bucket", ',le="2"', 1)):
            self.assertIn(f'osprey_{name}{{job="{job.id}"{labels}}} {value}\n', text)
