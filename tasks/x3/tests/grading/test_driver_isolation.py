"""One failing probe, Pod or answer must not cost the rest of a case. No cluster, no containers."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

TESTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(TESTS / "driver"), str(TESTS / "grading")]
import deploy_health
import lifecycle
import listeners
import probes
from smoke import Recorder


def probe(identifier, **fields):
    return {"id": identifier, "token": "a", "method": "GET", "path": "/x", "body_text": None, "headers": {},
            "expect": {"status": 200}, "when": None, "bind": None} | fields


class ProbeList(unittest.TestCase):
    def setUp(self):
        self.sent, self.state = [], "PENDING"

        def request(identifier, *args, **kwargs):
            self.sent.append(identifier)
            return 200, {"state": self.state, "job_id": "j-1", "latest_published_version": None}
        self.probes = probes.Probes(Mock(request=request), time.monotonic() + 60)
        self.probes.jobs["A"] = {"job_id": "j-1", "tenant": "a"}

    def test_failures_stay_with_their_probe(self):
        def hook(identifier, _):
            if identifier == "first":
                raise RuntimeError("hook")
        self.probes.run([probe("first"), probe("unbound", path="/{job:B}"), probe("last")], on_probe=hook)
        self.assertEqual(self.sent, ["first", "last"])
        self.assertEqual(set(self.probes.skipped), {"first", "unbound"})

    def test_a_job_that_never_starts_is_waited_for_once(self):
        running = {"when": {"running": ["A"]}}
        with patch.object(probes, "CONDITION_LIMIT_S", 0.05), patch.object(probes.time, "sleep"):
            self.probes.run([probe("one", **running)])
            waits = len(self.sent)
            self.probes.run([probe("two", **running), probe("foreign", expect={"status": 404, "code": "NOT_FOUND"}, **running)])
        self.assertEqual(set(self.probes.skipped), {"one", "two"})
        # Another tenant gets the same 404 in every state of the job.
        self.assertEqual(self.sent[waits:], ["foreign"])


class Answers(unittest.TestCase):
    def test_unusable_bodies_are_recorded_not_raised(self):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                body = {"/text": b"not json", "/list": b"[1]"}.get(self.path, b'{"a":1}')
                if self.path == "/slow":
                    time.sleep(0.5)
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                try:
                    self.wfile.write(body)
                except OSError:
                    pass
        server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with tempfile.TemporaryDirectory() as directory:
            http = Recorder(Path(directory) / "http.jsonl", "127.0.0.1", server.server_port, {"a": "t"})
            self.assertEqual(http.request("ok", "GET", "/ok", "a"), (200, {"a": 1}))
            self.assertEqual(http.request("text", "GET", "/text", "a"), (200, {}))
            self.assertEqual(http.request("list", "GET", "/list", "a"), (200, {}))
            self.assertEqual(http.request("slow", "GET", "/slow", "a", timeout=0.1), (None, None))
            rows = [json.loads(line) for line in (Path(directory) / "http.jsonl").read_text().splitlines()]
        self.assertEqual([row["id"] for row in rows], ["ok", "text", "list", "slow"])
        self.assertEqual(rows[1]["response"]["status"], 200)


class Listeners(unittest.TestCase):
    def collect(self, pods, probe):
        def k(*args):
            return json.dumps({"items": next(pods) if args[3] == "pods" else []})
        with tempfile.TemporaryDirectory() as directory, patch.object(listeners, "pod_probe", side_effect=probe), \
                patch.object(listeners, "service_ports", return_value={}), \
                patch.object(listeners.time, "sleep"):
            out = Path(directory) / "listeners.jsonl"
            try:
                listeners.collect(k, {}, {"tenants": [{"name": "a"}]}, {"a": "t", "invalid": "x"}, out, limit_s=0.05)
                return out.read_text()
            except RuntimeError as error:
                self.assertFalse(out.exists())
                return str(error)

    @staticmethod
    def pod(name, phase):
        return {"metadata": {"name": name, "uid": name}, "status": {"phase": phase}, "spec": {"nodeName": "n"}}

    def test_finished_pods_are_skipped_and_starting_ones_awaited(self):
        def snapshots():
            yield [self.pod("helper", "Succeeded"), self.pod("api", "Running"), self.pod("late", "Pending")]
            while True:
                yield [self.pod("api", "Running"), self.pod("late", "Running")]
        text = self.collect(snapshots(), lambda k, cgroups, pod, payload: payload["pod"] + "\n")
        self.assertEqual(text, "api\nlate\n")

    def test_incomplete_observation_is_not_written(self):
        def snapshots():
            while True:
                yield [self.pod("api", "Pending")]
        self.assertIn("api is Pending", self.collect(snapshots(), None))


class Timeouts(unittest.TestCase):
    def test_deployment_commands_record_exit_124(self):
        expired = subprocess.TimeoutExpired("deploy.sh", 1, output=b"partial")
        with patch.object(subprocess, "run", side_effect=expired), tempfile.TemporaryDirectory() as directory:
            cycle = lifecycle.Lifecycle(None, ["deploy.sh"], "config", [], None, time.monotonic() + 10)
            self.assertEqual(cycle.command("down")["exit_code"], 124)
            self.assertEqual(deploy_health.deploy_up(["bash", "deploy.sh"], [], Path(directory), 1), 124)


if __name__ == "__main__":
    unittest.main()
