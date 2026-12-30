"""One failing probe, Pod or answer must not cost the rest of a case, and faults come when planned. No cluster, no containers."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

TESTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(TESTS / "driver"), str(TESTS / "grading")]
import case_evidence
import deploy_health
import lifecycle
import listeners
import plan
import probes
from smoke import Recorder
import tenant_faults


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
        def hook(item, _):
            if item["id"] == "first":
                raise RuntimeError("hook")
        self.probes.run([probe("first"), probe("unbound", path="/{job:B}"), probe("last")], on_probe=hook)
        self.assertEqual(self.sent, ["first", "last"])
        self.assertEqual(set(self.probes.skipped), {"first", "unbound"})

    def test_conditions_hooks_and_request_come_in_order(self):
        seen, held = [], iter([False, True])

        def request(identifier, *args, **kwargs):
            seen.append(identifier)
            return 503 if identifier == "probe.ready.one.1" else 200, {"state": "RUNNING"}
        self.probes.http.request = request
        self.probes.held = lambda fault, _: seen.append(fault) or next(held)
        self.probes.faults["kill"] = 0
        when = {"after_fault": "kill", "ready": True, "running": ["A"], "held": "hold", "settle_s": 7}
        with patch.object(probes.time, "sleep", side_effect=lambda pause: seen.append("pause") if pause == 7 else None):
            self.probes.run([probe("one", when=when)], before_probe=lambda item, _: seen.append("before " + item["id"]),
                            on_probe=lambda item, _: seen.append("after " + item["id"]))
        self.assertEqual(seen, ["probe.ready.one.1", "probe.ready.one.2", "wait.one.3", "hold", "wait.one.4", "hold", "pause",
                                "before one", "one", "after one"])

    def test_hooks_run_around_a_probe_that_is_not_sent(self):
        hooks = []
        self.probes.run([probe("late", when={"after_fault": "kill"})], before_probe=lambda *_: hooks.append("before"),
                        on_probe=lambda *_: hooks.append("after"))
        self.assertEqual((hooks, self.sent, set(self.probes.skipped)), (["before", "after"], [], {"late"}))

    def test_a_job_that_ended_or_never_existed_is_not_held(self):
        self.state = "FAILED"
        self.probes.held = lambda *_: False
        self.probes.run([probe(name, when={"running": [symbol], "held": "hold"}) for name, symbol in (("ended", "A"), ("unknown", "B"))])
        self.assertEqual((self.sent, set(self.probes.skipped)), (["wait.ended.1"], {"ended", "unknown"}))

    def test_a_job_that_never_starts_is_waited_for_once(self):
        running = {"when": {"running": ["A"]}}
        with patch.object(probes, "CONDITION_LIMIT_S", 0.05), patch.object(probes.time, "sleep"):
            self.probes.run([probe("one", **running)])
            waits = len(self.sent)
            self.probes.run([probe("two", **running), probe("foreign", expect={"status": 404, "code": "NOT_FOUND"}, **running)])
        self.assertEqual(set(self.probes.skipped), {"one", "two"})
        # Another tenant gets the same 404 in every state of the job.
        self.assertEqual(self.sent[waits:], ["foreign"])


class TenancyFaults(unittest.TestCase):
    """The planned reward rules and Pod kills around the probes, with the service and the kernel replaced."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name)
        self.plan = plan.case_plan("tenancy", 29)
        self.log, self.rules = [], []

        def configure(k, service, rules):
            self.assertEqual(service, "rewardsvc")
            self.rules = rules
            return {"start_ns": 1, "end_ns": 2, "rules": rules}

        def find(k, nodes, role):
            self.log.append(("find", role, sorted(nodes)))
            return role

        def kill(targets, kind, role):
            self.log.append(("kill", role, targets))
            return {"kind": kind, "role": role, "applied_ns": 5_000_000_000, "target": []}
        for name, fake in (("configure_service", configure), ("find_targets", find), ("kill_targets", kill)):
            patcher = patch.object(tenant_faults, name, side_effect=fake)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.faults = tenant_faults.TenantFaults(None, self.plan, self.out, {"x3-control": 1, "x3-trainer": 2}, 1)
        self.current = SimpleNamespace(jobs={}, faults={})

    def run_plan(self, created=plan.TENANCY_JOBS):
        """The rules in force while each probe is sent."""
        active = {}
        for item in self.plan["probes"]:
            self.faults.before(item, self.current)
            active[item["id"]] = [rule["id"] for rule in self.rules]
            self.log.append(item["id"])
            if item["bind"] in created:
                self.current.jobs[item["bind"]] = {"job_id": "j-" + item["bind"], "spec": json.loads(item["body_text"])}
            self.faults.after(item, self.current)
        return active, {row["id"]: row for row in case_evidence.faults(self.out, self.plan)}

    def test_rules_and_kills_follow_the_probes(self):
        active, recorded = self.run_plan()
        holds = ["hold-cancel", "hold-crash", "hold-failure"]
        for name, expected in (("ten.submit.B", []), ("ten.submit.C", holds[:2]), ("ten.stop.cancel", holds),
                               ("ten.crash.cancelled", holds), ("ten.stop.resume", ["reward-fatal"]), ("ten.fail.resume", [])):
            self.assertEqual(active[name], expected, name)
        # The Pods are known before the request, so nothing but the kill itself follows its answer.
        for name, role, nodes in (("ten.stop.cancel", "control", ["x3-control"]), ("ten.crash.events", "all", ["x3-control", "x3-trainer"])):
            at = self.log.index(name)
            self.assertEqual(self.log[at - 1:at + 2], [("find", role, nodes), name, ("kill", role, role)])
        self.assertEqual(self.current.faults, {"kill-control": 5.0, "kill-all": 5.0})
        self.assertEqual(set(recorded), {fault["id"] for fault in self.plan["faults"]})
        self.assertTrue(all(row["applied_ns"] for row in recorded.values()))
        self.assertEqual({name for name, row in recorded.items() if "cleared_ns" in row}, {*holds, "reward-fatal"})

    def test_a_rule_refuses_one_sample_at_every_version(self):
        _, recorded = self.run_plan()
        planned, spec = self.plan["faults"][0], self.current.jobs["A"]["spec"]
        rule = recorded["hold-cancel"]["detail"]["admin"]["rules"][0]
        self.assertEqual((rule["id"], rule["action"]), ("hold-cancel", "unavailable"))
        first = spec["initial_version"]
        self.assertEqual(rule["keys"], [f"j-A:{planned['position']}:{version}:{planned['sample_index']}"
                                        for version in range(first, first + spec["total_updates"] + 1)])

    def test_a_job_that_was_not_created_has_no_rule(self):
        _, recorded = self.run_plan(created=("A",))
        self.assertEqual({name for name, row in recorded.items() if row["applied_ns"] is None},
                         {"hold-crash", "hold-failure", "reward-fatal"})

    def test_a_job_is_held_after_the_refusal_and_the_updates_before(self):
        update = self.plan["faults"][0]["update"]
        self.current.jobs["A"] = {"job_id": "j-A"}
        ledger, audit = [], []
        for name, rows in (("ledger", ledger), ("trainer", audit)):
            setattr(self.faults, name, SimpleNamespace(read=lambda rows=rows: [rows.pop() for _ in rows[:]]))

        def commit(job, number):
            return {"record": {"event": "commit_done", "job_id": job, "update": number}}
        for new_requests, new_records, held in (
                ([{"fault": None}, {"fault": "hold-crash"}], [commit("j-A", update - 1)], False),
                ([{"fault": "hold-cancel"}], [], True)):
            ledger += new_requests
            audit += new_records
            self.assertEqual(self.faults.held("hold-cancel", self.current), held)
        self.faults.committed.clear()
        audit += [{"record": {"event": "trainer_start"}}, commit("j-A", update - 2), commit("j-B", update - 1)]
        self.assertFalse(self.faults.held("hold-cancel", self.current))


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
