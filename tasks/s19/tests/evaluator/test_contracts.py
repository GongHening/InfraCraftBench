# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deployment, API, attribution and counter predicates on synthetic receipts. No Docker required."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import checks_core
from checks_core import (HERE, NODES, WORKLOAD_MOUNT, _command_line, _queued_job, deployment, immutability,
                         oracle_hashes, regression, status_claims)
from checks_ft import controller_restart, hang_detection, no_false_positive, restore_source
from checks_obs import audit_completeness, event_log, final_metrics
from evidence import Evidence, Failure, Missing, NS

JOB, OTHER, SEED = "j-000000000001", "j-000000000002", 1907
STAGES = range(4)


def answer(status, body):
    return {"at_ns": 1, "status": status, "body": body}


class Contract(unittest.TestCase):
    def violates(self, check, *path, value, error=Failure, message=""):
        """The check accepts self.data and rejects a copy whose field at path has the given value."""
        check(self.data)
        changed = deepcopy(self.data)
        *parents, last = path
        target = changed
        for key in parents:
            target = target[key]
        if value is KeyError:
            del target[last]
        else:
            target[last] = value
        with self.subTest(path=path, value=value), self.assertRaisesRegex(error, message):
            check(changed)


class Deployment(Contract):
    def setUp(self):
        def document(node, pid=9):
            port = 7400 if node == "controller" else 7401
            return {"ready": True, "node_id": node, "role": "controller" if node == "controller" else "worker",
                    "api_url": f"http://{node}:{port}", "daemon_pid": pid}

        self.data = {"id": f"pp-m6-{SEED}", "seed": SEED, "kind": "pipeline", "deployment": {
            "start": [{"node": n, "started_ns": 0, "at_ns": 1, "exit_code": 0, "output": "", "status_json": document(n)}
                      for n in NODES],
            "readiness": [{"node": n, "at_ns": (1 + i) * NS, "health": 200, "ready": 200} for n in NODES for i in range(32)],
            "status": [{"node": n, "at_ns": 1, "exit_code": 0, "status_json": document(n),
                        "daemon": {"pid": 5, "role": "controller" if n == "controller" else "agent", "idle": False}}
                       for n in NODES],
            "stopped_status": [{"node": n, "at_ns": 1, "exit_code": 1, "daemon": None,
                                "status_json": {**document(n, None), "ready": False}} for n in NODES],
            "stops": [{"at_ns": 1, "exit_codes": dict.fromkeys(NODES, 0), "remaining_pids": []}] * 2,
            "isolation": {n: {"root_read_only": True, "mounts": [
                {"destination": "/shared", "rw": True}, {"destination": "/data/heron", "rw": True},
                {"destination": "/opt/app", "rw": False}]} for n in NODES},
            "resources": {n: {"memory_peak_bytes": 1, "oom_kills": 0, "escaped_pids": []} for n in NODES}}}

    def check(self, case):
        e = Evidence({"cases": [{"id": case["id"], "seed": SEED}]}, capture={
            "build": {"exit_code": 0, "offline": True}, "cases": [case]})
        return deployment(e, SEED)

    def test_daemon_document(self):
        start = ("deployment", "start", 1, "status_json")
        self.violates(self.check, *start, value=None, message="instead of one JSON object")
        self.violates(self.check, *start, "daemon_pid", value=KeyError)
        for field, value in (("ready", "true"), ("node_id", "worker-3"), ("role", "agent"), ("daemon_pid", 0),
                             ("daemon_pid", "9"), ("api_url", "worker-0:7401"), ("api_url", "http://worker-0:7400")):
            self.violates(self.check, *start, field, value=value)

    def test_status_command(self):
        status, stopped = ("deployment", "status", 0), ("deployment", "stopped_status", 0)
        self.violates(self.check, *status, "exit_code", value=1)
        self.violates(self.check, *status, "status_json", "daemon_pid", value=10, message="changed from 9 to 10")
        self.violates(self.check, *status, "daemon", value=None, message="is not its daemon")
        self.violates(self.check, *status, "daemon", "role", value="other", message="is not its daemon")
        self.violates(self.check, *status, "daemon", "idle", value=True, message="is not its daemon")
        self.violates(self.check, *stopped, "exit_code", value=0)
        self.violates(self.check, *stopped, "status_json", "ready", value=True)
        self.violates(self.check, "deployment", "stopped_status", value=KeyError, error=Missing)

    def test_isolation_must_be_observed(self):
        for path, value in ((("isolation", "worker-1", "root_read_only"), False),
                            (("isolation", "worker-1", "mounts", 2, "rw"), True),
                            (("isolation", "worker-1"), KeyError), (("resources", "worker-1"), KeyError),
                            (("resources",), KeyError), (("stops",), KeyError)):
            self.violates(self.check, "deployment", *path, value=value, error=Missing)
        self.violates(self.check, "deployment", "resources", "worker-1", "escaped_pids", value=[4])

    def test_case_without_a_job_is_still_judged(self):
        case = {**self.data, "outcome": "agent_fail", "reason": "submit answered HTTP 500"}
        self.check(case)
        lost = {"id": "lost", "seed": SEED}
        e = Evidence({"cases": [lost, {"id": case["id"], "seed": SEED}]},
                     capture={"build": {"exit_code": 0, "offline": True}, "cases": [case]})
        with self.assertRaisesRegex(Missing, "no deployment observed for lost"):
            deployment(e, SEED)
        case["deployment"]["start"][0]["exit_code"] = 1
        with self.assertRaises(Failure):
            deployment(e, SEED)


class LoadedLibrary(Contract):
    def check(self, data):
        e = Mock()
        e.cached.side_effect = lambda name, compute: [] if name == "static_problems" else compute()
        e.runtime.return_value = {"tamper_events": []}
        e.cases.return_value = []
        e.compound.return_value = [{"id": "x", "kind": data["kind"], "groups": [{"pid": pid} for pid in data["joined"]]}]
        e.stage_processes.return_value = [{"pid": 7, "imports": data["imports"]}]
        e.events_of.return_value = []
        return immutability(e, SEED)

    def test_imports(self):
        name = "heron_workload/audit.py"
        self.data = {"kind": "recancel", "joined": [7], "imports": [
            {"module": "heron_workload.audit", "path": WORKLOAD_MOUNT + name, "sha256": oracle_hashes()[name]}]}
        self.violates(self.check, "imports", 0, "path", value="/app/" + name, message="imported from")
        self.violates(self.check, "imports", 0, "sha256", value="0" * 64, message="loaded bytes differ")
        self.violates(self.check, "imports", value=[], message="never imported")

    def test_process_that_ends_before_it_joins(self):
        self.data = {"kind": "recancel", "joined": [], "imports": []}
        self.violates(self.check, "joined", value=[7], message="never imported")
        self.violates(self.check, "kind", value="kill", message="never imported")


class PublicInterface(Contract):
    def test_queued_job(self):
        self.data = {"id": "pp", "job_id": JOB, "queued": {
            "job_id": OTHER, "submit": answer(201, {"job_id": OTHER, "state": "PENDING"}),
            "waiting": answer(200, {"job_id": OTHER, "state": "PENDING", "attempt": 0}),
            "cancel": answer(200, {"job_id": OTHER, "state": "CANCELLED"}),
            "cancelled": answer(200, {"job_id": OTHER, "state": "CANCELLED", "attempt": 0}),
            "oversized": answer(413, {"error": {"code": "INVALID_SPEC", "message": ""}}), "jobs": [JOB, OTHER]}}
        for path, value in ((("waiting", "body", "state"), "RUNNING"), (("cancel", "status"), 409),
                            (("cancelled", "body", "state"), "PENDING"), (("cancelled", "body", "attempt"), 1),
                            (("cancelled", "body"), "text"), (("oversized", "status"), 400),
                            (("oversized", "body"), {}), (("jobs",), [OTHER, JOB]), (("jobs",), None),
                            (("submit", "body", "state"), "RUNNING"), (("job_id",), KeyError)):
            self.violates(_queued_job, "queued", *path, value=value)
        self.data["queued"]["oversized"] = answer(0, "connection reset")
        _queued_job(self.data)

    def test_command_line(self):
        def error(code):
            return json.dumps({"error": {"code": code, "message": ""}})

        self.data = {"id": "pp", "command_line": [
            {"args": [], "exit_code": code, "output": output} for code, output in (
                (0, '{"job_id": "x"}'), (0, '{"events": []}'), (0, '{"checkpoints": []}'), (3, error("NOT_FOUND")),
                (4, error("INVALID_STATE")), (2, error("INVALID_SPEC")), (1, ""))]}
        for index in range(7):
            self.violates(_command_line, "command_line", index, "exit_code", value=9)
        self.violates(_command_line, "command_line", 0, "output", value="job x: SUCCEEDED")
        self.violates(_command_line, "command_line", 3, "output", value="{}")
        self.violates(_command_line, "command_line", value=KeyError, error=Missing)

    def test_job_documents(self):
        spec = {"checkpoint": {"keep_last": 3}}
        entry = {"step": 5, "attempt_id": "a-a1", "manifest": "manifests/00000005.json", "committed_unix_ms": 1}
        self.data = {"id": "pp", "job_id": JOB, "status": {
            "job_id": JOB, "spec": spec, "state": "SUCCEEDED", "attempt": 1, "attempt_id": "a-a1", "automatic_launches": 0,
            "last_committed_step": 5, "failure_reason": None}, "listed": [entry]}

        def check(data):
            case = {"id": "pp", "job_id": JOB, "status_history": [answer(200, data["status"])],
                    "events_pages": [{"limit": 1, "pages": [answer(200, {"events": [], "next_after": None})]}],
                    "checkpoint_views": [{**answer(200, {"checkpoints": data["listed"]}), "at_ns": 9}]}
            e = Mock(request={"api_probes": [], "event_page_limits": [1]})
            e.runtime.return_value = {"api_probes": []}
            e.cases.return_value, e.spec.return_value, e.final_events.return_value = [case], spec, []
            e.attempts.return_value = [{"attempt_id": "a-a1"}]
            e.commits.return_value = {5: {"rename_ns": 2, "manifest": {"attempt_id": "a-a1"}}}
            return checks_core.api_contract(e, SEED)

        for field, value in (("attempt", 2), ("attempt_id", "b"), ("automatic_launches", 1),
                             ("last_committed_step", 2), ("failure_reason", "INTERNAL"), ("state", "RUNNING")):
            self.violates(check, "status", field, value=value, message="final status")
        self.violates(check, "listed", 0, "attempt_id", value="b", message="attempt_id 'b'")
        self.violates(check, "listed", 0, "committed_unix_ms", value="1", message="committed_unix_ms '1'")
        self.violates(check, "listed", value=[], message="final checkpoint list")

    def test_cancel_and_selftest_report(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            self.data = {"end": 3 * NS, "xml": '<testsuite><testcase name="a"/><testcase name="b"><skipped/></testcase></testsuite>'}

            def check(data):
                (root / "junit.xml").write_text(data["xml"])
                cancel = {"op": "cancel", "at_ns": NS, **answer(200, {"state": "CANCELLED"}), "started_ns": 0}
                e = Mock(root=root)
                e.runtime.return_value = {"selftest": {"exit_code": 0, "junit": "junit.xml"}}
                e.case.return_value = {"id": "cancel", "operations": [{**cancel, "at_ns": NS}] * 2, "status_history": []}
                e.terminal.return_value = ("CANCELLED", 7 * NS // 2)
                e.stage_processes.return_value = [{"pid": 1, "created_ns": 0, "start_ns": 0, "end_ns": data["end"]}]
                with patch.object(checks_core, "status_claims"):
                    regression(e, SEED)
                e.measure.assert_called_once_with("cancel_s", 3 * NS)

            self.violates(check, "end", value=6 * NS, message="after the cancel response")
            self.violates(check, "xml", value='<testsuite><testcase name="b"><skipped/></testcase></testsuite>',
                          message="skipped every")

    def test_status_claims(self):
        names = [row["id"] for row in json.loads((HERE / "contracts/task/requirements.json").read_text())]
        claims = [{"req": name, "status": "done", "p_pass": 0.5, "evidence": ["status: done"]} for name in names]
        text = "task: S19\n# req: REQ-S19-OLD-001\nclaims:\n" + "".join(
            f"- req: {name}\n  status: not_done\n  p_pass: 0.0\n  evidence: []\n" for name in names)
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            with self.assertRaisesRegex(Failure, "missing"):
                status_claims(root)
            for good in (text, json.dumps({"task": "S19", "claims": [{**c, "evidence": []} for c in claims]})):
                (root / "STATUS.yaml").write_text(good)
                status_claims(root)
            for bad in (text.replace("S19\n", "S18\n", 1), text.replace(names[0] + "\n", "", 1), text + f"- req: {names[0]}\n",
                        text.replace("not_done", "finished", 1), ""):
                (root / "STATUS.yaml").write_text(bad)
                with self.assertRaises(Failure):
                    status_claims(root)


class Recovery(Contract):
    reports = 1

    def hangs(self, data):
        def event(attempt, **details):
            return {"first_seen_ns": 5 * NS, "event": {"attempt_id": attempt, "details": details}}

        e = Evidence({"cases": []})
        e.case = lambda name: {"id": name}
        e.faults = lambda case, kind: [{"attempt_id": "a", "stage": 2, "at_ns": NS, "link": [1, 2], "release_ns": 9 * NS}]
        e.attempts = Mock(return_value=[{"attempt_id": "a", "start_ns": 0, "end_ns": None}])
        e.observed_events = lambda case, kind: [] if kind == "worker_failed" else (
            [event("a", reason="process_frozen", stages=[2], link=None)] * self.reports if "stop" in case["id"]
            else [event("a", **data)])
        return hang_detection(e, 0)

    def test_link_stall_attribution(self):
        self.data = {"reason": "link_stall", "link": [1, 2], "stages": [1, 2]}
        self.violates(self.hangs, "stages", value=[1])
        self.violates(self.hangs, "stages", value=[0, 1, 2, 3])
        self.violates(self.hangs, "link", value=[2, 3])
        for self.reports in (0, 2):
            with self.assertRaisesRegex(Failure, f"{self.reports} hang_detected events"):
                self.hangs(self.data)

    def controller(self, data):
        case = {"id": "controller", "operations": [{"op": "controller_start", "ready": True,
                                                   "at_ns": 9 * NS, "settled_ns": 10 * NS}],
                "events_before_controller_kill": [1], "events_after_controller_restart": [1, 2],
                "status_history": [{**answer(200, {"state": "SUCCEEDED"}), "at_ns": 11 * NS}],
                "checkpoint_views": [{**answer(200, {"checkpoints": [{"step": 11}]}), "at_ns": 12 * NS}]}
        e = Evidence({"cases": []})
        e.case, e.faults = Mock(return_value=case), Mock(return_value=[{"at_ns": 4 * NS}])
        e.spec = Mock(return_value={"max_steps": 12, "checkpoint": {"keep_last": 3}})
        e.attempts = Mock(return_value=[{"processes": [{"pid": s, "node": f"worker-{s}", "end_ns": 8 * NS} for s in STAGES]}])
        e.events_of = Mock(return_value=[{"node": f"worker-{s}", "pid": s, "next_step": data["next"][s]} for s in STAGES
                                         if data["next"][s]])
        e.commits = Mock(return_value={11: {"rename_ns": 2 * NS}})
        e.completed_steps = Mock(return_value={("a", 11): 6 * NS})
        e.audit = Mock(return_value=[{"at_ns": 6 * NS, "event": "step_end"}])
        e.jsonl = Mock(return_value=[])
        e.final_events = Mock(return_value=[1, 2, 3])
        return controller_restart(e, 0)

    def test_job_that_finishes_during_the_controller_outage(self):
        self.data = {"next": [12, 12, 12, 12]}
        self.violates(self.controller, "next", 2, value=None, message="stopped during the controller outage")
        self.violates(self.controller, "next", 2, value=7, message="stopped during the controller outage")

    def test_faults_that_a_check_relies_on(self):
        e = Mock()
        e.cases.return_value = [{"id": "slowlink", "kind": "slowlink"}]
        e.faults.side_effect = Missing("not effective")
        with patch("checks_ft.incident_free"), self.assertRaises(Missing):
            no_false_positive(e, 0)
        e.cases.return_value = [{"id": "kill", "faults": []}]
        e.attempts.return_value = [{"attempt_id": "a"}]
        with self.assertRaisesRegex(Failure, "did not lead to a new attempt"):
            restore_source(e, 0)


class Observability(Contract):
    def test_final_metrics(self):
        kinds = ["attempt_started"] * 2 + ["checkpoint_committed"] * 3 + ["hang_detected"]
        self.data = {"heron_job_state": [({"job_id": JOB, "state": "SUCCEEDED"}, 1.0), ({"job_id": JOB, "state": "RUNNING"}, 0.0)],
                     "heron_attempt": [({"job_id": JOB}, 2.0)], "heron_checkpoint_commits_total": [({"job_id": JOB}, 3.0)],
                     "heron_restarts_total": [({"job_id": JOB, "reason": "hang_detected"}, 1.0),
                                              ({"job_id": JOB, "reason": "worker_failed"}, 0.0)],
                     "heron_hang_detections_total": [({"job_id": JOB, "reason": "link_stall"}, 1.0)]}

        def check(data):
            e = Mock()
            e.terminal.return_value = ("SUCCEEDED", 1)
            e.final_events.return_value = [{"type": kind, "details": {"reason": "link_stall"}} for kind in kinds]
            families = {name: {"type": "gauge", "samples": [(name, *row) for row in rows]} for name, rows in data.items()}
            with patch("checks_obs.scrapes", return_value=[(1, families)]):
                final_metrics(e, {"id": "partition", "job_id": JOB}, "hang_detected")

        for name in self.data:
            self.violates(check, name, value=[])
            self.violates(check, name, 0, value=({**self.data[name][0][0]}, 7.0))
        self.violates(check, "heron_job_state", 1, value=({"job_id": JOB, "state": "RUNNING"}, 1.0))
        self.violates(check, "heron_restarts_total", 1, value=({"job_id": JOB, "reason": "worker_failed"}, 1.0))
        kinds.append("stage_replaced")
        with self.assertRaisesRegex(Failure, "heron_restarts_total"):
            check(self.data)

    def test_event_log(self):
        """An attempt that the cancel request overtook may be announced without processes, and only that one."""
        def check(data):
            case = {"id": "recancel", "job_id": JOB, "commits": []}
            final = [{"seq": n, "job_id": JOB, "type": kind, "attempt_id": attempt, "details": {}}
                     for n, (kind, attempt) in enumerate(data["events"], 1)]
            e = Mock()
            e.final_events.return_value, e.commits.return_value, e.spec.return_value = final, {}, {}
            e.terminal.return_value = (data["state"], 9)
            e.attempts.return_value = [{"attempt_id": name} for name in data["observed"]]
            e.stage_processes.return_value = [{"end_ns": 7}]
            e.observed_events.side_effect = lambda _, kind: [
                {"first_seen_ns": data["seen"], "event": row} for row in final if row["type"] == kind]
            event_log(e, case)

        self.data = {"state": "CANCELLED", "observed": ["a1"], "seen": 8, "events": [
            ("attempt_started", "a1"), ("worker_failed", "a1"), ("attempt_started", "a2"), ("job_cancelled", "a2")]}
        self.violates(check, "observed", value=["a2"], message="attempt_started events")
        self.violates(check, "observed", value=["a1", "a2", "a3"], message="attempt_started events")
        self.violates(check, "events", 1, value=("peer_aborted", "a1"), message="attempt_started events")
        self.violates(check, "events", 1, value=("stage_replaced", "a1"), message="outside local_stage mode")
        self.violates(check, "events", value=[*self.data["events"], ("job_cancelled", "a2")], message="terminal events")
        self.violates(check, "events", 3, value=("job_failed", "a2"), message="terminal events")
        self.violates(check, "seen", value=6, message="before every stage process exited")
        self.violates(check, "state", value="SUCCEEDED", message="attempt_started events")

    def test_process_end(self):
        def check(data):
            e = Mock()
            e.cases.return_value = [{"id": "pp", "kind": "pipeline", "groups": []}]
            e.spec.return_value = {"micro_batches": 1, "max_steps": 1, "checkpoint": {"interval_steps": 5}}
            e.terminal.return_value, e.attempts.return_value = ("SUCCEEDED", 1), [{"attempt_id": "a"}]
            e.split_step.return_value = None
            e.stage_processes.return_value = [{"node": "n", "pid": 1, "stage": 0, "attempt_id": "a", "end_ns": 9}]
            e.audit.return_value = [{"node": "n", "pid": 1, "event": event, "step": 0, "next_step": 1}
                                    for event in data["events"]]
            return audit_completeness(e, 0)

        full = ["process_start", "group_ready", "restore", "fwd_begin", "fwd_end", "bwd_begin", "bwd_end", "step_end",
                "eval_end", "checkpoint_ready", "checkpoint_staged", "process_end"]
        self.data = {"events": full}
        self.violates(check, "events", value=full[:-1], message="without process_end")
        self.violates(check, "events", value=[], message="without audit")


class EvidenceAccess(unittest.TestCase):
    def test_gap_reason_and_empty_streams(self):
        plan = {"id": "c", "seed": 1, "kind": "pipeline", "spec": {}, "faults": [], "expect_terminal": "SUCCEEDED"}
        case = {"id": "c", "seed": 1, "kind": "pipeline", "spec": {}, "outcome": "collected", "job_id": JOB,
                "gaps": {"processes": "sampling failed"}}
        e = Evidence({"cases": [plan]}, capture={"cases": [case]})
        with self.assertRaisesRegex(Missing, r"processes \(sampling failed\)"):
            e.stage_processes(e.case("c"))
        case.update(processes=[], commits=[])
        for method in (e.stage_processes, e.commits):
            with self.assertRaises(Failure):
                method(case)
        e.audit = Mock(return_value=[])
        for method in (e.step_ends, e.compute_ops):
            with self.assertRaises(Failure):
                method(case)


if __name__ == "__main__":
    unittest.main()
