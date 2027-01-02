"""Each requirement check accepts a compliant observation and rejects the violation it looks for."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import verify
    from multinode import multinode_trials as trials
finally:
    del sys.path[:2]

S = 10**9
JOB = {"job_id": "j", "name": "n", "state": "RUNNING", "attempt_id": "a", "current_step": 3,
       "created_at_ms": 1, "updated_at_ms": 1, "error": None}


def failed_command(exit_code, code, *, retryable=False, stdout=""):
    error = {"code": code, "message": "m", "retryable": retryable}
    return {"exit_code": exit_code, "stdout": stdout, "stderr": json.dumps({"error": error})}


def event(seq, kind, attempt="b", **details):
    return {"seq": seq, "type": kind, "attempt_id": attempt, "details": details}


class CheckCase(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.capture = {"deployment": {"build_exit_code": 0}, "cases": [], "probe_errors": []}
        self.evidence = verify.Evidence(self.root, HERE / "grading/contracts", self.root, self.capture)

    def rejects(self, check, *args, message=""):
        with self.assertRaisesRegex(verify.Failure, message):
            check(*args)


class CommandTests(CheckCase):
    def test_error_objects(self):
        check = lambda row: self.evidence.error(row, 4, "INVALID_STATE", "op")
        check(failed_command(4, "INVALID_STATE"))
        for row in (failed_command(1, "INVALID_STATE"), failed_command(4, "INTERNAL"),
                    failed_command(4, "INVALID_STATE", retryable=True), failed_command(4, "INVALID_STATE", stdout="x"),
                    {"exit_code": 4, "stdout": "", "stderr": "[]"}):
            with self.subTest(row=row):
                self.rejects(check, row)
        self.evidence.error(failed_command(5, "UNAVAILABLE", retryable=True), 5, "UNAVAILABLE", "op")
        self.rejects(self.evidence.error, failed_command(5, "UNAVAILABLE"), 5, "UNAVAILABLE", "op")

    def test_protocol_probes(self):
        self.capture.update(
            protocol_probes=[{**failed_command(row["exit_code"], row["code"]), "id": row["id"], "request": row}
                             for row in verify.protocol_probes()],
            http_mutation_probes=[{"method": name, "status": 405} for name in ("POST", "PUT", "DELETE")],
            http_error_probes=[{"request": {"path": "/x", "status": 404, "code": "NOT_FOUND"}, "status": 404,
                                "body": json.loads(failed_command(3, "NOT_FOUND")["stderr"])}],
            unavailable_probe=failed_command(5, "UNAVAILABLE", retryable=True))
        verify.check_cli(self.evidence)
        for key, value in (("unavailable_probe", failed_command(1, "INTERNAL")),
                           ("http_error_probes", [{**self.capture["http_error_probes"][0], "status": 200}])):
            with self.subTest(key=key), patch.dict(self.capture, {key: value}):
                self.rejects(verify.check_cli, self.evidence)

    def test_read_bodies_match_the_interface_cards(self):
        log = {"offset": 1, "attempt_id": "a", "rank": 0, "stream": "stdout", "text": "x"}
        metric = {"step": 0, "attempt_id": "a", "loss_global": 1.0, "loss_rank": 1.0, "lr": .1}
        commit = {"step": 9, "attempt_id": "a", "path": "/shared/ckpt/j/9", "manifest_sha256": "0" * 64,
                  "committed_at_ms": 1}
        for command, body, broken in (
                ("status", JOB, {**JOB, "extra": 1}),
                ("logs", {"items": [log], "next_offset": None}, {"items": [{**log, "extra": 1}], "next_offset": None}),
                ("metrics", {"items": [metric], "next_step": None}, {"items": [metric]}),
                ("metrics", {"items": [], "next_step": None}, {"items": [{"step": 0}], "next_step": None}),
                ("checkpoints", {"items": [commit]}, {"items": [{**commit, "manifest_sha256": "x"}]})):
            with self.subTest(command=command):
                verify.check_read_body(self.evidence, command, body)
                self.rejects(verify.check_read_body, self.evidence, command, broken)


class OperationTests(CheckCase):
    def setUp(self):
        super().setUp()
        done = {"exit_code": 0, "stderr": "", "request_ns": 5, "end_ns": 6, "settled_ns": 7, "live_worker_pids": [], "job": "j"}
        cancelled = {**done, "stdout": json.dumps({**JOB, "state": "CANCELLED"}), "observed_state": "CANCELLED"}
        rejected = {**done, **failed_command(4, "INVALID_STATE")}
        second = {**JOB, "job_id": "k", "name": "n-queued", "state": "PENDING", "attempt_id": None}
        self.rows = [
            {"op": "cancel_pending", **cancelled, "job": "k", "stdout": json.dumps({**second, "state": "CANCELLED"}),
             "queued_submit": {"at_ns": 1, "end_ns": 2, "stdout": '{"job_id": "k", "state": "PENDING"}'}, "primary_status": {"value": JOB},
             "queued_status": {"value": second, "live_worker_pids": []}},
            {"op": "cancel_running", **cancelled}, {"op": "cancel_again", **cancelled},
            {"op": "resume_cancelled", **done, "stdout": json.dumps(JOB), "source_step": 9},
            {"op": "resume_running_rejected", **rejected},
            {"op": "cancel_blocked", **cancelled, "request_ns": 25, "end_ns": 26, "settled_ns": 27},
            {"op": "resume_blocked", **done, "request_ns": 26, "end_ns": 27, "settled_ns": 28, "stdout": json.dumps(JOB), "source_step": 19},
            {"op": "resume_succeeded_rejected", **rejected}, {"op": "cancel_succeeded_rejected", **rejected}]
        commits = [{"step": step, "durable_ns": at_ns, "interrupted": False, "removed_ns": None}
                   for step, at_ns in ((9, 1), (19, 20))]
        self.case = verify.Case(
            id="operations-17", job_id="j", config={"name": "n"}, operations=self.rows, commits=commits, attempts=[],
            stray_attempts=[], overlapping_worker_intervals=[],
            status_history=[{"at_ns": 1, "value": JOB}, {"at_ns": 27, "value": {**JOB, "state": "SUCCEEDED"}}])

    def check(self, **changes):
        """Judge the actions with changed fields of some of them, or without those that are None."""
        rows = [{**row, **changes.get(row["op"], {})} for row in self.rows if changes.get(row["op"], {}) is not None]
        with patch.dict(self.case, operations=rows):
            verify.operations(self.evidence, self.case)

    def test_every_planned_action_is_judged(self):
        self.check()
        resumed = json.dumps({**JOB, "state": "CANCELLED"})
        for op, changes in (("cancel_succeeded_rejected", {"exit_code": 0}), ("resume_cancelled", {"stdout": resumed}),
                            ("cancel_running", {"stdout": '{"job_id": "j", "state": "CANCELLED"}'}),
                            ("resume_blocked", {"source_step": 9}), ("cancel_blocked", {"end_ns": 31 * S}),
                            ("resume_blocked", {"end_ns": 31 * S}),
                            ("cancel_blocked", {"live_worker_pids": [7]})):
            with self.subTest(op=op, changes=changes):
                self.rejects(lambda: self.check(**{op: changes}))
        with self.assertRaisesRegex(verify.MissingEvidence, "cancel_succeeded_rejected"):
            self.check(cancel_succeeded_rejected=None)

    def test_command_clocks_exclude_the_status_round_trip(self):
        queued = {**self.rows[0]["queued_submit"], "at_ns": 0, "end_ns": 60 * S}
        self.check(cancel_pending={"queued_submit": queued},
                   cancel_running={"end_ns": 29 * S, "settled_ns": 31 * S})
        self.rejects(lambda: self.check(cancel_pending={"queued_submit": {**queued, "end_ns": 60 * S + 1}}))

    def test_the_second_job_waits_without_a_rank(self):
        row = self.rows[0]
        running = {"value": {**row["queued_status"]["value"], "state": "RUNNING"}, "live_worker_pids": []}
        started = {**row["queued_status"], "live_worker_pids": [7]}
        for changes in ({"queued_status": running}, {"queued_status": started},
                        {"queued_submit": {"at_ns": 1, "end_ns": 2, "stdout": '{"job_id": "k", "state": "RUNNING"}'}}, {"exit_code": 1},
                        {"primary_status": {"value": {**JOB, "state": "CANCELLED"}}}):
            with self.subTest(changes=changes):
                self.rejects(lambda: self.check(cancel_pending=changes))
        with patch.dict(self.case, stray_attempts=[{"pid": 1}]):
            self.rejects(self.check, message="a rank was started")

    def test_a_job_that_had_failed_cannot_be_cancelled(self):
        self.case["status_history"].insert(1, {"at_ns": 24, "value": {**JOB, "state": "FAILED"}})
        self.rejects(self.check)
        self.check(cancel_blocked=failed_command(4, "INVALID_STATE"))


class DeliverableTests(CheckCase):
    def test_plan_and_status(self):
        requirements = json.loads((HERE / "grading/contracts/task/requirements.json").read_text())
        claims = [{"req": row["id"], "status": "done", "p_pass": .5, "evidence": []} for row in requirements]

        def write(changed, task="F3-D3"):
            (self.root / "STATUS.yaml").write_text(json.dumps({"task": task, "claims": changed}))

        write(claims)
        self.rejects(verify.check_deliverables, self.evidence, message="PLAN.yaml is missing")
        (self.root / "PLAN.yaml").write_text("steps: []\n")
        verify.check_deliverables(self.evidence)
        for changed in (claims[1:], claims + claims[:1], [{**claims[0], "status": "finished"}, *claims[1:]],
                        [{**claims[0], "p_pass": 2}, *claims[1:]], [{**claims[0], "status": "blocked"}, *claims[1:]],
                        [{**claims[0], "evidence": "x"}, *claims[1:]]):
            with self.subTest(claim=changed[0]):
                write(changed)
                self.rejects(verify.check_deliverables, self.evidence)
        (self.root / "STATUS.yaml").write_text("a: [")
        self.rejects(verify.check_deliverables, self.evidence, message="not valid YAML")

    def test_deployment_failure_and_selftest(self):
        with patch.object(verify, "check_deliverables"):
            self.capture["deployment"]["failure"] = "worker-0 status exited 1"
            self.rejects(verify.check_deploy, self.evidence, message="status exited 1")
            self.capture["deployment"] = {"build_exit_code": 0, "selftest": {"exit_code": 2, "stderr": "broken"}}
            self.rejects(verify.check_deploy, self.evidence, message="selftest.sh exited 2")
            self.capture["deployment"]["selftest"]["exit_code"] = 0
            with self.assertRaisesRegex(verify.MissingEvidence, "readiness"):
                verify.check_deploy(self.evidence)

    def test_storage_limits(self):
        names = ("controller", "worker-0", "worker-1", "worker-2", "worker-3")
        healthy = {"pids": [1], "health_status": 200, "ready_status": 200, "health_body": {"ok": True},
                   "ready_body": {"ok": True}}
        resource = {"memory_peak_bytes": 1, "memory_oom_kills": 0, "cpu_max_quota": 1, "cpu_max_period": 1,
                    "data_peak_bytes": 4 * 1024**3, "tmp_peak_bytes": 1024**3}
        deployment = {
            "build_exit_code": 0, "selftest": {"exit_code": 0, "stderr": ""}, "escaped_pids": [], "writes": ["/data/x"],
            "readiness": [{**healthy, "at_ns": at * S, "node_probes": dict.fromkeys(names, healthy)} for at in range(31)],
            "resources": {name: dict(resource) for name in names}, "shared_peak_bytes": 2 * 1024**3,
            "stops": [{"exit_code": 0, "remaining_pids": []}] * 2}

        def check(change=lambda row: None):
            self.capture["deployment"] = deepcopy(deployment)
            change(self.capture["deployment"])
            verify.check_deploy(self.evidence)

        with patch.object(verify, "check_deliverables"):
            check()
            self.rejects(check, lambda row: row["resources"]["worker-2"].update(data_peak_bytes=4 * 1024**3 + 1),
                         message="node storage budget")
            self.rejects(check, lambda row: row.update(shared_peak_bytes=2 * 1024**3 + 1), message="shared volume budget")
            for change in (lambda row: row.pop("shared_peak_bytes"), lambda row: row.pop("resources"),
                           lambda row: row.update(resource_errors=["worker-2: gone"])):
                with self.assertRaises(verify.MissingEvidence):
                    check(change)


class RecordTests(CheckCase):
    def test_public_checkpoint_records_name_the_stored_manifest(self):
        (self.root / "9").mkdir()
        (self.root / "9/manifest.json").write_text("{}")
        digest = verify.sha256(self.root / "9/manifest.json")
        item = {"step": 9, "attempt_id": "b", "path": "/shared/ckpt/j/9", "manifest_sha256": digest}
        commit = {"step": 9, "attempt_id": "b", "sut_path": item["path"], "snapshot": "9", "publish_ns": 1,
                  "interrupted": False, "removed_ns": None, "first_listed_ns": None}
        case = {"id": "a", "commits": [commit], "restore_reads": [],
                "read_pairs": [{"command": "checkpoints", "http_body": {"items": [item]}}],
                "events": [event(3, "checkpoint_committed", step=9, manifest_sha256=digest)]}
        verify.checkpoint_records(self.evidence, case)
        for key in ("path", "manifest_sha256"):
            changed = deepcopy(case)
            changed["read_pairs"][0]["http_body"]["items"][0][key] = "other"
            self.rejects(verify.checkpoint_records, self.evidence, changed, message="listed path")
        silent = {**case, "events": []}
        self.rejects(verify.checkpoint_records, self.evidence, silent, message="event of step 9")
        # A publication that a kill interrupted may be removed. Nothing refers to it then.
        silent.update(commits=[{**commit, "interrupted": True, "removed_ns": 5}],
                      read_pairs=[{"command": "checkpoints", "http_body": {"items": []}}])
        verify.checkpoint_records(self.evidence, silent)
        silent["restore_reads"] = [{"step": 9, "open_ns": 3}]
        self.rejects(verify.checkpoint_records, self.evidence, silent, message="event of step 9")

    def test_corruption_events_precede_the_fallback(self):
        corrupt = event(1, "checkpoint_corrupt", step=19, reason="CHECKSUM_MISMATCH", path="/shared/ckpt/j/19")
        fallback = event(2, "recovery", from_step=9, next_step=10)
        verify.corruption_events([corrupt, fallback], [19], fallback["seq"])
        for rows in ([fallback], [corrupt], [{**corrupt, "seq": 3}, fallback],
                     [event(1, "checkpoint_corrupt", step=19, reason="CHECKSUM_MISMATCH"), fallback]):
            with self.subTest(rows=rows):
                self.rejects(verify.corruption_events, rows, [19], fallback["seq"])

    def test_job_directory_holds_nothing_else(self):
        def case(kind, *names):
            left = {"observed_ns": 11 * S, "last_commit_ns": S, "actual_steps": [9], "listed_steps": [9],
                    "orphan_paths": [], "entries": names}
            config = {"checkpoint": {"keep_last": 3}}
            return {"kind": kind, "commits": [{"step": 9}], "config": config, "retention": left}

        verify.check_retention(case("single", "9", "final.safetensors"))
        verify.check_retention(case("corruption", "9", ".quarantine"))
        self.rejects(verify.check_retention, case("single", "9", "registry.json"), message="other files")
        early = case("single", "9")
        early["retention"]["observed_ns"] = 10 * S
        with self.assertRaisesRegex(verify.MissingEvidence, "too early"):
            verify.check_retention(early)

    def test_failed_gang_event_names_the_code(self):
        plan = next(row for row in verify.cases() if row["id"] == "gang-absent-17")
        (self.root / "audit.jsonl").write_text("")
        status = lambda state, at_ns: {"at_ns": at_ns, "live_worker_pids": [],
                                       "value": {"state": state, "error": {"code": "RENDEZVOUS_TIMEOUT"}}}
        case = {"id": plan["id"], "config": plan["job"], "status_history": [status("RUNNING", 0), status("FAILED", 59 * S)],
                "live_workers_after_75s": [], "commits": [], "metrics": [], "error_code": "RENDEZVOUS_TIMEOUT",
                "audit_path": "audit.jsonl", "events": [event(2, "failed", code="RENDEZVOUS_TIMEOUT")],
                "faults": [{"kind": "hold_slot", "slot": 3, "mode": "absent", "trace_ref": "t", "running_ns": 0,
                            "release_ns": 75 * S}]}
        verify.gang(self.evidence, case)
        with patch.dict(case, events=[event(2, "failed")]):
            self.rejects(verify.gang, self.evidence, case, message="failed event")

    def test_immutable_sources_need_an_observed_job(self):
        manifest = json.loads((HERE / "grading/contracts/task/immutable.json").read_text())["files"]
        self.capture["tamper_events"] = []
        with patch.object(verify, "sha256", side_effect=lambda path: manifest[path.relative_to(self.root).as_posix()]):
            for name in manifest:
                (self.root / name).parent.mkdir(parents=True, exist_ok=True)
                (self.root / name).touch()
            with self.assertRaisesRegex(verify.MissingEvidence, "no job ran"):
                verify.check_immutable(self.evidence)
            self.capture["cases"] = [{"outcome": "collected"}]
            verify.check_immutable(self.evidence)
            self.capture["tamper_events"] = [{"pid": 1}]
            self.rejects(verify.check_immutable, self.evidence, message="tampering")


class TrialTests(CheckCase):
    """World size 2, the cut comes at step 11 and the newest checkpoint is that of step 9."""

    def rows(self, attempt, source, first, completed_ns):
        return [{"at_ns": when + rank, "record": {
            "event": kind, "attempt_id": attempt, "rank": rank, "step": first, "resumed_from_step": source,
            "loss_hex": f"{first}{rank}", "loss_global_hex": "g", "lr_hex": "l", "sample_digest": "s"}}
            for kind, when in (("step_begin", completed_ns - S), ("step_end", completed_ns)) for rank in (0, 1)]

    @staticmethod
    def views(events, when):
        def poll(index, at_ns):
            return {"history": index, "request_ns": at_ns - 1, "at_ns": at_ns,
                    "clock": {"wall_ns": at_ns, "mono_ns": at_ns, "uncertainty_ns": 0}}
        return {"histories": [[], deepcopy(events)], "polls": [poll(0, S), poll(1, when)], "last_error": None}

    def setUp(self):
        super().setUp()
        config = {"seed": 17, "max_steps": 41, "world_size": 2, "checkpoint": {"interval_steps": 10}}
        expected = lambda step, rank: {"loss_hex": f"{step}{rank}", "loss_global_hex": "g", "lr_hex": "l", "sample_digest": "s"}
        self.evidence.references[17, 41, 2] = {"steps": [{"ranks": [expected(step, 0), expected(step, 1)]}
                                                         for step in range(41)]}
        self.partition = {
            "fault": {"at_ns": 100 * S, "observed_trigger_step": 11, "attempt_id": "a"},
            "old_workers": [{"end_ns": 110 * S}, {"end_ns": 111 * S}],
            "attempts": [{"attempt_id": "b", "start_ns": 111 * S + rank} for rank in (0, 1)],
            "rows": self.rows("b", 9, 10, 130 * S),
            "events": [event(3, "restart", "a", reason="worker_unavailable", previous_attempt_id="a"),
                       event(4, "recovery", "b", from_step=9, next_step=10)]}
        self.reset = {
            "mutations": [{"step": 9}], "resume": {"exit_code": 0, "at_ns": 199 * S},
            "attempts": [{"attempt_id": "c", "start_ns": 200 * S + rank} for rank in (0, 1)],
            "rows": self.rows("c", None, 0, 210 * S),
            "events": [event(5, "checkpoint_corrupt", "c", step=9, reason="CHECKSUM_MISMATCH", path="p"),
                       event(6, "recovery", "c", from_step=None, next_step=0)]}
        for trial, at in ((self.partition, 120), (self.reset, 205)):
            trial["events"][-1].update(job_id="j", timestamp_ms=at * 1000)
            trial["recovery_event_views"] = self.views(trial["events"], at * S)
        self.capture["recovery_trials"] = {"config": config, "job_id": "j", "partition": self.partition, "reset": self.reset}

    def test_partition(self):
        check = lambda: verify.check_partition_trial(self.evidence)
        check()
        late = [{**row, "start_ns": row["start_ns"] + 20 * S} for row in self.partition["attempts"]]
        wrong_loss = self.rows("b", 9, 10, 130 * S)
        wrong_loss[-1]["record"]["loss_hex"] = "other"
        for message, changes in (("no new cohort", {"attempts": []}), ("limit 30s", {"attempts": late}),
                                 ("outlived", {"old_workers": [{"end_ns": 113 * S}]}),
                                 ("outlived", {"old_workers": [{}]}),
                                 ("every rank", {"rows": self.partition["rows"][:1]}),
                                 ("limit 90s", {"rows": self.rows("b", 9, 10, 191 * S)}),
                                 ("resumed from None", {"rows": self.rows("b", None, 0, 130 * S)}),
                                 ("bitwise", {"rows": wrong_loss}), ("restart event", {"events": []}),
                                 ("no recovery event", {"events": self.partition["events"][:1]})):
            with self.subTest(message=message), patch.dict(self.partition, changes):
                self.rejects(check, message=message)

    def test_reset(self):
        check = lambda: verify.check_reset_trial(self.evidence)
        check()
        for message, changes in (("rejected", {"resume": {"exit_code": 4}}),
                                 ("resumed from 9", {"rows": self.rows("c", 9, 10, 210 * S)}),
                                 ("no recovery event", {"events": self.reset["events"][:1]}),
                                 ("checkpoint_corrupt", {"events": self.reset["events"][1:],
                                                         "recovery_event_views": self.views(self.reset["events"][1:], 205 * S)})):
            with self.subTest(message=message), patch.dict(self.reset, changes):
                self.rejects(check, message=message)

    def test_missing_trial_names_its_reason(self):
        self.capture["recovery_trials"] = {}
        self.capture["probe_errors"] = [{"id": "recovery", "error": "TimeoutError: no step 11"}]
        with self.assertRaisesRegex(verify.MissingEvidence, "no step 11"):
            verify.check_reset_trial(self.evidence)


class TrialDriverTests(unittest.TestCase):
    def test_every_committed_checkpoint_is_changed_before_the_resume(self):
        config = {"world_size": 1}
        audit = SimpleNamespace(lock=threading.Lock(), rows=[], attempts={})
        cut = Mock(failure=None, results=[{"at_ns": trials.time.monotonic_ns(), "attempt_id": "a"}])

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("9", "19", ".staging-29-a"):
                (root / "ckpt/j" / name).mkdir(parents=True)
                (root / "ckpt/j" / name / "optim.safetensors").write_bytes(b"abc")
            calls = []

            def command(*argv, timeout=60):
                calls.append(argv[1])
                if argv[1] == "resume":
                    self.assertEqual((root / "ckpt/j/9/optim.safetensors").read_bytes(), b"acc")
                return {"at_ns": 1, "end_ns": 2, "exit_code": 0, "stdout": '{"job_id": "j"}', "stderr": ""}

            observed = {}
            with patch.object(trials, "Partition", return_value=cut), patch.object(trials, "stage_input"), \
                    patch.object(trials, "wait_restored"), patch.object(trials, "http_all", return_value=[]), \
                    patch.object(trials, "RecoveryEvents"):
                trials.recovery_trials({"controller": SimpleNamespace(command=command)}, audit,
                                       SimpleNamespace(data=root), None, "http://c", root,
                                       {"job": config, "fault": {}, "trigger_seconds": 1}, observed)
            self.assertEqual((root / "ckpt/j/.staging-29-a/optim.safetensors").read_bytes(), b"abc")
        self.assertEqual(calls, ["submit", "cancel", "resume", "cancel"])
        self.assertEqual([row["step"] for row in observed["reset"]["mutations"]], [9, 19])


if __name__ == "__main__":
    unittest.main()
