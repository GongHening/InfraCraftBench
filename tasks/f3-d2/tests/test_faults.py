"""Corruption, disk-full and protocol predicates on synthetic captures, and what the driver and the adapter
do with an unusable answer or a failed stage. Kills and power losses: test_recovery.py."""
from contextlib import redirect_stderr, redirect_stdout
import hashlib
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import yaml

from test_admission import GRADING, driver, evidence, job, observations, reply, verify
from test_snapshot_capture import observer

HERE = Path(__file__).resolve().parent
loader = SourceFileLoader("f3d2_run", str(HERE / "driver.py"))
adapter = module_from_spec(spec_from_loader("f3d2_run", loader))
loader.exec_module(adapter)
SECOND = 1_000_000_000


def event(seq, kind, **details):
    return dict(job_id="one", seq=seq, timestamp_ms=seq, attempt_id="a", type=kind, details=details)


def commit(step, at, **fields):
    return dict(step=step, attempt_id="a", sut_path=f"/data/ckpt/one/{step}", publish_ns=at, durable_ns=at, **fields)


def recovery(source, started, reason="worker_killed", attempt="b", fault=0):
    return dict(fault=fault, started_ns=started, source_step=source, first_step=0 if source is None else source + 1,
                reason=reason, manual_commands=[], attempt_id=attempt)


def finished(e, case, **fields):
    case.update(status_history=observations("RUNNING", "SUCCEEDED"), **fields)
    e.audit = lambda case: [dict(at_ns=10**15, record=dict(event="eval_end"))]
    e.audit_timed = lambda case: True


class Predicates(unittest.TestCase):
    def fails(self, check, e, message):
        with self.assertRaisesRegex(verify.Failure, message):
            check(e)

    def test_corruption_of_the_only_and_of_the_newest_checkpoints(self):
        e, case = evidence("corruption")
        with tempfile.TemporaryDirectory() as tmp:
            e.root, mutations = Path(tmp), []
            for step, name, at in ((9, "manifest.json", 15), (29, "optim.safetensors", 45), (19, "optim.safetensors", 45)):
                (e.root / str(step)).mkdir()
                (e.root / str(step) / name).write_bytes(b"flipped")
                mutations.append(dict(step=step, file=name, at_ns=at * SECOND, before_sha256="x",
                                      after_sha256=hashlib.sha256(b"flipped").hexdigest(), after_snapshot=str(step)))
            finished(e, case, mutations=mutations, restore_reads=[],
                     commits=[commit(step, at * SECOND) for step, at in ((9, 10), (9, 20), (19, 30), (29, 40))],
                     recoveries=[recovery(None, 16 * SECOND), recovery(9, 46 * SECOND, attempt="c", fault=1)],
                     events=[event(0, "checkpoint_corrupt", step=9, reason="CHECKSUM_MISMATCH"),
                             event(1, "recovery", from_step=None, next_step=0),
                             event(2, "checkpoint_corrupt", step=29, reason="CHECKSUM_MISMATCH"),
                             event(3, "checkpoint_corrupt", step=19, reason="CHECKSUM_MISMATCH"),
                             event(4, "recovery", from_step=9, next_step=10)])
            for i, row in enumerate(case["events"]):
                row["attempt_id"] = "b" if i < 2 else "c"
            verify.check_corruption(e)
            case["events"][:0] = [event(0, "recovery", from_step=None, next_step=0),
                                  event(1, "checkpoint_committed", step=9)]
            case["events"].insert(4, event(4, "checkpoint_committed", step=9))
            for i, row in enumerate(case["events"]):
                row["seq"] = i
            verify.check_corruption(e)
            case["events"][0]["attempt_id"] = case["events"][3]["attempt_id"] = None
            verify.check_corruption(e)
            case["events"][3]["attempt_id"] = "a"
            self.fails(verify.check_corruption, e, "decision not recorded")
            case["events"][3]["attempt_id"] = "b"
            case["events"].pop(4)
            del case["events"][:2]
            for i, row in enumerate(case["events"]):
                row["seq"] = i
            decision = case["events"].pop(1)
            self.fails(verify.check_corruption, e, "decision not recorded")
            case["events"].insert(1, decision)
            case["events"][3]["seq"] = 5
            self.fails(verify.check_corruption, e, "after the fallback")
            case["events"][3]["seq"] = 3
            case["recoveries"][0].update(source_step=9, first_step=10)
            self.fails(verify.check_corruption, e, "wrong corruption fallback")

    def test_failed_retry_is_repeated(self):
        e, case = evidence("enospc_retry")
        rows, releases, retries, commits, events = [], [], [], [], []
        for step, failures, release in ((19, (0,), 5), (39, (200, 261), 275)):
            for at in failures:
                rows.append(dict(op="write_error", errno="ENOSPC", logical_path=f"/data/ckpt/one/{step}/model.safetensors",
                                 at_ns=at * SECOND, snapshot_digest="a" * 64))
                events.append(event(len(events), "checkpoint_failed", step=step, code="NO_SPACE", policy="retry"))
            releases.append(dict(step=step, at_ns=release * SECOND))
            retries.append(dict(step=step, at_ns=(failures[-1] + 61) * SECOND, snapshot_digest="a" * 64))
            commits.append(commit(step, (failures[-1] + 62) * SECOND))
        finished(e, case, fs_events=rows, space_released_ns=releases, checkpoint_retries=retries, commits=commits,
                 events=events, preserved_commits=[dict(before_sha256="b", after_sha256="b")])
        verify.check_enospc_retry(e)
        rows[2]["at_ns"] -= 20 * SECOND
        self.fails(verify.check_enospc_retry, e, "backoff")
        rows[2]["at_ns"] += 20 * SECOND
        lost = events.pop()
        self.fails(verify.check_enospc_retry, e, "checkpoint failure event")
        events.append(lost)
        del rows[2]
        retries[1]["at_ns"] = 261 * SECOND
        self.fails(verify.check_enospc_retry, e, "not repeated")

    def test_deliverables_and_selftest(self):
        with tempfile.TemporaryDirectory() as tmp:
            e, _ = evidence()
            e.submission = Path(tmp)
            sample = [dict(at_ns=i * SECOND, pids=[1], health_status=200, ready_status=200, health_body={"ok": True},
                           ready_body={"ok": True}) for i in range(32)]
            deployment = dict(
                build_exit_code=0, readiness=sample, escaped_pids=[], writes=["/data/x"], unobserved_nodes=[],
                resources=dict(memory_peak_bytes=1, memory_oom_kills=0, cpu_max_quota=2, cpu_max_period=1,
                               data_peak_bytes=1, tmp_peak_bytes=1),
                stops=[dict(exit_code=0, remaining_pids=[])] * 2, selftest=dict(exit_code=0, stderr=""))
            e.capture["deployment"] = deployment
            for name in ("PLAN.yaml", "STATUS.yaml"):
                shutil.copy(HERE.parent / "solution/app" / name, tmp)
            verify.check_deploy(e)
            for exit_code in (1, None):
                deployment["selftest"]["exit_code"] = exit_code
                self.fails(verify.check_deploy, e, "selftest.sh exited")
            deployment["selftest"]["exit_code"] = 0
            deployment["unobserved_nodes"] = ["single-17"]
            with self.assertRaisesRegex(verify.MissingEvidence, "single-17"):
                verify.check_deploy(e)
            status = yaml.safe_load((Path(tmp) / "STATUS.yaml").read_text())
            for claims in (status["claims"][1:], [dict(row, p_pass=2) for row in status["claims"]]):
                (Path(tmp) / "STATUS.yaml").write_text(yaml.safe_dump(dict(status, claims=claims)))
                self.fails(verify.check_deploy, e, "STATUS.yaml")
            (Path(tmp) / "PLAN.yaml").unlink()
            self.fails(verify.check_deploy, e, "PLAN.yaml is missing")

    def cli_capture(self, tmp):
        e, case = evidence()
        e.root = Path(tmp)
        def error(code):
            return {"error": {"code": code, "message": "text", "retryable": False}}
        e.capture.update(
            protocol_probes=[dict(id=p["id"], request=p, exit_code=p["exit_code"], stdout="", stderr=json.dumps(error(p["code"])))
                             for p in verify.protocol_probes()],
            http_mutation_probes=[dict(method=m, status=405) for m in ("POST", "PUT", "DELETE")],
            http_error_probes=[dict(p, status=p["http_status"], body=error(p["code"])) for p in verify.http_error_probes()])
        (e.root / "9").mkdir()
        (e.root / "9/manifest.json").write_text("{}")
        item = dict(step=9, attempt_id="a", path="/data/ckpt/one/9", committed_at_ms=1,
                    manifest_sha256=hashlib.sha256(b"{}").hexdigest())
        bodies = {"status": job("SUCCEEDED"), "checkpoints": {"items": [item]}, "logs": {"items": [], "next_offset": None},
                  "metrics": {"items": [], "next_step": None}, "events": {"items": [], "next_seq": None}}
        finished(e, case, commits=[commit(9, 1, snapshot="9")], metrics=[], events=[], logs=[],
                 read_pairs=[dict(command=name, exit_code=0, stdout=json.dumps(body), http_status=200, http_body=body)
                             for name, body in bodies.items()],
                 **{name + "_pages": [dict(request_cursor=start, body=bodies[name])]
                    for name, start in (("metrics", 0), ("events", -1), ("logs", -1))})
        return e, case, item

    def test_error_objects_and_checkpoint_list(self):
        with tempfile.TemporaryDirectory() as tmp:
            e, case, item = self.cli_capture(tmp)
            verify.check_cli(e)
            probe = e.capture["protocol_probes"][-1]
            self.assertEqual(probe["id"], "unknown-flag")
            for field, value, message in (("stdout", "{}", "wrote to stdout"), ("exit_code", 0, "CLI error mismatch"),
                                          ("stderr", '{"error":{"code":"INVALID_ARGUMENT"}}', "invalid error object")):
                kept, probe[field] = probe[field], value
                self.fails(verify.check_cli, e, message)
                probe[field] = kept
            e.capture["http_error_probes"][0]["status"] = 200
            self.fails(verify.check_cli, e, "HTTP error status")
            e.capture["http_error_probes"][0]["status"] = 404
            pair = next(row for row in case["read_pairs"] if row["command"] == "checkpoints")
            for change, message in ((dict(path="/data/other/9"), "names no committed"),
                                    (dict(manifest_sha256="0" * 64), "another manifest"), (dict(step="9"), "invalid Checkpoint")):
                pair["http_body"] = {"items": [dict(item, **change)]}
                pair["stdout"] = json.dumps(pair["http_body"])
                self.fails(verify.check_cli, e, message)

    def test_unusable_answer_fails_only_its_readers(self):
        with tempfile.TemporaryDirectory() as tmp:
            e, case, _ = self.cli_capture(tmp)
            case["unusable_answers"] = {"prometheus": "not text"}
            verify.check_cli(e)
            case["unusable_answers"]["events"] = "GET events did not answer the documented page"
            self.fails(verify.check_cli, e, "documented page")

    def test_metric_rows_follow_the_schema(self):
        e, case = evidence()
        ends = [dict(at_ns=i, record=dict(event="step_end", step=min(i, 1), attempt_id="a", loss_hex="0000803f",
                                          lr_hex="000000000000f03f")) for i in range(3)]
        rows = [dict(step=i, attempt_id="a", loss_global=1.0, loss_rank=1.0, lr=1.0) for i in range(2)]
        case["config"] = e.expected[case["id"]]["job"] = dict(case["config"], max_steps=2)
        finished(e, case, metrics=rows, metrics_after_runner_restart=rows)
        e.audit = lambda case: ends
        verify.check_metrics(e)
        rows[1]["note"] = 1
        self.fails(verify.check_metrics, e, "invalid Metric object")
        del rows[1]["note"], ends[2]
        with self.assertRaisesRegex(verify.MissingEvidence, "recomputed"):
            verify.check_metrics(e)

    def test_events_name_commits_attempts_and_resumes(self):
        with tempfile.TemporaryDirectory() as tmp:
            e, case = evidence()
            e.root = Path(tmp)
            (e.root / "9").mkdir()
            (e.root / "9/manifest.json").write_text("{}")
            events = [event(0, "submitted"), event(1, "running"),
                      event(2, "checkpoint_failed", step=9, code="NO_SPACE", policy="retry"),
                      event(3, "checkpoint_committed", step=9, manifest_sha256=hashlib.sha256(b"{}").hexdigest())]
            for reason, previous in (("worker_killed", "a"), ("runner_killed", "b")):
                events += [event(len(events), "restart", reason=reason, previous_attempt_id=previous),
                           event(len(events) + 1, "recovery", from_step=9, next_step=10)]
            events += [event(len(events) + i, kind) for i, kind in enumerate(("failed", "cancelled", "resumed", "succeeded"))]
            text = "\n".join(['train_steps_total{job="one"} 1', 'train_step_duration_seconds{job="one",rank="0"} 1',
                              *(f'train_checkpoints_total{{job="one",result="{r}"}} 1' for r in ("committed", "failed")),
                              *(f'train_restarts_total{{job="one",reason="{r}"}} 1' for r in ("worker_killed", "runner_killed")),
                              *(f'train_jobs{{state="{s}"}} {int(s == "SUCCEEDED")}'
                                for s in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"))])
            finished(e, case, events=events, events_after_runner_restart=events, commits=[commit(9, 1, snapshot="9")],
                     operations=[dict(op="resume_failed", exit_code=0)], known_job_states=["SUCCEEDED"],
                     attempts=[dict(attempt_id=a) for a in "abc"], prometheus=text, prometheus_after_runner_restart=text,
                     recoveries=[recovery(9, 5, attempt="b"), recovery(9, 6, "runner_killed", "c", fault=1)], faults=[],
                     fs_events=[dict(op="write_error", errno="ENOSPC")],
                     logs=[dict(offset=0, stream=s, text="x") for s in ("stdout", "stderr")],
                     captured_worker_output=[dict(stream=s, pid=1, text="x") for s in ("stdout", "stderr")])
            case["status_history"] = observations("RUNNING", "FAILED", "CANCELLED", "SUCCEEDED")
            rows = [dict(at_ns=at * SECOND, record=dict(event=kind, attempt_id="c", step=60))
                    for kind, at in (("step_begin", 1), ("step_end", 2))]
            e.audit = lambda case: rows
            verify.check_observability(e)
            for index, field, message in ((3, "manifest_sha256", "checkpoint_committed"),
                                          (6, "previous_attempt_id", "restart event")):
                kept, events[index]["details"][field] = events[index]["details"][field], "other"
                self.fails(verify.check_observability, e, message)
                events[index]["details"][field] = kept
            events[-2]["type"] = "checkpoint_corrupt"
            self.fails(verify.check_observability, e, "resumed")
            events[-2]["type"] = "resumed"
            events[-4].update(type="restart", details=dict(reason="worker_killed", previous_attempt_id="a"))
            self.fails(verify.check_observability, e, "terminal event missing: failed")
            case["status_history"] = observations("RUNNING", "CANCELLED", "SUCCEEDED")
            self.fails(verify.check_observability, e, "exactly one restart event")

    def test_a_case_that_stopped_does_not_cost_the_other_checks(self):
        """The check of the fault fails; the common checks judge the jobs that did finish."""
        e, case = evidence("corruption")
        case.update(status_history=observations("RUNNING"), commits=[], fs_events=[], checkpoint_views=[], restore_reads=[])
        self.assertFalse(verify.finished(case))
        verify._check_checkpoint_case(e, case)
        with self.assertRaisesRegex(verify.MissingEvidence, "no finished job"):
            verify.check_checkpoint(e)
        self.fails(verify.check_corruption, e, "did not finish")

    def test_invalid_job_needs_the_job_gauge(self):
        e, case = evidence()
        error = json.dumps({"error": {"code": "INVALID_SPEC", "message": "", "retryable": False}})
        rows = [dict(id=p["id"], input=p, exit_code=2, stdout="", stderr=error, jobs_before=0, jobs_after=0,
                     workers_before=0, workers_after=0) for p in verify.invalid_jobs()]
        e.capture["invalid_jobs"] = rows
        plan = verify.yaml_probe()
        e.capture["valid_yaml"] = dict(input=plan["raw"], submit=reply(job_id="two", state="PENDING"),
                                       http_status=200, job=job("PENDING", "two", plan["job"]["name"]))
        case.update(submit=reply(job_id="one", state="PENDING"), attempts=[{}])
        verify.check_schema(e)
        e.capture["valid_yaml"]["job"]["name"] = "trial"
        self.fails(verify.check_schema, e, "YAML job name changed")
        e.capture["valid_yaml"]["job"]["name"] = plan["job"]["name"]
        rows[0].update(jobs_before=None, jobs_after=None)
        self.fails(verify.check_schema, e, "train_jobs")


class DriverTests(unittest.TestCase):
    def case(self, **plan):
        node = Mock(commits=[])
        probe = driver.Case(node, {"id": "x", "kind": "kill", "job": {"max_steps": 61}, "faults": [], **plan}, {})
        probe.job_id = "one"
        return node, probe

    def test_non_json_numbers_stay_text(self):
        for body in (b'{"a": NaN}', b'{"a": 1e999}', b"[" * 100_000, b"\xff"):
            self.assertIsInstance(driver.decoded(body), str)
        self.assertEqual(driver.decoded(b'{"a": 1.5}'), {"a": 1.5})

    def test_paging_ends_at_an_unusable_cursor(self):
        node, probe = self.case()
        for cursor in ("7", -1, True, {}):
            node.get.return_value = {"items": [], "next_seq": cursor}
            self.assertEqual(len(probe.pages("events", "next_seq", -1, "after_seq")), 1)
            self.assertEqual(probe.answer("events", lambda: probe.everything("events", "next_seq", -1, "after_seq")), [])
            self.assertIn("null next_seq", probe.unusable["events"])
        node.get.return_value = ["items"]
        probe.answer("logs", lambda: probe.everything("logs", "next_offset", -1, "after_offset"))
        self.assertIn("documented page", probe.unusable["logs"])

    def test_a_stage_that_fails_leaves_the_collected_evidence(self):
        for error, last, expected in ((driver.AgentFailure("no worker"), False, ["no worker"]),
                                      (driver.InfraError("late"), True, ["not observed: InfraError: late"])):
            _, probe = self.case(faults=[{"kind": "SIGKILL"}])
            probe.submit, probe.wait_state = Mock(), Mock()
            probe.collect, probe.kill_fault = Mock(return_value={"outcome": "collected"}), Mock(side_effect=error)
            with redirect_stderr(io.StringIO()):
                self.assertEqual(probe.execute(last), {"outcome": "collected", "stage_failures": expected})
        with self.assertRaises(driver.InfraError):
            probe.execute(False)

    def test_only_a_driver_failure_runs_a_case_again(self):
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
            run = SimpleNamespace(capture=Path(tmp))
            for outcome, runs in (("agent_fail", 1), ("collected", 1), ("infra_error", 2)):
                with patch.object(driver, "run_once", return_value={"outcome": outcome, "reason": "r"}) as once:
                    driver.run_case(run, {"id": "x"}, {})
                self.assertEqual(once.call_count, runs)

    def test_gate_waits_for_the_commit_of_the_step(self):
        node, probe = self.case()
        probe.stalled = lambda: None
        node.sandbox.data.call.return_value = {"hit": True}
        node.gate.side_effect = lambda **gate: node.commits.append({"step": 49})
        self.assertEqual(probe.hold("after_commit", 49, {}), {"hit": True})
        self.assertEqual(node.gate.call_count, 1)
        node.sandbox.data.call.return_value = {"hit": False}
        self.assertIsNone(probe.hold("after_commit", 49, {}))
        node.oplog.records.items, node.oplog.published = [], []
        with self.assertRaisesRegex(driver.InfraError, "missed shard write"):
            probe.hold("publication", 49, {})
        probe.stalled = lambda: "no process"
        with self.assertRaises(driver.AgentFailure):
            probe.hold("publication", 59, {})

    def test_failed_checkpoint_write_is_known_by_place_or_name(self):
        _, probe = self.case()
        for path, expected in (("/ckpt/one/tmp/x", True), ("/staging/model.safetensors.part", True), ("/state/jobs.db", False)):
            self.assertEqual(probe.checkpoint_write_failed(dict(op="write", errno=28, path=path)), expected)
        self.assertFalse(probe.checkpoint_write_failed(dict(op="write", errno=0, path="/ckpt/one/tmp/x")))

    def test_observer_survives_a_hanging_answer_and_malformed_status(self):
        node = object.__new__(observer.ContainerNode)
        node.api_url, node.sandbox = "http://127.0.0.1:8080", SimpleNamespace(init_pid=1, host_pid=lambda pid: pid + 100)
        with patch.object(observer.subprocess, "run", side_effect=subprocess.TimeoutExpired("curl", 13)):
            self.assertEqual(node.http("/healthz"), (None, None))
        with patch.object(observer.native.Node, "status", return_value={"runner_pid": "7", "supervisor_pid": 8, "api_url": 9}):
            self.assertEqual(node.status(), {"runner_pid": None, "supervisor_pid": 108, "api_url": None})

    def test_a_killed_worker_is_no_tampering(self):
        with tempfile.TemporaryDirectory() as tmp:
            audit = object.__new__(observer.ReceiverAudit)
            audit.out, audit.lock, audit.rejected = Path(tmp) / "audit.jsonl", threading.Lock(), []
            ended = subprocess.Popen(["true"])
            ended.wait()
            audit.reject(ended.pid, "audit peer is not a registered worker")
            self.assertEqual(audit.rejected, [])
            audit.reject(ended.pid, "audit identity or sequence mismatch")
            audit.reject(os.getpid(), "audit peer is not a registered worker")
            self.assertEqual(len(audit.rejected), 2)


class AdapterTests(unittest.TestCase):
    profile = json.loads((HERE / "profile.json").read_text())

    def test_plan_and_checks_match_the_profile(self):
        self.assertEqual([row["id"] for row in verify.cases()], self.profile["coverage"]["case_ids"])
        checks = json.loads((GRADING / "checks.json").read_text())
        self.assertEqual([{key: row[key] for key in ("id", "gate")} for row in checks], self.profile["checks"])

    def test_verdict_follows_from_the_rows(self):
        def judged(*states):
            rows = [dict(row, status=state, detail="d") for row, state in zip(self.profile["checks"], states)]
            return adapter.verdict(self.profile, {"checks": rows}, "observer died")
        full = len(self.profile["checks"])
        for states, status, success in ((["PASS"] * full, "PASS", True), (["FAIL"], "FAIL", False),
                                        (["PASS"], "INCONCLUSIVE", None)):
            result = judged(*states)
            self.assertEqual((result["status"], result["success"], len(result["checks"])), (status, success, full))
            self.assertTrue(all(row["detail"] for row in result["checks"]))
        self.assertEqual(result["checks"][-1]["detail"], "observer died")

    def invoke(self, tmp, **patches):
        args = SimpleNamespace(out=Path(tmp) / "out", repo=HERE.parents[2], submission=Path(tmp) / "submission")
        with patch.multiple(adapter, **patches), redirect_stderr(io.StringIO()) as log, redirect_stdout(io.StringIO()):
            code = adapter.invoke(args)
        result = args.out / "result.json"
        return code, json.loads(result.read_text()) if result.exists() else None, log.getvalue()

    def test_unsuitable_host_leaves_no_result(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, result, log = self.invoke(tmp, host_check=Mock(side_effect=adapter.HostProblem("/dev/fuse is required")))
            self.assertEqual((code, result), (3, None))
            self.assertIn("/dev/fuse is required", log.splitlines()[-1])

    def test_symbolic_link_fails_every_check(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
                adapter.subprocess, "run", return_value=SimpleNamespace(stdout="", returncode=1)):
            submission = Path(tmp) / "submission"
            submission.mkdir()
            (submission / "link").symlink_to("/nowhere")
            code, result, _ = self.invoke(tmp, host_check=Mock(return_value={}))
            self.assertEqual((code, result["status"], result["success"]), (1, "FAIL", False))
            self.assertEqual({row["status"] for row in result["checks"]}, {"FAIL"})
            self.assertTrue(result["evidence"])

    def test_dead_grader_still_writes_a_result(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(
                adapter.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "docker")):
            (Path(tmp) / "submission").mkdir()
            code, result, _ = self.invoke(tmp, host_check=Mock(return_value={}))
            self.assertEqual((code, result["status"], result["success"]), (2, "INCONCLUSIVE", None))
            self.assertIn("CalledProcessError", result["checks"][0]["detail"])


if __name__ == "__main__":
    unittest.main()
