"""F3-D2 throughput uses only the successful, fixed-work, replayed single case."""
from copy import deepcopy
import json
from pathlib import Path
import runpy
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "grader"))
try:
    import f3_throughput as trial
finally:
    sys.path.pop(0)

request = runpy.run_path(str(HERE / "grading/plan.py"))["request"]
SECOND = 10**9


def example(origin=SECOND):
    plan, = trial.single_cases(request())
    job = deepcopy(plan["job"])
    case = dict(id=plan["id"], config=job, job_id="j", outcome="collected", faults=[], recoveries=[],
                attempts=[dict(attempt_id="a", restore_step=None)], audit_path="audit.jsonl",
                commits=[dict(step=i, durable_ns=origin + i + 200) for i in (9, 19, 29, 39, 49, 59, 60)],
                final=dict(durable_ns=origin + 300),
                status_history=[dict(at_ns=origin - 1, value=dict(job_id="j", state="RUNNING")),
                                dict(at_ns=origin + 2 * SECOND, live_worker_pids=[],
                                     value=dict(job_id="j", state="SUCCEEDED", current_step=60))])
    def event(name, at, **extra):
        return dict(at_ns=origin + at, record=dict(job_id="j", attempt_id="a", rank=0, W=1,
                                                  skip_ranges=[], resumed_from_step=None, event=name, **extra))
    audit = [event("process_start", -1)]
    for step in range(61):
        audit += [event("step_begin", 2 * step, step=step), event("step_end", 2 * step + 1, step=step)]
    audit.append(event("process_end", 301, next_step=61))
    return plan, case, audit


class DiagnosticTests(unittest.TestCase):
    def test_end_includes_completion_not_claimed_time_or_last_step_end(self):
        self.assertEqual(len(request()["cases"]), 7)
        plan, case, audit = example()
        case["prometheus"] = "train_samples_per_second 0.001"
        row = trial.measure(plan, case, audit)
        self.assertEqual((row["samples"], row["elapsed_ns"], row["samples_per_second"]), (1952, 2 * SECOND, 976))

    def test_ineligible_or_incomplete_cases_are_never_timed(self):
        for edit in (lambda c, a: c["config"].update(seed=18),
                     lambda c, a: c.update(driver_retry={"first_attempt": "infra_error"}),
                     lambda c, a: c.update(faults=[{}]),
                     lambda c, a: c["attempts"].append(c["attempts"][0]),
                     lambda c, a: c["status_history"][-1].update(live_worker_pids=[2]),
                     lambda c, a: c["final"].update(durable_ns=4 * SECOND),
                     lambda c, a: c["commits"].pop(),
                     lambda c, a: a.pop(42),
                     lambda c, a: a[2]["record"].update(skip_ranges=[[1, 2]]),
                     lambda c, a: a[1].update(at_ns=False)):
            plan, case, audit = example()
            edit(case, audit)
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                trial.measure(plan, case, audit)

    def test_no_speed_when_replay_or_clock_checks_fail(self):
        plan, case, audit = example()
        env = dict(lock={}, cgroup_isolated=True, workload_readonly=True, dataset_readonly=True)
        capture = dict(cases=[case], environment=env, deployment={}, submission_sha256="sha")
        e = SimpleNamespace(base=HERE / "grading/contracts", expected={plan["id"]: plan},
                            runtime=lambda: capture, all_cases=lambda kind: [case], owed=[],
                            audit_timed=lambda _: True, audit=lambda _: audit, path=lambda x: x)
        verify = Mock()
        verify.sha256.return_value = "hash"
        with tempfile.TemporaryDirectory() as tmp, patch.object(trial, "check_resources"):
            output = Path(tmp)
            verify._check_trajectory_case.side_effect = ValueError("replay mismatch")
            with self.assertRaisesRegex(ValueError, "replay mismatch"):
                trial.collect(e, verify, output, [])
            self.assertFalse((output / "throughput.json").exists())
            verify._check_trajectory_case.side_effect = None
            e.owed.append("missing clock")
            with self.assertRaisesRegex(ValueError, "clock"):
                trial.collect(e, verify, output, [])
            e.owed.clear()
            self.assertEqual(trial.collect(e, verify, output, []), 0)
            self.assertFalse((output / "result.json").exists())
            report = json.loads((output / "throughput.json").read_text())
            self.assertTrue(report["diagnostic_only"])
            self.assertEqual(report["measurements"][0]["samples"], 1952)

    def test_serial_host_entry_runs_reference_then_submission_without_a_score(self):
        invoked = []
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sub, out = root / "app", root / "out"
            sub.mkdir()

            def fake_adapter(cmd, *, env, cwd, check):
                self.assertTrue(check)
                self.assertEqual(cmd[:3], ["taskset", "-c", "2,3"])
                self.assertEqual(cmd[cmd.index("--throughput-trial") + 1], "0,1")
                self.assertEqual("--submission" in cmd, bool(invoked))
                invoked.append(env["CB_SINGLE_HOST_RUN"])
                side = cmd[cmd.index("--out") + 1]
                (side / "f3-d2").mkdir(parents=True)
                row = trial.measure(*example(origin=4 * len(invoked) * SECOND))
                report = dict(task="F3-D2", format=trial.FORMAT, diagnostic_only=True, measurements=[row],
                              runtime_sha256="runtime", capture_sha256="capture")
                (side / "throughput.json").write_text(json.dumps(report))
                (side / "f3-d2/capture.sha256").write_text("capture  capture.json")

            with patch.object(trial, "prepare", return_value=(root, {})), \
                    patch.object(trial, "cpu_sets", return_value=("0,1", "2,3")), \
                    patch.object(trial.subprocess, "run", side_effect=fake_adapter):
                trial.run_pair("F3-D2", sub, out)
                with self.assertRaises(ValueError):
                    trial.run_pair("F3-D2", sub, out)
            self.assertEqual(len(set(invoked)), 2)
            self.assertFalse((out / "result.json").exists())
            result = json.loads((out / "throughput.json").read_text())
            self.assertEqual(result["comparisons"][0]["submission_over_reference"], 1)
            self.assertNotIn("score", result)


if __name__ == "__main__":
    unittest.main()
