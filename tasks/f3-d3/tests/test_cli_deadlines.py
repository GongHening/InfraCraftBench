"""CLI exit clocks, status observations and the budget of the two-rank recovery trial."""
import io
from pathlib import Path
import subprocess
import sys
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import plan
    import verify
    from multinode import multinode_probe as probe
    from multinode import multinode_faults as faults
    from multinode.multinode_operations import JobActions
finally:
    del sys.path[:2]

S = 10**9


class Deadlines(unittest.TestCase):
    def test_submission_times_out_even_after_announcing_an_id(self):
        # Bound the child independently so even a broken observer cannot hang this test.
        for announce in ("", """print('{"job_id":"x","state":"RUNNING"}', flush=True)"""):
            with self.subTest(announce=announce):
                def process(*_args, **_kwargs):
                    return subprocess.Popen([sys.executable, "-c", f"import time\n{announce}\ntime.sleep(0.6)"],
                                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)

                with patch.object(probe, "http", return_value=(200, {"state": "RUNNING"})):
                    with self.assertRaisesRegex(probe.SubmissionFailure, "submit"):
                        probe.submit_job(SimpleNamespace(popen=process), (), "http://controller", {}, {}, timeout=.15)

    def test_submit_status_latency_is_separate(self):
        requested, returned = threading.Event(), threading.Event()
        process = Mock(stdout=io.BytesIO(b'{"job_id":"x"}'), stderr=io.BytesIO())
        finish = probe.Submission.finish

        def exit_cli(timeout):
            self.assertTrue(requested.wait(timeout))
            return 0

        def finish_cli(submission):
            result = finish(submission)
            returned.set()
            return result

        def observe(*_):
            requested.set()
            self.assertTrue(returned.wait(3))
            return 200, {"state": "RUNNING"}

        process.wait.side_effect = exit_cli
        with patch.object(probe, "http", observe), patch.object(probe.Submission, "finish", finish_cli):
            command, rows = probe.submit_job(SimpleNamespace(popen=Mock(return_value=process)), (),
                                             "http://controller", {}, {}, timeout=3)
        self.assertEqual(probe.job_identity(command), "x")
        self.assertLess(command["end_ns"], rows[0]["at_ns"])

    def test_admission_boundary(self):
        submit = {"exit_code": 0, "at_ns": 10, "end_ns": 60 * S + 10, "stdout": '{"job_id":"j"}'}
        case = {"job_id": "j", "attempts": [1], "submit": submit}
        verify.admitted(None, case)
        submit["end_ns"] += 1
        with self.assertRaises(verify.Failure):
            verify.admitted(None, case)

    def test_action_deadlines(self):
        command = Mock(return_value={"at_ns": S, "end_ns": 30 * S, "stdout": "{}", "stderr": "", "exit_code": 0})
        actions = JobActions({"controller": SimpleNamespace(command=command)},
                             SimpleNamespace(lock=threading.Lock(), attempts={}), "http://controller")
        for verb, seconds in (("submit", 60), ("cancel", 30), ("resume", 30)):
            with self.subTest(verb=verb):
                actions.command(verb, "j")
                self.assertEqual(command.call_args.kwargs["timeout"], seconds)
        with (patch("multinode.multinode_operations.job_status", return_value={"state": "CANCELLED"}),
              patch("multinode.multinode_operations.time.monotonic_ns", return_value=32 * S)):
            observation = actions.execute("cancel_running", "cancel", "j")
        self.assertEqual(observation["end_ns"] - observation["request_ns"], 29 * S)
        self.assertGreater(observation["settled_ns"], observation["end_ns"])

    def test_retry_window_counts_from_the_error_to_the_first_retry_write(self):
        case = {"id": "j", "commits": [{"step": 49, "durable_ns": 73 * S}], "space_released_ns": 6 * S}
        evidence = SimpleNamespace(expected={"j": {"faults": [{"trigger_step": 49}]}}, audit=lambda _: [])
        error = {"snapshot_digest": "initial", "at_ns": S}
        with patch.object(verify, "disk_full", return_value=error):
            for elapsed in (60 * S - 1, 60 * S, 61 * S, 65 * S, 65 * S + 1):
                with self.subTest(elapsed=elapsed):
                    case["checkpoint_retries"] = [dict(error, step=49, at_ns=S + elapsed)]
                    if 60 * S <= elapsed <= 65 * S:
                        verify.enospc_retry(evidence, case)
                    else:
                        with self.assertRaisesRegex(verify.Failure, "backoff"):
                            verify.enospc_retry(evidence, case)
            case["checkpoint_retries"] = [dict(error, step=49, at_ns=62 * S, snapshot_digest="different")]
            with self.assertRaisesRegex(verify.Failure, "different training state"):
                verify.enospc_retry(evidence, case)

    def test_trial_cut_can_start_either_side_of_120_seconds(self):
        trial = plan.recovery_trials()
        step = trial["fault"]["trigger_step"]
        for elapsed in (115, 134, trial["trigger_seconds"] + 1):
            now = 0
            condition, network = MagicMock(), Mock()
            audit = SimpleNamespace(condition=condition, attempts={}, rows=[])
            site = faults.Site(network, {}, audit, None, HERE, "")
            cut = faults.Partition(trial, [trial["fault"]], "j", site, HERE / "unused", trial["trigger_seconds"])

            def advance(_):
                nonlocal now
                now = elapsed
                audit.rows.extend({"record": {"event": "step_end", "step": step, "job_id": "j",
                                              "attempt_id": "a", "rank": rank}} for rank in range(2))

            def partition(_, on):
                return {"at_ns": (now if on else now + 20) * S, "dropped_packets": 2}

            condition.wait.side_effect = advance
            network.partition.side_effect = partition
            cut.stop.wait = Mock()
            clock = SimpleNamespace(monotonic=lambda: now, monotonic_ns=lambda: now * S)
            with self.subTest(elapsed=elapsed), patch.object(faults, "time", clock):
                if elapsed > trial["trigger_seconds"]:
                    with self.assertRaises(TimeoutError):
                        cut.deliver()
                    network.partition.assert_not_called()
                else:
                    cut.deliver()
                    self.assertEqual(network.partition.call_count, 2)
                    self.assertEqual(cut.results[0]["at_ns"], elapsed * S)

    def test_trial_budget_reaches_a_late_trigger(self):
        request = plan.request()
        trial = request["recovery_trials"]
        elapsed = 50 + (trial["fault"]["trigger_step"] + 1) * 7
        self.assertGreater(trial["trigger_seconds"], elapsed)
        self.assertEqual(trial["trigger_seconds"], request["case_timeout_seconds"]
                         + 2 * request["extra_seconds_per_fault"])
