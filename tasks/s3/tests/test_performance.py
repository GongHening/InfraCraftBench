# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic host events for the functional reducer. No Docker or training."""
from copy import deepcopy
import json
from pathlib import Path
import unittest

from score import FLOOR_NS, NANO, Record, Unobserved, performance_metrics


class MeasurementTest(unittest.TestCase):
    def setUp(self):
        r = self.record = Record.__new__(Record)
        r.job = {"checkpoint": {"interval_steps": 50}}
        r.last = 599
        r.case = {"id": "case", "kind": "clean", "expected_terminal": "COMPLETED"}
        r.observed = {"terminal": {"id": "job", "state": "COMPLETED", "spec": r.job, "metrics": {}},
                      "processing": {"all_stopped": True}, "observed_faults": [],
                      "final": {"local": "x", "remote": "x", "tensor": "y"}}
        r.replay = {"final_param_sha256": "y"}
        r.complete = {("a", s): (NANO, (s+1)*NANO, s*NANO) for s in range(600)}
        r.steps = {("a", s): {("step_begin", rank): s*NANO for rank in range(4)} for s in range(600)}
        # Each checkpoint becomes durable during the next step.
        r.commits = [dict(step=s, attempt="a", at_ns=(s+1)*NANO + NANO//4) for s in range(49, 600, 50)]
        r.end = 750*NANO
        peers = [{"pid": rank + 1, "start_ticks": 1, "exited": True} for rank in range(4)]
        r.observed["completion"] = {"response_ns": r.end, "local": "x", "peers": peers}
        r.audit = []
        for rank in range(4):
            r.audit.append(dict(pid=rank+1, start_ticks=1, at_ns=600*NANO,
                                record=dict(event="checkpoint_ready", step=599, rank=rank)))
            r.audit.append(dict(pid=rank+1, start_ticks=1, at_ns=700*NANO,
                                record=dict(event="process_end", next_step=600, rank=rank)))
        r.host = [{"op": "deploy", "action": "stop", "duration_ns": 12*NANO}]
        r.blob = [dict(op="put_complete", key="job/final.safetensors", status=201, sha256="x", at_ns=650*NANO)]

    def test_slow_paired_steps_require_all_checkpoint_windows(self):
        r = self.record
        baseline = deepcopy(r)
        baseline.complete = {("b", s): (NANO//2, (s+1)*NANO//2, s*NANO//2) for s in range(600)}
        # One slow window of eleven does not decide the measurement.
        r.complete["a", 50] = (9*NANO, *r.complete["a", 50][1:])
        report = r.pause(baseline)
        self.assertEqual((report["windows"], report["overlapping"], report["median_ns"]), (11, 11, NANO//2))
        self.assertLess(r.ettr(), .95)
        self.assertTrue(r.full_trajectory())
        del r.commits[1]
        self.assertNotIn("median_ns", r.pause(baseline))
        del r.complete["a", 1]
        self.assertFalse(r.full_trajectory())

    def test_a_checkpoint_overlaps_only_if_every_rank_has_begun_the_next_step(self):
        r = self.record
        self.assertEqual(r.pause(r)["overlapping"], 11)
        r.steps["a", 50]["step_begin", 2] = r.commits[0]["at_ns"]
        self.assertEqual(r.pause(r)["overlapping"], 10)
        del r.steps["a", 100]["step_begin", 1]
        self.assertEqual(r.pause(r)["overlapping"], 9)

    def test_slow_drain_and_recovery_still_require_exit_and_new_attempt(self):
        r = self.record
        self.assertTrue(r.drain())
        self.assertEqual(r.drain_ns(), 100*NANO)
        r.audit.pop()
        self.assertFalse(r.drain())
        plan = {"kind": "SIGKILL", "rank": 0}
        r.case["faults"] = r.observed["observed_faults"] = [plan]
        r.host += [dict(op="signal", rank=0, signal=9, attempt="a", pid=1, at_ns=10*NANO),
                   dict(op="pidfd_exit", pid=1, observed=True)]
        self.assertTrue(r.faults())
        r.complete["b", 50] = (NANO, 151*NANO, 150*NANO)
        self.assertFalse(r.faults())
        self.assertEqual(r.recovery_ns(r.host[1]), 140*NANO)
        r.host[-1]["observed"] = False
        self.assertTrue(r.faults())

    def test_slow_cancel_still_requires_stopped_workers(self):
        stopped = "workers still running after cancellation"
        r = self.record
        r.case.update(kind="cancel", expected_terminal="CANCELLED")
        r.observed["terminal"]["state"] = "CANCELLED"
        r.observed["cli_pairs"] = {"metrics": dict(api=[200, {}], cli={})}
        r.observed["events"] = [200, []]
        r.observed["repeated_cancel"] = [{"accepted": True}, "CANCELLED"]
        r.observed["terminal"].update(id="job", attempt_id="a", events=[])
        r.host.append(dict(op="fault", requested={"kind": "cancel"}, at_ns=650*NANO))
        r.audit = []
        self.assertNotIn(stopped, r.api())
        self.assertEqual(r.cancel_ns(), 100*NANO)
        r.observed["processing"]["all_stopped"] = False
        self.assertIn(stopped, r.api())

    def test_slow_failure_still_requires_the_original_state(self):
        r = self.record
        r.case.update(kind="io_fail", faults=[{"kind": "ENOSPC", "target": "shared_volume", "trigger_step": 15}])
        r.observed["terminal"]["state"] = "FAILED"
        r.commits = [dict(step=7, files=[dict(path="m", local_sha256="x", remote_sha256="x")])]
        r.observed["retained_integrity"] = {"7": {"m": ["x", "x"]}}
        r.host.append(dict(op="rejected_write", errno=28, at_ns=650*NANO))
        self.assertTrue(r.io())
        self.assertEqual(r.failure_ns(), 100*NANO)
        r.observed["retained_integrity"]["7"]["m"][1] = "wrong"
        self.assertFalse(r.io())

    def test_shutdown_inventory_is_final(self):
        r = self.record
        r.case["cleanup_observation_seconds"] = 7
        for name, t in (("inventory_0", 0), ("inventory_2", 7), ("shutdown_inventory", 11)):
            r.observed[name] = dict(at_ns=t*NANO, stage=["pending"], uploads=["put"], abandoned=["copy"])
        last = r.observed["shutdown_inventory"]
        for field in ("stage", "uploads", "abandoned"):
            self.assertFalse(r.cleanup())
            last[field] = []
        self.assertTrue(r.cleanup())
        r.observed["inventory_2"]["at_ns"] = NANO
        self.assertFalse(r.cleanup())
        del r.observed["shutdown_inventory"]
        with self.assertRaises(Unobserved):
            r.cleanup()

    def test_throughput_counts_unique_steps_from_submission_including_startup(self):
        r = self.record
        r.start = -50*NANO
        r.complete["b", 3] = (NANO, 650*NANO, 649*NANO)
        self.assertEqual(r.throughput(), {"submit_to_terminal_seconds": 800, "unique_global_steps": 600,
                                          "samples_per_second": 24})
        r.start = r.end
        self.assertEqual(r.throughput(), {})

    def test_io_service_diagnostic_requires_an_independent_restart_and_a_real_fsync(self):
        r = self.record
        r.case.update(kind="io_crash", faults=[dict(kind="SIGKILL", target="io_service", trigger_step=15)])
        def event(t, pid=2, step=15, phase="shard_fsync"):
            return dict(op="phase", pid=pid, at_ns=t*NANO, role="io", detail=dict(phase=phase, step=step))
        r.host = [dict(op="signal", rank=None, signal=9, pid=1, at_ns=10*NANO),
                  dict(op="pidfd_exit", pid=1, observed=True, at_ns=11*NANO),
                  event(9), event(11, pid=1), event(12, phase="reservation"), event(13, step=23)]
        self.assertIsNone(r.io_service_recovery_ns())
        r.host += [event(16), event(20)]
        self.assertEqual(r.io_service_recovery_ns(), 6*NANO)
        r.host[1]["observed"] = False
        self.assertIsNone(r.io_service_recovery_ns())
        r.host[1]["observed"] = True
        r.case["kind"] = "ack_before"
        self.assertIsNone(r.io_service_recovery_ns())

    def test_running_stop_excludes_repeated_teardown_and_finished_jobs(self):
        r = self.record
        r.case["kind"] = "stop_running"
        r.observed["training"] = True
        roles = ("controller", "io", "worker-0", "worker-1", "worker-2", "worker-3", "controller")
        r.host = [dict(op="deploy", action="stop", role=role, exit=0, at_ns=(10+i)*NANO, duration_ns=(i+1)*NANO)
                  for i, role in enumerate(roles)]
        self.assertEqual(r.running_stop_ns(), 6*NANO)
        r.host[0]["at_ns"] = 610*NANO
        self.assertIsNone(r.running_stop_ns())
        r.host[0]["at_ns"] = NANO
        self.assertIsNone(r.running_stop_ns())
        r.host[0]["at_ns"] = 10*NANO
        r.host[1]["exit"] = 1
        self.assertIsNone(r.running_stop_ns())

    def test_aggregates_only_real_measurements(self):
        seeds = [31, 73, 127]
        pauses = {str(s): {"median_ns": s*NANO} for s in seeds}
        ettr = {str(s): {"clean": s/200, "mixed": s/300} for s in seeds}
        cancel, fail, ack = (deepcopy(self.record) for _ in range(3))
        cancel.case.update(kind="cancel", expected_terminal="CANCELLED")
        cancel.host.append(dict(op="fault", requested={"kind": "cancel"}, at_ns=650*NANO))
        fail.case.update(kind="io_fail", expected_terminal="FAILED")
        fail.host.append(dict(op="rejected_write", errno=28, at_ns=680*NANO))
        ack.case["kind"] = "ack_before"
        ack.host += [dict(op="ack_cut", at_ns=5*NANO), dict(op="signal", rank=0, attempt="x", at_ns=5*NANO)]
        ack.blob = [dict(op="manifest_release", at_ns=140*NANO)]
        cases = [self.record, cancel, fail, ack]
        metrics = performance_metrics(cases, seeds, pauses, ettr)
        schema = json.loads(Path(__file__).with_name("performance.json").read_text())
        self.assertEqual(set(metrics), set(schema))
        self.assertEqual(metrics, {"pause_median_ns": 73*NANO, "clean_ettr": 73/200, "mixed_ettr": 73/300,
                                   "cancel_median_ns": 100*NANO, "io_failure_median_ns": 70*NANO,
                                   "ack_replacement_median_ns": 135*NANO, "drain_median_ns": 100*NANO,
                                   "stop_median_ns": 12*NANO, "worker_recovery_median_ns": NANO})
        # One slow call among several does not decide the measurement.
        self.record.host[0]["duration_ns"] = 90*NANO
        self.assertEqual(performance_metrics(cases, seeds, pauses, ettr)["stop_median_ns"], 12*NANO)
        for record in cases:
            record.host[0]["duration_ns"] = 1
        fastest = performance_metrics(cases, seeds, {str(s): {"median_ns": 0} for s in seeds}, ettr)
        self.assertEqual([fastest[name] for name in ("pause_median_ns", "stop_median_ns")],
                         [FLOOR_NS[name] for name in ("pause_median_ns", "stop_median_ns")])
        del pauses["31"]
        ettr["31"]["mixed"] = float("nan")
        del ack.host[0]["duration_ns"]
        partial = performance_metrics(cases, seeds, pauses, ettr)
        self.assertEqual(set(metrics) - set(partial), {"pause_median_ns", "mixed_ettr", "stop_median_ns"})


if __name__ == "__main__":
    unittest.main()
