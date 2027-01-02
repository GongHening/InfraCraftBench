"""Small reproductions of the launch, admission, fault and cleanup contracts."""
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import yaml

from test_admission import driver, evidence, observations, verify
from test_faults import SECOND, commit, event, finished
from training import sandbox
from training.observe import Workers, checkpoint_entries


class LaunchTests(unittest.TestCase):
    def test_supervisor_reaps_every_child_but_only_training_is_captured(self):
        # A supervisor can successfully reap its runner and still have a child waiting
        # for the supervisor's own stdout. A nonblocking wait detects the cycle.
        supervisor = """
import os, subprocess
for _ in range(2):
    child = subprocess.Popen(["true"], start_new_session=True)
    assert child.wait() == 0
    try:
        os.waitpid(-1, os.WNOHANG)
    except ChildProcessError:
        continue
    raise SystemExit("unexpected child")
"""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "capture").mkdir()
            script = root / "train.py"
            script.write_text('import os, sys\nprint(os.getpid())\nprint("warning", file=sys.stderr)\n')
            launcher = root / "python"
            launcher.write_text(sandbox.LAUNCHER.format(real=sys.executable, worker=sys.executable, script=script)
                                .replace("/run/idd", tmp))
            env = os.environ.copy()
            if sys.platform == "darwin":
                # BSD tee lacks GNU tee's option for broken output pipes.
                (root / "tee").write_text('#!/bin/bash\n[ "$1" = -p ] && shift\nexec /usr/bin/tee "$@"\n')
                (root / "tee").chmod(0o755)
                env["PATH"] = tmp + ":" + env["PATH"]
            for interpreter in ([sys.executable], ["bash", launcher]):
                result = subprocess.run([*interpreter, "-c", supervisor], env=env, timeout=10, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(list((root / "capture").iterdir()), [])
            result = subprocess.run(["bash", launcher, script, "--job", "job.json"],
                                    env=env, timeout=10, capture_output=True, text=True, check=True)
            pid = int(result.stdout)
            for name, expected in (("stdout", result.stdout), ("stderr", "warning\n")):
                self.assertEqual((root / "capture" / f"{pid}.{name}").read_text(), expected)

    def test_every_attempt_has_its_own_job_file(self):
        _, case = evidence()
        with tempfile.TemporaryDirectory() as tmp:
            workers = Workers(Path("python"), "", Path(tmp))
            file = Path(tmp) / "jobs/one/job.json"
            file.parent.mkdir(parents=True)
            argv = [sandbox.WORKER, sandbox.SCRIPT, "--job", "/data/jobs/one/job.json"]
            for pid, config in enumerate((case["config"], dict(case["config"], name="wrong"),
                                          dict(case["config"], priority=False), case["config"]), 1):
                file.write_text(json.dumps(config, indent=2))
                workers.register(dict(pid=pid, job_id="one", argv=argv))
            file.unlink()
            workers.register(dict(pid=5, job_id="one", argv=argv))
        for index in (0, 3):
            verify._check_worker_job(case, workers.attempts[index])
        for index in (1, 2, 4):
            with self.assertRaisesRegex(verify.Failure, "worker job file"):
                verify._check_worker_job(case, workers.attempts[index])
        for wrong in (argv[:-2], argv[:-1] + ["/data/other.json"], argv + ["--extra"]):
            with self.assertRaisesRegex(verify.Failure, "command differs"):
                verify._check_worker_job(case, dict(workers.attempts[0], argv=wrong))

    def test_runner_identity_comes_from_the_node(self):
        node = Mock()
        node.sandbox.sut_pids.return_value = [11]
        with patch.object(driver, "start_ticks", return_value=15), patch.object(driver, "still_running", return_value=True):
            self.assertIsNone(driver.runner_identity(node, {"runner_pid": 12}))
            self.assertEqual(driver.runner_identity(node, {"runner_pid": 11}), {"pid": 11, "start_time_ticks": 15})


class AdmissionTests(unittest.TestCase):
    def test_timestamped_job_gauges(self):
        node = Mock()
        for active in (0, 3):
            for stamp in ("", " 1780000000000", " 1780000001234"):
                node.http.return_value = 200, "\n".join(
                    f'train_jobs{{state="{s}"}} {active if s == "RUNNING" else 0}.0{stamp}'
                    for s in ("PENDING", "RUNNING", "CANCELLED", "FAILED", "SUCCEEDED"))
                self.assertEqual(driver.job_count(node), active)
        for bad in ("", 'train_jobs{state="RUNNING"} NaN', 'train_jobs{state="RUNNING"} 0.5'):
            node.http.return_value = 200, bad
            self.assertIsNone(driver.job_count(node))

    def test_quoted_hash_flow_and_duplicate_yaml(self):
        path = Path(__file__).resolve().parents[1] / "solution/app/codebase/trainplat/spec.py"
        spec = spec_from_file_location("reference_job_parser", path)
        parser = module_from_spec(spec)
        spec.loader.exec_module(parser)
        probe = verify.yaml_probe()
        expected = probe["job"]
        for good in (json.dumps(expected), probe["raw"], yaml.safe_dump(expected),
                     yaml.safe_dump(expected, default_flow_style=True)):
            self.assertEqual(parser.parse(good), expected)
        bad = next(row["raw"] for row in verify.invalid_jobs() if row["id"] == "duplicate-yaml-key")
        self.assertEqual(bad.removeprefix(probe["raw"]).count("name:"), 1)
        for text in (bad, probe["raw"].replace("keep_last:", "keep_last: 2, keep_last:"),
                     '{"name": "ignored", ' + json.dumps(expected)[1:],
                     yaml.safe_dump(dict(expected, max_steps=True)), "undo: ["):
            with self.assertRaises(parser.InvalidSpec):
                parser.parse(text)

    def test_trajectory_needs_the_finished_single_case(self):
        e, single = evidence()
        e.capture["environment"] = dict(workload_readonly=True, dataset_readonly=True, cgroup_isolated=True)
        single.update(status_history=observations("RUNNING", "FAILED"), recoveries=[])
        for kind in ("kill", "operations", "enospc_fail", "enospc_retry"):
            peer, case = evidence(kind)
            e.expected.update(peer.expected)
            e.capture["cases"].append(case)
            case.update(status_history=observations("RUNNING", "SUCCEEDED"),
                        recoveries=[dict(reason="worker_killed")] if kind == "kill" else [])
        with patch.object(verify, "_check_trajectory_case"):
            with self.assertRaisesRegex(verify.MissingEvidence, "undisturbed"):
                verify.check_trajectory(e)
            single["status_history"] = observations("RUNNING", "SUCCEEDED")
            verify.check_trajectory(e)


class FaultTests(unittest.TestCase):
    def test_gated_write_with_staged_and_final_filenames(self):
        for name in ("model.safetensors", "temporary"):
            _, case = evidence()
            node = Mock(commits=[dict(step=9)])
            node.oplog.published = [(3, "one", 9)]
            old = "/ckpt/one/9/" + name
            current = "/ckpt/one/.work/" + name
            node.oplog.records.items = [
                dict(op="write", path=old, errno=0, pid=27, seq=1, t_ns=1, off=0, len=65536),
                dict(op="rename", path=old, to="/ckpt/one/9/model.safetensors", errno=0, seq=2),
                dict(op="write", path="/db", errno=0, pid=27, seq=4, t_ns=4, off=0, len=1024),
                dict(op="write", path=current, errno=0, pid=27, seq=5, t_ns=5, off=0, len=65536)]
            node.sandbox.data.call.side_effect = [
                dict(hit=True, op="write", path=path, pid=27, t_ns=t) for path, t in (("/db", 4), (current, 5))]
            probe = driver.Case(node, {"job": case["config"]}, {})
            probe.job_id, probe.stalled = "one", lambda: None
            held = probe.hold("publication", 19, driver.SHARD_GATE)
            self.assertEqual((held["write"]["raw_seq"], held["write"]["step"]), (5, 19))
            self.assertEqual(held["write"]["prior_path"], "/data/ckpt/one/9/model.safetensors")
            node.gate.assert_called_once_with(**driver.SHARD_GATE)

    def test_power_loss_cannot_use_a_later_commit_as_its_witness(self):
        e, case = evidence("power")
        plan = e.expected[case["id"]]["faults"][-1]
        step = plan["trigger_step"]
        fault = dict(plan, killed=[18], volume=dict(mode="torn"), at_ns=10, observed_trigger_step=step,
                     phase_witness=dict(kind="commit", step=step))
        case.update(faults=[{}, fault], commits=[commit(step, 20)])
        self.assertIsNone(verify._delivered(e, case, 1))
        fault["phase_witness"] = dict(kind="volume-gate", op="write", when="after", raw_seq=9, bytes=100,
                                      path="/data/ckpt/one/.tmp/blob", offset=0, step=step, write_ns=5, at_ns=6)
        self.assertIsNone(verify._delivered(e, case, 1))
        fault["phase_witness"].update(prior_path="/data/ckpt/one/41/optim.safetensors", prior_seq=5)
        self.assertIs(verify._delivered(e, case, 1), fault)
        case["commits"] = [commit(step, 8)]
        self.assertIsNone(verify._delivered(e, case, 1))

    def test_resumed_worker_must_wait_for_retry_until_cancel(self):
        e, case = evidence("operations")
        step = e.expected[case["id"]]["faults"][0]["trigger_step"]
        failed = dict(op="write_error", errno="ENOSPC", logical_path=f"/data/ckpt/one/{step}/part", at_ns=10 * SECOND)
        finished(e, case, fs_events=[failed], commits=[commit(step, 30 * SECOND)],
                 operations=[dict(op="cancel_blocked", request_ns=15 * SECOND)],
                 events=[event(1, "checkpoint_failed", step=step, code="NO_SPACE", policy="retry")],
                 preserved_commits=[dict(before_sha256="x", after_sha256="x")])
        case["status_history"] = [dict(at_ns=t * SECOND, value=dict(state=state)) for t, state in
                                  ((5, "RUNNING"), (16, "CANCELLED"), (20, "RUNNING"), (40, "SUCCEEDED"))]
        verify.check_enospc_retry(e)
        case["status_history"].insert(1, dict(at_ns=12 * SECOND, value=dict(state="FAILED")))
        with self.assertRaisesRegex(verify.Failure, "gave up"):
            verify.check_enospc_retry(e)
        case["status_history"].pop(1)
        e.audit = lambda case: [dict(at_ns=12 * SECOND, record=dict(event="step_begin", step=step + 1))]
        with self.assertRaisesRegex(verify.Failure, "advanced"):
            verify.check_enospc_retry(e)


class RetentionTests(unittest.TestCase):
    def setUp(self):
        self.e, self.case = evidence()
        self.case["config"]["checkpoint"]["keep_last"] = 1
        self.observation = dict(observed_ns=100 * SECOND, last_commit_ns=20 * SECOND, listed_steps=[19],
                                actual_steps=[19], orphan_paths_after_60s=[], listings=[], quarantined=[])
        self.case.update(commits=[commit(9, 5 * SECOND), commit(19, 20 * SECOND)], retention=self.observation,
                         recoveries=[dict(started_ns=15 * SECOND)], restore_reads=[])

    def timeline(self, old=30, orphan=75):
        records = []
        for when, op, name, target in ((4, "mkdir", "9", None), (10, "mkdir", "tmp", None),
                                      (19, "mkdir", "19", None), (old, "rename", "9", ".deleted"),
                                      (old, "rmdir", ".deleted", None), (orphan, "rmdir", "tmp", None),
                                      (orphan + 1, "mkdir", "tmp", None), (99, "rmdir", "tmp", None)):
            records.append(dict(t_ns=when * SECOND, op=op, path="/ckpt/one/" + name, errno=0,
                                seq=len(records), to="/ckpt/one/" + str(target)))
        self.observation["entries"] = checkpoint_entries(records, "one")
        verify._check_retention(self.e, self.case)
        self.assertEqual(self.e.owed, [])

    def test_per_commit_directory_deadline_and_pinned_restore(self):
        self.timeline()
        with self.assertRaisesRegex(verify.Failure, "cleanup late"):
            self.timeline(old=35)
        self.case["restore_reads"] = [dict(step=9, open_ns=19 * SECOND, close_ns=33 * SECOND)]
        self.timeline(old=35)
        self.case["restore_reads"] = [dict(step=9, open_ns=t * SECOND, close_ns=(t + 3) * SECOND)
                                      for t in (26, 28)]
        self.timeline(old=35)
        with self.assertRaisesRegex(verify.Failure, "cleanup late"):
            self.timeline(old=36)

    def test_per_commit_listing_uses_request_time(self):
        sample = dict(requested_ns=29 * SECOND, at_ns=33 * SECOND, steps=[9, 19])
        self.observation["listings"].append(sample)
        self.timeline()
        sample["requested_ns"] = 31 * SECOND
        with self.assertRaisesRegex(verify.Failure, "listing still includes"):
            self.timeline()

    def test_recovery_cleanup_is_timed_even_when_the_final_directory_is_clean(self):
        self.timeline(orphan=74)  # a new temporary directory can reuse the old name
        with self.assertRaisesRegex(verify.Failure, "60s after recovery"):
            self.timeline(orphan=76)

    def test_quarantined_checkpoint_can_move_again_after_recovery(self):
        self.case["mutations"] = [dict(step=9, at_ns=12 * SECOND)]
        self.observation["entries"] = [
            dict(name="9", origin=1, start_ns=4 * SECOND, end_ns=16 * SECOND),
            dict(name=".bad", origin=1, start_ns=16 * SECOND, end_ns=90 * SECOND)]
        verify._check_retention(self.e, self.case)
        self.assertEqual(self.e.owed, [])
