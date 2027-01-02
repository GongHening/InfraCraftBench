"""What has to follow a kill and a loss of power: the predicates on synthetic captures of a correct platform
and of defective ones, and the observer's faults on a fake node."""
from copy import deepcopy
import hashlib
from itertools import count
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from test_admission import evidence, job, reply, verify
from test_faults import SECOND, commit, event, recovery
from test_snapshot_capture import observer

native = observer.native


def attempt(name, pid, start):
    return dict(attempt_id=name, pid=pid, start_ns=start * SECOND)


def delivered(plan, at, **fields):
    """The observer's record of a planned kill of one process."""
    return dict(plan, signal=9, syscall_result=0, wait_status_signal=9, at_ns=int(at * SECOND), phase_witness={"pid": 1},
                observed_trigger_step=plan["trigger_step"], **fields)


def read(step, pid, at, *valid):
    return dict(step=step, pid=pid, open_ns=at * SECOND, close_ns=at * SECOND + 1, sut_path=f"/data/ckpt/one/{step}",
                valid_committed_steps_at_open=list(valid), invalid_steps_at_open=[])


def restart(seq, reason, previous):
    return event(seq, "restart", reason=reason, previous_attempt_id=previous)


def ended(*states):
    return [dict(at_ns=(i + 1) * 100 * SECOND, value=job(state), live_worker_pids=[]) for i, state in enumerate(states)]


class Verdicts(unittest.TestCase):
    def fails(self, check, message):
        with self.assertRaisesRegex(verify.Failure, message):
            check(self.e)

    def missing(self, check, message):
        with self.assertRaisesRegex(verify.MissingEvidence, message):
            check(self.e)


class KillTests(Verdicts):
    """kill-17-1: worker a dies before its first step, the runner during step 19, worker c during step 35 and
    the runner again while it puts d in place."""

    def setUp(self):
        self.e, self.case = evidence(case_id="kill-17-1")
        faults = self.e.expected["kill-17-1"]["faults"]
        self.case.update(
            status_history=ended("RUNNING", "SUCCEEDED"), overlapping_worker_intervals=[],
            faults=[delivered(plan, at) for plan, at in zip(faults, (2, 40, 90, 93))],
            attempts=[attempt(*row) for row in (("a", 1, 1), ("b", 2, 3), ("c", 3, 43), ("d", 4, 92), ("e", 5, 96))],
            commits=[commit(step, at * SECOND) for step, at in ((9, 20), (19, 60), (29, 80), (39, 120))],
            restore_reads=[read(9, 3, 45, 9), read(29, 5, 98, 9, 19, 29)],
            recoveries=[recovery(None, 3 * SECOND, attempt="b"),
                        recovery(9, 43 * SECOND, "runner_killed", "c", fault=1),
                        dict(recovery(None, 92 * SECOND, attempt="d", fault=2), first_step=None),
                        recovery(29, 96 * SECOND, "runner_killed", "e", fault=3)],
            events=[restart(2, "worker_killed", "a"), restart(3, "runner_killed", "b"),
                    restart(4, "worker_killed", "c"), restart(5, "runner_killed", "d")])

    def test_every_planned_kill_has_one_judge(self):
        for plan in verify.cases():
            if plan["kind"] in ("kill", "power"):
                e, case = evidence(case_id=plan["id"])
                shares = [verify._kills(e, case, owner) for owner in ("kills", "takeover", "windows")]
                self.assertEqual(sorted(sum(shares, [])), list(range(len(plan["faults"]))))
        self.assertEqual(verify._kills(self.e, self.case, "takeover"), [2, 3])

    def test_a_check_waits_only_for_the_cases_with_its_own_kills(self):
        other = next(plan for plan in verify.cases() if plan["id"] == "kill-17-6")
        self.e.expected[other["id"]] = other                    # planned and not collected
        verify.check_takeover(self.e)
        for check in (verify.check_kills, verify.check_commit_windows):
            self.missing(check, "not collected: kill-17-6")

    def test_a_kill_is_followed_by_an_attempt_from_the_newest_commit(self):
        verify.check_kills(self.e)
        for change, message in ((dict(source_step=None, first_step=0), "newest valid"), (dict(first_step=11), "restored step"),
                                (dict(started_ns=71 * SECOND), "too late"), (dict(fault=7), "no attempt was started")):
            kept = dict(self.case["recoveries"][1])
            self.case["recoveries"][1].update(change)
            self.fails(verify.check_kills, message)
            self.case["recoveries"][1] = kept

    def test_an_undelivered_kill_is_not_charged_to_the_submission(self):
        self.case["faults"][1]["wait_status_signal"] = None
        self.missing(verify.check_kills, "did not end its target")
        del self.case["faults"][1:]
        self.missing(verify.check_kills, "kill 2 was not delivered")

    def test_an_overlap_belongs_to_the_kill_before_it(self):
        overlap = dict(from_ns=43 * SECOND)
        self.case["overlapping_worker_intervals"] = [overlap]
        self.fails(verify.check_kills, "overlapped")
        verify.check_takeover(self.e)
        overlap["from_ns"] = 96 * SECOND
        verify.check_kills(self.e)
        self.fails(verify.check_takeover, "overlapped")

    def test_a_lost_replacement_is_replaced_and_counted_once(self):
        verify.check_takeover(self.e)
        events = self.case["events"]
        for wrong, message in (
                (events[:3], "in order"),                                              # forgotten
                (events[:3] + [restart(5, "runner_killed", "c")], "in order"),         # the replacement had no record
                (events[:3] + [restart(5, "worker_killed", "c")] + events[3:], "exactly one restart")):    # twice
            self.case["events"] = wrong
            self.fails(verify.check_takeover, message)
        self.case["events"] = events
        last = self.case["recoveries"].pop()
        self.fails(verify.check_takeover, "no attempt was started")
        self.case["recoveries"].append(dict(last, source_step=19, first_step=20))
        self.fails(verify.check_takeover, "newest valid")
        self.case["recoveries"][-1] = last
        self.case["status_history"] = ended("RUNNING", "FAILED")
        self.fails(verify.check_takeover, "did not finish")
        verify.check_kills(self.e)                         # has judged its own kills all the same


class WindowTests(Verdicts):
    """kill-17-6 keeps one checkpoint: worker a dies while it writes checkpoint 29, b before the name of
    checkpoint 39 is flushed, c after checkpoint 49 and d before the final model is there."""

    def setUp(self):
        self.e, self.case = evidence(case_id="kill-17-6")
        faults = self.e.expected["kill-17-6"]["faults"]
        self.case.update(
            status_history=ended("RUNNING", "SUCCEEDED"), overlapping_worker_intervals=[],
            faults=[delivered(plan, at) for plan, at in zip(faults, (30, 60, 80.5, 99))],
            attempts=[attempt(*row) for row in (("a", 1, 1), ("b", 2, 32), ("c", 3, 62), ("d", 4, 82), ("e", 5, 101))],
            commits=[commit(step, at * SECOND) for step, at in ((9, 10), (19, 20), (29, 45), (39, 60), (49, 80), (59, 95), (60, 98))],
            restore_reads=[read(19, 2, 34, 19), read(39, 3, 65, 29, 39), read(49, 4, 84, 49), read(60, 5, 103, 60)],
            recoveries=[recovery(19, 32 * SECOND, attempt="b"), recovery(39, 62 * SECOND, attempt="c", fault=1),
                        recovery(49, 82 * SECOND, attempt="d", fault=2),
                        dict(recovery(60, 101 * SECOND, attempt="e", fault=3), first_step=None)],
            checkpoint_views=[dict(at_ns=70 * SECOND, cli_steps=[39], http_steps=[39], invalid_steps=[])],
            retention=dict(observed_ns=165 * SECOND, last_commit_ns=98 * SECOND, actual_steps=[60], listed_steps=[60],
                           orphan_paths_after_60s=[], listings=[], quarantined=[]))
        self.case["faults"][1]["listed_ns"] = [66 * SECOND]
        self.case["faults"][0]["phase_witness"] = dict(kind="volume-gate", op="write", when="after", step=29,
                                                       path="/data/ckpt/one/staging/model.safetensors", offset=0,
                                                       write_ns=29 * SECOND, at_ns=29 * SECOND, bytes=4096, raw_seq=4)
        self.interrupted = self.case["commits"][3]
        self.interrupted["durable_ns"] = 64 * SECOND           # flushed by the attempt that came next
        self.case["retention"]["entries"] = [
            dict(name=str(c["step"]), origin=i, start_ns=c["publish_ns"],
                 end_ns=self.case["commits"][i+1]["durable_ns"] + 1 if c["step"] != 60 else None)
            for i, c in enumerate(self.case["commits"])]

    def test_a_commit_is_not_a_shard_write(self):
        self.case["faults"][0]["phase_witness"] = dict(kind="commit", step=29)
        self.missing(verify.check_kills, "missed the shard-write window")

    def test_a_visible_checkpoint_is_flushed_before_it_is_used(self):
        verify.check_kills(self.e)
        verify.check_commit_windows(self.e)
        self.case["faults"][1]["listed_ns"] = [61 * SECOND, 66 * SECOND]
        self.fails(verify.check_commit_windows, "listed before")
        self.case["faults"][1]["listed_ns"] = []
        self.case["restore_reads"][1] = read(39, 3, 63, 29)
        self.fails(verify.check_commit_windows, "read before")
        self.interrupted["durable_ns"] = verify.NEVER_NS
        self.fails(verify.check_commit_windows, "read before")

    def test_a_platform_may_drop_what_was_not_flushed(self):
        self.interrupted["durable_ns"] = verify.NEVER_NS
        self.case["commits"].insert(4, commit(39, 75 * SECOND))
        self.case["retention"]["entries"][2]["end_ns"] = 75 * SECOND + 1
        self.case["faults"][1]["listed_ns"], self.case["checkpoint_views"] = [76 * SECOND], []
        self.case["restore_reads"][1] = read(29, 3, 65, 29)
        self.case["recoveries"][1].update(source_step=29, first_step=30)
        verify.check_commit_windows(self.e)

    def test_only_the_interrupted_step_is_left_to_the_windows(self):
        view = dict(at_ns=61 * SECOND, cli_steps=[39], http_steps=[39], invalid_steps=[])
        verify._check_listed_steps(self.e, self.case, [view])
        view.update(at_ns=94 * SECOND, cli_steps=[59], http_steps=[59])
        with self.assertRaisesRegex(verify.Failure, "uncommitted"):
            verify._check_listed_steps(self.e, self.case, [view])

    def test_the_end_of_the_job_survives_a_kill(self):
        for change, message in ((dict(source_step=49, first_step=50), "newest valid"), (dict(first_step=60), "restored step")):
            kept = dict(self.case["recoveries"][3])
            self.case["recoveries"][3].update(change)
            self.fails(verify.check_commit_windows, message)
            self.case["recoveries"][3] = kept
        for field, value, message in (("actual_steps", [59, 60], "keep_last"), ("listed_steps", [59, 60], "keep_last"),
                                      ("orphan_paths_after_60s", ["/data/ckpt/one/.old"], "incomplete checkpoint")):
            kept, self.case["retention"][field] = self.case["retention"][field], value
            self.fails(verify.check_commit_windows, message)
            self.case["retention"][field] = kept
        self.case["status_history"] = ended("RUNNING", "FAILED")
        self.fails(verify.check_commit_windows, "did not finish")

    def test_a_job_that_was_finished_without_its_worker_has_nothing_to_recover(self):
        self.case["faults"][3].update(signal=None)
        self.case["recoveries"].pop()
        verify.check_commit_windows(self.e)
        self.case["faults"][3]["phase"] = "published"
        self.missing(verify.check_commit_windows, "not the planned one")


class PowerLossTests(Verdicts):
    """A job of six steps with a checkpoint after every second one. The power goes off during step 3; attempt
    b goes on after checkpoint 1. Job two was submitted right before that and is cancelled afterwards."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.e, case = evidence("power")
        self.case, self.e.root = case, Path(tmp.name)
        plan = self.e.expected[case["id"]]
        plan["job"].update(max_steps=6, checkpoint=dict(interval_steps=2, keep_last=2))
        plan["faults"] = plan["faults"][:1]
        plan["faults"][0]["trigger_step"] = 3
        digest = hashlib.sha256(b"{}").hexdigest()
        kinds = (("submitted", {}), ("running", {}), ("checkpoint_committed", dict(step=1, manifest_sha256=digest)),
                 ("restart", dict(reason="runner_killed", previous_attempt_id="a")), ("recovery", dict(from_step=1, next_step=2)),
                 ("checkpoint_committed", dict(step=3, manifest_sha256=digest)),
                 ("checkpoint_committed", dict(step=5, manifest_sha256=digest)), ("succeeded", {}))
        events = [event(seq, kind, **details) for seq, (kind, details) in enumerate(kinds)]
        ran = [("a", step) for step in (0, 1, 2)] + [("b", step) for step in (2, 3, 4, 5)]
        metrics = [dict(step=step, attempt_id="a" if step < 2 else "b", loss_global=1.0, loss_rank=1.0, lr=1.0) for step in range(6)]
        logs = [dict(offset=2 * i, stream="stdout", text=f"{step}\n") for i, (_, step) in enumerate(ran)]
        commits = [commit(step, at * SECOND, snapshot=str(step)) for step, at in ((1, 10), (3, 40), (5, 60))]
        for step in (1, 3, 5):
            (self.e.root / str(step)).mkdir()
            (self.e.root / str(step) / "manifest.json").write_text("{}")
        text = "\n".join([
            'train_steps_total{job="one"} 6', 'train_step_duration_seconds{job="one",rank="0"} 1',
            'train_checkpoints_total{job="one",result="committed"} 3', 'train_checkpoints_total{job="one",result="failed"} 0',
            'train_restarts_total{job="one",reason="worker_killed"} 0', 'train_restarts_total{job="one",reason="runner_killed"} 1',
            *(f'train_jobs{{state="{s}"}} {int(s in ("SUCCEEDED", "CANCELLED"))}'
              for s in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"))])
        self.fault = dict(plan["faults"][0], signal=9, at_ns=20 * SECOND, ready_ns=23 * SECOND, killed=[7, 8],
                          volume=dict(mode="torn"), observed_trigger_step=3, phase_witness={"pid": 1},
                          shown=deepcopy(dict(events=events[:3], logs=logs[:3],
                                              metrics=metrics[:2] + [dict(metrics[2], attempt_id="a", loss_global=2.0)])))
        case.update(
            submit=reply(job_id="one", state="PENDING"), final=dict(durable_ns=70 * SECOND), fs_events=[],
            operations=[dict(op="cancel_pending", **reply(**job("CANCELLED", "two", "gpt-17-queued")))],
            queued_probe=dict(submit=reply(job_id="two", state="PENDING"), pending=job("PENDING", "two", "gpt-17-queued"),
                              primary=job("RUNNING"), worker_pids=[]),
            status_history=[dict(at_ns=2 * SECOND, value=job("RUNNING"), live_worker_pids=[1]),
                            dict(at_ns=90 * SECOND, value=dict(job("SUCCEEDED"), current_step=5), live_worker_pids=[])],
            events=events, events_after_runner_restart=deepcopy(events), metrics=metrics,
            metrics_after_runner_restart=deepcopy(metrics), logs=logs, commits=commits, faults=[self.fault],
            attempts=[attempt("a", 1, 3), attempt("b", 2, 24)], overlapping_worker_intervals=[],
            restore_reads=[read(1, 2, 26, 1)], recoveries=[recovery(1, 24 * SECOND, "runner_killed", "b")],
            captured_worker_output=[dict(stream=stream, pid=pid, text=text) for stream, pid, text in
                                    (("stdout", 1, "0\n1\n2\n"), ("stderr", 1, ""), ("stdout", 2, "2\n3\n4\n5\n"), ("stderr", 2, ""))],
            known_job_states=["SUCCEEDED", "CANCELLED"], prometheus=text, prometheus_after_runner_restart=text)
        rows = []
        for index, (owner, step) in enumerate(ran):
            rows += [dict(at_ns=(index * 2 + at) * SECOND, record=dict(event=kind, attempt_id=owner, step=step, loss_hex="0000803f",
                                                                       lr_hex="000000000000f03f"))
                     for kind, at in (("step_begin", 1), ("step_end", 2))]
        self.e.audit, self.e.audit_timed = lambda case: rows, lambda case: True

    def test_what_was_shown_before_is_there_afterwards(self):
        verify.check_power_loss(self.e)
        shown = self.fault["shown"]
        for change, message in (
                (lambda: shown["events"].append(event(3, "checkpoint_committed", step=3)), "events shown"),
                (lambda: shown["events"][2]["details"].update(step=0), "events shown"),
                (lambda: shown["logs"].append(dict(offset=6, stream="stderr", text="warning\n")), "log text shown"),
                (lambda: shown["metrics"][1].update(loss_global=3.0), "metric rows shown")):
            kept = deepcopy(shown)
            change()
            self.fails(verify.check_power_loss, message)
            shown.update(kept)

    def test_what_a_command_answered_holds_afterwards(self):
        for field, value, message in (("pending", job("RUNNING", "two", "gpt-17-queued"), "not observable"),
                                      ("worker_pids", [99], "started a worker")):
            kept, self.case["queued_probe"][field] = self.case["queued_probe"][field], value
            self.fails(verify.check_power_loss, message)
            self.case["queued_probe"][field] = kept
        self.case["known_job_states"] = ["SUCCEEDED", "PENDING"]
        self.fails(verify.check_power_loss, "came back")
        self.case["known_job_states"] = ["SUCCEEDED", "CANCELLED"]
        self.case["unusable_answers"] = dict(queued_probe="read-only API does not answer GET /api/v1/jobs/two")
        self.fails(verify.check_power_loss, "does not answer")
        del self.case["unusable_answers"], self.case["operations"][0]
        self.missing(verify.check_power_loss, "probe missing")

    def test_the_platform_comes_back_by_itself(self):
        self.fault["ready_ns"] = self.fault["at_ns"] + 110 * SECOND      # a slow start is not a slow recovery
        self.case["recoveries"][0]["started_ns"] = self.fault["ready_ns"] + 29 * SECOND
        verify.check_power_loss(self.e)
        self.case["recoveries"][0]["started_ns"] += 2 * SECOND
        self.fails(verify.check_power_loss, "too late")
        self.fault["deploy_error"] = "deploy.sh start did not reach readiness within 120 s"
        self.fails(verify.check_power_loss, "did not come back")

    def test_the_finished_job_is_exact(self):
        text = self.case["prometheus"]
        for name in ("prometheus", "prometheus_after_runner_restart"):
            self.case[name] = text.replace('reason="runner_killed"} 1', 'reason="runner_killed"} 2')
        self.fails(verify.check_power_loss, "restart counter")
        self.case.update(prometheus=text, prometheus_after_runner_restart=text)
        self.case["metrics"][2] = dict(self.case["metrics"][2], attempt_id="a")
        self.case["metrics_after_runner_restart"] = self.case["metrics"]
        self.fails(verify.check_power_loss, "stale attempt")

    def test_the_common_checks_leave_this_job_alone(self):
        self.fault["shown"]["events"].append(event(3, "checkpoint_committed", step=3))
        self.case["events"][4]["type"] = "checkpoint_corrupt"
        for check in (verify.check_lifecycle, verify.check_metrics, verify.check_observability):
            self.missing(check, ".")

    def test_a_cut_that_was_not_made_is_not_judged(self):
        self.fault["killed"] = []
        self.missing(verify.check_power_loss, "did not end its target")

    def test_only_the_attempt_of_the_power_loss_may_lack_its_end(self):
        def logged(*texts):
            self.case["logs"] = [dict(offset=i, stream="stdout", text=text) for i, text in enumerate(texts)]
            verify._check_logs(self.case)
        rest, rows = "2\n3\n4\n5\n", self.fault["shown"]["logs"]
        for shown, kept in enumerate(("", "0\n1", "0\n1\n", "0\n1\n2\n")):        # rows that had been shown, text kept
            self.fault["shown"]["logs"] = rows[:shown]
            logged(kept, rest)
        # Row 2 had been shown. The same line of the next attempt does not make up for it.
        for lost in (("0\n1\n", rest), ("0\n2\n", rest), ("0\n1\n2\n", rest[:-2]), ("0\n1\n2\n", rest, "5\n"),
                     (rest, "0\n1\n2\n")):
            with self.subTest(lost=lost), self.assertRaisesRegex(verify.Failure, "do not match"):
                logged(*lost)
        self.fault["target"] = "worker"
        with self.assertRaisesRegex(verify.Failure, "do not match"):
            logged("0\n1\n", rest)


class ObserverTests(unittest.TestCase):
    """The faults only this observer can deliver, on a node whose volume and processes are made up."""

    def setUp(self):
        begin = dict(pid=88, at_ns=5, record=dict(seq=6, event="step_begin"))
        self.node = Mock(commits=[], audit=SimpleNamespace(records=SimpleNamespace(items=[])),
                         workers=SimpleNamespace(attempts=[], live=lambda name: [88] if name == "one" else []))
        self.node.oplog = SimpleNamespace(published=[], drain=lambda: True)
        self.node.kill.side_effect = self.kill
        self.node.held.side_effect = lambda: self.operations.pop(0) if self.operations else dict(hit=False)
        self.operations, self.killed = [], []
        self.probe = observer.ContainerCase(self.node, {"faults": []}, {})
        self.probe.job_id, self.probe.timeout, self.probe.audit_wait = "one", 10, Mock(return_value=begin)
        self.probe.stalled = lambda: None

    def kill(self, pid, release):
        self.killed.append((pid, release))
        release()
        return dict(signal=9, syscall_result=0, wait_status_signal=9, at_ns=native.now(), pid=pid)

    @staticmethod
    def held(op, path="/state/jobs.db", pid=88):
        """What the volume answers while the gate holds an operation."""
        return dict(hit=True, op=op, path=path, pid=pid, t_ns=7)

    def test_the_worker_dies_at_the_operation_that_names_the_checkpoint(self):
        fault = dict(kind="SIGKILL", target="worker", phase="published", trigger_step=39)
        # The flush of something else is held first; the checkpoint has its name only with the second one.
        first, second = self.held("fsync"), self.held("rename", "/ckpt/one/.staging")
        self.operations = [first, second]
        self.node.gate.side_effect = lambda **gate: self.node.oplog.published.append((9, "one", 39)) \
            if len(self.operations) == 1 else None
        self.probe.kill_fault(fault)
        self.assertEqual(self.killed, [(88, self.node.ungate)])
        self.assertEqual(self.probe.faults[0]["phase_witness"]["op"], "rename")
        self.assertEqual([row["reason"] for row in self.probe.fault_targets], ["worker_killed"])

    def test_a_job_can_be_completed_without_a_worker(self):
        self.node.workers.live = lambda job: []
        self.node.commits.append(dict(step=60))
        self.probe.kill_fault(dict(kind="SIGKILL", target="worker", phase="completion", trigger_step=60))
        self.assertEqual((self.killed, self.probe.fault_targets), ([], []))
        self.assertIsNone(self.probe.faults[0]["signal"])
        self.node.ungate.assert_called()

    def test_a_window_that_never_opens_is_the_platforms(self):
        self.probe.stalled = lambda: "no process"
        with self.assertRaisesRegex(native.AgentFailure, "never reached: no process"):
            self.probe.kill_fault(dict(kind="SIGKILL", target="worker", phase="published", trigger_step=39))
        self.node.ungate.assert_called()

    def takeover(self, holds):
        """Run the double kill; `holds` says whether the runner is writing when its new worker is there."""
        first, second = (dict(kind="SIGKILL", target=target, phase=phase, trigger_step=35)
                         for target, phase in (("worker", "step_compute"), ("runner", "relaunch")))
        self.probe.plan["faults"] = [first, second]
        # The runner has been killed before and is only just on its way back.
        self.node.status.side_effect = [None, dict(ready=False, runner_pid=None), dict(ready=True, runner_pid=70)]
        self.probe.worker = Mock(return_value=dict(pid=88))
        self.node.sandbox.sut_pids.return_value = []
        self.node.workers.attempts.append(dict(job_id="one", pid=88, start_ns=1, attempt_id="a"))

        def replaced():
            self.node.workers.attempts.append(dict(job_id="one", pid=89, start_ns=native.now(), attempt_id="b"))
            return dict(hit=False)
        # A write from before the replacement is let go; the one after it is not.
        answers = [lambda: self.held("fsync", pid=70), replaced] + [lambda: self.held("write", pid=70)] * holds
        self.node.held.side_effect = lambda: answers.pop(0)() if answers else dict(hit=False)
        with patch.object(observer, "process_of", side_effect=lambda tid: tid), \
                patch.object(native, "start_ticks", return_value=3), patch.object(observer, "still_running", return_value=True):
            self.probe.kill_fault(first)
            self.probe.kill_fault(second)
        self.assertEqual([pid for pid, _ in self.killed], [88, 70])
        self.assertEqual([row["reason"] for row in self.probe.fault_targets], ["worker_killed", "runner_killed"])
        self.assertEqual(self.probe.faults[1]["phase_witness"]["attempt_id"], "b")
        return self.killed[1][1], self.probe.faults[1]["phase_witness"]["held"]

    def test_the_write_in_progress_dies_with_the_runner(self):
        release, held = self.takeover(holds=True)
        self.assertIs(release, self.node.abandon)
        self.assertEqual(held, dict(op="write", path="/data/state/jobs.db"))

    def test_a_runner_that_writes_nothing_more_dies_all_the_same(self):
        release, held = self.takeover(holds=False)
        self.assertIs(release, self.node.ungate)
        self.assertIsNone(held)

    def test_a_runner_that_does_not_come_back_is_the_platforms(self):
        self.node.status.return_value = None
        with patch.object(observer.time, "sleep"), patch.object(observer.time, "monotonic", side_effect=count(0, 50)), \
                self.assertRaisesRegex(native.AgentFailure, "names no runner"):
            self.probe.target_pid("runner")
        self.assertEqual(self.node.status.call_count, 3)

    def test_the_second_kill_needs_the_first(self):
        with self.assertRaises(native.InfraError):
            self.probe.kill_fault(dict(kind="SIGKILL", target="runner", phase="relaunch", trigger_step=35))

    def test_the_last_cancellation_finds_the_worker_waiting_for_space(self):
        fault, done = dict(kind="ENOSPC", trigger_step=29), []
        self.probe.plan.update(kind="operations", faults=[fault])
        self.probe.query = Mock()
        self.probe.wait_state = lambda states, timeout: done.append(states)
        with patch.object(native.Case, "operate", lambda case, name, *rest, **settle: done.append(name)), \
                patch.object(native.Case, "enospc_fault", lambda case, fault: done.append(fault["trigger_step"])):
            self.probe.enospc_fault(fault)                       # as a stage of its own it would come too early
            for name in ("resume_running_rejected", "resume_succeeded_rejected"):
                self.probe.operate(name, "resume", "one")
            self.probe.plan["kind"] = "enospc_fail"
            self.probe.enospc_fault(fault)
        self.assertEqual(done, ["resume_running_rejected", 29, "cancel_blocked", ("CANCELLED", "FAILED"), "resume_blocked",
                                "resume_succeeded_rejected", 29])
        self.probe.query.assert_called_once_with()

    def power_fault(self):
        """A planned loss of power, on a node that answers everything the driver asks around it."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.probe.plan["job"] = dict(name="gpt-17")
        self.probe.everything = Mock(side_effect=lambda *query: [query[0]])
        self.node.sandbox.tmp = Path(tmp.name)
        self.node.cli.return_value = reply(job_id="two", state="PENDING")
        self.node.http.return_value = 200, job("CANCELLED", "two")
        self.node.get.side_effect = lambda path: path
        self.node.cut_power.return_value = dict(at_ns=9, killed=[1], volume=dict(mode="torn"))
        return dict(kind="SIGKILL", target="node", phase="step_compute", trigger_step=31)

    def test_a_second_job_waits_over_the_first_loss_of_power(self):
        fault = self.power_fault()
        self.probe.kill_fault(fault)
        self.probe.kill_fault(fault)
        self.assertEqual([name for name, _, _ in self.node.method_calls if name in ("cli", "cut_power", "deploy")],
                         ["cli", "cut_power", "deploy", "cli", "cut_power", "deploy"])
        self.assertEqual([call.args[:2] for call in self.node.cli.call_args_list],
                         [("submit", "/tmp/second.json"), ("cancel", "two")])
        self.assertEqual([row["op"] for row in self.probe.operations], ["cancel_pending"])
        self.assertEqual(self.probe.extra["queued_probe"], dict(
            submit=self.node.cli.return_value, pending="/api/v1/jobs/two", primary="/api/v1/jobs/one"))

    def test_a_job_that_was_lost_with_the_power_is_an_unusable_answer(self):
        fault = self.power_fault()
        self.node.get.side_effect = native.AgentFailure("does not answer")
        self.probe.kill_fault(fault)
        self.assertEqual(self.probe.unusable, dict(queued_probe="does not answer"))
        self.assertEqual([row["op"] for row in self.probe.operations], ["cancel_pending"])

    def test_only_the_case_job_publishes_evidence(self):
        node = object.__new__(observer.ContainerNode)
        with patch.object(native.Node, "on_durable") as kept:
            for current, owner in ((None, "one"), ("one", "one"), ("one", "two")):
                node.job_id = current
                node.on_durable(dict(job_id=owner))
        self.assertEqual(kept.call_count, 2)

    def test_a_platform_that_stays_down_after_a_power_loss(self):
        fault = self.power_fault()
        self.probe.kill_fault(fault)
        self.assertEqual(self.probe.faults[0]["shown"], dict(events=["events"], logs=["logs"], metrics=["metrics"]))
        self.assertIn("ready_ns", self.probe.faults[0])
        self.node.deploy.side_effect = native.AgentFailure("not ready")
        with self.assertRaises(native.AgentFailure):
            self.probe.kill_fault(fault)
        self.assertEqual(self.probe.faults[1]["deploy_error"], "not ready")
        self.assertNotIn("ready_ns", self.probe.faults[1])

    def test_nothing_of_the_platform_outlives_the_power(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "cgroup").mkdir()
            (root / "tmp/run").mkdir(parents=True)
            (root / "tmp/run/runner.pid").write_text("7")
            (root / "tmp/link").symlink_to(root / "cgroup")
            processes = [subprocess.Popen(["sleep", "60"]) for _ in range(2)]
            self.addCleanup(lambda: [(process.kill(), process.wait()) for process in processes])
            calls = []

            def volume(method, path, body):
                calls.append((path, body, [process.pid for process in processes if native.process_state(process.pid)[0] != "Z"]))
                return dict(mode="torn") if path == "/crash" else {}
            node = object.__new__(observer.ContainerNode)
            node.sandbox = SimpleNamespace(cgroup=root / "cgroup", tmp=root / "tmp", data=SimpleNamespace(call=volume),
                                           sut_pids=lambda: [process.pid for process in processes])
            cut = node.cut_power(seed=31)
            self.assertEqual(cut["killed"], sorted(process.pid for process in processes))
            self.assertEqual(calls[0][:2], ("/unblock", {"abandon": True}))
            self.assertEqual(calls[-1], ("/crash", {"mode": "torn", "seed": 31}, []))
            self.assertEqual((root / "cgroup/cgroup.freeze").read_text(), "0")
            self.assertEqual(list((root / "tmp").iterdir()), [])


if __name__ == "__main__":
    unittest.main()
