"""How the driver delivers the planned faults, what a loss of power undoes, and which attempt follows which fault."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock, patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE / "python"), str(HERE / "grading")]
try:
    import plan
    from multinode import multinode_faults, multinode_power, multinode_queries, multinode_takeover
    from multinode.multinode_capacity import CapacityFault
    from multinode.multinode_cases import fault_sequence
    from multinode.multinode_faults import Corruption, Fault, FaultSequence, Kill, Site, Stop, proxy_gates
    from multinode.multinode_observe import identity
    from multinode.multinode_operations import JobActions
    from multinode.multinode_power import PowerLoss, take_back, unflushed_names
    from multinode.multinode_probe import SubmissionFailure
    from multinode.multinode_takeover import Takeover
    from multinode.multinode_training import bind_recovery
finally:
    del sys.path[:2]


class WithDirectory(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def site(self, *, network=None, nodes=None, audit=None, storage=None, **fields):
        return Site(network, nodes or {}, audit, storage, self.root, "", **fields)

    def process(self):
        child = subprocess.Popen(["sleep", "60"])
        self.addCleanup(lambda: (child.kill(), child.wait()))
        return child


class SequenceTests(WithDirectory):
    def test_every_planned_fault_has_its_kind_and_its_gate(self):
        kinds = {}
        for case in plan.cases():
            gates = [gate and Mock() for gate in proxy_gates(case)]
            faults = fault_sequence(case, "j", self.site(storage=SimpleNamespace(gates=gates)), self.root, 10,
                                    runtime=None, grader_dir=None).faults
            if faults:
                kinds[case["id"]] = [type(fault) for fault in faults]
                self.assertEqual([planned for fault in faults for planned in fault.planned], case["faults"])
                self.assertEqual([fault.gate for fault in faults for _ in fault.planned], gates)
                self.assertEqual(len({fault.output for fault in faults}), len(faults))
            if case["kind"] == "power":
                self.assertEqual([fault.queue_job for fault in faults], [True, False])
        self.assertEqual(kinds, {
            "kill-17-1": [Kill, Takeover], "kill-17-6": [Kill] * 3, "power-17": [PowerLoss] * 2,
            "corrupt-17-2": [Corruption] * 2, "rank-kill-17-0": [Stop, Kill, Kill], "enospc-retry-17": [CapacityFault],
            "enospc-fail-17": [CapacityFault], "operations-17": [CapacityFault]})

    def test_the_gates_around_a_publication(self):
        case = next(row for row in plan.cases() if row["id"] == "kill-17-6")
        published, after_commit, completion = proxy_gates(case)
        self.assertIsNone(after_commit)
        self.assertEqual((published["op"], completion["op"], completion["commit"]), ("renamed", "changed", 60))
        for name, expected in (("38", True), ("138", False), ("38/extra.json", False), (".staging-38-a", False)):
            self.assertIs(bool(re.search(published["path"], "ckpt/job-1/" + name)), expected)
        self.assertRegex("ckpt/job-1/.final.safetensors.tmp", completion["path"])

    def fault(self, *moments, planned=1, error=None, broken=False):
        """A fault that is delivered at the given moments, one for each planned row, and then may fail."""
        rows = [{"kind": "SIGKILL", "trigger_step": step} for step in range(planned)]
        fault = Fault({"job": {"world_size": 1}}, rows, "j", self.site(), self.root / "fault.json", 10, gate=Mock())

        def deliver():
            self.since.append(fault.since_ns)
            for row, at_ns in zip(rows, moments):
                fault.record(row, "a", at_ns)
            fault.broken = broken
            if error:
                raise error

        fault.deliver, self.since = deliver, []
        return fault

    def test_a_failed_fault_does_not_stop_the_next_one(self):
        first = self.fault(20, planned=2, error=SubmissionFailure("no other cohort"))
        second = self.fault(30)
        with FaultSequence([first, second]) as sequence:
            self.assertTrue(second.done.wait(5))
            rows = sequence.rows()
        self.assertEqual(self.since, [0, 20])
        self.assertEqual([(row.get("at_ns"), row.get("undelivered"), row.get("violation")) for row in rows],
                         [(20, None, None), (None, "no other cohort", True), (30, None, None)])
        for fault in (first, second):
            fault.gate.disarm.assert_called()

    def test_nothing_follows_when_the_deployment_is_gone(self):
        first = self.fault(20, error=SubmissionFailure("no start"), broken=True)
        second = self.fault(30)
        with FaultSequence([first, second]) as sequence:
            sequence.thread.join(5)
            self.assertEqual(str(sequence.broken()), "no start")
            delivered, missed = sequence.rows()
        self.assertIn("no start", delivered["observer_error"])
        self.assertTrue(delivered["violation"])
        self.assertFalse(missed["violation"])
        self.assertIn("still waited for", missed["undelivered"])

    def test_a_missing_gate_witness_is_an_observation_timeout(self):
        case = next(row for row in plan.cases() if row["kind"] == "rank_kill")
        fault = Stop(case, case["faults"][:1], "j", self.site(), self.root / "fault.json", 1, gate=Mock())
        fault.wait_phase = Mock(return_value=("a", []))
        fault.gate.wait.side_effect = TimeoutError()
        fault.run()
        fault.wait_phase.assert_called_once_with("checkpoint_ready", 39)
        fault.gate.wait.assert_called_once_with(30)
        fault.gate.disarm.assert_called_once_with()
        row, = fault.rows()
        self.assertFalse(row["violation"])
        self.assertRegex(row["undelivered"], "before_publish.*checkpoint 39.*30 s")
        self.assertEqual(json.loads(fault.output.read_text()), [row])

    def test_a_failed_disarm_or_trace_write_keeps_the_signal_and_its_diagnostic(self):
        for failure in ("disarm", "trace"):
            fault = self.fault(20)
            if failure == "disarm":
                fault.gate.disarm.side_effect = OSError("disarm failed")
            else:
                fault.output = self.root  # A directory cannot be the fault trace.
            with self.subTest(failure=failure):
                fault.run()
                row, = fault.rows()
                self.assertEqual(row["at_ns"], 20)
                self.assertIn(failure, row["observer_error"])
                self.assertFalse(row["violation"])
                self.assertEqual(fault.broken, failure == "disarm")
                self.assertTrue(fault.done.is_set())

    def test_a_fault_waits_for_an_attempt_that_began_after_the_one_before(self):
        audit = SimpleNamespace(
            condition=threading.Condition(),
            attempts={start: {"attempt_id": attempt, "start_ns": start} for attempt, start in (("a", 5), ("b", 30))},
            rows=[{"record": {"event": "step_begin", "step": 45, "job_id": job, "attempt_id": attempt, "rank": rank}}
                  for job, attempt in (("waiting", "c"), ("j", "a"), ("j", "b")) for rank in range(2)])
        fault = Fault({"job": {"world_size": 2}}, [], "j", self.site(audit=audit), self.root / "fault.json", .2)
        self.assertEqual(fault.wait_phase("step_begin", 45)[0], "a")
        fault.since_ns = 20
        self.assertEqual(fault.wait_phase("step_begin", 45)[0], "b")
        audit.rows.pop()  # One rank of b has not begun the step.
        with self.assertRaises(TimeoutError):
            fault.wait_phase("step_begin", 45)


class SignalTests(WithDirectory):
    """Signals to processes that stand for the ranks."""

    def rank(self, kind, **options):
        """A fault, the process it is aimed at, and what is on record of that process."""
        child = self.process()
        audit = SimpleNamespace(lock=threading.Lock(), rows=[], attempts={})
        node = SimpleNamespace(pids=lambda: [child.pid])
        planned = {"kind": "SIGNAL", "target": "worker", "rank": 0, "phase": "step_compute", "trigger_step": 45}
        fault = kind({"job": {"world_size": 1}}, [planned], "j", self.site(nodes={"worker-0": node}, audit=audit),
                     self.root / "fault.json", 10, **options)
        target = {"pid": child.pid, "start_time_ticks": identity(child.pid), "node": "worker-0"}
        fault.moment, fault.member = Mock(return_value=("a", {})), Mock(return_value=target)
        return fault, child, target

    def test_a_kill_reaches_the_step_or_nobody(self):
        fault, child, target = self.rank(Kill, gate=Mock(pending=True))
        fault.site.audit.rows.append({"record": {"event": "step_end", "step": 45, "attempt_id": "a"}})
        aim = "worker-0", child.pid, target["start_time_ticks"]
        with self.assertRaisesRegex(RuntimeError, "ended before the planned signal"):
            fault.strike(*aim, computing=("a", 45))
        with self.assertRaisesRegex(RuntimeError, "target process changed"):
            fault.strike("worker-0", child.pid, target["start_time_ticks"] + 1)
        self.assertIsNone(child.poll())
        fault.gate.release.assert_not_called()
        at_ns, ended_ns = fault.strike(*aim, computing=("b", 45))
        self.assertLess(at_ns, ended_ns)
        self.assertEqual(child.wait(5), -9)
        fault.gate.release.assert_called_once_with()

    def test_a_stopped_rank_is_let_go_on_if_nothing_replaces_it(self):
        fault, child, _ = self.rank(Stop)
        fault.later_ranks = Mock(return_value=[])
        with patch.object(multinode_faults, "REPLACEMENT_SECONDS", .1):
            fault.run()
        row, = fault.rows()
        self.assertGreater(row["continued_ns"], row["stopped_ns"])
        child.terminate()  # Does not end a stopped process.
        self.assertEqual(child.wait(5), -15)

    def test_only_completion_can_observe_an_exit_before_the_signal(self):
        for phase in ("completion", "after_commit"):
            fault, child, target = self.rank(Kill)
            fault.planned[0]["phase"] = phase

            def vanish(pid, **options):
                # The pidfd is open, but reading stat loses the race with exit.
                child.kill()
                child.wait(5)
                raise FileNotFoundError(f"/proc/{pid}/stat")

            with self.subTest(phase=phase), patch.object(multinode_faults, "identity", side_effect=vanish):
                fault.run()
                row, = fault.rows()
                if phase == "completion":
                    self.assertIsNone(row["signal"])
                    self.assertEqual(row["exit_observation"], "pidfd_exit")
                    self.assertEqual((row["pid"], row["start_time_ticks"], row["exit_observed_ns"]),
                                     (child.pid, target["start_time_ticks"], row["at_ns"]))
                else:
                    self.assertIn("undelivered", row)
                    self.assertFalse(row["violation"])

    def test_completion_does_not_excuse_a_live_or_changed_target(self):
        for failure in ("unreadable", "different birth", "different node"):
            fault, child, target = self.rank(Kill)
            fault.planned[0]["phase"] = "completion"
            if failure == "different node":
                fault.site.nodes["worker-0"].pids = lambda: []
            ticks = target["start_time_ticks"]
            sample = FileNotFoundError("stat") if failure == "unreadable" else ticks + (failure == "different birth")
            with self.subTest(failure=failure), patch.object(multinode_faults, "identity", side_effect=[sample]):
                fault.run()
                row, = fault.rows()
                self.assertIn("undelivered", row)
                self.assertFalse(row["violation"])
                self.assertIsNone(child.poll())

    def test_completion_checks_birth_even_when_the_pid_is_a_zombie(self):
        fault, child, target = self.rank(Kill)
        fault.planned[0]["phase"] = "completion"
        child.kill()
        # WNOWAIT leaves the dead process visible to the identity check.
        os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
        target["start_time_ticks"] += 1
        fault.run()
        row, = fault.rows()
        self.assertIn("target process changed", row["undelivered"])
        self.assertFalse(row["violation"])

    def test_a_stopped_rank_stays_stopped_until_it_is_replaced(self):
        fault, child, target = self.rank(Stop)

        def replace(*args):
            row, = fault.results
            self.assertEqual(row["stopped_threads"], [(child.pid, target["start_time_ticks"])])
            child.kill()
            return []

        fault.later_ranks = replace
        fault.run()
        row, = fault.rows()
        self.assertIsNone(fault.failure)
        self.assertEqual((row["signal"], row["continued_ns"]), (19, None))
        self.assertGreater(row["ended_ns"], row["stopped_ns"])
        self.assertEqual(child.wait(5), -9)

    def test_two_complete_thread_samples_are_required(self):
        fault, child, target = self.rank(Stop)
        ticks = target["start_time_ticks"]
        leader = {child.pid: (ticks, "T")}
        both = {**leader, child.pid + 1: (ticks + 1, "t")}
        samples = [{}, {}, leader, FileNotFoundError(), leader, both, ProcessLookupError(), both, both]
        with patch.object(multinode_faults, "thread_states", side_effect=samples) as scans, \
                patch.object(multinode_faults, "REPLACEMENT_SECONDS", 0):
            fault.run()
        row, = fault.rows()
        self.assertIsNone(fault.failure)
        self.assertEqual(scans.call_count, len(samples))
        self.assertEqual(row["stopped_threads"], [(child.pid, ticks), (child.pid + 1, ticks + 1)])
        self.assertGreater(row["continued_ns"], row["stopped_ns"])

    def test_a_sent_stop_survives_observer_errors_and_does_not_strand_the_process(self):
        for failure in ("gate", "settle", "replacement"):
            fault, child, _ = self.rank(Stop, gate=Mock(pending=True))
            if failure == "gate":
                fault.gate.release.side_effect = OSError("gate")
            elif failure == "settle":
                fault.settle = Mock(side_effect=RuntimeError("settle"))
            else:
                fault.later_ranks = Mock(side_effect=RuntimeError("replacement"))
            with self.subTest(failure=failure):
                fault.run()
                row, = fault.rows()
                self.assertEqual(row["signal"], 19)
                self.assertIn(failure, row["observer_error"])
                self.assertFalse(row["violation"])
                self.assertNotIn("undelivered", row)
                self.assertEqual(row["stopped_ns"] is None, failure != "replacement")
                self.assertGreater(row["continued_ns"], row["at_ns"])
                child.terminate()
                self.assertEqual(child.wait(5), -15)


class TakeoverTests(WithDirectory):
    """A missed injection is distinct from a witnessed late launch or a failed recovery."""

    def setUp(self):
        super().setUp()
        training = SimpleNamespace(output=SimpleNamespace(attached={(7, 1)}))
        self.fault = Takeover({"job": {"world_size": 4}}, [], "j", self.site(training=training),
                              self.root / "fault.json", 10)
        self.fault.stop = Mock(**{"is_set.return_value": False})
        self.fault.live_rank = Mock(return_value=True)
        self.ranks = [{"node": "worker-0", "pid": 7, "start_time_ticks": 1, "attempt_id": "b", "start_ns": 50}]
        self.hold = MagicMock(target="worker-3", targets={"worker-0": 30}, original={"captured_ns": 45},
                              problem=None, killed_ns=48, waiting_ns=None)
        self.hold.delivered.wait.return_value = self.hold.forwarded.wait.return_value = True

    def test_both_a_live_process_and_the_complete_request_are_needed(self):
        self.fault.later_ranks = Mock(return_value=self.ranks)
        self.hold.captured.is_set.return_value = True
        self.assertEqual(self.fault.wait_replacement("a", 20, self.hold), self.ranks)
        for ranks, ready, live in (([], True, True), (self.ranks, False, True), (self.ranks, True, False)):
            self.fault.later_ranks.return_value = ranks
            self.hold.captured.is_set.return_value = ready
            self.fault.live_rank.return_value = live
            with patch.object(multinode_takeover, "START_SECONDS", .01), self.assertRaisesRegex(
                    RuntimeError, "no live partial replacement") as raised:
                self.fault.wait_replacement("a", 20, self.hold)
            self.assertNotIsInstance(raised.exception, SubmissionFailure)

    def test_an_asynchronous_replacement_has_the_full_launch_window(self):
        self.fault.later_ranks = Mock(side_effect=[[], self.ranks])
        self.ranks[0]["start_ns"] = 4_000_000_000
        self.hold.captured.is_set.return_value = True
        with patch.object(multinode_takeover.time, "monotonic_ns", return_value=3_000_000_000):
            self.assertEqual(self.fault.wait_replacement("a", 20, self.hold), self.ranks)

    def test_a_new_rank_precedes_ack_and_release(self):
        self.hold.waiting_ns = 49
        self.ranks[0]["start_ns"] = 4_000_000_000
        self.fault.later_ranks = Mock(side_effect=[[], self.ranks])
        with patch.object(multinode_takeover.time, "monotonic_ns", return_value=3_000_000_000):
            late = self.fault.deliver_late({"a"}, self.hold)
        self.assertEqual((late["after_attempt"], late["after_start_ns"]), ("b", 4_000_000_000))
        self.assertEqual([action[0] for action in self.hold.mock_calls],
                         ["send.set", "delivered.wait", "release", "forwarded.wait"])

    def test_a_changed_serial_order_cannot_be_held_indefinitely(self):
        self.fault.later_ranks = Mock(return_value=[])
        self.hold.waiting_ns = self.hold.killed_ns + 1
        with patch.object(multinode_takeover.time, "monotonic_ns", return_value=31_000_000_000), self.assertRaisesRegex(
                RuntimeError, "30 s launch deadline"):
            self.fault.deliver_late({"a"}, self.hold)
        self.hold.send.set.assert_not_called()

    def test_ack_timeout_is_not_a_successful_delivery(self):
        self.fault.later_ranks = Mock(return_value=self.ranks)
        self.hold.delivered.wait.return_value = False
        with self.assertRaisesRegex(RuntimeError, "no full acknowledgment"):
            self.fault.deliver_late({"a"}, self.hold)
        self.hold.forwarded.wait.assert_not_called()


class PowerLossTests(WithDirectory):
    """What is left after a loss of power."""

    def setUp(self):
        super().setUp()
        self.job, self.lost, self.operations = self.root / "data/ckpt/j", self.root / "lost", []
        self.job.mkdir(parents=True)
        self.lost.mkdir()

    def log(self, op, at_ns, name="", *, enter_ns=None, **fields):
        path = "/shared/ckpt/j/" + name if name else "/shared/ckpt/j"
        self.operations.append({"op": op, "result": 0, "enter_ns": enter_ns or at_ns, "at_ns": at_ns, "path": path,
                                "raw_path": path, **fields})

    def create(self, name, at_ns):
        (self.job / name).mkdir()
        self.log("create", at_ns, name, inode=(self.job / name).stat().st_ino)

    def rename(self, old, new, at_ns):
        (self.job / old).rename(self.job / new)
        self.log("rename", at_ns, old, destination="/shared/ckpt/j/" + new, inode=(self.job / new).stat().st_ino)

    def undo(self):
        """The times of the changes that were undone, and the names left in the job directory."""
        changes = unflushed_names(self.operations, {"/shared/ckpt/j"})
        undone = take_back(changes, self.root / "data", self.lost)
        return [row["at_ns"] for row in undone], sorted(path.name for path in self.job.iterdir())

    def test_only_a_flush_keeps_a_name(self):
        self.create(".staging-9-a", 1)
        self.rename(".staging-9-a", "9", 2)
        self.log("fsync_dir", 4)
        self.create(".staging-19-a", 5)
        self.rename(".staging-19-a", "19", 6)
        self.create(".staging-29-a", 7)
        self.rename("9", ".trash-9", 8)  # To remove a checkpoint is no publication, and its files may be gone.
        self.assertEqual(self.undo(), ([7, 6, 5], [".trash-9"]))
        self.assertEqual(len(list(self.lost.iterdir())), 2)

    def test_a_flush_that_was_requested_before_the_rename_took_effect(self):
        self.create(".staging-9-a", 1)
        self.log("fsync_dir", 9, enter_ns=5)
        self.rename(".staging-9-a", "9", 6)
        self.assertEqual(self.undo(), ([6], [".staging-9-a"]))

    def test_another_node_flushes_the_directory_while_the_rename_reply_is_held(self):
        self.create(".staging-9-a", 1)
        self.rename(".staging-9-a", "9", 8)
        change = self.operations[-1]
        change.update(node="worker-0", pid=11, enter_ns=3)
        gate = {"pid": 11, "source": "ckpt/j/.staging-9-a", "path": "ckpt/j/9", "inode": change["inode"], "at_ns": 4}
        self.log("fsync_dir", 7, enter_ns=6, node="worker-1")
        self.assertEqual(unflushed_names(self.operations, {"/shared/ckpt/j"}, held=gate), [])
        self.operations.pop()
        undone = take_back(unflushed_names(self.operations, {"/shared/ckpt/j"}, held=gate), self.root / "data", self.lost)
        self.assertEqual(undone[0]["restored_inode"], gate["inode"])
        self.assertLess(undone[0]["at_ns"], undone[0]["undone_ns"])
        self.assertFalse((self.job / "9").exists())

    def test_a_name_that_was_taken_since_stays(self):
        for step in ("9", "19", "29"):
            self.create(".staging-" + step, 1)
        self.log("fsync_dir", 2)
        for step in ("9", "19", "29"):
            self.rename(".staging-" + step, step, 3)
        (self.job / "9").rename(self.root / "replaced")
        (self.job / "9").mkdir()
        (self.job / "19").rmdir()
        self.log("create", 5, inode=1)
        self.operations[-1]["raw_path"] = "/shared/ckpt/k/9"  # In the directory of another job.
        self.assertEqual(self.undo(), ([3], [".staging-29", "9"]))

    def planned_cut(self, index=0):
        case = next(row for row in plan.cases() if row["kind"] == "power")
        audit = SimpleNamespace(lock=threading.Lock(), rows=[])
        fault = PowerLoss(case, [case["faults"][index]], "j", self.site(audit=audit), self.root / f"cut-{index}.json", 1)
        fault.wait_phase = Mock(return_value=("a", []))
        fault.moment = Mock(return_value=("a", {}))
        fault.cut = Mock(return_value=(40, [7]))
        fault.undo = Mock(return_value=[])
        fault.start = Mock(return_value=60)
        return fault

    @staticmethod
    def answers():
        return [(200, {"job_id": "j", "state": "RUNNING"}), (200, {"items": []}),
                (200, {"items": [{"step": 0}], "next_step": None}),
                (200, {"items": [{"seq": 1}], "next_seq": None}), (200, {"items": [], "next_offset": None})]

    def test_reads_and_submission_precede_the_attempt_to_interrupt_computation(self):
        fault, order = self.planned_cut(), []
        fault.queue_job = True

        def observe(name, result):
            def call(*args):
                order.append(name)
                return result
            return call

        fault.shown = Mock(side_effect=observe("read", {}))
        fault.moment.side_effect = observe("step", ("a", {}))
        fault.cut.side_effect = observe("cut", (40, [7]))
        with patch.object(multinode_power, "JobActions") as actions:
            actions.return_value.queue.side_effect = observe("submit", ({}, "k"))
            fault.deliver()
        fault.wait_phase.assert_called_once_with("checkpoint_done", 27)
        self.assertEqual(order, ["read", "submit", "step", "cut"])

    def test_a_stale_step_after_the_queries_is_no_power_cut(self):
        fault = self.planned_cut()
        fault.queue_job = True
        fault.shown = Mock(return_value={})
        fault.site.audit.rows = [{"record": {"event": "step_end", "attempt_id": "a", "step": 31}}]
        with patch.object(multinode_power, "JobActions") as actions:
            actions.return_value.queue.return_value = ({}, "k")
            fault.run()
            actions.return_value.execute.assert_called_once_with("cancel_pending", "cancel", "k")
        row, = fault.rows()
        self.assertIn("missed the computation", row["undelivered"])
        self.assertFalse(row["violation"])
        self.assertFalse(fault.site.dark.is_set())
        fault.cut.assert_not_called()

    def test_a_missing_rollback_does_not_grade_recovery_from_the_wrong_state(self):
        fault = self.planned_cut(1)
        fault.gate = Mock(witness={"op": "rename"})
        fault.shown = Mock(return_value={})
        fault.run()
        row, = fault.rows()
        self.assertIn("could not be rolled back", row["observer_error"])
        self.assertFalse(row["violation"])
        self.assertTrue(fault.broken)
        fault.start.assert_not_called()

    def test_a_pre_cut_query_failure_has_one_cause_on_every_endpoint(self):
        for index, name in enumerate(("status", "checkpoints", "metrics", "events", "logs")):
            for error, violation in ((ConnectionRefusedError(), True), (TimeoutError(), True), ((503, {}), True),
                                     ((200, "incomplete"), True), (OSError(24, "descriptor limit"), False),
                                     (RuntimeError("capture capacity"), False)):
                replies = self.answers()
                replies[index] = error
                fault = self.planned_cut()
                with self.subTest(name=name, error=error), patch.object(multinode_queries, "http", side_effect=replies):
                    fault.run()
                    row, = fault.rows()
                    self.assertIn("undelivered", row)
                    self.assertEqual(row["violation"], violation)
                    fault.cut.assert_not_called()
                    self.assertFalse(fault.site.dark.is_set())

    def test_queued_job_status_distinguishes_the_endpoint_from_local_io(self):
        actions = JobActions({}, SimpleNamespace(lock=threading.Lock(), attempts={}), "")
        for error, expected in ((ConnectionResetError(), SubmissionFailure), (TimeoutError(), SubmissionFailure),
                                (PermissionError("local socket"), PermissionError)):
            with self.subTest(error=error), patch.object(multinode_queries, "http", side_effect=error), \
                    self.assertRaises(expected):
                actions.status("queued")

    def test_page_loss_before_one_cut_does_not_skip_the_other(self):
        first, second = self.planned_cut(), self.planned_cut(1)
        pages = [(200, {"items": [{"step": 0}], "next_step": 1}), ConnectionResetError("page interrupted")]
        with patch.object(multinode_queries, "http", side_effect=self.answers()[:2] + pages + self.answers()):
            with FaultSequence([first, second]) as sequence:
                self.assertTrue(second.done.wait(5))
                missed, delivered = sequence.rows()
        self.assertTrue(missed["violation"])
        self.assertIn("cursor 1", missed["undelivered"])
        first.cut.assert_not_called()
        second.cut.assert_called_once_with()
        self.assertEqual(delivered["observed_trigger_step"], 48)
        self.assertIn("ready_ns", delivered)

    def test_bad_page_records_and_cursors_are_contract_errors(self):
        for body in ({"items": []}, {"items": "rows", "next_seq": None}, {"items": [], "next_seq": 1},
                     {"items": [{"seq": 1}], "next_seq": True}, {"items": [{"seq": 1}], "next_seq": [2]},
                     {"items": [{"seq": 1}], "next_seq": 2}, {"items": [{"seq": 1}, {"seq": 1}], "next_seq": None}):
            with self.subTest(body=body), patch.object(multinode_queries, "http", return_value=(200, body)), \
                    self.assertRaises(SubmissionFailure):
                multinode_queries.http_all("", "/jobs/j", "events")

    def test_stopping_an_event_reader_cannot_return_a_partial_history(self):
        stopped = threading.Event()

        def first_page(*args):
            stopped.set()
            return 200, {"items": [{"seq": 1}], "next_seq": 1}

        with patch.object(multinode_queries, "http", side_effect=first_page), self.assertRaises(InterruptedError):
            multinode_queries.http_all("", "/jobs/j", "events", stopped=stopped)

    def test_recovery_clock_starts_at_the_last_start_and_all_nodes_must_be_ready(self):
        names = multinode_power.NODE_IDS
        nodes = {name: SimpleNamespace(pids=lambda: {1}) for name in names}
        agents = {name: {"api_url": f"http://{name}:8080"} for name in names}
        site = self.site(nodes=nodes, agents=agents, training=Mock())
        fault = PowerLoss({"job": {"world_size": 4}}, [], "j", site, self.root / "fault.json", 1)
        probes = {name: {**agent, "pids": [1], "status_command": {"stdout": '{"ready":true}'},
                         "health_status": 200, "ready_status": 200, "health_body": {"ok": True},
                         "ready_body": {"ok": True}} for name, agent in agents.items()}
        starts = [{"exit_code": 0, "end_ns": index} for index in range(1, len(nodes) + 1)]
        with patch.object(multinode_power, "readiness", return_value=[{"node_probes": probes}]):
            with patch.object(multinode_power, "deploy", side_effect=starts):
                self.assertEqual(fault.start(), len(nodes))
            for change in ({"ready_status": 503}, {"health_body": {"ok": False}}, {"pids": []},
                           {"status_command": {"stdout": '{"ready":false}'}}):
                with self.subTest(change=change), patch.dict(probes["worker-1"], change), \
                        patch.object(multinode_power, "deploy", side_effect=starts), \
                        self.assertRaisesRegex(SubmissionFailure, "worker-1 was not ready"):
                    fault.start()

    def test_no_process_survives(self):
        children, nodes, gate = [self.process() for _ in range(2)], {}, Mock(pending=True)
        for name, child in zip(("controller", "worker-0"), children):
            (self.root / name).mkdir()
            nodes[name] = SimpleNamespace(cg=self.root / name,
                                          pids=lambda child=child: [child.pid] if child.poll() is None else [])
        gate.release.side_effect = lambda: setattr(gate, "pending", False)
        fault = PowerLoss({"job": {"world_size": 1}}, [], "j", self.site(nodes=nodes), self.root / "fault.json", 10,
                          gate=gate)
        _, killed = fault.cut()
        self.assertEqual(killed, sorted(child.pid for child in children))
        self.assertEqual({name: [row["pid"] for row in rows] for name, rows in fault.killed_by_node.items()},
                         {name: [child.pid] for name, child in zip(nodes, children)})
        self.assertEqual([child.wait(5) for child in children], [-9, -9])
        self.assertEqual([(node.cg / "cgroup.freeze").read_text() for node in nodes.values()], ["0", "0"])
        gate.release.assert_called_once_with()


class RecoveryTests(unittest.TestCase):
    """Which attempt follows which fault, and from which checkpoint."""

    def bind(self, faults, *starts, resumed=(), ends=(), commits=(), reads=()):
        """Cohorts of two ranks; ends are (attempt, step, time per rank), reads are (attempt, checkpoint, time)."""
        attempts = [{"attempt_id": attempt, "rank": rank, "node": f"worker-{rank}", "pid": start * 10 + rank,
                     "world_size": 2, "start_ns": start + rank} for attempt, start in starts for rank in range(2)]
        pids = {(row["attempt_id"], row["rank"]): row["pid"] for row in attempts}
        audit = [{"at_ns": at_ns, "record": {"event": "step_end", "attempt_id": attempt, "rank": rank, "step": step}}
                 for attempt, step, times in ends for rank, at_ns in enumerate(times)]
        parsed, operations = [], []
        for line, (attempt, step, at_ns) in enumerate(reads):
            path = f"/shared/ckpt/j/{step}/model.safetensors"
            for rank in range(2):
                pid = pids[attempt, rank]
                common = {"pid": pid, "node": f"worker-{rank}", "device": 1, "inode": step, "generation": 0,
                          "raw_path": path, "path": path}
                parsed.append({"pid": pid, "path": path, "open_ns": at_ns, "parser_return_ns": at_ns + 3})
                operations += [{**common, "op": "open", "enter_ns": at_ns, "at_ns": at_ns + 1,
                                "trace_ref": {"request_line": line}},
                               {**common, "op": "release", "enter_ns": at_ns + 4, "at_ns": at_ns + 5,
                                "open_line": line, "trace_ref": {}}]
        return bind_recovery(attempts, audit, operations, commits, parsed, faults, "parser.trace", resumed=resumed)

    @staticmethod
    def fault(at_ns, target="worker", kind="SIGKILL", **fields):
        return {"kind": kind, "target": target, "at_ns": at_ns, **fields}

    def test_each_fault_and_each_resume_brings_one_attempt(self):
        missed = {"kind": "SIGKILL", "target": "worker", "undelivered": "no checkpoint", "violation": True}
        faults = [self.fault(40, "runner"), missed, self.fault(84), self.fault(160, signal=None)]
        _, recoveries = self.bind(
            faults, ("a", 1), ("b", 43), ("c", 86), ("d", 120), ("e", 200), resumed=[110],
            ends=[("b", 10, (45, 46)), ("c", 40, (90,)), ("d", 40, (125, 126)), ("e", 50, (205, 204))])
        fields = "fault", "attempt_id", "previous_attempt_id", "started_ns", "first_step", "first_step_ns", "reason"
        self.assertEqual([tuple(row[field] for field in fields) for row in recoveries], [
            (0, "b", "a", 43, 10, 46, "runner_killed"),
            (2, "c", "b", 86, None, None, "worker_killed"),  # Only one rank completed the step.
            (None, "e", "d", 200, 50, 205, None)])           # Nothing the evaluator did ended d.

    def test_two_losses_before_one_attempt(self):
        faults = [self.fault(40), self.fault(41, "runner")]
        _, (recovery,) = self.bind(faults, ("a", 1), ("b", 50))
        self.assertEqual((recovery["fault"], recovery["reason"]), (1, "runner_killed"))

    def test_the_reason_names_what_was_lost(self):
        for target, kind, reason in (
                ("nodes", "SIGKILL", "runner_killed"), ("worker", "SIGSTOP", "worker_unavailable"),
                ("worker", "partition", "worker_unavailable"), ("worker", "corrupt_then_kill", "worker_killed")):
            _, (recovery,) = self.bind([self.fault(40, target, kind)], ("a", 1), ("b", 50))
            self.assertEqual(recovery["reason"], reason)

    def test_a_restore_source_is_judged_when_it_is_read(self):
        def commit(step, durable_ns, removed_ns=None):
            return {"step": step, "publish_ns": durable_ns - 5, "durable_ns": durable_ns, "removed_ns": removed_ns}

        commits = [commit(9, 20, removed_ns=44), commit(19, 30), commit(29, 46)]
        faults = [self.fault(40, mutations=[{"step": 19, "at_ns": 39}])]
        for at_ns, valid in ((44, [9]), (45, []), (47, [29])):
            reads, (recovery,) = self.bind(faults, ("a", 1), ("b", 42), commits=commits, reads=[("b", 29, at_ns)])
            self.assertEqual(recovery["source_step"], 29)
            for read in reads:
                self.assertEqual((read["valid_committed_steps_at_open"], read["invalid_steps_at_open"]), (valid, [19]))
        with self.assertRaisesRegex(SubmissionFailure, "no published checkpoint"):
            self.bind(faults, ("a", 1), ("b", 42), reads=[("b", ".staging-29-a", 45)])
        with self.assertRaisesRegex(SubmissionFailure, "more than one checkpoint"):
            self.bind(faults, ("a", 1), ("b", 42), commits=commits, reads=[("b", 19, 45), ("b", 29, 50)])


if __name__ == "__main__":
    unittest.main()
