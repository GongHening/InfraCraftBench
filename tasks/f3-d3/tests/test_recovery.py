"""What has to follow a fault: the predicates on made-up captures of a correct platform and of defective ones."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import DEFAULT, patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "grading"))
try:
    import verify
finally:
    sys.path.pop(0)

S = 10**9


def ns(seconds):
    return None if seconds is None else int(seconds * S)


def commit(step, durable, attempt="a", *, removed=None, interrupted=False):
    return {"step": step, "attempt_id": attempt, "sut_path": f"/shared/ckpt/j/{step}", "snapshot": f"{step}-{attempt}",
            "publish_ns": ns(durable - .5), "durable_ns": ns(durable), "removed_ns": ns(removed),
            "interrupted": interrupted, "first_listed_ns": None}


def cohort(attempt, start, end, source, ranks=range(4)):
    return [{"attempt_id": attempt, "rank": rank, "node": f"worker-{rank}", "pid": int(start) * 10 + rank,
             "start_time_ticks": 1, "start_ns": ns(start) + rank, "end_ns": ns(end), "restore_step": source}
            for rank in ranks]


def recovery(fault, attempt, previous, started, source, completed=None, reason="worker_killed"):
    """An attempt that resumed from a checkpoint and completed its first step at a given second, or no step."""
    first = None if completed is None else 0 if source is None else source + 1
    return {"fault": fault, "attempt_id": attempt, "previous_attempt_id": previous, "started_ns": ns(started),
            "source_step": source, "first_step": first, "first_step_ns": ns(completed), "reason": reason,
            "first_begin_step": first, "first_begin_ns": None if completed is None else ns(completed - 1)}


def read(step, attempt, at, *valid):
    return {"step": step, "attempt_id": attempt, "rank": 0, "open_ns": ns(at), "close_ns": ns(at) + 1,
            "sut_path": f"/shared/ckpt/j/{step}", "valid_committed_steps_at_open": list(valid),
            "invalid_steps_at_open": []}


def events(*rows):
    return [{"seq": seq, "type": kind, "job_id": "j", "attempt_id": attempt, "timestamp_ms": 1, "details": details}
            for seq, (kind, attempt, details) in enumerate(rows, 1)]


def restart(reason, previous):
    return "restart", previous, {"reason": reason, "previous_attempt_id": previous}


def resumed(attempt, source):
    return "recovery", attempt, {"from_step": source, "next_step": 0 if source is None else source + 1}


class CaseTest(unittest.TestCase):
    """One planned case, with the observations that a correct platform would leave."""

    def plan(self, case_id, **observed):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        planned, = (row for row in verify.cases() if row["id"] == case_id)
        self.case = {"id": case_id, "config": planned["job"], "kind": planned["kind"], "outcome": "collected",
                     "job_id": "j", "overlapping_worker_intervals": [], "restore_reads": [], "stray_attempts": [],
                     **observed}
        capture = {"deployment": {"build_exit_code": 0}, "cases": [self.case]}
        self.evidence = verify.Evidence(None, HERE / "grading/contracts", Path(directory.name), capture)
        self.evidence.expected = {case_id: planned}
        self.case["faults"] = [self.fault(*row) for row in zip(planned["faults"], self.case["faults"])]
        self.observe_events()

    def observe_events(self):
        """Give the synthetic history the same prefixes and independent clocks as the live event reader."""
        histories, polls = [], []
        self.case["recovery_event_views"] = {"histories": histories, "polls": polls, "last_error": None}

        def observed(at_ns, rows):
            clock = {"mono_ns": at_ns, "wall_ns": at_ns, "uncertainty_ns": 0}
            polls.append({"request_ns": at_ns - 1, "at_ns": at_ns, "history": len(histories), "clock": clock})
            histories.append(deepcopy(rows))

        observed(1, [])
        for recovery in self.case.get("recoveries", []):
            if recovery["first_step"] is None:
                continue
            for index, event in enumerate(self.case.get("events", [])):
                if event["type"] == "recovery" and event["attempt_id"] == recovery["attempt_id"]:
                    event["timestamp_ms"] = recovery["started_ns"] // 1_000_000
                    observed(recovery["first_begin_ns"] - 1, self.case["events"][:index + 1])
                    break

    @staticmethod
    def fault(planned, observed):
        """A delivered fault: what was planned, the second of its delivery, the attempt it hit and other fields."""
        at, attempt, fields = observed
        return {**{key: planned[key] for key in ("kind", "target", "rank", "phase")},
                "observed_trigger_step": planned["trigger_step"], "at_ns": ns(at), "attempt_id": attempt,
                "signal": 9, "wait_status_signal": 9, **fields}

    def fails(self, check, message, **changes):
        """The check fails for a changed observation, and still passes for the original one."""
        with patch.dict(self.case, changes), self.assertRaisesRegex(verify.Failure, message):
            if "events" in changes:
                self.observe_events()
            check(self.evidence)
        check(self.evidence)
        self.assertEqual((self.evidence.failed, self.evidence.missing), ([], []))

    def changed(self, name, place, **changes):
        """A list of observations of the case with one changed row."""
        rows = deepcopy(self.case[name])
        rows[place].update(changes)
        return {name: rows}


class KillTests(CaseTest):
    """kill-17-1: the controller dies in step 19, rank 1 of b in step 45, and the controller again when the first
    three ranks of c are up."""

    def setUp(self):
        self.plan(
            "kill-17-1",
            faults=[(40, "a", {}), (84, "b", {}), (87, "c", {})],
            attempts=[*cohort("a", 1, 42, None), *cohort("b", 43, 85, 9), *cohort("c", 86, 88, 39, range(3)),
                      *cohort("d", 90, 120, 39)],
            commits=[commit(9, 20), commit(19, 56, "b"), commit(29, 67, "b"), commit(39, 78, "b"),
                     commit(49, 103, "d")],
            recoveries=[recovery(0, "b", "a", 43, 9, 46, "runner_killed"), recovery(1, "c", "b", 86, 39),
                        recovery(2, "d", "c", 90, 39, 93, "runner_killed")],
            events=events(restart("runner_killed", "a"), resumed("b", 9), restart("worker_killed", "b"),
                          restart("runner_killed", "c"), resumed("d", 39)))

        # worker-3 is last in this example. The new request waits at the
        # relay while the worker acknowledges all bytes of the old one.
        self.case["attempts"][-1]["start_ns"] = ns(91)
        self.case["launch_execs"] = [
            {"pid": actor["pid"], "called_ns": actor["start_ns"] - 2000, "exec_ns": actor["start_ns"] - 1000,
             "trace_ref": {"file": "audit-send.trace", "call_line": i * 2 + 1, "exec_line": i * 2 + 2}}
            for i, actor in enumerate(self.case["attempts"])]
        targets = {f"worker-{i}": ns(85.5) + i for i in range(4)}
        endpoints = {f"worker-{i}": [f"192.0.2.{i + 2}", 8000] for i in range(4)}
        ranks = [dict(row) for row in self.case["attempts"] if row["attempt_id"] == "c"]
        target = {"node": "worker-3", "address": "192.0.2.5", "port": 8000}
        request = {"node": "worker-3", "path": "/launch", "header_ns": targets["worker-3"],
                   "captured_ns": ns(86.5), "source_port": 40000, "bytes": 105, "sha256": "a" * 64}
        delivery = {**target, "controller": "192.0.2.1", "source_port": 50000, "bytes": 105, "sha256": "a" * 64,
                    "sent_ns": ns(90.2), "arrived_ns": ns(90.25), "acked_before": 41, "acked_after": 146}
        fresh = {**target, "path": "/launch", "header_ns": ns(90.1), "sent_ns": ns(90.6), "source_port": 40001}
        self.case["faults"][2].update(
            phase_witness={"ranks": ranks, "controller": "192.0.2.1", "endpoints": endpoints, "request": request},
            hold={"armed_ns": ns(83), "targets": targets, "release_ns": ns(90.5)},
            late_request={"after_attempt": "d", "after_start_ns": ns(90), "delivery": delivery, "fresh": fresh})

    def restored(self, attempt, source):
        """The ranks, with another restore source of one attempt."""
        return [{**row, "restore_step": source} if row["attempt_id"] == attempt else row
                for row in self.case["attempts"]]

    def test_the_next_attempt_goes_on_from_the_newest_commit(self):
        verify.check_kills(self.evidence)
        for message, changes in (("no attempt was started", {"fault": None}), ("limit 30s", {"started_ns": ns(71)}),
                                 ("began at step", {"first_step": 11}), ("limit 90s", {"first_step_ns": ns(131)})):
            with self.subTest(message=message):
                self.fails(verify.check_kills, message, **self.changed("recoveries", 0, **changes))
        self.fails(verify.check_kills, r"checkpoint None instead of \{9\}", attempts=self.restored("b", None),
                   **self.changed("recoveries", 0, source_step=None, first_step=0))

    def test_what_the_old_cohort_still_commits_counts(self):
        self.case["commits"][1] = commit(19, 42)
        with self.assertRaisesRegex(verify.Failure, r"checkpoint 9 instead of \{19\}"):
            verify.check_kills(self.evidence)

    def test_every_rank_restores_the_same_checkpoint(self):
        verify.check_kills(self.evidence)
        self.fails(verify.check_kills, "different checkpoints", **self.changed("attempts", 6, restore_step=None))
        without = [row for row in self.case["attempts"] if (row["attempt_id"], row["rank"]) != ("b", 1)]
        self.fails(verify.check_kills, "not every rank", attempts=without)

    def test_an_overlap_is_charged_to_the_fault_before_it(self):
        self.case["overlapping_worker_intervals"] = [{"start_ns": ns(43)}]
        verify.check_takeover(self.evidence)
        with self.assertRaisesRegex(verify.Failure, "remained active"):
            verify.check_kills(self.evidence)
        self.case["overlapping_worker_intervals"] = [{"start_ns": ns(90)}]
        verify.check_kills(self.evidence)
        with self.assertRaisesRegex(verify.Failure, "remained active"):
            verify.check_takeover(self.evidence)

    def test_a_fault_that_was_not_delivered(self):
        planned = self.evidence.expected["kill-17-1"]["faults"][0]
        missed = {**planned, "undelivered": "no checkpoint", "violation": False}
        others = self.case["faults"][1:]
        self.fails(verify.check_kills, "no checkpoint", faults=[{**missed, "violation": True}, *others])
        self.case["faults"][0] = missed
        verify.check_kills(self.evidence)
        self.assertRegex(self.evidence.missing.pop(), "did not take place: no checkpoint")
        self.case["faults"][0] = self.fault(planned, (40, "a", {"wait_status_signal": None}))
        verify.check_kills(self.evidence)
        self.assertRegex(self.evidence.missing.pop(), "did not end or stop its target")

    def test_an_interrupted_replacement_is_replaced_and_counted_once(self):
        verify.check_takeover(self.evidence)
        first, second, third, fourth, last = (
            (row["type"], row["attempt_id"], row["details"]) for row in self.case["events"])
        for lost in ((third,), (fourth,), (fourth, last)):  # A loss was forgotten.
            self.fails(verify.check_takeover, "restart events|recovery event", events=events(
                *(row for row in (first, second, third, fourth, last) if row not in lost)))
        for surplus in (third, fourth):                      # A loss was counted twice.
            self.fails(verify.check_takeover, "in order", events=events(first, second, third, surplus, fourth, last))
        # What the platform made of another loss is judged elsewhere.
        self.case["events"] = events(second, third, fourth, last)
        self.observe_events()
        verify.check_takeover(self.evidence)
        with self.assertRaisesRegex(verify.Failure, "do not match"):
            verify.restart_history(self.evidence, self.case)

    def test_a_late_launch_request_starts_nothing(self):
        late = cohort("c", 130, 131, 39, [3])
        self.fails(verify.check_takeover, "abandoned attempt was started", attempts=self.case["attempts"] + late)

    def test_a_target_rank_started_before_release_fails_even_under_another_name(self):
        self.fails(verify.check_takeover, "before its fresh launch",
                   **self.changed("attempts", -1, start_ns=ns(90.4)))

    def test_an_exec_the_process_poll_saw_too_late(self):
        self.fails(verify.check_takeover, "executed a rank before its fresh launch",
                   **self.changed("launch_execs", -1, called_ns=ns(90.3), exec_ns=ns(90.4)))

    def test_unmatched_or_reused_native_exec_does_not_establish_absence(self):
        rows = self.case["launch_execs"]
        missed = {**rows[-1], "pid": 2345, "called_ns": ns(90.3), "exec_ns": ns(90.4)}
        for commands in (rows[:-1], [*rows, missed], [*rows, rows[-1]], [*rows[:-1], rows[0]]):
            with self.subTest(commands=len(commands)), patch.dict(self.case, launch_execs=commands):
                verify.check_takeover(self.evidence)
                self.assertIn("no unique authenticated process", self.evidence.missing.pop())

    def test_only_a_complete_bound_delivery_is_evidence(self):
        fault = self.case["faults"][2]
        phase, late = fault["phase_witness"], fault["late_request"]
        changes = [
            (fault, {"late_request": None}),
            (fault, {"late_request": {"sources": [40000], "packets": 6, "arrived_ns": ns(90.25)}}),
            (phase, {"ranks": []}), (phase["ranks"][0], {"start_time_ticks": 9}),
            (phase["request"], {"source_port": 0}), (phase["request"], {"captured_ns": ns(88)}),
            (phase["request"], {"path": "/launch-other"}), (phase["request"], {"sha256": "b" * 64}),
            (late, {"after_attempt": "b"}), (late, {"after_start_ns": ns(89)}),
            (late["delivery"], {"acked_after": 145}), (late["delivery"], {"acked_after": 41}),
            (late["delivery"], {"source_port": 0}), (late["delivery"], {"port": 8001}),
            (late["delivery"], {"sent_ns": ns(89)}), (late["delivery"], {"arrived_ns": ns(90.6)}),
            (late["fresh"], {"node": "worker-2"}), (late["fresh"], {"sent_ns": ns(90.3)}),
        ]
        for field, change in changes:
            with self.subTest(change=change), patch.dict(field, change):
                verify.check_takeover(self.evidence)
                self.assertEqual(len(self.evidence.missing), 1)
                self.evidence.missing.clear()
        verify.check_takeover(self.evidence)
        self.assertEqual((self.evidence.failed, self.evidence.missing), ([], []))

    def test_the_observers_hold_cannot_create_a_missed_start_deadline(self):
        fault = self.case["faults"][2]
        fault["late_request"] = None
        fault["hold"].update(waiting_ns=ns(88), release_ns=ns(117.1))
        self.case["recoveries"][2]["started_ns"] = ns(118)
        verify.check_takeover(self.evidence)
        self.assertIn("holding a successor launch", self.evidence.missing.pop())
        fault["hold"]["waiting_ns"] = None
        with self.assertRaisesRegex(verify.Failure, "limit 30s"):
            verify.check_takeover(self.evidence)

    def test_absent_delivery_does_not_hide_an_independent_recovery_failure(self):
        self.case["faults"][2]["late_request"] = None
        self.case["recoveries"][2]["first_step_ns"] = ns(190)
        with self.assertRaisesRegex(verify.Failure, "limit 90s"):
            verify.check_takeover(self.evidence)

    def test_a_controller_that_had_started_no_rank_yet(self):
        self.case.update(
            attempts=[row for row in self.case["attempts"] if row["attempt_id"] != "c"],
            recoveries=[self.case["recoveries"][0], recovery(2, "d", "b", 90, 39, 93, "runner_killed")])
        self.case["faults"][2]["attempt_id"] = None
        for reported in ((restart("worker_killed", "b"),), (restart("runner_killed", "b"),),
                         (restart("worker_killed", "b"), restart("runner_killed", "x"))):
            self.case["events"] = events(restart("runner_killed", "a"), *reported, resumed("d", 39))
            self.observe_events()
            verify.check_takeover(self.evidence)
            self.assertIn("no partial cohort", self.evidence.missing.pop())
        for reported in ((), (restart("worker_killed", "b"), restart("runner_killed", "b")),
                         (restart("worker_unavailable", "b"),)):
            self.case["events"] = events(restart("runner_killed", "a"), *reported, resumed("d", 39))
            self.observe_events()
            with self.assertRaisesRegex(verify.Failure, "do not match the lost attempts"):
                verify.check_takeover(self.evidence)


class StallTests(CaseTest):
    """rank-kill-17-0: rank 0 of a stops at the end of checkpoint 39, a peer dies before 49, rank 0 dies during 59."""

    def setUp(self):
        self.plan(
            "rank-kill-17-0",
            faults=[(50, "a", {"signal": 19, "pid": 10, "start_time_ticks": 1, "stopped_ns": ns(50.02),
                               "stopped_threads": [[10, 1], [14, 2]], "continued_ns": None, "ended_ns": ns(62)}),
                    (87, "b", {}), (115, "c", {})],
            attempts=[*cohort("a", 1, 62, None), *cohort("b", 63, 88, 29), *cohort("c", 89, 116, 39),
                      *cohort("d", 117, 130, 49)],
            commits=[commit(9, 20), commit(19, 30), commit(29, 41), commit(39, 76, "b"), commit(49, 104, "c")],
            recoveries=[recovery(0, "b", "a", 63, 29, 66, "worker_unavailable"), recovery(1, "c", "b", 89, 39, 92),
                        recovery(2, "d", "c", 117, 49, 120)],
            events=events(restart("worker_unavailable", "a"), resumed("b", 29), restart("worker_killed", "b"),
                          resumed("c", 39), restart("worker_killed", "c"), resumed("d", 49)))

    def test_a_stopped_rank_is_replaced(self):
        verify.check_stall(self.evidence)
        self.fails(verify.check_stall, "before the evaluator let it go on",
                   **self.changed("faults", 0, continued_ns=ns(95)))
        self.fails(verify.check_stall, "limit 30s", **self.changed("recoveries", 0, started_ns=ns(81)))
        for reason in ("worker_killed", "runner_killed"):
            self.fails(verify.check_stall, "restart events", events=events(restart(reason, "a"), resumed("b", 29)))
        twice = [restart("worker_unavailable", "a")] * 2
        self.fails(verify.check_stall, "restart events", events=events(*twice, resumed("b", 29)))

    def test_signal_delivery_alone_cannot_prove_a_stall(self):
        for change in ({"stopped_ns": None}, {"stopped_ns": ns(49)}, {"stopped_threads": []},
                       {"stopped_threads": [[10, 2]]}, {"start_time_ticks": 2}, {"pid": 11},
                       {"ended_ns": None}, {"ended_ns": ns(49)}, {"observer_error": "lost observation"}):
            with self.subTest(change=change), patch.dict(self.case, self.changed("faults", 0, **change)):
                verify.check_stall(self.evidence)
                self.assertIn("fault 1", self.evidence.missing.pop())
        self.fails(verify.check_stall, "another cohort", **self.changed("recoveries", 0, previous_attempt_id="x"))

    def test_a_peer_death_invalidates_the_whole_staged_transaction(self):
        # The directory was renamed, then removed before the next survey.
        root = "/shared/ckpt/j"
        stage = root + "/.staging-49-b"
        gate = {"op": "fsync", "path": (stage + "/manifest.json").removeprefix("/shared/"),
                "process_pid": 630, "pid": 630, "start_time_ticks": 1, "inode": 100, "at_ns": ns(86)}
        peer = {"kind": "SIGKILL", "phase": "before_publish", "target": "worker", "rank": 2,
                "observed_trigger_step": 49, "attempt_id": "b", "pid": 632, "signal": 9, "start_time_ticks": 1,
                "wait_status_signal": 9, "at_ns": ns(87), "exit_observed_ns": ns(87.1),
                "phase_witness": {"filesystem": gate}}
        self.case.update(commits=[], metadata_publications=[],
                         fs_events=[{"op": "fsync_file", "node": "worker-0", "raw_path": "/shared/" + gate["path"],
                                     "pid": 630, "inode": 100, "enter_ns": ns(85), "at_ns": ns(87.2), "result": 0}])
        self.case["faults"][1] = peer
        with patch.object(self.evidence, "audit", return_value=[]):
            verify.distributed_state(self.evidence, self.case)
            self.case["fs_events"].append({"op": "rename", "result": 0, "raw_path": stage,
                                           "destination": root + "/49", "at_ns": ns(88)})
            with self.assertRaisesRegex(verify.Failure, "dead rank"):
                verify.distributed_state(self.evidence, self.case)
            self.case["fs_events"].pop()
            with patch.dict(peer, exit_observed_ns=ns(88)), self.assertRaises(verify.MissingEvidence):
                verify.distributed_state(self.evidence, self.case)
            for target in (peer, gate):
                with patch.dict(target, start_time_ticks=2), self.assertRaises(verify.MissingEvidence):
                    verify.distributed_state(self.evidence, self.case)

    def test_stops_and_kills_have_separate_judges(self):
        self.case["recoveries"][1]["started_ns"] = ns(128)
        verify.check_stall(self.evidence)
        with patch.object(verify, "check_partition_trial"), self.assertRaisesRegex(verify.Failure, "limit 30s"):
            verify.check_worker_restart(self.evidence)


class WindowTests(CaseTest):
    """kill-17-6 keeps one checkpoint: rank 0 of a dies before the name of checkpoint 38 is flushed, rank 3 of b
    after checkpoint 51, and rank 0 of c after the last checkpoint."""

    def setUp(self):
        self.plan(
            "kill-17-6",
            faults=[(52, "a", {}), (70.5, "b", {}), (87.5, "c", {})],
            attempts=[*cohort("a", 1, 53, None), *cohort("b", 55, 71, 38), *cohort("c", 73, 88, 51),
                      *cohort("d", 90, 95, 60)],
            commits=[commit(12, 23, removed=38), commit(25, 37, removed=57),
                     {**commit(38, 56, removed=71, interrupted=True), "publish_ns": ns(51.9),
                      "first_listed_ns": ns(58)}, commit(51, 70, "b", removed=88),
                     commit(60, 87, "c")], fs_events=[], events=[],
            recoveries=[recovery(0, "b", "a", 55, 38, 60), recovery(1, "c", "b", 73, 51, 76),
                        recovery(2, "d", "c", 90, 60)],
            restore_reads=[read(38, "b", 57, 25, 38), read(51, "c", 74, 51), read(60, "d", 91, 60)],
            checkpoint_views=[{"at_ns": ns(at), "cli_steps": [step], "http_steps": [step], "invalid_steps": []}
                              for at, step in ((54, 25), (58, 38), (72, 51))],
            retention={"observed_ns": ns(110), "last_commit_ns": ns(87), "actual_steps": [60], "listed_steps": [60],
                       "orphan_paths": [], "entries": ["60", "final.safetensors"]})

    def test_a_visible_checkpoint_is_flushed_before_it_is_used(self):
        verify.check_commit_windows(self.evidence)
        self.fails(verify.check_commit_windows, "read before", **self.changed(
            "restore_reads", 0, valid_committed_steps_at_open=[25]))
        for source in ("cli_steps", "http_steps"):
            self.fails(verify.check_commit_windows, "listed before",
                       **self.changed("checkpoint_views", 0, **{source: [25, 38]}))
        self.fails(verify.check_commit_windows, "listed before", **self.changed("commits", 2, first_listed_ns=ns(55)))

    def test_a_platform_may_remove_what_was_not_flushed(self):
        self.case["commits"][1:3] = commit(25, 37, removed=67), commit(38, 66, "b", removed=71)
        self.case["restore_reads"][0] = read(25, "b", 57, 25)
        self.case["checkpoint_views"][1].update(cli_steps=[25], http_steps=[25])
        self.case["recoveries"][0] = recovery(0, "b", "a", 55, 25, 60)
        for worker in self.case["attempts"][4:8]:
            worker["restore_step"] = 25
        verify.check_commit_windows(self.evidence)

    def test_every_publication_has_its_own_cleanup_deadline(self):
        self.fails(verify.check_commit_windows, "checkpoint 25", **self.changed("commits", 1, removed_ns=ns(71)))
        self.case["commits"][1]["removed_ns"] = ns(66)
        verify.check_commit_windows(self.evidence)
        # A genuine, still open restore pins the old generation through the deadline.
        self.case["restore_reads"].append({**read(25, "b", 54, 25), "close_ns": ns(68)})
        self.case["commits"][1]["removed_ns"] = ns(69)
        verify.check_commit_windows(self.evidence)
        self.fails(verify.check_commit_windows, "checkpoint 25", **self.changed("commits", 1, removed_ns=ns(79)))

    def test_late_orphan_cleanup_cannot_be_hidden_by_a_clean_terminal_inventory(self):
        path = "/shared/ckpt/j/.staging-38-a"
        self.case["fs_events"] = [
            {"op": "create", "raw_path": path, "result": 0, "inode": 100, "at_ns": ns(50)},
            {"op": "unlink", "raw_path": path, "result": 0, "inode": 100, "at_ns": ns(58)}]
        self.case["retention"]["observed_ns"] = ns(130)
        verify.check_commit_windows(self.evidence)
        self.fails(verify.check_commit_windows, "incomplete", **self.changed("fs_events", 1, at_ns=ns(121)))

    def test_the_last_checkpoint_ends_the_training(self):
        self.fails(verify.check_commit_windows, "trained further", **self.changed("recoveries", 2, first_step=60))
        earlier = [{**row, "restore_step": 51} if row["attempt_id"] == "d" else row for row in self.case["attempts"]]
        self.fails(verify.check_commit_windows, r"checkpoint 51 instead of \{60\}", attempts=earlier,
                   **self.changed("recoveries", 2, source_step=51, first_step=52))
        for field, value, message in (("actual_steps", [51, 60], "keep_last"), ("listed_steps", [51, 60], "keep_last"),
                                      ("orphan_paths", [".staging-60-c"], "incomplete"),
                                      ("entries", ["60", ".trash-51"], "other files")):
            self.fails(verify.check_commit_windows, message, retention={**self.case["retention"], field: value})

    def test_a_job_that_was_complete_before_the_last_kill(self):
        self.case["faults"][2].update(signal=None, wait_status_signal=None, pid=730, start_time_ticks=1,
                                      exit_observation="pidfd_open", exit_observed_ns=ns(87.5))
        self.case["recoveries"].pop()
        verify.check_commit_windows(self.evidence)
        self.assertEqual(self.evidence.missing, [])
        for change in ({"exit_observation": None}, {"start_time_ticks": 2}, {"exit_observed_ns": None}):
            with self.subTest(change=change), patch.dict(self.case, self.changed("faults", 2, **change)):
                verify.check_commit_windows(self.evidence)
                self.assertIn("fault 3", self.evidence.missing.pop())


class PowerLossTests(CaseTest):
    """power-17: the power goes off in step 31 and before the name of checkpoint 48 is flushed."""

    def setUp(self):
        metric = [{"step": step, "attempt_id": "a" if step < 28 else "b" if step < 42 else "c", "loss_global": 1.0}
                  for step in range(61)]
        record = [{"offset": offset, "attempt_id": attempt, "rank": 0, "stream": "stdout", "text": text}
                  for offset, (attempt, text) in enumerate((("a", "0\n"), ("a", "1\n"), ("b", "28\n"), ("c", "42\n")))]
        history = events(("submitted", None, {}), ("running", "a", {}), restart("runner_killed", "a"), resumed("b", 27),
                         restart("runner_killed", "b"), resumed("c", 41), ("succeeded", "c", {}))
        first = {"events": history[:2], "logs": record[:2], "checkpoints": [{"step": 27, "attempt_id": "a"}],
                 "metrics": metric[:28] + [{**metric[28], "attempt_id": "a", "loss_global": 2.0}]}
        second = {"events": history[:4], "logs": record[:3], "checkpoints": [{"step": 41, "attempt_id": "b"}],
                  "metrics": metric[:42]}
        self.plan(
            "power-17",
            faults=[(40, "a", {"killed": [1], "ready_ns": ns(60), "shown": first}),
                    (90, "b", {"killed": [2], "ready_ns": ns(110), "shown": second})],
            attempts=[*cohort("a", 1, 40, None), *cohort("b", 65, 90, 27), *cohort("c", 115, 150, 41)],
            commits=[commit(20, 30), commit(27, 36), commit(34, 75, "b"), commit(41, 83, "b"), commit(48, 125, "c")],
            recoveries=[recovery(0, "b", "a", 65, 27, 68, "runner_killed"),
                        recovery(1, "c", "b", 115, 41, 118, "runner_killed")],
            events=history, logs=record, metrics=metric)
        self.observe_cuts()
        self.later = dict.fromkeys(
            ("waiting_job", "unprovoked_restarts", "lifecycle", "checkpoints", "trajectory", "metrics", "observability",
             "ranks", "distributed_state", "distributed_metrics"), DEFAULT)

    def observe_cuts(self):
        final = {"job_id": "j", "name": self.case["config"]["name"], "state": "SUCCEEDED", "attempt_id": "c",
                 "current_step": 60, "created_at_ms": 1, "updated_at_ms": 3, "error": None}
        self.case["status_history"] = [{"value": final}]
        self.audit = []
        self.evidence._audit_cache[self.case["id"]] = self.audit
        for index, fault in enumerate(self.case["faults"]):
            attempt, step, cut = fault["attempt_id"], fault["observed_trigger_step"], fault["at_ns"]
            workers = [worker for worker in self.case["attempts"] if worker["attempt_id"] == attempt]
            victims = {worker["node"]: [{"pid": worker["pid"], "start_time_ticks": worker["start_time_ticks"],
                                         "at_ns": cut + 1}] for worker in workers}
            victims["controller"] = [{"pid": 9000 + index, "start_time_ticks": 1, "at_ns": cut + 1}]
            event = "step_begin" if index == 0 else "checkpoint_ready"
            raw = [{"node": worker["node"], "pid": worker["pid"], "at_ns": cut - ns(.8 if index == 0 else 2),
                    "record": {"job_id": "j", "attempt_id": attempt, "event": event, "rank": worker["rank"],
                               "step": step}} for worker in workers]
            self.audit.extend({**row, "at_ns": row["at_ns"] - 1000, "received_at_ns": row["at_ns"]} for row in raw)
            fault["shown"].update(at_ns=cut - ns(1.25), end_ns=cut - ns(1), status={
                **final, "state": "RUNNING", "attempt_id": attempt, "current_step": step - 1, "updated_at_ms": 2})
            fault["local_volumes"] = {node: {"checked_ns": cut + 2, "files": 1, "flushed": 1,
                                             "restored": []} for node in victims}
            fault.update(killed_by_node=victims, killed=sorted(tasks[0]["pid"] for tasks in victims.values()),
                         start_ns=cut + ns(1), phase_witness={"training": raw}, undone=[])
            if index == 1:
                writer = workers[0]
                gate = {"op": "rename", "source": "ckpt/j/.staging-48-b", "path": "ckpt/j/48", "inode": 900,
                        "pid": 2107, "process_pid": writer["pid"], "start_time_ticks": writer["start_time_ticks"],
                        "at_ns": cut - ns(1.5)}
                fault["phase_witness"]["filesystem"] = gate
                rename = {"op": "rename", "result": 0, "node": "worker-0", "pid": gate["pid"], "inode": gate["inode"],
                          "raw_path": "/shared/" + gate["source"], "destination": "/shared/" + gate["path"],
                          "enter_ns": cut - ns(1.75), "at_ns": cut + ns(.1),
                          "trace_ref": {"file": "worker-0-fuse.log", "request_line": 4, "reply_line": 8}}
                self.case["fs_events"] = [rename]
                fault["undone"] = [{**rename, "restored_inode": gate["inode"], "undone_ns": cut + ns(.5)}]

    def check(self, evidence):
        """The part of the check that this job has for itself."""
        with patch.multiple(verify, **self.later):
            verify.check_power_loss(evidence)

    def test_both_cuts_require_every_local_volume(self):
        for index in range(2):
            with patch.dict(self.case, self.changed("faults", index, local_volumes={})):
                self.check(self.evidence)
                self.assertIn("local volume evidence", self.evidence.missing.pop())
        self.check(self.evidence)
        self.assertEqual(self.evidence.missing, [])

    def test_an_error_after_the_cut_cannot_be_ignored(self):
        with patch.dict(self.case, self.changed("faults", 0, observer_error="lost observation", violation=False)):
            self.check(self.evidence)
            self.assertIn("lost observation", self.evidence.missing.pop())
        self.fails(self.check, "API unavailable",
                   **self.changed("faults", 0, observer_error="API unavailable", violation=True))

    def test_a_late_step_end_arrival_does_not_hide_a_cut_after_the_step(self):
        begin = self.audit[0]
        cut = self.case["faults"][0]["at_ns"]
        end = {**begin, "at_ns": cut - 1, "received_at_ns": cut + 1, "record": {**begin["record"], "event": "step_end"}}
        self.audit.append(end)
        self.check(self.evidence)
        self.assertIn("step 31 had finished", self.evidence.missing.pop())
        end["record"]["attempt_id"] = "b"
        self.check(self.evidence)
        self.assertEqual(self.evidence.missing, [])

    def test_the_cut_needs_the_live_workers_and_their_own_phase(self):
        fault = self.case["faults"][0]
        victims = deepcopy(fault["killed_by_node"])
        victims["worker-2"][0]["start_time_ticks"] += 1
        for changes in ({"killed_by_node": victims},
                        {"phase_witness": {"training": fault["phase_witness"]["training"][:-1]}},
                        {"shown": {**fault["shown"], "end_ns": fault["at_ns"] + 1}}):
            with self.subTest(changes=changes), patch.dict(fault, changes):
                self.check(self.evidence)
                self.assertIn("fault 1", self.evidence.missing.pop())
        self.fails(self.check, "another attempt", **self.changed("recoveries", 0, previous_attempt_id="other"))

    def test_a_different_rollback_is_no_evidence_of_the_interrupted_publication(self):
        fault = self.case["faults"][1]
        change, = fault["undone"]
        for changes in ([], [{**change, "restored_inode": 901}], [{**change, "undone_ns": fault["start_ns"] + 1}],
                        [{**change, "trace_ref": {**change["trace_ref"], "request_line": 3}}]):
            with self.subTest(changes=changes), patch.dict(fault, undone=changes):
                self.check(self.evidence)
                self.assertIn("not observably rolled back", self.evidence.missing.pop())
        gate = fault["phase_witness"]["filesystem"]
        with patch.dict(gate, source="ckpt/j/.staging-48-other"):
            self.check(self.evidence)
            self.assertIn("target checkpoint", self.evidence.missing.pop())
        with patch.dict(self.case["fs_events"][0], at_ns=fault["at_ns"] - 1):
            self.check(self.evidence)
            self.assertIn("held through the power cut", self.evidence.missing.pop())
        self.case["fs_events"].append({"op": "fsync_dir", "node": "worker-1", "path": "/shared/ckpt/j",
                                      "result": 0, "enter_ns": fault["at_ns"] - ns(1)})
        self.check(self.evidence)
        self.assertIn("directory flush", self.evidence.missing.pop())

    def test_status_and_returned_records_survive_without_freezing_job_progress(self):
        shown = self.case["faults"][1]["shown"]
        for change in ({"created_at_ms": 0}, {"name": "other"}, {"state": "FAILED"}):
            with self.subTest(change=change):
                self.fails(self.check, "job identity or state", **self.changed("faults", 1, shown={
                    **shown, "status": {**shown["status"], **change}}))
        rows = self.case["logs"]
        changed = [{**row, "offset": row["offset"] + 10} for row in rows]
        merged = [{**rows[0], "text": rows[0]["text"] + rows[1]["text"]}, *rows[2:]]
        for logs in (changed, merged):
            self.assertEqual(verify.output_text(logs), verify.output_text(rows))
            self.fails(self.check, "log records shown", logs=logs)
        self.fails(self.check, "log records shown", **self.changed("faults", 1, shown={
            **shown, "logs": shown["logs"][1:]}))
        # No pre-cut query returned this final record.
        with patch.dict(self.case, logs=rows[:-1] + [{**rows[-1], "offset": 10}]):
            self.check(self.evidence)
            self.assertEqual(self.evidence.missing, [])

    def test_what_had_been_reported_is_still_there(self):
        self.check(self.evidence)
        shown = self.case["faults"][1]["shown"]
        for message, changes in (("events shown", {"events": self.case["events"][:3] + self.case["events"][4:]}),
                                 ("log records shown", {"logs": self.case["logs"][:2] + self.case["logs"][3:]}),
                                 ("metric rows shown", self.changed("metrics", 41, loss_global=2.0)),
                                 ("was not durable", self.changed("faults", 1, shown={
                                     **shown, "checkpoints": [{"step": 48, "attempt_id": "b"}]}))):
            with self.subTest(message=message):
                self.fails(self.check, message, **changes)

    def test_the_job_goes_on_after_the_last_start(self):
        # A slow start is no slow recovery, and no limit applies to the first step.
        self.case["faults"][0]["ready_ns"] = ns(160)
        self.case["faults"][1].update(at_ns=ns(300), ready_ns=ns(310))
        self.case.update(
            attempts=[*cohort("a", 1, 40, None), *cohort("b", 189, 300, 27), *cohort("c", 339, 400, 41)],
            commits=[commit(20, 30), commit(27, 36), commit(34, 294, "b"), commit(41, 299, "b"), commit(48, 350, "c")],
            recoveries=[recovery(0, "b", "a", 189, 27, 291), recovery(1, "c", "b", 339, 41, 345)])
        self.observe_cuts()
        self.check(self.evidence)
        self.fails(self.check, "limit 30s", **self.changed("recoveries", 0, started_ns=ns(191)))

    def test_every_predicate_of_a_finished_job_is_applied(self):
        for name in self.later:
            with self.subTest(name=name), patch.multiple(verify, **self.later) as predicates:
                predicates[name].side_effect = verify.Failure("defect of " + name)
                with self.assertRaisesRegex(verify.Failure, "power-17: defect of " + name):
                    verify.check_power_loss(self.evidence)

    def test_the_other_checks_leave_this_job_alone(self):
        for check in (verify.check_metrics, verify.check_observability, verify.check_kills, verify.check_lifecycle):
            check(self.evidence)
        self.assertEqual((self.evidence.failed, self.evidence.missing), ([], []))

    def test_the_job_that_waited(self):
        waiting = {"job_id": "k", "name": "gpt-17-queued", "state": "PENDING", "attempt_id": None, "current_step": -1,
                   "created_at_ms": 1, "updated_at_ms": 1, "error": None}
        running = {**waiting, "job_id": "j", "name": "gpt-17", "state": "RUNNING", "attempt_id": "b"}
        cancelled = {**waiting, "state": "CANCELLED"}
        action = {"op": "cancel_pending", "job": "k", "exit_code": 0, "stdout": json.dumps(cancelled),
                  "observed_state": "CANCELLED", "queued_submit": {"at_ns": 1, "end_ns": 2, "stdout": '{"job_id": "k", "state": "PENDING"}'},
                  "queued_status": {"value": waiting, "live_worker_pids": []}, "primary_status": {"value": running}}
        case = verify.Case(self.case, operations=[action], known_job_states=["CANCELLED", "SUCCEEDED"])
        verify.waiting_job(self.evidence, case)
        for message, changes in (("came back", {"known_job_states": ["PENDING", "SUCCEEDED"]}),
                                 ("not observable as PENDING", {"operations": [{**action, "queued_status": {
                                     "value": {**waiting, "state": "RUNNING"}, "live_worker_pids": []}}]}),
                                 ("a rank was started", {"stray_attempts": [{"pid": 1}]})):
            with self.subTest(message=message), self.assertRaisesRegex(verify.Failure, message):
                verify.waiting_job(self.evidence, verify.Case(case, **changes))
        with self.assertRaises(verify.MissingEvidence):
            verify.waiting_job(self.evidence, verify.Case(case, operations=[]))


class SelectionTests(unittest.TestCase):
    def evidence(self, *ids, **outcomes):
        """Two or more planned cases, collected unless another outcome is given for their kind."""
        plans = [row for row in verify.cases() if row["id"] in ids]
        rows = [{"id": row["id"], "config": row["job"], "kind": row["kind"], "reason": "r",
                 "outcome": outcomes.get(row["kind"], "collected")} for row in plans]
        evidence = verify.Evidence(None, None, capture={"deployment": {"build_exit_code": 0}, "cases": rows})
        evidence.expected = {row["id"]: row for row in plans}
        return evidence

    def test_every_planned_fault_has_one_judge(self):
        for planned in verify.cases():
            if planned["kind"] in ("kill", "rank_kill", "corruption"):
                places = [place for check in ("takeover", "windows", "stall", "other")
                          for place in verify.faults_of(planned, check)]
                self.assertEqual(sorted(places), list(range(len(planned["faults"]))), planned["id"])
        chosen = {check: [row["id"] for row in verify.cases() if row["kind"] in ("kill", "rank_kill")
                          and verify.faults_of(row, check)] for check in ("takeover", "windows", "stall")}
        self.assertEqual(chosen, {"takeover": ["kill-17-1"], "windows": ["kill-17-6"], "stall": ["rank-kill-17-0"]})

    def test_a_missing_observation_hides_no_failure_in_another_case(self):
        evidence = self.evidence("single-17-w1", "single-17-w2", "single-17-w4")

        def predicate(_, case):
            if case["id"] == "single-17-w1":
                case["commits"]
            verify.require(case["id"] != "single-17-w4", "wrong loss")

        with self.assertRaisesRegex(verify.Failure, "single-17-w4: wrong loss"):
            evidence.judge(predicate, "single")
        self.assertEqual(evidence.missing, ["single-17-w1: commits: required evidence field missing"])

    def test_an_unfinished_job_is_charged_to_the_check_of_its_fault(self):
        ids = "single-17-w1", "kill-17-1", "rank-kill-17-0"
        evidence = self.evidence(*ids, kill="agent_fail")
        self.assertEqual(len(evidence.judge_jobs(lambda *args: None)), 2)
        self.assertEqual((evidence.failed, evidence.missing), ([], []))
        evidence.judge(lambda *args: None, "kill", check="takeover")
        self.assertEqual(evidence.failed, ["kill-17-1: agent_fail: r"])
        # Without any replaced cohort the checks over all jobs have seen too little.
        evidence = self.evidence(*ids, kill="agent_fail", rank_kill="infra_error")
        evidence.judge_jobs(lambda *args: None)
        self.assertEqual((len(evidence.failed), len(evidence.missing)), (1, 1))


class CheckpointTests(unittest.TestCase):
    def test_a_flush_belongs_to_the_publication_that_it_precedes(self):
        commit_9, name = commit(9, 20, "b"), "model.safetensors"
        for at, attempt, expected in ((19, "b", True), (19, "a", False), (30, "b", False)):
            with self.subTest(at=at, attempt=attempt):
                flush = {"op": "fsync_file", "result": 0, "enter_ns": ns(at) - 1, "at_ns": ns(at),
                         "path": f"/shared/ckpt/j/9/{name}", "raw_path": f"/shared/ckpt/j/.staging-9-{attempt}/{name}"}
                self.assertIs(verify.flushed({"fs_events": [flush]}, commit_9, name, commit_9["publish_ns"]), expected)

    def test_a_checkpoint_goes_only_after_a_newer_one_is_durable(self):
        def judge(*commits, flips=()):
            mutations = [{"step": step, "at_ns": ns(at)} for step, at in flips]
            verify.check_replacement({"commits": commits, "mutations": mutations}, commits)

        judge(commit(12, 23, removed=38), commit(25, 37, removed=57), commit(38, 56))
        judge(commit(9, 20, removed=55), flips=[(9, 50)])  # A damaged one is taken away in any case.
        unsafe = {"to make room": ((commit(12, 23, removed=36), commit(25, 37)), ()),
                  "for a damaged one": ((commit(9, 20, removed=60), commit(19, 30)), [(19, 50)]),
                  "for one that is gone": ((commit(9, 20, removed=60), commit(19, 30, removed=50), commit(29, 70)), ())}
        for reason, (commits, flips) in unsafe.items():
            with self.subTest(reason=reason), self.assertRaisesRegex(verify.Failure, "removed before a newer one"):
                judge(*commits, flips=flips)

    def test_a_silently_damaged_checkpoint_leaves_the_list_with_the_recovery(self):
        case = {"mutations": [{"step": 9, "at_ns": ns(50)}], "recoveries": [recovery(0, "b", "a", 53, None, 60)]}
        for step, at, expected in ((9, 49, False), (9, 55, True), (9, 61, False), (19, 55, False)):
            self.assertIs(verify.awaiting_recovery(case, step, ns(at)), expected)

    def test_only_a_loss_of_power_may_cut_the_output_of_an_attempt(self):
        def rows(*texts):
            return [{"attempt_id": attempt, "rank": 0, "stream": "stdout", "text": text} for attempt, text in texts]

        case = {"captured_worker_output": rows(("a", "0\n1\n2\n"), ("b", "2\n3\n")), "untraced_ranks": [],
                "faults": [{"target": "nodes", "attempt_id": "a"}]}
        for complete in (("a", "0\n1\n2\n"), ("a", "0\n1")):
            verify.captured_logs({**case, "logs": rows(complete, ("b", "2\n"), ("b", "3\n"))})
        for logs in (rows(("a", "0\n1\n2\n"), ("b", "2\n")), rows(("a", "0\n2\n"), ("b", "2\n3\n")),
                     rows(("a", "0\n1\n2\n3\n"), ("b", "2\n3\n"))):
            with self.subTest(logs=logs), self.assertRaisesRegex(verify.Failure, "logs differ"):
                verify.captured_logs({**case, "logs": logs})
        with self.assertRaisesRegex(verify.Failure, "logs differ"):
            verify.captured_logs({**case, "faults": [], "logs": rows(("a", "0\n1"), ("b", "2\n3\n"))})


if __name__ == "__main__":
    unittest.main()
