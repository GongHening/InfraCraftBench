# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Predicates on synthetic receipts of jobs in which a second event hits the recovery. No Docker required."""
from contextlib import nullcontext
from copy import deepcopy
import json
import unittest
from unittest.mock import DEFAULT, Mock, patch

import checks_compound
from checks_ckpt import damaged_checkpoints
from checks_ft import fenced_transitions, started_once
from evidence import Evidence, Failure, Missing, NS
import plan as plan_module

JOB = "j-000000000001"
FIRST, SECOND = JOB + "-a1", JOB + "-a2"
PLANNED = {case["id"]: case for case in plan_module.request()["cases"]}


def process(rank, attempt, start, end, *, incarnation=0):
    return {"role": "stage", "pid": 100 * attempt + 10 * incarnation + rank, "node": f"worker-{rank}",
            "created_ns": start * NS, "start_ns": start * NS, "end_ns": end * NS,
            "env": {"HERON_JOB_ID": JOB, "HERON_ATTEMPT_ID": f"{JOB}-a{attempt}", "HERON_STAGE": str(rank),
                    "HERON_STAGES": "4"}}


def failure(rank, at, attempt=FIRST):
    return "worker_failed", attempt, at, {"stage": rank, "node_id": f"worker-{rank}", "reason": "process_exit"}


def fence(rank, at, attempt=FIRST):
    peers = [("peer_aborted", attempt, at, {"stage": n, "node_id": f"worker-{n}", "cause_stage": rank})
             for n in range(4) if n != rank]
    return [("attempt_fenced", attempt, at, {"reason": "worker_failed"}), *peers]


def started(attempt, at):
    return "attempt_started", f"{JOB}-a{attempt}", at, {}


class Compound(unittest.TestCase):
    """A second attempt from 20 s to 60 s follows the kill at 10 s. The controller is back at 16 s."""

    def setUp(self):
        self.enterContext(patch.object(checks_compound, "sound"))

    def job(self, name, *, processes, events, kills=(), at=(), state="SUCCEEDED", ended=61, **fields):
        """The observations of a planned case. kills and at give the victims and the times of its faults."""
        planned = PLANNED[name]
        faults, victims = [], list(kills)
        for fault, time in zip(planned["faults"], at):
            row = {**fault, "at_ns": time * NS, "effective": True, "detail": "{}"}
            if fault["kind"] == "SIGKILL":
                attempt = victims.pop(0) if victims else FIRST
                row.update(attempt_id=attempt, node=f"worker-{fault['stage']}", observed_step=fault.get("trigger_step"))
            faults.append(row)
        case = {"id": name, "kind": planned["kind"], "seed": planned["seed"], "spec": planned["spec"],
                "outcome": "collected", "job_id": JOB, "processes": processes, "faults": faults,
                "events": [("attempt_started", FIRST, 1, {}), *events], "operations": [],
                "status_history": [{"status": 200, "at_ns": ended * NS, "body": {"state": state}}],
                "inventory": [{"shared_extra_bytes": 100}], **fields}
        if any(fault["kind"] == "controller_kill" for fault in faults):
            case["operations"] = [*case["operations"], {"op": "controller_start", "ready": True, "settled_ns": 16 * NS}]
            case.update(events_before_controller_kill=1, events_after_controller_restart=2)
        return case

    def evidence(self, case):
        case = deepcopy(case)
        final = [{"seq": n, "type": kind, "attempt_id": attempt, "details": details}
                 for n, (kind, attempt, _, details) in enumerate(case["events"], 1)]
        case.update(events_final=final, event_observations=[
            {"first_seen_ns": row[2] * NS, "event": event} for row, event in zip(case.pop("events"), final)])
        for name in ("events_before_controller_kill", "events_after_controller_restart"):
            if type(case.get(name)) is int:
                case[name] = final[:case[name]]
        e = Evidence({"cases": [PLANNED[case["id"]]]}, capture={"cases": [case]})
        e.restores = lambda _, attempt: [{"source_step": 5, "next_step": 6}] * 4
        e.completed_steps = lambda _: {(SECOND, 6): 30 * NS}
        return e

    def accepts(self, check, case, **metrics):
        e = self.evidence(case)
        check(e, case["seed"])
        self.assertEqual(e.performance_metrics, metrics)

    def rejects(self, check, case, message, error=Failure, **changes):
        with self.subTest(changes=list(changes)), self.assertRaisesRegex(error, message):
            check(self.evidence({**case, **changes}), case["seed"])

    def two_attempts(self, end):
        return [*(process(n, 1, 0, end) for n in range(4)), *(process(n, 2, 20, 60) for n in range(4))]

    def takeover(self, seed=1907):
        victim = PLANNED[f"takeover-{seed}"]["faults"][-1 if seed == 1907 else 1]["stage"]
        return self.job(f"takeover-{seed}", at=(9, 10, 11),
                        processes=self.two_attempts(12),
                        events=[failure(victim, 17), *fence(victim, 18), started(2, 19),
                                ("job_succeeded", SECOND, 61, {})]), victim

    def test_takeover(self):
        check = checks_compound.controller_takeover
        for seed in plan_module.SEEDS:
            self.accepts(check, self.takeover(seed)[0], takeover_s=14)
        case, victim = self.takeover()
        events, processes = case["events"], case["processes"]
        self.rejects(check, case, "after 1 of 2 planned events", faults=case["faults"][:1])
        self.rejects(check, case, "3 attempts", processes=[*processes, process(0, 3, 70, 80)])
        self.rejects(check, case, "the events tell", events=[*events, failure(victim, 40, SECOND)])
        self.rejects(check, case, "the events tell", events=[row for row in events if row[0] != "attempt_fenced"])
        self.rejects(check, case, "the events tell", events=[*events, started(2, 40)])
        self.rejects(check, case, "worker_failed attributed",
                     events=[events[0], failure((victim + 1) % 4, 17), *events[2:]])
        self.rejects(check, case, "peer_aborted for stages", events=[*events[:3], *events[4:]])
        blaming = (*events[3][:3], {**events[3][3], "cause_stage": events[3][3]["stage"]})
        self.rejects(check, case, "peer_aborted blames", events=[*events[:3], blaming, *events[4:]])
        self.rejects(check, case, "lost or renumbered", events_after_controller_restart=[])
        self.rejects(check, case, "terminal state FAILED",
                     status_history=[{"status": 200, "at_ns": 61 * NS, "body": {"state": "FAILED"}}])
        self.rejects(check, case, "controller restart not observed", Missing, operations=[])

    def relapse(self, seed, *, replaced=True):
        lost, second = PLANNED[f"relapse-{seed}"]["faults"]
        lost, step = lost["stage"], lost["trigger_step"]
        replacement = [("stage_replaced", FIRST, 11, {"stage": lost, "source_step": step - 1, "next_step": step})]
        return self.job(f"relapse-{seed}", at=(10, 14),
                        processes=[*(process(n, 1, 0, 10 if n == lost else 15) for n in range(4)),
                                   process(lost, 1, 11, 15, incarnation=1), *(process(n, 2, 20, 60) for n in range(4))],
                        events=[failure(lost, 10), *(replacement if replaced else []), failure(second["stage"], 14),
                                *fence(second["stage"], 15), started(2, 19), ("job_succeeded", SECOND, 61, {})])

    def test_relapse(self):
        check = checks_compound.repeated_failure
        for seed in plan_module.SEEDS:
            for replaced in (True, False):
                self.accepts(check, self.relapse(seed, replaced=replaced), escalation_s=16)
        case = self.relapse(1907)
        events, processes = case["events"], case["processes"]
        self.rejects(check, case, "expected one local replacement", processes=[*processes[:4], *processes[5:]])
        self.rejects(check, case, "expected one local replacement",
                     processes=[*processes[:5], {**processes[4], "pid": 9}, *processes[5:]])
        self.rejects(check, case, "stage_replaced events", events=[*events[:3], events[2], *events[3:]])
        self.rejects(check, case, "stage_replaced events", events=[
            *events[:2], (*events[2][:3], {**events[2][3], "source_step": 3}), *events[3:]])
        self.rejects(check, case, "worker_failed attributed",
                     events=[events[0], events[3], events[2], events[1], *events[4:]])
        self.rejects(check, case, "the events tell", events=[*events[:3], *events[4:]])
        self.rejects(check, case, "additional bytes", inventory=[{"shared_extra_bytes": 1 << 21}])

    def recancel(self, seed):
        planned = PLANNED[f"recancel-{seed}"]["faults"]
        victim = next(fault["stage"] for fault in planned if fault["kind"] == "SIGKILL")
        cancel = {"op": "cancel", "status": 200, "body": {"job_id": JOB, "state": "CANCELLED"}}
        times = {1907: (10, 12, 14), 3119: (9, 10, 12, 14), 4423: (10, 12, 12, 18)}[seed]
        second = [process(n, 2, 11, 13) for n in range(3)] if seed == 3119 else []
        end = 17 if seed == 4423 else 13
        return self.job(f"recancel-{seed}", at=times, state="CANCELLED", ended=end,
                        processes=[*(process(n, 1, 0, 10 if n == victim else 11) for n in range(4)), *second],
                        events=[failure(victim, 11), ("job_cancelled", FIRST, end, {})],
                        operations=[{**cancel, "at_ns": 12 * NS}, {**cancel, "at_ns": 18 * NS}])

    def test_recancel(self):
        check = checks_compound.cancelled_recovery
        for seed in plan_module.SEEDS:
            self.accepts(check, self.recancel(seed))
        case = self.recancel(3119)
        processes, (first, repeated) = case["processes"], case["operations"]
        self.rejects(check, case, "started after the cancel response", processes=[*processes, process(3, 2, 15, 16)])
        # The sampler can see a process only after the answer that was created before it.
        self.accepts(check, {**case, "processes": [*processes, {**process(3, 2, 13, 14), "created_ns": 11 * NS}]})
        self.rejects(check, case, "survived cancellation",
                     processes=[*processes[:-1], {**processes[-1], "end_ns": None}])
        self.rejects(check, case, "took 5.0 s to end", processes=[*processes[:-1], process(2, 2, 11, 17)])
        late = {"status": 200, "started_ns": 14 * NS + 1, "at_ns": 14 * NS + 2, "body": {"state": "RUNNING"}}
        done = dict(case["status_history"][0], at_ns=15 * NS)
        self.accepts(check, {**case, "status_history": [done]})
        self.rejects(check, case, "job still active", status_history=[late, done])
        active = dict(late, started_ns=14 * NS - 1)
        self.rejects(check, case, "active job after CANCELLED", status_history=[active, done])
        running = dict(first, body={"job_id": JOB, "state": "RUNNING"})
        self.rejects(check, case, "polls straddle", Missing, status_history=[active, done], operations=[running, repeated])
        self.rejects(check, case, "cancel returned HTTP 409", operations=[{**first, "status": 409}, repeated])
        self.rejects(check, case, "repeated cancel returned 200",
                     operations=[first, {**repeated, "body": {"job_id": JOB, "state": "RUNNING"}}])
        revived = {"status": 200, "at_ns": 14 * NS, "body": {"state": "RUNNING"}}
        self.rejects(check, case, "job states", status_history=[*case["status_history"], revived])
        self.rejects(check, case, "2 worker_failed events for 1 kills",
                     events=[*case["events"], failure(0, 13, SECOND)])
        # The drain of a job whose controller died starts anew when the controller is ready at 16 s.
        case = self.recancel(4423)
        self.accepts(check, {**case, "processes": [*case["processes"][:3], process(3, 1, 0, 18)]})
        self.rejects(check, case, "took 3.0 s to end", processes=[*case["processes"][:3], process(3, 1, 0, 19)])
        self.rejects(check, case, "took 5.0 s to end", processes=[*case["processes"][:3], process(3, 1, 0, 21)])

    def crashloop(self, failures=5):
        rounds = range(1, failures + 1)
        starts = {n: 40 * n for n in range(1, 7)}
        victim = PLANNED["crashloop-1907"]["faults"][0]["stage"]
        at = [starts[n] + 10 for n in rounds]
        at[3:3] = [starts[3] + 11]
        events = []
        for n in rounds:
            name = f"{JOB}-a{n}"
            events += [*([started(n, starts[n])] if n > 1 else []), failure(victim, starts[n] + 11, name),
                       *fence(victim, starts[n] + 12, name)]
        events.append(("job_failed", f"{JOB}-a5", 220, {"reason": "RESTART_BUDGET_EXHAUSTED"}))
        case = self.job("crashloop-1907", at=at, kills=[f"{JOB}-a{n}" for n in rounds], state="FAILED", ended=212,
                        processes=[process(rank, n, starts[n], starts[n] + 11) for n in rounds for rank in range(4)],
                        events=events)
        case["status_history"][0]["body"]["failure_reason"] = "RESTART_BUDGET_EXHAUSTED"
        return case

    def test_crashloop(self):
        def check(e, seed):
            e.cases = lambda _: []
            return checks_compound.restart_budget(e, seed)

        def third_launch(created_ns):
            return [{**row, "created_ns": created_ns} if row["start_ns"] == 120 * NS else row
                    for row in case["processes"]]

        case = self.crashloop()
        self.accepts(check, case, budget_exhausted_s=2)
        self.rejects(check, self.crashloop(4), "stopped relaunching after 4 failures")
        self.rejects(check, case, "five automatic launches", processes=[*case["processes"], process(0, 6, 240, 250)])
        self.rejects(check, case, "automatic launches 4.90 s apart", processes=third_launch(84_900_000_000))
        self.accepts(check, {**case, "processes": third_launch(84_990_000_000)}, budget_exhausted_s=2)
        self.rejects(check, case, "job_failed events", events=[*case["events"], case["events"][-1]])
        self.rejects(check, case, "lost or renumbered", events_before_controller_kill=[{"seq": 1}])
        self.rejects(check, case, "failure_reason", status_history=[
            {"status": 200, "at_ns": 212 * NS, "body": {"state": "FAILED", "failure_reason": "INTERNAL"}}])

    def test_launchdelay(self):
        def check(e, seed):
            e.cases = lambda _: []
            return checks_compound.launch_idempotency(e, seed)

        victim = PLANNED["launchdelay-1907"]["faults"][1]["stage"]
        case = self.job("launchdelay-1907", at=(9, 10, 40),
                        processes=self.two_attempts(11),
                        events=[failure(victim, 11), *fence(victim, 17), started(2, 18),
                                ("job_succeeded", SECOND, 61, {})])
        delay, kill, repeated = case["faults"]
        delay["delayed_requests"] = 2
        repeated["detail"] = json.dumps({"copies": [{"at_ns": 41 * NS}]})
        self.accepts(check, case)
        self.rejects(check, case, "no repeated request arrived", Missing,
                     faults=[delay, kill, {**repeated, "detail": '{"copies": [{"at_ns": 70000000000}]}'}])
        self.rejects(check, case, "3 attempts", processes=[*case["processes"], process(0, 3, 70, 80)])
        self.rejects(check, case, "after 2 of 3 planned events", faults=[delay, kill])
        self.rejects(check, case, "not effective", Missing, faults=[{**delay, "effective": False}, kill, repeated])


class PerCase(unittest.TestCase):
    """The parts of sound() that no other test covers."""

    def test_sound_asks_everything(self):
        names = ("exact_groups", "started_once", "fenced_transitions", "launch_spacing", "newest_restored",
                 "canonical_order", "compare_trajectory", "final_state", "durable_order", "publication",
                 "manifests_exact", "states_exact", "retained", "audit_streams", "event_log", "final_metrics",
                 "committed_gauge")
        for state, ready_ns, skipped in (("SUCCEEDED", None, set()), ("CANCELLED", None, {"final_state"}),
                                         ("SUCCEEDED", 5, set()),
                                         ("SUCCEEDED", 15, {"final_metrics", "committed_gauge"})):
            e = Mock(**{"terminal.return_value": (state, 20), "faults.return_value": [ready_ns] if ready_ns else [],
                        "unmeasured.side_effect": nullcontext})
            body = {"state": state, "attempt": 2, "automatic_launches": 1}
            case = {"id": "x", "status_history": [{"status": 200, "at_ns": 10, "body": {"state": "RUNNING"}},
                                                  {"status": 200, "at_ns": 20, "body": body}],
                    "operations": [{"op": "controller_start", "ready": True, "settled_ns": ready_ns}]}
            with self.subTest(state=state, ready_ns=ready_ns), patch.multiple(
                    checks_compound, announced_attempts=lambda *_: [FIRST, SECOND],
                    **dict.fromkeys(names, DEFAULT)) as called:
                checks_compound.sound(e, case)
                self.assertEqual({name for name in names if not called[name].called}, skipped)
                body["automatic_launches"] = 2
                if state == "CANCELLED":
                    checks_compound.sound(e, case)
                else:
                    with self.assertRaisesRegex(Failure, "2 automatic launches"):
                        checks_compound.sound(e, case)

    def evidence(self, planned, processes, groups=()):
        case = {"id": planned["id"], "kind": planned["kind"], "job_id": JOB, "processes": processes,
                "groups": [{"attempt_id": attempt, "rendezvous_id": url} for attempt, url in groups]}
        e = Evidence({"cases": [planned]})
        e.publications, e.fs_events = Mock(return_value=[]), Mock(return_value=[])
        e.observed_events = Mock(return_value=[{"event": {"attempt_id": FIRST}}])
        return e, case

    def test_replaced_stage(self):
        planned = PLANNED["relapse-1907"]
        lost = planned["faults"][0]["stage"]
        first = [*(process(n, 1, 0, 10 if n == lost else 15) for n in range(4)),
                 process(lost, 1, 11, 15, incarnation=1)]
        second = [process(n, 2, 20, 60) for n in range(4)]
        groups = [(FIRST, "u1"), (FIRST, "u2"), (SECOND, "u3")]
        e, case = self.evidence(planned, [*first, *second], groups)
        started_once(e, case)
        self.assertEqual(fenced_transitions(e, case), 1)
        for processes, message in (
                ([*first, process(lost, 1, 16, 17, incarnation=2), *second], "started stages"),
                ([*first[:-1], process(lost, 1, 9, 15, incarnation=1), *second], "alive at once"),
                ([*first, *second, process(lost, 2, 61, 62, incarnation=1)], "started stages")):
            with self.subTest(message=message), self.assertRaisesRegex(Failure, message):
                started_once(*self.evidence(planned, processes))
        for urls, message in (([*groups, (SECOND, "u4")], "spans rendezvous"), ([*groups[:2], (SECOND, "u2")], "reuse"),
                              ([*groups, (FIRST, "u4")], "spans rendezvous")):
            with self.subTest(message=message), self.assertRaisesRegex(Failure, message):
                fenced_transitions(*self.evidence(planned, [*first, *second], urls))
        e, case = self.evidence(planned, [*first[:-1], process(lost, 1, 11, 21, incarnation=1), *second], groups)
        with self.assertRaisesRegex(Failure, "alive when"):
            fenced_transitions(e, case)
        e, case = self.evidence(planned, [*first, *second], groups)
        e.observed_events.return_value *= 2
        with self.assertRaisesRegex(Failure, "2 attempt_fenced events"):
            fenced_transitions(e, case)

    def test_cancelled_attempt_is_fenced_once(self):
        """It has no successor and can end without a fence, but the cancellation cannot repeat the fence."""
        for fences in range(3):
            e, case = self.evidence(PLANNED["recancel-1907"], [process(n, 1, 0, 10) for n in range(4)], [(FIRST, "u1")])
            e.observed_events.return_value *= fences
            with self.subTest(fences=fences):
                if fences < 2:
                    self.assertEqual(fenced_transitions(e, case), 0)
                else:
                    with self.assertRaisesRegex(Failure, "2 attempt_fenced events"):
                        fenced_transitions(e, case)

    def test_damaged_checkpoints(self):
        planned = PLANNED["corrupt-1907"]
        flip, cut, kill = ({**fault, "at_ns": at, "effective": True}
                           for fault, at in zip(planned["faults"], (80, 81, 82)))
        manifest = {"shards": [{"dir": f"shards/x/stage-{n}"} for n in range(4)]}
        damaged = f"/shared/ckpt/{JOB}/shards/x/stage-{flip['stage']}/optim.safetensors"

        def check(reasons=((5, "size_mismatch"), (7, "checksum_mismatch")), source=3, commits=(1, 3, 5, 7), read=71):
            case = {"id": planned["id"], "kind": "corrupt", "job_id": JOB, "faults": [flip, cut, kill],
                    "commits": [{"step": step, "rename_ns": 10 * step, "manifest_copy": "m"} for step in commits]
                    + [{"step": 7, "rename_ns": 120, "manifest_copy": "m"}],
                    "events_final": [{"type": "checkpoint_rejected", "details": {"step": step, "reason": reason}}
                                     for step, reason in reasons]}
            e = Evidence({"cases": [planned]})
            e.copied_json = lambda *_: manifest
            e.jsonl = lambda *_: [{"kind": "tensor_deserialize", "path": damaged, "at_ns": at} for at in (70, read)]
            e.attempts = lambda _: [{"attempt_id": FIRST, "start_ns": 1}, {"attempt_id": SECOND, "start_ns": 90}]
            e.restores = lambda *_: [{"source_step": source}] * 4
            return damaged_checkpoints(e, case)

        self.assertIn("3 restored", check())
        for reasons in ([(7, "checksum_mismatch")], [(5, "checksum_mismatch"), (7, "checksum_mismatch")],
                        [(5, "size_mismatch"), (7, "checksum_mismatch"), (7, "checksum_mismatch")]):
            with self.subTest(reasons=reasons), self.assertRaisesRegex(Failure, "rejected checkpoints"):
                check(reasons)
        with self.assertRaisesRegex(Failure, "expected only 3"):
            check(source=5)
        with self.assertRaisesRegex(Failure, "was deserialized"):
            check(read=85)
        with self.assertRaisesRegex(Missing, "checkpoint 8 was published before"):
            check(commits=(1, 3, 5, 7, 8))


if __name__ == "__main__":
    unittest.main()
