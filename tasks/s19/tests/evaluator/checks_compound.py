# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Judge the jobs in which a second event hits a recovery. Each check answers for everything about its case."""
from __future__ import annotations

from checks_ckpt import durable_order, manifests_exact, publication, retained, states_exact
from checks_core import CANCEL_DRAIN_NS
from checks_ft import (controller_ready, crash_reports, exact_groups, fenced_transitions, history_survives,
                       launch_spacing, newest_restored, peers_aborted, restored_step_ns, started_once)
from checks_obs import announced_attempts, audit_streams, committed_gauge, event_log, final_metrics
from checks_pipeline import canonical_order, final_state
from evidence import NS, TERMINAL, Missing, compare_trajectory, loads, need, require

STORY = ("attempt_started", "worker_failed", "hang_detected", "attempt_fenced")
SHARED_EXTRA_BYTES = 1 << 20    # recovery.md, local replacement


def _delivered(e, case):
    """All faults of the plan. One of them never became due if the system did not react to the one before."""
    faults, planned = e.faults(case), e.plan(case)["faults"]
    require(len(faults) == len(planned), f"{case['id']}: the job was {e.terminal(case)[0]} after {len(faults)} of "
                                         f"{len(planned)} planned events")
    return faults


def _answers(case, since_ns=0):
    return [row["body"] for row in need(case, "status_history")
            if row.get("status") == 200 and isinstance(row.get("body"), dict) and need(row, "at_ns") >= since_ns]


def sound(e, case):
    """What the checks of the single failures ask of their jobs."""
    state, _ = e.terminal(case)
    # A controller has no metrics of a job that had ended before it started.
    ready_ns = controller_ready(e, case) if e.faults(case, "controller_kill") else 0
    measured = any(body.get("state") not in TERMINAL for body in _answers(case, ready_ns))
    with e.unmeasured():
        exact_groups(e, case)
        started_once(e, case)
        fenced_transitions(e, case)
        launch_spacing(e, case)
        newest_restored(e, case)
        canonical_order(e, case)
        compare_trajectory(e, case, require_complete=state == "SUCCEEDED")
        if state == "SUCCEEDED":
            final_state(e, case)
        durable_order(e, case)
        publication(e, case)
        manifests_exact(e, case)
        states_exact(e, case)
        retained(e, case)
        audit_streams(e, case)
        event_log(e, case)
        if measured:
            final_metrics(e, case, "worker_failed")
            committed_gauge(e, case)
    if state != "CANCELLED":
        last, attempts = _answers(case)[-1], len(announced_attempts(e, case))
        require((last.get("attempt"), last.get("automatic_launches")) == (attempts, attempts - 1),
                f"{case['id']}: status reports attempt {last.get('attempt')} and {last.get('automatic_launches')} "
                f"automatic launches, {attempts} attempts were started")


def _recovered(e, case, failures=1):
    """The first attempt ends with its last failure and the second one finishes the job."""
    e.require_terminal(case, "SUCCEEDED")
    attempts = e.attempts(case)
    require(len(attempts) == 2, f"{case['id']}: {len(attempts)} attempts, expected the failed one and its successor")
    first, second = (attempt["attempt_id"] for attempt in attempts)
    story = [(event.get("type"), event.get("attempt_id")) for event in e.final_events(case)
             if isinstance(event, dict) and event.get("type") in STORY]
    require(story == [("attempt_started", first), *[("worker_failed", first)] * failures, ("attempt_fenced", first),
                      ("attempt_started", second)], f"{case['id']}: the events tell {story}")
    crash_reports(e, case)
    peers_aborted(e, case, e.faults(case, "SIGKILL")[-1])
    sound(e, case)
    return attempts


def restart_budget(e, seed):
    for case in e.cases(seed):
        launch_spacing(e, case)
    case = e.case(f"crashloop-{seed}")
    kills, launches = e.faults(case, "SIGKILL"), launch_spacing(e, case)
    require(len(kills) == 5, f"{case['id']}: the job stopped relaunching after {len(kills)} failures "
                             f"({len(launches)} automatic launches)")
    require(len(launches) == 4, f"{case['id']}: {len(launches)} automatic launches, expected exactly 4")
    state, at_ns = e.terminal(case)
    require(state == "FAILED", f"{case['id']}: terminal state {state} after the fifth failure")
    require(at_ns >= kills[4]["at_ns"], f"{case['id']}: FAILED before the fifth kill")
    e.measure("budget_exhausted_s", at_ns - kills[4]["at_ns"])
    reasons = {body.get("failure_reason") for body in _answers(case) if body.get("state") == "FAILED"}
    require(reasons == {"RESTART_BUDGET_EXHAUSTED"}, f"{case['id']}: failure_reason {reasons}")
    history_survives(e, case)
    crash_reports(e, case)
    for kill in kills:
        peers_aborted(e, case, kill)
    sound(e, case)
    failed = [event["details"].get("reason") for event in e.final_events(case) if event["type"] == "job_failed"]
    require(failed == ["RESTART_BUDGET_EXHAUSTED"], f"{case['id']}: job_failed events with reasons {failed}")
    return ("launch spacing and the 4-per-900 s budget hold; the crash loop exhausted the budget across a restart "
            "of the controller")


def launch_idempotency(e, seed):
    checked = 0
    for case in e.cases(seed):
        started_once(e, case)
        checked += 1
    case = e.case(f"launchdelay-{seed}")
    delay, _, redelivery = _delivered(e, case)
    second = _recovered(e, case)[1]
    copies = [copy["at_ns"] for copy in loads(need(redelivery, "detail"))["copies"]]
    if not any(second["start_ns"] <= at <= second["end_ns"] for at in copies):
        raise Missing(f"{case['id']}: no repeated request arrived while the second attempt ran")
    return (f"{checked + 1} jobs never ran two processes for one stage; {need(delay, 'delayed_requests')} delayed "
            f"and {len(copies)} repeated requests changed nothing")


def controller_takeover(e, seed):
    case = e.case(f"takeover-{seed}")
    _delivered(e, case)
    ready_ns, preserved = controller_ready(e, case), history_survives(e, case)
    second = _recovered(e, case)[1]
    e.measure("takeover_s", max(0, restored_step_ns(e, case, second) - ready_ns))
    return f"the restarted controller finished the recovery; {preserved} events preserved"


def repeated_failure(e, seed):
    case = e.case(f"relapse-{seed}")
    lost, second = _delivered(e, case)
    first_attempt, second_attempt = _recovered(e, case, failures=2)
    step = lost["trigger_step"]
    require(need(lost, "observed_step") == step, "kill did not target the selected optimizer step")
    require(len(first_attempt["processes"]) == 5 and len(second_attempt["processes"]) == 4,
            f"{case['id']}: attempts of {len(first_attempt['processes'])} and {len(second_attempt['processes'])} "
            "processes, expected one local replacement before the relaunch of all stages")
    # The second kill can come before the replacement is complete, which then has nothing to report.
    replaced = [(event["attempt_id"], *(event["details"][name] for name in ("stage", "source_step", "next_step")))
                for event in e.final_events(case) if event["type"] == "stage_replaced"]
    expected = (first_attempt["attempt_id"], lost["stage"], step - 1, step)
    require(replaced in ([], [expected]), f"{case['id']}: stage_replaced events {replaced}, expected {expected}")
    extra = max(need(row, "shared_extra_bytes") for row in need(case, "inventory"))
    require(extra <= SHARED_EXTRA_BYTES, f"{case['id']}: {extra} additional bytes on the shared volume")
    e.measure("escalation_s", restored_step_ns(e, case, second_attempt) - second["at_ns"])
    return f"loss of stage {second['stage']} after the replacement of stage {lost['stage']} relaunched all stages"


def cancelled_recovery(e, seed):
    case = e.case(f"recancel-{seed}")
    _delivered(e, case)
    crash_reports(e, case)
    first, *repeated = [op for op in need(case, "operations") if need(op, "op") == "cancel"]
    require(need(first, "status") == 200, f"{case['id']}: cancel returned HTTP {first['status']}")
    for op in repeated:
        body = op.get("body")
        require(need(op, "status") == 200 and isinstance(body, dict) and body.get("state") == "CANCELLED",
                f"{case['id']}: repeated cancel returned {op['status']} {body}")
    states = [body.get("state") for body in _answers(case)]
    require("CANCELLED" in states and set(states[states.index("CANCELLED"):]) == {"CANCELLED"},
            f"{case['id']}: job states {list(dict.fromkeys(states))} around the cancellation")
    answered, processes = need(first, "at_ns"), e.stage_processes(case)
    late = [p["pid"] for p in processes if need(p, "created_ns") > answered]
    require(not late, f"{case['id']}: stage processes {late} started after the cancel response")
    if e.faults(case, "controller_kill"):
        history_survives(e, case)
        answered = max(answered, controller_ready(e, case))
    alive = [p["pid"] for p in processes if p.get("end_ns") is None]
    require(not alive, f"{case['id']}: stage processes survived cancellation: {alive}")
    drained = max(e.terminal(case)[1], *(p["end_ns"] for p in processes)) - answered
    require(drained <= CANCEL_DRAIN_NS, f"{case['id']}: the cancelled job took {drained / NS:.1f} s to end")
    sound(e, case)
    return f"cancelled during recovery; {len(e.attempts(case))} attempts had processes and none started afterwards"
