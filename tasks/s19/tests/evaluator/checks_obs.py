"""Audit, events, metrics and throughput predicates (OBS, PRF)."""
from __future__ import annotations

from collections import defaultdict
from statistics import median

import promtext
import schedule_model as model
from evidence import NS, Failure, Missing, compare_trajectory, need, require

REQUIRED_FAMILIES = {
    "heron_job_state": "gauge", "heron_attempt": "gauge", "heron_restarts_total": "counter",
    "heron_hang_detections_total": "counter", "heron_checkpoint_commits_total": "counter",
    "heron_last_committed_step": "gauge", "heron_last_step": "gauge", "heron_step_duration_seconds": "gauge",
    "heron_pipeline_bubble_ratio": "gauge", "heron_stage_memory_peak_bytes": "gauge",
    "heron_stage_progress_age_seconds": "gauge",
}
TERMINAL_EVENTS = {"job_succeeded": "SUCCEEDED", "job_failed": "FAILED", "job_cancelled": "CANCELLED"}
HEADER = ("process_start", "group_ready", "restore")


def between_index(rows, event, step):
    return next(i for i, row in enumerate(rows) if row["event"] == event and row.get("step") == step)


def audit_completeness(e, seed):
    checked = 0
    for case in e.cases(seed):
        spec = e.spec(case)
        micro_batches, steps = spec["micro_batches"], spec["max_steps"]
        checkpoints = set(model.checkpoint_steps(steps, spec["checkpoint"]["interval_steps"]))
        evaluations = set(model.eval_steps(steps))
        # Nothing stops the stages of the attempt that completed the job.
        completing = e.attempts(case)[-1]["attempt_id"] if e.terminal(case)[0] == "SUCCEEDED" else None
        rows_by_pid = defaultdict(list)
        for row in e.audit(case):
            rows_by_pid[(row["node"], row["pid"])].append(row)
        for proc in e.stage_processes(case):
            rows = rows_by_pid.get((proc["node"], proc["pid"]), [])
            if not rows:
                joined = any(g.get("pid") == proc["pid"] or
                             ("pid" not in g and (g["attempt_id"], g["stage"]) == (proc["attempt_id"], proc["stage"]))
                             for g in need(case, "groups"))
                require(not joined and proc.get("end_ns") is not None and proc["attempt_id"] != completing,
                        f"{case['id']}: stage pid {proc['pid']} joined a group or exited normally without audit")
                continue
            events = [row["event"] for row in rows]
            head = [event for event in events[:3] if event in HEADER]
            limit = 2 if case["kind"] == "local" else 1
            require(head == list(HEADER[:len(head)]) and events.count("process_start") <= 1
                    and all(events.count(name) <= limit for name in HEADER[1:]),
                    f"{case['id']}: stage {proc['stage']} audit header {events[:3]}")
            step_rows = [index for index, row in enumerate(rows) if row["event"] == "step_end"]
            if step_rows:
                require(len(head) == 3, f"{case['id']}: stage {proc['stage']} trained without the audit header")
            for index in step_rows:
                step = rows[index]["step"]
                ops = [row for row in rows if row["event"] in ("fwd_begin", "fwd_end", "bwd_begin", "bwd_end")
                       and row["step"] == step and row.get("generation") == rows[index].get("generation")]
                require(len(ops) == 4 * micro_batches,
                        f"{case['id']}: stage {proc['stage']} step {step} has {len(ops)} of {4 * micro_batches} op records")
                later = [row for row in rows[index + 1:] if row["event"] in ("fwd_begin", "process_end")]
                if not later:
                    continue
                boundary = rows.index(later[0])
                between = [row["event"] for row in rows[index + 1:boundary] if row.get("step") == step]
                if step in evaluations:
                    require("eval_end" in between, f"{case['id']}: stage {proc['stage']} no eval_end after step {step}")
                if step in checkpoints:
                    require("checkpoint_ready" in between,
                            f"{case['id']}: stage {proc['stage']} captured checkpoint {step} after mutating state")
                    # staging may overlap later steps but must finish before the next capture or the exit
                    ready = index + 1 + between_index(rows[index + 1:boundary], "checkpoint_ready", step)
                    horizon = [i for i in range(ready + 1, len(rows))
                               if rows[i]["event"] in ("checkpoint_ready", "process_end")]
                    if horizon:
                        staged = [row for row in rows[ready + 1:horizon[0] + 1]
                                  if row["event"] == "checkpoint_staged" and row["step"] == step]
                        require(staged, f"{case['id']}: stage {proc['stage']} never staged checkpoint {step}")
            if proc["attempt_id"] == completing and any(rows[i]["step"] == steps - 1 for i in step_rows):
                require(events[-1] == "process_end" and rows[-1]["next_step"] == steps,
                        f"{case['id']}: stage {proc['stage']} finished without process_end({steps})")
            checked += 1
    return f"{checked} stage processes emitted complete audit streams"


def events_contract(e, seed):
    for case in e.cases(seed):
        final = e.final_events(case)
        require(final, f"{case['id']}: empty event list")
        for event in final:
            e.schemas.check("events.schema.json", event, f"{case['id']} event")
        require([event["seq"] for event in final] == list(range(1, len(final) + 1)),
                f"{case['id']}: event sequence numbers are not 1..{len(final)}")
        require(all(event["job_id"] == case["job_id"] for event in final), f"{case['id']}: foreign events listed")
        if case["kind"] != "local":
            require(all(event["type"] != "stage_replaced" for event in final),
                    f"{case['id']}: local replacement reported outside local_stage mode")
        started = [event for event in final if event["type"] == "attempt_started"]
        attempts = e.attempts(case)
        require(len(started) == len(attempts)
                and {event["attempt_id"] for event in started} == {row["attempt_id"] for row in attempts},
                f"{case['id']}: attempt_started events {len(started)} do not match {len(attempts)} observed attempts")
        first_seen = {}
        for observation in e.observed_events(case, "checkpoint_committed"):
            details = observation["event"].get("details", {})
            if isinstance(details, dict) and details.get("step") is not None:
                first_seen.setdefault(details["step"], observation["first_seen_ns"])
        for step, commit in e.commits(case).items():
            seen = first_seen.get(step)
            require(seen is not None, f"{case['id']}: checkpoint_committed for step {step} missing")
            # Corruption recovery can overwrite the same step. Pair its first
            # public event with the original commit, never the later rewrite.
            first = min(row["rename_ns"] for row in case["commits"] if row["step"] == step)
            require(seen >= first, f"{case['id']}: checkpoint {step} announced before publication")
            e.measure("commit_event_s", seen - first)
        terminal = [event for event in final if event["type"] in TERMINAL_EVENTS]
        state, _ = e.terminal(case)
        require(len(terminal) == 1 and TERMINAL_EVENTS[terminal[0]["type"]] == state,
                f"{case['id']}: terminal events {[event['type'] for event in terminal]} for state {state}")
        observed = e.observed_events(case, terminal[0]["type"])
        require(observed, f"{case['id']}: terminal event never observed by polling")
        ends = [proc.get("end_ns") for proc in e.stage_processes(case)]
        require(all(end is not None for end in ends), f"{case['id']}: stage processes outlived the job")
        require(observed[0]["first_seen_ns"] >= max(ends, default=0),
                f"{case['id']}: terminal event published before every stage process exited")
    return "events are schema-valid, gapless, durable and ordered"


def _scrapes(e, case):
    out = []
    for row in e.scrapes(case):
        if need(row, "status") != 200:
            continue
        try:
            families = promtext.parse(need(row, "text"))
        except promtext.ExpositionError as error:
            raise Failure(f"{case['id']}: invalid metrics exposition: {error}") from error
        out.append((need(row, "at_ns"), families))
    if not out:
        raise Missing(f"{case['id']}: no successful /metrics scrape")
    return out


def _running_window(e, case, diagnostic=None):
    attempts = e.attempts(case)
    stabilization_s = 15
    attempt_start = attempts[-1]["start_ns"]
    start = attempt_start + stabilization_s * NS
    _, terminal_ns = e.terminal(case)
    if diagnostic is not None:
        diagnostic.update(stabilization_s=stabilization_s,
                          attempt_s=(terminal_ns - attempt_start) / NS if terminal_ns is not None else None,
                          window_s=max(0, terminal_ns - start) / NS if terminal_ns is not None else None)
    return start, terminal_ns if terminal_ns is not None else 1 << 62


def bubble(e, case, attempt_id, first, last):
    completed = {step: at for (owner, step), at in e.completed_steps(case).items() if owner == attempt_id}
    if first - 1 not in completed or last not in completed:
        return None
    busy = 0
    for (owner, _, step), ops in e.compute_ops(case).items():
        if owner == attempt_id and first <= step <= last:
            busy += sum(op["end_ns"] - op["begin_ns"] for op in ops if op["end_ns"] is not None)
    wall = completed[last] - completed[first - 1]
    return 1.0 - busy / (4.0 * wall)


def metrics_contract(e, seed):
    case = e.case(f"perf-{seed}")
    scrapes = _scrapes(e, case)
    for name, kind in REQUIRED_FAMILIES.items():
        require(any(families.get(name, {}).get("type") == kind for _, families in scrapes),
                f"{case['id']}: metric family {name} ({kind}) never exposed")
    job = case["job_id"]
    attempt = e.attempts(case)[-1]["attempt_id"]
    ends = defaultdict(dict)
    for (owner, stage, step), row in e.step_ends(case).items():
        if owner == attempt:
            ends[stage][step] = row["at_ns"]
    sampling = e.diagnostic("S19-OBS-003", seed)
    perf = sampling.setdefault("perf", {})
    begin, end = _running_window(e, case, perf)
    perf.update(successful_scrapes=len(scrapes), in_window=sum(begin <= at < end for at, _ in scrapes))
    durations = bubbles = 0
    for at_ns, families in scrapes:
        if not begin <= at_ns < end:
            continue
        for stage in range(4):
            last = promtext.value(families, "heron_last_step", job_id=job, stage=stage)
            value = promtext.value(families, "heron_step_duration_seconds", job_id=job, stage=stage)
            require(last is not None and value is not None,
                    f"{case['id']}: stage {stage} step metrics absent while RUNNING")
            step = int(last)
            if step >= 1 and step in ends[stage] and step - 1 in ends[stage]:
                measured = (ends[stage][step] - ends[stage][step - 1]) / NS
                require(abs(value - measured) <= max(0.2 * measured, 0.05),
                        f"{case['id']}: stage {stage} step {step} duration {value:.3f} s vs evaluator {measured:.3f} s")
                durations += 1
        top = promtext.value(families, "heron_last_step", job_id=job, stage=0)
        exported = promtext.value(families, "heron_pipeline_bubble_ratio", job_id=job)
        require(exported is not None, f"{case['id']}: heron_pipeline_bubble_ratio absent while RUNNING")
        if top is not None and top >= model.BUBBLE_WINDOW:
            measured = bubble(e, case, attempt, int(top) - model.BUBBLE_WINDOW + 1, int(top))
            if measured is not None:
                require(abs(exported - measured) <= 0.05,
                        f"{case['id']}: bubble ratio {exported:.3f} vs evaluator {measured:.3f}")
                bubbles += 1
    perf.update(duration_comparisons=durations, bubble_comparisons=bubbles)
    if durations < 20 or bubbles < 5:
        raise Missing(f"{case['id']}: too few comparable scrapes ({durations} durations, {bubbles} bubble)")
    _memory_metric(e, e.case(f"long-{seed}"), sampling.setdefault("long", {}))
    _progress_metric(e, e.case(f"stop-{seed}"), sampling.setdefault("stop", {}))
    for kind, reason in (("kill", "worker_failed"), ("stop", "hang_detected"), ("partition", "hang_detected")):
        fault_case = e.case(f"{kind}-{seed}")
        final_scrape = _scrapes(e, fault_case)[-1][1]
        _final_metrics(e, fault_case, final_scrape)
        launches = len(e.attempts(fault_case)) - 1
        counted = promtext.value(final_scrape, "heron_restarts_total", job_id=fault_case["job_id"], reason=reason)
        require(counted == launches, f"{fault_case['id']}: heron_restarts_total{{reason={reason}}} {counted} != {launches}")
    for fault_case in e.cases(seed):
        _committed_metric(e, fault_case)
    return f"{durations} duration and {bubbles} bubble comparisons within tolerance; memory, age, commits, restarts exact"


def _final_metrics(e, case, scrape):
    """Job state, attempt number and event counters of a recovered job at its last scrape."""
    job = case["job_id"]
    state, _ = e.terminal(case)
    for name in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"):
        value = promtext.value(scrape, "heron_job_state", job_id=job, state=name)
        require(value == 1 if name == state else value in (None, 0),
                f"{case['id']}: heron_job_state{{state={name}}} {value} after {state}")
    attempt = promtext.value(scrape, "heron_attempt", job_id=job)
    require(attempt == len(e.attempts(case)), f"{case['id']}: heron_attempt {attempt} != {len(e.attempts(case))}")
    events = [event for event in e.final_events(case) if isinstance(event, dict)]
    commits = sum(event.get("type") == "checkpoint_committed" for event in events)
    value = promtext.value(scrape, "heron_checkpoint_commits_total", job_id=job)
    require(value == commits, f"{case['id']}: heron_checkpoint_commits_total {value} != {commits}")
    for reason in ("process_frozen", "link_stall"):
        hangs = sum(event.get("type") == "hang_detected" and event.get("details", {}).get("reason") == reason
                    for event in events)
        value = promtext.value(scrape, "heron_hang_detections_total", job_id=job, reason=reason)
        require(value == hangs or value is None and not hangs,
                f"{case['id']}: heron_hang_detections_total{{reason={reason}}} {value} != {hangs}")


def _memory_metric(e, case, diagnostic=None):
    compared = 0
    procs = {proc["stage"]: proc for proc in e.stage_processes(case)}
    diagnostic = {} if diagnostic is None else diagnostic
    begin, end = _running_window(e, case, diagnostic)
    running = [row["at_ns"] for row in need(case, "status_history") if row["status"] == 200
               and begin <= row["at_ns"] < end and row["body"]["state"] == "RUNNING"]
    diagnostic["running_observations"] = len(running)
    if not running:
        raise Missing(f"{case['id']}: no running attempt observed beyond the metrics stabilization window")
    scrapes = _scrapes(e, case)
    diagnostic.update(successful_scrapes=len(scrapes), in_window=sum(running[0] <= at < end for at, _ in scrapes))
    for at_ns, families in scrapes:
        if not running[0] <= at_ns < end:
            continue
        for stage, proc in procs.items():
            samples = [row for row in need(proc, "vmhwm_samples") if at_ns - 2 * NS <= need(row, "at_ns") <= at_ns]
            value = promtext.value(families, "heron_stage_memory_peak_bytes", job_id=case["job_id"], stage=stage)
            if not samples or proc["start_ns"] > at_ns or (proc.get("end_ns") or 1 << 62) < at_ns:
                continue
            require(value is not None, f"{case['id']}: heron_stage_memory_peak_bytes absent for stage {stage}")
            actual = max(row["bytes"] for row in samples)
            require(abs(value - actual) <= 0.1 * actual,
                    f"{case['id']}: stage {stage} memory peak {value:.0f} B vs VmHWM {actual} B")
            compared += 1
    diagnostic["memory_comparisons"] = compared
    if compared < 4:
        raise Missing(f"{case['id']}: too few memory comparisons ({compared})")


def _progress_metric(e, case, diagnostic=None):
    fault = e.faults(case, "SIGSTOP")[0]
    window_end = [o["first_seen_ns"] for o in e.observed_events(case, "hang_detected")
                  if o["first_seen_ns"] >= fault["at_ns"]]
    if fault.get("release_ns") is not None:
        window_end.append(fault["release_ns"])
    if not window_end:
        raise Missing(f"{case['id']}: no end of the freeze window observed")
    until = min(window_end)
    compared = 0
    for at_ns, families in _scrapes(e, case):
        if not fault["at_ns"] <= at_ns <= until:
            continue
        age = promtext.value(families, "heron_stage_progress_age_seconds", job_id=case["job_id"], stage=fault["stage"])
        elapsed = (at_ns - fault["at_ns"]) / NS
        require(age is not None and age >= elapsed - 5,
                f"{case['id']}: frozen stage progress age {age} s at {elapsed:.0f} s after the freeze")
        compared += 1
    if diagnostic is not None:
        diagnostic.update(freeze_window_s=(until - fault["at_ns"]) / NS, progress_comparisons=compared)
    if not compared:
        raise Missing(f"{case['id']}: no scrape during the freeze window")


def _committed_metric(e, case):
    commits = need(case, "commits")
    begin, end = _running_window(e, case)
    scrapes = _scrapes(e, case)
    if scrapes[-1][0] < end:
        raise Missing(f"{case['id']}: no terminal checkpoint gauge observation")
    pending = sorted((c["rename_ns"], c["step"]) for c in commits)
    value = None
    previous = -1
    for at_ns, families in scrapes:
        if at_ns < min(begin, end):
            continue
        value = promtext.value(families, "heron_last_committed_step", job_id=case["job_id"])
        known = {c["step"] for c in commits if c["rename_ns"] <= at_ns}
        require(value == -1 or value in known,
                f"{case['id']}: missing or unknown heron_last_committed_step {value}")
        if case["kind"] != "corrupt":
            require(value >= previous, f"{case['id']}: checkpoint gauge regressed")
        previous = value
        # Catch up can skip intermediate generations between adjacent scrapes.
        while pending and pending[0][0] <= at_ns and pending[0][1] <= value:
            published, _ = pending.pop(0)
            if published >= begin:
                e.measure("commit_gauge_s", at_ns - published)
    latest = max((c["step"] for c in commits), default=-1)
    require(value == latest, f"{case['id']}: final heron_last_committed_step {value} != {latest}")


def wait_for_snapshot(e, seed):
    seen = 0
    for case in e.cases(seed, "kill", "stop", "partition"):
        for event in e.final_events(case):
            if event.get("type") not in ("worker_failed", "hang_detected"):
                continue
            details = event.get("details") if isinstance(event.get("details"), dict) else {}
            snapshot = details.get("wait_for")
            require(isinstance(snapshot, list) and sorted(row.get("stage") for row in snapshot) == [0, 1, 2, 3]
                    and all({"phase", "peer", "progress_age_ms"} <= set(row) for row in snapshot),
                    f"{case['id']}: {event['type']} event without a four-stage wait_for snapshot")
            seen += 1
    require(seen, "no detection events to inspect")
    return f"{seen} detection events carry wait-for snapshots"


def _median_duration(e, case, first, last):
    e.require_terminal(case, "SUCCEEDED")
    compare_trajectory(e, case, require_complete=True)
    attempts = e.attempts(case)
    require(len(attempts) == 1, f"{case['id']}: throughput run needed {len(attempts)} attempts")
    durations = e.step_durations(case, attempts[0]["attempt_id"])
    window = [durations[step] for step in range(first, last + 1) if step in durations]
    require(len(window) == last - first + 1, f"{case['id']}: only {len(window)} steady-state step durations")
    return median(window)


def throughput(e, seed, first=10, last=59):
    case = e.case(f"perf-{seed}")
    runtime = e.runtime()
    digest = runtime.get("reference_platform_sha256")
    pairs = [row for row in need(runtime, "reference_pairs") if row.get("case_id") == case["id"]]
    if digest is None or len(pairs) != 1 or pairs[0].get("reference_platform_sha256") != digest:
        raise Missing("evaluator reference platform pair unavailable for " + case["id"])
    pair = pairs[0]
    if need(pair, "outcome") != "collected":
        raise Missing(f"reference platform run did not complete: {pair.get('reason')}")
    reference_case = {**need(pair, "case"), "id": case["id"] + "#reference-platform", "plan_id": case["id"]}
    candidate = _median_duration(e, case, first, last)
    try:
        baseline = _median_duration(e, reference_case, first, last)
    except Failure as exc:
        raise Missing(f"invalid independently instrumented comparator: {exc}") from exc
    e.measure("step_median_s", candidate)
    return f"median step {candidate / NS:.3f} s, instrumented control {baseline / NS:.3f} s"


def bubble_ratio(e, seed, first=10, last=59):
    case = e.case(f"perf-{seed}")
    e.require_terminal(case, "SUCCEEDED")
    attempt = e.attempts(case)[0]["attempt_id"]
    measured = bubble(e, case, attempt, first, last)
    require(measured is not None, f"{case['id']}: incomplete steady-state window")
    return f"observed bubble ratio {measured:.3f} (diagnostic)"
