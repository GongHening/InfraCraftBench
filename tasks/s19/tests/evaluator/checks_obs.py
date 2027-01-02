"""Audit, events, metrics and throughput predicates (OBS, PRF)."""
from __future__ import annotations

from collections import Counter, defaultdict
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
AGE_TOLERANCE_S = 2     # metrics.md
STEADY_STEPS = range(4, 16)     # of the 16 steps of the perf job


def between_index(rows, event, step):
    return next(i for i, row in enumerate(rows) if row["event"] == event and row.get("step") == step)


def audit_streams(e, case):
    """Every stage process emitted its records in order, up to where it was stopped."""
    spec = e.spec(case)
    micro_batches, steps = spec["micro_batches"], spec["max_steps"]
    checkpoints = set(model.checkpoint_steps(steps, spec["checkpoint"]["interval_steps"]))
    evaluations = set(model.eval_steps(steps))
    # The survivors of a split update join a second group and restore once more.
    limit = 1 if e.split_step(case) is None else 2
    # Nothing stops the stages of the attempt that completed the job.
    completing = e.attempts(case)[-1]["attempt_id"] if e.terminal(case)[0] == "SUCCEEDED" else None
    rows_by_pid = defaultdict(list)
    for row in e.audit(case):
        rows_by_pid[(row["node"], row["pid"])].append(row)
    processes = e.stage_processes(case)
    for proc in processes:
        where = f"{case['id']}: stage {proc['stage']}"
        rows = rows_by_pid.get((proc["node"], proc["pid"]), [])
        if not rows:
            joined = any(g["pid"] == proc["pid"] for g in need(case, "groups"))
            require(not joined and proc.get("end_ns") is not None and proc["attempt_id"] != completing,
                    f"{where} pid {proc['pid']} joined a group or exited normally without audit")
            continue
        events = [row["event"] for row in rows]
        head = [event for event in events[:3] if event in HEADER]
        require(head == list(HEADER[:len(head)]) and events.count("process_start") <= 1
                and all(events.count(name) <= limit for name in HEADER[1:]), f"{where} audit header {events[:3]}")
        step_rows = [index for index, row in enumerate(rows) if row["event"] == "step_end"]
        if step_rows:
            require(len(head) == 3, f"{where} trained without the audit header")
        for index in step_rows:
            step = rows[index]["step"]
            ops = [row for row in rows if row["event"] in ("fwd_begin", "fwd_end", "bwd_begin", "bwd_end")
                   and row["step"] == step and row.get("generation") == rows[index].get("generation")]
            require(len(ops) == 4 * micro_batches,
                    f"{where} step {step} has {len(ops)} of {4 * micro_batches} op records")
            later = [row for row in rows[index + 1:] if row["event"] in ("fwd_begin", "process_end")]
            if not later:
                continue
            boundary = rows.index(later[0])
            between = [row["event"] for row in rows[index + 1:boundary] if row.get("step") == step]
            if step in evaluations:
                require("eval_end" in between, f"{where} no eval_end after step {step}")
            if step in checkpoints:
                require("checkpoint_ready" in between, f"{where} captured checkpoint {step} after mutating state")
                # staging may overlap later steps but must finish before the next capture or the exit
                ready = index + 1 + between_index(rows[index + 1:boundary], "checkpoint_ready", step)
                horizon = [i for i in range(ready + 1, len(rows))
                           if rows[i]["event"] in ("checkpoint_ready", "process_end")]
                if horizon:
                    staged = [row for row in rows[ready + 1:horizon[0] + 1]
                              if row["event"] == "checkpoint_staged" and row["step"] == step]
                    require(staged, f"{where} never staged checkpoint {step}")
        if proc["attempt_id"] == completing and any(rows[i]["step"] == steps - 1 for i in step_rows):
            require(events[-1] == "process_end" and rows[-1]["next_step"] == steps,
                    f"{where} finished without process_end({steps})")
    return len(processes)


def audit_completeness(e, seed):
    checked = sum(audit_streams(e, case) for case in e.cases(seed))
    return f"{checked} stage processes emitted complete audit streams"


def announced_attempts(e, case):
    return [event["attempt_id"] for event in e.final_events(case) if event["type"] == "attempt_started"]


def event_log(e, case):
    """The events are valid and gapless. They tell every attempt, every checkpoint and the one end of the job."""
    final = e.final_events(case)
    require(final, f"{case['id']}: empty event list")
    for event in final:
        e.schemas.check("events.schema.json", event, f"{case['id']} event")
    require([event["seq"] for event in final] == list(range(1, len(final) + 1)),
            f"{case['id']}: event sequence numbers are not 1..{len(final)}")
    require(all(event["job_id"] == case["job_id"] for event in final), f"{case['id']}: foreign events listed")
    if e.spec(case).get("recovery_mode") != "local_stage":
        require(all(event["type"] != "stage_replaced" for event in final),
                f"{case['id']}: local replacement reported outside local_stage mode")
    state, _ = e.terminal(case)
    announced, observed = announced_attempts(e, case), [row["attempt_id"] for row in e.attempts(case)]
    # A cancel request can come between the announcement of the next attempt and its first process.
    recovering = state == "CANCELLED" and any(event["type"] in ("worker_failed", "hang_detected") for event in final)
    expected = announced[:len(observed)] if recovering else announced
    require(observed == expected, f"{case['id']}: attempt_started events for {announced}, observed attempts {observed}")
    # A corrupt generation and its replacement share a path and a step.
    # Each announcement must survive in the durable log under its own attempt.
    published = {(need(c, "writer_attempt_id"), c["step"]): c["rename_ns"] for c in need(case, "commits")}
    announced = [event for event in final if event["type"] == "checkpoint_committed"]
    keys = [(event["attempt_id"], event["details"]["step"]) for event in announced]
    require(len(keys) == len(published) == len(case["commits"]) and set(keys) == published.keys(),
            f"{case['id']}: checkpoint_committed events {keys} differ from publications {list(published)}")
    observations = e.observed_events(case, "checkpoint_committed")
    require(len(observations) == len(announced), f"{case['id']}: checkpoint events did not survive in the final log")
    for key, event in zip(keys, announced):
        seen = [o["first_seen_ns"] for o in observations if o["event"] == event]
        require(event["details"]["manifest"] == f"manifests/{key[1]:08d}.json" and seen,
                f"{case['id']}: missing or incorrect checkpoint_committed for {key}")
        require(min(seen) >= published[key], f"{case['id']}: checkpoint {key} announced before publication")
        e.measure("commit_event_s", min(seen) - published[key])
    terminal = [event for event in final if event["type"] in TERMINAL_EVENTS]
    require(len(terminal) == 1 and TERMINAL_EVENTS[terminal[0]["type"]] == state,
            f"{case['id']}: terminal events {[event['type'] for event in terminal]} for state {state}")
    reported = e.observed_events(case, terminal[0]["type"])
    require(reported, f"{case['id']}: terminal event never observed by polling")
    ends = [proc.get("end_ns") for proc in e.stage_processes(case)]
    require(all(end is not None for end in ends), f"{case['id']}: stage processes outlived the job")
    require(reported[0]["first_seen_ns"] >= max(ends),
            f"{case['id']}: terminal event published before every stage process exited")


def events_contract(e, seed):
    for case in e.cases(seed):
        event_log(e, case)
    return "events are schema-valid, gapless, durable and ordered"


def scrapes(e, case):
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


def _timing_metrics(e, case, diagnostic):
    samples = scrapes(e, case)
    for name, kind in REQUIRED_FAMILIES.items():
        require(any(families.get(name, {}).get("type") == kind for _, families in samples),
                f"{case['id']}: metric family {name} ({kind}) never exposed")
    job = case["job_id"]
    attempt = e.attempts(case)[-1]["attempt_id"]
    ends = defaultdict(dict)
    for (owner, stage, step), row in e.step_ends(case).items():
        if owner == attempt:
            ends[stage][step] = row["at_ns"]
    begin, end = _running_window(e, case, diagnostic)
    diagnostic.update(successful_scrapes=len(samples), in_window=sum(begin <= at < end for at, _ in samples))
    durations = bubbles = possible_durations = possible_bubbles = 0
    for at_ns, families in samples:
        if not begin <= at_ns < end:
            continue
        # Decide whether the job was long enough from independent step
        # receipts. Missing or stale exported gauges cannot trigger a fallback.
        possible_durations += sum(ends[s].get(1, end) <= at_ns for s in range(4))
        possible_bubbles += all(ends[s].get(model.BUBBLE_WINDOW, end) <= at_ns for s in range(4))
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
    diagnostic.update(duration_comparisons=durations, bubble_comparisons=bubbles)
    return durations, bubbles, possible_durations, possible_bubbles


def metrics_contract(e, seed):
    case = e.case(f"perf-{seed}")
    sampling = e.diagnostic("S19-OBS-003", seed)
    durations, bubbles, possible_durations, possible_bubbles = _timing_metrics(e, case, sampling.setdefault("perf", {}))
    if (durations < 20 and possible_durations < 20) or (bubbles < 5 and possible_bubbles < 5):
        extra = _timing_metrics(e, e.case(f"pp-m6-{seed}"), sampling.setdefault("pipeline", {}))
        if possible_durations < 20:
            durations += extra[0]
        if possible_bubbles < 5:
            bubbles += extra[1]
    if durations < 20 or bubbles < 5:
        raise Missing(f"{case['id']}: too few comparable scrapes ({durations} durations, {bubbles} bubble)")
    memory = _memory_metric(e, e.case(f"long-{seed}"), sampling.setdefault("long", {}), supplement=True)
    if memory < 4:
        _memory_metric(e, e.case(f"pp-m6-{seed}"), sampling.setdefault("pipeline_memory", {}), minimum=4 - memory)
    _progress_metric(e, e.case(f"stop-{seed}"), sampling.setdefault("stop", {}))
    for kind, reason in (("kill", "worker_failed"), ("stop", "hang_detected"), ("partition", "hang_detected")):
        final_metrics(e, e.case(f"{kind}-{seed}"), reason)
    for fault_case in e.cases(seed):
        committed_gauge(e, fault_case)
    return f"{durations} duration and {bubbles} bubble comparisons within tolerance; memory, age, commits, restarts exact"


def final_metrics(e, case, reason):
    """State, attempt number and counters of a recovered job at its last scrape. All its restarts have one cause."""
    job, scrape = case["job_id"], scrapes(e, case)[-1][1]
    state, _ = e.terminal(case)
    for name in ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED"):
        value = promtext.value(scrape, "heron_job_state", job_id=job, state=name)
        require(value == 1 if name == state else value in (None, 0),
                f"{case['id']}: heron_job_state{{state={name}}} {value} after {state}")
    events = [event for event in e.final_events(case) if isinstance(event, dict)]
    types = Counter(event.get("type") for event in events)
    for name, expected in (("heron_attempt", types["attempt_started"]),
                           ("heron_checkpoint_commits_total", types["checkpoint_committed"])):
        value = promtext.value(scrape, name, job_id=job)
        require(value == expected, f"{case['id']}: {name} {value} != {expected}")
    hangs = [event.get("details", {}).get("reason") for event in events if event.get("type") == "hang_detected"]
    counters = [("heron_hang_detections_total", name, hangs.count(name)) for name in ("process_frozen", "link_stall")]
    restarts = types["attempt_started"] - 1 + types["stage_replaced"]
    counters += [("heron_restarts_total", name, restarts if name == reason else 0)
                 for name in ("worker_failed", "hang_detected")]
    for family, name, expected in counters:
        value = promtext.value(scrape, family, job_id=job, reason=name)
        require(value == expected or value is None and not expected,
                f"{case['id']}: {family}{{reason={name}}} {value} != {expected}")


def _memory_metric(e, case, diagnostic=None, *, supplement=False, minimum=4):
    compared = 0
    procs = {proc["stage"]: proc for proc in e.stage_processes(case)}
    diagnostic = {} if diagnostic is None else diagnostic
    begin, end = _running_window(e, case, diagnostic)
    running = [row["at_ns"] for row in need(case, "status_history") if row["status"] == 200
               and begin <= row["at_ns"] < end and row["body"]["state"] == "RUNNING"]
    diagnostic["running_observations"] = len(running)
    if not running:
        if supplement and procs and (end <= begin or all(
                p.get("end_ns") is not None and p["end_ns"] <= begin for p in procs.values())):
            diagnostic["memory_comparisons"] = 0
            return 0
        raise Missing(f"{case['id']}: no running attempt observed beyond the metrics stabilization window")
    samples = scrapes(e, case)
    diagnostic.update(successful_scrapes=len(samples), in_window=sum(running[0] <= at < end for at, _ in samples))
    eligible = 0
    for at_ns, families in samples:
        if not running[0] <= at_ns < end:
            continue
        for stage, proc in procs.items():
            peaks = [row for row in need(proc, "vmhwm_samples") if at_ns - 2 * NS <= need(row, "at_ns") <= at_ns]
            value = promtext.value(families, "heron_stage_memory_peak_bytes", job_id=case["job_id"], stage=stage)
            if proc["start_ns"] > at_ns or (proc.get("end_ns") or 1 << 62) < at_ns:
                continue
            eligible += 1
            if not peaks:
                continue
            require(value is not None, f"{case['id']}: heron_stage_memory_peak_bytes absent for stage {stage}")
            actual = max(row["bytes"] for row in peaks)
            require(abs(value - actual) <= 0.1 * actual,
                    f"{case['id']}: stage {stage} memory peak {value:.0f} B vs VmHWM {actual} B")
            compared += 1
    diagnostic["memory_comparisons"] = compared
    if compared < minimum and (not supplement or eligible >= minimum):
        raise Missing(f"{case['id']}: too few memory comparisons ({compared})")
    return compared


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
    for at_ns, families in scrapes(e, case):
        if not fault["at_ns"] <= at_ns <= until:
            continue
        age = promtext.value(families, "heron_stage_progress_age_seconds", job_id=case["job_id"], stage=fault["stage"])
        elapsed = (at_ns - fault["at_ns"]) / NS
        require(age is not None and age >= elapsed - AGE_TOLERANCE_S,
                f"{case['id']}: frozen stage progress age {age} s at {elapsed:.0f} s after the freeze")
        compared += 1
    if diagnostic is not None:
        diagnostic.update(freeze_window_s=(until - fault["at_ns"]) / NS, progress_comparisons=compared)
    if not compared:
        raise Missing(f"{case['id']}: no scrape during the freeze window")


def committed_gauge(e, case):
    """The gauge names a published step, does not go back and ends at the newest one."""
    commits = need(case, "commits")
    begin, end = _running_window(e, case)
    samples = scrapes(e, case)
    if samples[-1][0] < end:
        raise Missing(f"{case['id']}: no terminal checkpoint gauge observation")
    pending = sorted((c["rename_ns"], c["step"]) for c in commits)
    value = None
    previous = -1
    for at_ns, families in samples:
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


def _median_duration(e, case):
    e.require_terminal(case, "SUCCEEDED")
    compare_trajectory(e, case, require_complete=True)
    attempts = e.attempts(case)
    require(len(attempts) == 1, f"{case['id']}: throughput run needed {len(attempts)} attempts")
    durations = e.step_durations(case, attempts[0]["attempt_id"])
    window = [durations[step] for step in STEADY_STEPS if step in durations]
    require(len(window) == len(STEADY_STEPS), f"{case['id']}: only {len(window)} steady-state step durations")
    return median(window)


def throughput(e, seed):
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
    candidate = _median_duration(e, case)
    try:
        baseline = _median_duration(e, reference_case)
    except Failure as exc:
        raise Missing(f"invalid independently instrumented comparator: {exc}") from exc
    e.measure("step_median_s", candidate)
    return f"median step {candidate / NS:.3f} s, instrumented control {baseline / NS:.3f} s"


def bubble_ratio(e, seed):
    case = e.case(f"perf-{seed}")
    e.require_terminal(case, "SUCCEEDED")
    attempt = e.attempts(case)[0]["attempt_id"]
    measured = bubble(e, case, attempt, STEADY_STEPS[0], STEADY_STEPS[-1])
    require(measured is not None, f"{case['id']}: incomplete steady-state window")
    return f"observed bubble ratio {measured:.3f} (diagnostic)"
