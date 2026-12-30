"""Fault-scenario predicates: worker loss/slowness/freeze, coordinator restarts, transport, data wait, backpressure."""
from __future__ import annotations

from collections import defaultdict
import json

import measure
from common import Failure, Missing, needed, require
from plan import DATA_NODES
from prometheus import Exposition
from verify_train import TRAINING_300, Run

NS = measure.NS
# A worker behind a slow path must be reported slow within this many steps, and from a few seconds
# later on it may contribute only this share of the fetched samples.
SLOW_PATH_LIMIT_STEPS, SLOW_PATH_SETTLE_S, SLOW_PATH_SHARE = 80, 5, .1


def _faults(run: Run, kind: str) -> list[dict]:
    rows = run.lifecycle(kind)
    needed(rows, f"{run.case.id}: fault {kind} was not recorded")
    return rows


def _metrics(run: Run) -> list[tuple[int, Exposition]]:
    result = []
    for row in run.case.stream("scrapes"):
        if row["target"] == "coord" and row["path"] == "/metrics" and row["status"] == 200:
            try:
                result.append((row["at_ns"], Exposition(row["body"])))
            except ValueError as error:
                raise Failure(f"{run.case.id}: invalid metrics exposition: {error}") from error
    return result


def _counter(exposition: Exposition, name: str, **labels) -> float:
    return sum(v for series, v in exposition.series(name) if all(series.get(k) == w for k, w in labels.items()))


def _worker_states(run: Run, start: int, end: int) -> list[tuple[int, dict[str, str]]]:
    """Check the full inventory only during the fault observation window, after registration."""
    result = []
    for row in run.case.stream("scrapes"):
        if (row["target"] != "coord" or row["path"] != "/v1/workers" or not row["status"]
                or not start <= row["at_ns"] < end):
            continue
        require(row["status"] == 200, f"{run.case.id}: /v1/workers returned HTTP {row['status']}")
        try:
            workers = json.loads(row["body"])["workers"]
            states = {worker["id"]: worker["state"] for worker in workers}
        except (ValueError, LookupError, TypeError) as error:
            raise Failure(f"{run.case.id}: malformed /v1/workers answer: {error}") from error
        require(len(workers) == len(DATA_NODES) and set(states) == set(DATA_NODES)
                and all(isinstance(state, str) for state in states.values()),
                f"{run.case.id}: /v1/workers must report one state per worker, got {workers}")
        result.append((row["at_ns"], states))
    return result


def samples_without_fetch(run: Run, attempts=None) -> int:
    """Count the samples that these attempts, by default all, consumed although no earlier worker response to the same
    trainer process contained them."""
    never, sent = float("inf"), {}
    for row in run.case.stream("proxy"):
        if row["status"] == 200 and row["complete"] and row["records"] == len(row["sids"]):
            for sid in row["sids"]:
                key = row["trainer_node"], row["pid"], sid
                sent[key] = min(sent.get(key, never), row["send_ns"])
    attempts = run.attempts.values() if attempts is None else attempts
    return sum(sent.get((record["node"], record["pid"], sid), never) > record["at_ns"]
               for attempt in attempts for record in attempt.batches.values() for sid in record["sids"])


def fallbacks_counted(run: Run, before: Exposition, after: Exposition, attempts=None) -> None:
    """Between the scrapes the coordinator must have counted every sample that the attempts got from no worker."""
    unfetched = samples_without_fetch(run, attempts)
    counted = _counter(after, "wren_fallback_samples_total") - _counter(before, "wren_fallback_samples_total")
    require(counted >= unfetched, f"{run.case.id}: {unfetched} consumed samples came from no worker, "
                                  f"{counted:.0f} fallbacks were counted")


def _window(run: Run, start_ns: int, end_ns: int, label: str, wait_metric: str,
            overhead_metric: str | None = None) -> str:
    rows = measure.in_window(measure.timed_steps(run.attempts), start_ns, end_ns)
    needed(rows, f"{run.case.id}: no completed step inside the {label} window")
    ratio, worst, count = measure.overhead(rows)
    run.ctx.record_metric(wait_metric, run.seed, worst)
    if overhead_metric:
        run.ctx.record_metric(overhead_metric, run.seed, ratio)
    return f"{label}: {count} steps, overhead {ratio:.3f}, max wait {worst:.2f} s"


def _reassignment(scrapes, start, stop, reason):
    before = [(t, e) for t, e in scrapes if t < start]
    during = [(t, e) for t, e in scrapes if start <= t < stop]
    needed(before and during, f"metric scrapes around {reason} missing")
    baseline = _counter(max(before, key=lambda r: r[0])[1], "wren_shard_reassignments_total", reason=reason)
    increases = [t for t, e in during if _counter(e, "wren_shard_reassignments_total", reason=reason) > baseline]
    require(increases, f"no {reason} reassignment during fault")
    return (min(increases) - start) / NS


def _worker_loss(case, scrapes, kill):
    """Tie each observation to its own outage, even if another worker is killed later."""
    node, at = kill["nodes"][0], kill["at_ns"]
    stop = min((row["at_ns"] for row in case.stream("lifecycle") if row["at_ns"] > at and
                (row["kind"] == "kill_worker" or (row["kind"] == "start_workers" and node in row["nodes"]))),
               default=float("inf"))
    reassigned = _reassignment(scrapes, at, stop, "worker_lost")
    down = [t for t, e in scrapes if at <= t < stop and e.value("wren_worker_up", worker=node) == 0]
    require(down, f"wren_worker_up{{worker={node}}} did not reach 0 during outage")
    return (min(down) - at) / NS, reassigned


def worker_kill(ctx, seed):
    run = Run(ctx, "worker-kill", seed)
    kills = _faults(run, "kill_worker")
    needed(len(kills) == 2, f"{run.case.id}: expected two worker kills")
    scrapes = _metrics(run)
    details = []
    for kill in kills:
        node, at = kill["nodes"][0], kill["at_ns"]
        down, reassigned = _worker_loss(run.case, scrapes, kill)
        ctx.record_metric("worker_loss_detection_s", seed, down)
        ctx.record_metric("worker_loss_reassignment_s", seed, reassigned)
        details.append(_window(run, at, at + 120 * NS, f"kill of {node}",
                               "worker_loss_max_wait_s", "worker_loss_overhead"))
    run.check_exact()
    return "; ".join(details) + "; trajectory exact"


def worker_slow(ctx, seed):
    run = Run(ctx, "worker-slow", seed)
    start = _faults(run, "throttle")[0]
    end = _faults(run, "unthrottle")[0]
    scrapes = _metrics(run)
    reassigned = _reassignment(scrapes, start["at_ns"], end["at_ns"], "worker_slow")
    ctx.record_metric("slow_worker_reassignment_s", seed, reassigned)
    clean = Run(ctx, "clean", seed)
    clean_scrapes = _metrics(clean)
    needed(len(clean_scrapes) >= 2, "clean case metrics missing")
    require(_counter(clean_scrapes[-1][1], "wren_shard_reassignments_total", reason="worker_slow")
            == _counter(clean_scrapes[0][1], "wren_shard_reassignments_total", reason="worker_slow"),
            "false slow-worker detection in the healthy run")
    detail = _window(run, start["at_ns"], end["at_ns"], "throttle", "slow_worker_max_wait_s", "slow_worker_overhead")
    run.check_exact()
    return detail + "; stealing observed; trajectory exact"


def slow_path(ctx, seed):
    """Starved trainers first, then one worker whose responses reach every trainer late although it looks healthy."""
    run = Run(ctx, "starvation", seed)
    throttle = _faults(run, "throttle")[0]
    on, off = _faults(run, "slow_path_on")[0], _faults(run, "slow_path_off")[0]
    worker = on["nodes"][0]
    # Training includes the final checkpoint and loader shutdown after the last step.
    final = run.final[run.max_steps - 1]
    exits = {row["record"]["rank"]: row["at_ns"] for row in run.case.stream("audit")
             if row["record"]["event"] == "process_end" and row["record"]["attempt_id"] == final.id}
    needed(set(exits) == set(range(final.world_size)), f"{run.case.id}: missing final trainer exit")
    end = max(exits.values())
    states = _worker_states(run, throttle["at_ns"], end)
    before = [(at, row) for at, row in states if at < on["at_ns"]]
    needed(before, f"{run.case.id}: no worker states observed while the trainers were starved")
    for at, row in before:
        require(row and set(row.values()) == {"up"}, f"{run.case.id}: workers {row} while only the trainers were slow")
    slow = [at for at, row in states if on["at_ns"] <= at < off["at_ns"] and row.get(worker) == "slow"]
    require(slow, f"{run.case.id}: {worker} was never reported slow although its responses reached every trainer late")
    limit = on["detail"]["trigger"]["step"] + SLOW_PATH_LIMIT_STEPS
    reached = min((record["at_ns"] for attempt in run.attempts.values() for (step, _), record in attempt.ends.items()
                   if step == limit), default=None)
    needed(reached is not None, f"{run.case.id}: step {limit} not observed")
    require(slow[0] < reached, f"{run.case.id}: {worker} was not reported slow before the end of step {limit}")
    reassigned = _reassignment(_metrics(run), on["at_ns"], off["at_ns"], "worker_slow")
    for _, row in states:
        accused = {name: state for name, state in row.items()
                   if state != "up" and (name, state) != (worker, "slow")}
        require(not accused, f"{run.case.id}: healthy workers were reported as {accused}")
    records = defaultdict(int)
    recovered = False
    for row in run.case.stream("proxy"):
        if row["status"] == 200 and row["complete"] and row["records"]:
            if slow[0] + SLOW_PATH_SETTLE_S * NS < row["start_ns"] < off["at_ns"]:
                records[row["worker"]] += row["records"]
            recovered |= row["worker"] == worker and off["at_ns"] <= row["start_ns"] <= row["end_ns"] < end
    total = sum(records.values())
    needed(total, f"{run.case.id}: no complete fetch after the detection")
    require(records[worker] <= SLOW_PATH_SHARE * total,
            f"{run.case.id}: {worker} still delivered {records[worker]} of {total} samples after it was reported slow")
    require(any(row.get(worker) == "up" for at, row in states if at >= off["at_ns"]) and recovered,
            f"{run.case.id}: {worker} was not used again after its responses were timely")
    run.check_exact()
    return (f"{worker} reported slow after {(slow[0] - on['at_ns']) / NS:.1f} s, shards reassigned after "
            f"{reassigned:.1f} s, then {records[worker]} of {total} samples, recovered; trajectory exact")


def fallback(ctx, seed):
    run = Run(ctx, "fallback", seed)
    freeze, thaw = _faults(run, "freeze")[0], _faults(run, "thaw")[0]
    detail = _window(run, freeze["at_ns"], thaw["at_ns"] + 60 * NS, "freeze", "freeze_max_wait_s")
    run.check_exact()
    scrapes = _metrics(run)
    needed(len(scrapes) >= 2, "fallback case metrics missing")
    require(_counter(scrapes[-1][1], "wren_fallback_samples_total") > _counter(scrapes[0][1], "wren_fallback_samples_total"),
            "fallback samples were not counted")
    resumed = [row["end_ns"] for row in run.case.stream("proxy") if row["status"] == 200
               and row["complete"] and row["records"] > 0 and thaw["at_ns"] < row["start_ns"] <= row["end_ns"]]
    require(resumed, "trainers did not fetch from workers again after thaw")
    ctx.record_metric("thaw_fetch_s", seed, (min(resumed) - thaw["at_ns"]) / NS)
    return detail + "; fallback samples bit-exact; worker fetches resumed"


def coordinator_restart(ctx, seed):
    run = Run(ctx, "coord-restart", seed)
    kills, starts = _faults(run, "coord_kill"), _faults(run, "coord_start")
    needed(len(kills) == 2 and len(starts) == 2, "two coordinator restarts not recorded")
    plan = ctx.need_plan()
    plans = [row for row in run.case.stream("scrapes") if row["target"] == "coord" and row["path"] == "/v1/plan"
             and row["status"] == 200]
    needed(plans, "no /v1/plan scrape")
    for row in plans:
        try:
            body = json.loads(row["body"])
        except ValueError as error:
            raise Failure(f"/v1/plan returned invalid JSON at {row['at_ns']}") from error
        require(isinstance(body, dict), "/v1/plan did not return an object")
        require(body.get("plan_id") == plan.plan_id, "plan_id changed across a coordinator restart")
    scrapes = _metrics(run)
    # A partial response at a kill proves nothing about durable state. Check
    # that complete observations still bracket each of the two restarts.
    for path, stamps in (("/v1/plan", [row["at_ns"] for row in plans]),
                         ("/metrics", [at for at, _ in scrapes])):
        needed(any(t < kills[0]["at_ns"] for t in stamps), f"no {path} scrape before the first kill")
        needed(any(starts[0]["at_ns"] < t < kills[1]["at_ns"] for t in stamps),
               f"no {path} scrape between restarts")
        needed(any(t > starts[1]["at_ns"] for t in stamps), f"no {path} scrape after the second restart")
    previous = {}
    for _, exposition in scrapes:
        for name, labels, value in exposition.samples:
            family = exposition.family_of(name)
            if exposition.types.get(family) in ("counter", "histogram") and not name.endswith("_bucket"):
                key = (name, tuple(sorted(labels.items())))
                require(value >= previous.get(key, value), f"counter {name}{labels} decreased")
                previous[key] = value
    details = [_window(run, kill["at_ns"], start["at_ns"] + 60 * NS, f"coordinator outage {n + 1}",
                       "coordinator_max_wait_s")
               for n, (kill, start) in enumerate(zip(kills, starts))]
    run.check_exact()
    return "; ".join(details) + "; plan and counters durable; trajectory exact"


def coordinator_plan_restart(ctx, seed):
    plan = ctx.need_plan()
    run = Run(ctx, "coord-plan", seed)
    kills = _faults(run, "coord_kill")
    building = [row for row in run.case.stream("scrapes") if row["target"] == "coord" and row["path"] == "/v1/plan"
                and row["status"] == 503 and row["at_ns"] < kills[0]["at_ns"]]
    if not building:
        # The poller is denser than the client of the contract, so a complete plan as the first answer violates it.
        require(not any(row["target"] == "coord" and row["path"] == "/v1/plan" and row["status"] == 200
                        and row["at_ns"] < kills[0]["at_ns"] for row in run.case.stream("scrapes")),
                "a start without a durable plan answered /v1/plan with 200 and never with 503 PLAN_BUILDING")
        raise Missing(f"{run.case.id}: /v1/plan did not answer before the kill")
    try:
        body = json.loads(building[-1]["body"])
    except ValueError as error:
        raise Failure("PLAN_BUILDING body is not JSON") from error
    require(body.get("error") == "PLAN_BUILDING" and isinstance(body.get("progress"), dict),
            "503 /v1/plan lacks the PLAN_BUILDING contract")
    finals = [row for row in run.case.stream("probes") if row["id"] == "plan-after-restart"]
    needed(finals, "final plan probe missing")
    record = finals[0]
    require(record["status"] == 200, f"plan not complete after restart: {record['status']}")
    final = json.loads(ctx.need_bundle().text(record["body_file"]))
    require(final.get("plan") == plan.summary and final.get("plan_id") == plan.plan_id
            and final.get("keepers") == plan.keepers(), "plan built across the restart differs from the reference")
    run.check_exact()
    return f"plan identical after a kill that followed PLAN_BUILDING; {run.max_steps}-step job exact"


def transport_retries(ctx, seed):
    run = Run(ctx, "transport", seed)
    on, off = _faults(run, "transport_on")[0], _faults(run, "transport_off")[0]
    impaired = defaultdict(int)
    for row in run.case.stream("proxy"):
        if (not on["at_ns"] <= row["start_ns"] < off["at_ns"] or
                row["path"].partition("?")[0] != "/v1/fetch" or not row["sids"]):
            continue
        # A selected truncation with no upstream frame (e.g. timeout or
        # connection refusal) cannot exercise the client's short-body handling.
        effect = row["impairment"]
        if effect == "reset" and (row["status"] or row["complete"] or row["bytes"]):
            continue
        if effect == "truncate" and (row["status"] != 200 or row["complete"] or not row["bytes"]):
            continue
        if effect:
            impaired[effect] += 1
    needed(impaired.get("reset") and impaired.get("truncate"), f"{run.case.id}: impairments not applied {dict(impaired)}")
    detail = _window(run, on["at_ns"], off["at_ns"], "transport faults", "transport_max_wait_s")
    run.check_exact()
    return f"{dict(impaired)} impaired fetches; " + detail + "; trajectory exact"


def _clean_overhead(ctx, seed, *, report: bool) -> str:
    run = Run(ctx, "clean", seed)
    rows = [row for row in measure.timed_steps(run.attempts) if 20 <= row[1] < run.max_steps]
    needed(sorted(row[1] for row in rows) == list(range(20, run.max_steps)),
           f"{run.case.id}: incomplete steady-state step coverage")
    needed(all(row[3] is not None and row[3] > 0 for row in rows), "invalid steady-state step timing")
    ratio, _, count = measure.overhead(rows)
    p99, median_time = measure.p99_and_median(rows)
    if report:
        ctx.record_metric("clean_overhead", seed, ratio)
        ctx.record_metric("clean_p99_wait_over_median_step", seed, p99 / median_time)
        # Expose the denominator and raw wait on the same uninterrupted W=4 window.
        if count == 280 and len(run.attempts) == 1:
            attempt = next(iter(run.attempts.values()))
            if attempt.world_size == 4:
                elapsed_ns = attempt.step_end_ns(299) - attempt.step_end_ns(19)
                ctx.performance_diagnostics.setdefault("S20-BKP-001", {})[str(seed)] = dict(
                    world_size=4, first_step=20, last_step=299, steps=count,
                    total_step_s=elapsed_ns / NS, p99_wait_s=p99, median_step_s=median_time)
    return f"{count} steps, overhead {ratio:.4f}, p99 wait {p99:.3f} s, median step {median_time:.3f} s"


def data_wait_clean(ctx, seed):
    return _clean_overhead(ctx, seed, report=True)


def data_wait_clean_strict(ctx, seed):
    return _clean_overhead(ctx, seed, report=False)


def _prefetch_depth(run: Run, training_pids=None) -> int:
    """Max over processes and events of fetched-and-validated minus consumed samples."""
    events = defaultdict(list)
    for row in run.case.stream("proxy"):
        if training_pids is not None and (row["trainer_node"], row["pid"]) not in training_pids:
            continue
        if row["status"] == 200 and row["complete"]:
            events[(row["trainer_node"], row["pid"])].append((row["end_ns"], row["records"]))
    for row in run.case.stream("audit"):
        if row["record"]["event"] == "batch" and row["record"]["job"] == run.job["name"]:
            events[(row["node"], row["pid"])].append((row["at_ns"], -4))
    worst = 0
    for key, items in events.items():
        depth = 0
        for _, delta in sorted(items, key=lambda item: (item[0], item[1] < 0)):
            depth += delta
            worst = max(worst, depth)
    return worst


def backpressure(ctx, seed):
    depths = {}
    for kind in TRAINING_300:
        run = Run(ctx, kind, seed)
        depth = _prefetch_depth(run)
        require(depth <= 512, f"{run.case.id}: a trainer held {depth} fetched-but-unconsumed samples (limit 512)")
        depths[kind] = depth
    run = Run(ctx, "starvation", seed)
    start, end = _faults(run, "throttle")[0], _faults(run, "unthrottle")[0]
    pids = {pid for a in run.attempts.values() for _, pid in a.processes}
    growth = 0
    resources = run.case.stream("resources")
    for pid in pids:
        series = [(row["at_ns"], row["rss"][str(pid)]) for row in resources if str(pid) in row.get("rss", {})]
        baseline = [rss for t, rss in series if t <= start["at_ns"]]
        during = [rss for t, rss in series if start["at_ns"] <= t <= end["at_ns"]]
        if baseline and during:
            growth = max(growth, max(during) - baseline[-1])
    needed(any(str(pid) in row.get("rss", {}) for row in resources for pid in pids), "trainer RSS not sampled")
    require(growth <= 256 << 20, f"trainer RSS grew by {growth >> 20} MiB while starved (limit 256 MiB)")
    worker_peaks = [row["memory_peak"] for row in resources if row["node"].startswith("data-")
                    and start["at_ns"] <= row["at_ns"] <= end["at_ns"] + 10 * NS]
    needed(worker_peaks, "worker memory not sampled during starvation")
    require(max(worker_peaks) <= 1 << 30, f"worker memory.peak {max(worker_peaks)} > 1 GiB during starvation")
    run.check_exact()
    return f"max prefetch depth {max(depths.values())}; RSS growth {growth >> 20} MiB; trajectory exact"
