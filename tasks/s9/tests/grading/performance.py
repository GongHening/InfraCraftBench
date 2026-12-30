"""Collect evaluator timings. Functional outcomes do not depend on these values."""
import math
import statistics

from evidence import NODES, PLANS

# The evaluator samples most states a few times per second. Below this duration the moment of a sample and the
# scheduling of the host decide the value, not the system, so both sides of a comparison report this duration.
RESOLUTION_S = 2.0


def reported(values):
    return max(statistics.median(values), RESOLUTION_S)


def collect(rows, seeds, declarations):
    """Export the median only for complete, correctly identified sample sets."""
    result = {}
    for name, spec in declarations.items():
        cid = spec["check"]
        row = rows.get(cid, {})
        if row.get("gate") is not True or row.get("status") != "PASS":
            continue
        if cid == "S9-ROL-001":
            plan = next((p for p in PLANS if name == "rollout_" + p.replace("-", "_") + "_s"), None)
            trials = row["detail"]["trials"]
            samples = [trials.get(f"{plan}:{s}", {}) for s in seeds]
            field = "elapsed_s"
        else:
            samples = row.get("seeds", [])
            if [r.get("seed") for r in samples] != list(seeds):
                continue
            field = name
        values = [r["detail"].get(field) for r in samples
                  if r.get("status") == "PASS" and isinstance(r.get("detail"), dict)]
        if len(values) == len(seeds) and values and all(
                type(v) in (float, int) and math.isfinite(v) and v >= 0 for v in values):
            result[name] = reported(values)
    return result


def _time(value):
    return type(value) in (float, int) and math.isfinite(value) and value >= 0


def _durations(intervals):
    """Preserve node identities. Never use a partial set or invent a missing timestamp."""
    if not isinstance(intervals, dict):
        return {}
    times = {}
    for node, pair in intervals.items():
        if not isinstance(pair, (tuple, list)) or len(pair) != 2:
            return {}
        start, end = pair
        if not _time(start) or not _time(end) or end < start:
            return {}
        times[node] = end - start
    return times


def diagnostics(rows, seeds, captures):
    """Use only passed local probes and the same authenticated captures used for grading."""
    result = {}
    local = rows.get("S9-LDR-001", {})
    if local.get("status") == "PASS":
        for sample in local.get("seeds", []):
            detail = sample.get("detail")
            if sample.get("seed") not in seeds or sample.get("status") != "PASS" or not isinstance(detail, dict):
                continue
            times = _durations(detail.get("open_intervals", {}))
            if times and len(times) == detail.get("nodes"):
                result.setdefault("S9-LDR-001", {})[str(sample["seed"])] = {
                    "open_s": times, "release_bytes": detail.get("release_bytes")}
    for (plan, seed), (state, value) in captures.items():
        if state != "PASS" or plan not in PLANS or seed not in seeds:
            continue
        release, run = value
        key = f"{plan}:{seed}"
        if rows.get("S9-LDR-003", {}).get("status") == "PASS":
            loads = {(r["phase"], r["node"]): r for r in run["engine_loads"] if r["phase"] in ("final", "reread")}
            work = {"release_bytes": release["total_bytes"]}
            for field, phase, end in (("open_s", "final", "t_open"), ("load_s", "final", "done"),
                                      ("held_reread_s", "reread", "done")):
                probes = {node: loads.get((phase, node), {}) for node in NODES}
                times = _durations({n: (r.get("t"), r.get(end)) for n, r in probes.items()})
                if times:
                    work[field] = times
            if len(work) > 1:
                result.setdefault("S9-LDR-003", {})[key] = work
        if rows.get("S9-ROL-001", {}).get("status") == "PASS":
            rollout = run["rollout"]
            posted, ack = rollout.get("t_post"), rollout.get("t_ack")
            if rollout.get("status") == 201 and _time(posted) and _time(ack) and posted <= ack:
                elapsed = rows["S9-ROL-001"]["detail"]["trials"][key]["detail"]["elapsed_s"]
                report = {"accept_s": ack - posted}
                if _time(elapsed):
                    report["post_to_active_s"] = report["accept_s"] + elapsed
                result.setdefault("S9-ROL-001", {})[key] = report
    return result


def _published_at_readiness(detail):
    """Independently verify every observed restart had an exact r2 by the ready poll."""
    if not isinstance(detail, dict) or "resume_request_s" in detail:
        return False
    proof = detail.get("resume_evidence")
    if not isinstance(proof, dict) or proof.get("verified") is not True or not _time(proof.get("first_t")):
        return False
    restarts, kills = proof.get("restarts"), detail.get("kills")
    if not isinstance(restarts, list) or not restarts or type(kills) is not int or len(restarts) != kills:
        return False
    previous, readiness = 0, []
    for event in restarts:
        if not isinstance(event, dict) or event.get("listener_down") is not True:
            return False
        kill, launch, ready = (event.get(k) for k in ("t_kill", "t_launch", "t_ready"))
        if not all(map(_time, (kill, launch, ready))) or not previous <= kill <= launch <= ready:
            return False
        if proof["first_t"] > ready:
            return False
        readiness.append(ready - launch)
        previous = ready
    gone = proof.get("gone_t")
    return ((gone is None or (_time(gone) and gone > previous))
            and _time(detail.get("restart_ready_s")) and detail["restart_ready_s"] == max(readiness))


def exemptions(rows, result, mode):
    """A missing sample alone never exempts either side of a comparison."""
    if (mode != "reference" or result.get("status") != "PASS" or result.get("complete") is not True
            or result.get("score_valid") is not True):
        return {}
    metrics, seeds = result.get("performance_metrics", {}), result.get("seeds", [])
    row = rows.get("S9-RES-001", {})
    if (not seeds or len(set(seeds)) != len(seeds) or row.get("gate") is not True or row.get("status") != "PASS"
            or "resume_request_s" in metrics or not _time(metrics.get("restart_ready_s"))):
        return {}
    samples = row.get("seeds", [])
    if not isinstance(samples, list) or len(samples) != len(seeds):
        return {}
    for seed, sample in zip(seeds, samples):
        if (not isinstance(sample, dict) or sample.get("seed") != seed or sample.get("status") != "PASS"
                or not _published_at_readiness(sample.get("detail"))):
            return {}
    if reported([s["detail"]["restart_ready_s"] for s in samples]) != metrics["restart_ready_s"]:
        return {}
    return {"resume_request_s": "Verified r2 was already published at every restart readiness probe."}
