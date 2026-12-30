"""Trusted F2 request alignment and dimensionless single-host latency measurements."""
import hashlib
import json
import math
import re

from native_grader.context import InfraError


def _release(response):
    release = response.headers.get("x-idd-served-model-version", response.body["model"])
    return release + "-v1" if release in ("sim-1b", "sim-3b", "sim-7b") else release


def workload_digest(ctx, responses, *, plan=None):
    """Hash the complete validated schedule including warm-up, never client completion order.

    Pass requests in plan order to preserve order within equal-time groups. The
    origin is arbitrary. Each offset, input, model and actual oracle length matters.
    """
    rows = sorted(responses, key=lambda r: r.scheduled_ns)
    if not rows or rows[0].scheduled_ns <= 0:
        raise InfraError("missing scheduled workload")
    digest = hashlib.sha256()

    def add(record):
        data = json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)
        digest.update(data.encode("ascii") + b"\n")

    add(["f2-workload-v1", ctx.test["id"], ctx.seed, plan, len(rows)])
    origin = rows[0].scheduled_ns
    for response in rows:
        expected = response.expected
        add([response.scheduled_ns - origin, response.tenant, response.body, _release(response),
             expected["prompt_tokens"], expected["completion_tokens"], expected["finish_reason"]])
    return digest.hexdigest()


def normalized_samples(ctx, responses, add_ms):
    """Return (TTFT / budget, TPOT / budget or None) for each measured request.

    The caller has already verified status, contents, token provenance and
    request completeness. Start the clock at the scheduled instant, even
    when all workers were busy and the client had to queue the request.
    """
    samples = []
    for response in responses:
        m = response.expected["prompt_tokens"]
        n = response.expected["completion_tokens"]
        release = _release(response)
        c = ctx.params["device"]["latency_ns"]
        for model in ctx.params.get("platform", {}).get("base_models", []):
            if release.startswith(model["family"]):
                c = model["latency_ns"]
        fixed = c["c0"] + (c.get("c5", 0) if ":" in release else 0)
        prefill = fixed + c["c1"] * m + c["c2"] * m * (m + 1) / 2
        decode = fixed + c["c3"] + c["c4"] * (m + n / 2)
        if response.body.get("stream"):
            times = response.event_ns[1:1 + n]
        else:
            first = {}
            for token in sorted(ctx.tokens(response.tag), key=lambda t: t["produced_ns"]):
                first.setdefault(token["position"], token["produced_ns"])
            times = [first[pos] for pos in sorted(first)]
        start = response.scheduled_ns
        if (not 0 < start or n < 1 or len(times) != n or times[0] < start or
                any(b < a for a, b in zip(times, times[1:]))):
            raise InfraError("missing or inconsistent SLO token timing")
        ttft = (times[0] - start) / (ctx.cal["ttft_mult"] * prefill + add_ms * 1e6)
        tpot = None
        if n >= ctx.cal.get("tpot_min_tokens", 16):
            elapsed = (times[-1] - times[0]) / (n - 1)
            tpot = elapsed / (ctx.cal["tpot_mult"] * decode + ctx.cal["tpot_add_ms"] * 1e6)
        if not math.isfinite(ttft) or (tpot is not None and not math.isfinite(tpot)):
            raise InfraError("non-finite SLO measurement")
        samples.append((ttft, tpot))
    return samples


def record_latency(ctx, measured, add_ms, *, scheduled, plan):
    """D2 has one joint allowance. D3 and D4 require both maxima on a zero-miss window."""
    samples = normalized_samples(ctx, measured, add_ms)
    allowed = [row["max_misses"] for row in ctx.cal["slo_decision"] if len(samples) >= row["min_requests"]]
    if not allowed:
        raise InfraError(f"SLO window has {len(samples)} requests, below the decision table")
    k = max(allowed)
    joint = [max(a, b) if b is not None else a for a, b in samples]
    misses = sum(value > 1 for value in joint)
    tpots = [b for _, b in samples if b is not None]
    if ctx.depth == 2:
        metrics = {"slo_001_joint_critical": sorted(joint, reverse=True)[k]}
    else:
        if (ctx.depth == 3 and len(samples) != 459) or k or not tpots:
            raise InfraError("invalid SLO sample count, allowance or empty TPOT set")
        prefix = ctx.test["id"].split("-", 2)[2].lower().replace("-", "_")
        metrics = {prefix + "_ttft_max": max(a for a, _ in samples), prefix + "_tpot_max": max(tpots)}
    ctx.note("slo", {"requests": len(samples), "tpot_requests": len(tpots), "misses": misses,
                     "allowed": k, "absolute_pass": misses <= k})
    ctx.note("performance_metrics", metrics)
    ctx.note("performance_workload", workload_digest(ctx, scheduled, plan=plan))


def result_fields(checks, policy):
    """Export each official single-run measurement only after every hard assertion passed."""
    metrics, workloads = {}, {}
    for check in checks:
        identity = check["id"]
        fields = {name for name, rule in policy.items() if rule["check"] == identity}
        if not fields or check["status"] != "PASS":
            continue
        notes = check["detail"].get("notes")
        if not isinstance(notes, list) or len(notes) != 1 or not isinstance(notes[0], dict):
            continue
        sample = notes[0].get("performance_metrics")
        workload = notes[0].get("performance_workload")
        if (not isinstance(sample, dict) or set(sample) != fields or not isinstance(workload, str)
                or not re.fullmatch("[0-9a-f]{64}", workload)
                or any(type(x) not in (int, float) or x < 0 or not math.isfinite(x) for x in sample.values())):
            continue
        metrics.update(sample)
        workloads[identity] = workload
    return {"performance_metrics": metrics, "performance_workloads": workloads}
