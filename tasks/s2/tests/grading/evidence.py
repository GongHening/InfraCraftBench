"""Authentication and structural completeness for s2-raw-evidence-v1.

Only evaluator-signed *observations* enter this module. No result/status supplied
by the participant or driver is interpreted as a gate decision.
"""
import base64
import hashlib
import hmac
import importlib.util
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SEEDS = (82021,)
PLAN_DOCUMENT = json.loads((ROOT / "oracle/plans.json").read_text())
PLANS = tuple(row["id"] for row in PLAN_DOCUMENT["mandatory"])
spec = importlib.util.spec_from_file_location("s2_frozen_workload", ROOT / "oracle/generate.py")
WORKLOAD = importlib.util.module_from_spec(spec)
spec.loader.exec_module(WORKLOAD)


class Missing(Exception):
    """Evidence cannot establish the predicate, rather than a false predicate."""


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def oracle_digest():
    digest = hashlib.sha256()
    for file in sorted((ROOT / "oracle").rglob("*")):
        if file.is_file() and "__pycache__" not in file.parts:
            digest.update(file.relative_to(ROOT).as_posix().encode()+b"\0"+hashlib.sha256(file.read_bytes()).digest())
    return digest.hexdigest()


def finite(value):
    if isinstance(value, float) and not math.isfinite(value):
        raise Missing("nonfinite number")
    if isinstance(value, dict):
        for item in value.values():
            finite(item)
    elif isinstance(value, list):
        for item in value:
            finite(item)


def require(condition, message):
    if not condition:
        raise Missing(message)


def load(path, key_path, source_hash):
    """The runs of a signed capture, and why the platform could not be deployed, if so."""
    if path is None or key_path is None:
        raise Missing("signed topology evidence and evaluator-only key required")
    envelope = json.loads(path.read_text())
    payload = envelope["payload"]
    key = key_path.read_bytes()
    require(len(key) >= 32, "evidence key shorter than 32 bytes")
    signature = hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()
    require(hmac.compare_digest(signature, envelope.get("hmac_sha256", "")), "invalid evidence signature")
    finite(payload)
    require(payload["schema"] == "s2-raw-evidence-v1", "unsupported evidence version")
    require(payload["source_sha256"] == source_hash, "evidence is for another submission")
    require(payload["oracle_sha256"] == oracle_digest(), "evidence uses another evaluator fixture set")
    require(payload["collector"] == "s2-topology-driver-v1", "unsupported collector")
    require(payload["oracle_version"] == "simaccel-core/v0+simtok/v0", "unsupported salted oracle")
    import jsonschema
    try:
        jsonschema.validate(envelope, json.loads((ROOT / "evidence.schema.json").read_text()))
    except jsonschema.ValidationError as error:
        raise Missing("raw-evidence schema: " + error.message) from error
    runs = {}
    for run in payload["runs"]:
        key = run["plan"], run["seed"]
        require(key not in runs, "duplicate plan/seed")
        runs[key] = run
    return runs, payload.get("deployment_failure")


def validate_slowdown(run, devices):
    slows = [f for f in run["faults"] if f["kind"] == "SLOW" and f["started_ms"] == 120000 and f["ended_ms"] == 240000]
    require(len(slows) == 1 and slows[0]["factor"] == 4 and slows[0]["target"] in devices, "required slow fault absent")
    target = slows[0]["target"]
    require(target == "n" + str(1 + run["seed"] % 5), "slow fault targeted a different seeded device")
    samples = run["fault_samples"]
    for expected in range(115000, 245001, 5000):
        found = [s for s in samples if s["device"] == target and abs(s["at_ms"]-expected) <= 100]
        require(len(found) == 1, "fault state coverage gap")
        want = 4 if 120000 <= expected < 240000 else 1
        require(found[0]["slow_factor"] == want, "fault not actually installed/removed")
        if expected == 120000:
            first_active_ns = round(found[0]["at_ms"] * 1e6)

    # SLOW affects a Step on acceptance, never retroactively. Use the daemon's
    # monotonic activation time, bounded by the existing +/-100 ms sample
    # tolerance and the first observation of 4x. No fixed grace interval.
    slow = slows[0]
    scheduled_ns = round(slow["started_ms"] * 1e6)
    require(("applied_ns" in slow) == ("first_effect_ns" in slow), "incomplete SLOW timing")
    # Older signed captures lack both fields and must pass from exactly 120 s.
    applied_ns = slow.get("applied_ns", scheduled_ns)
    require(type(applied_ns) is int and scheduled_ns <= applied_ns <= first_active_ns,
            "SLOW activation outside the observed start window")

    steps = []
    for step in run["device_steps"]:
        if step["device"] != target or not 120000 <= step["started_ms"] < 150000:
            continue
        if round(step["started_ms"] * 1e6) < applied_ns:
            require(step["charged_ns"] == step["unscaled_model_ns"], "SLOW charge before activation")
        else:
            steps.append(step)
    require(len(steps) >= 10, "insufficient raw slow-device steps")
    require(all(s["charged_ns"] >= 3.9*s["unscaled_model_ns"] for s in steps), "ineffective slowdown")
    if "first_effect_ns" in slow:
        first = min(steps, key=lambda step: step["started_ms"])
        effect = slow["first_effect_ns"]
        require(type(effect) is int and round(first["started_ms"] * 1e6) <= effect <= round(first["ended_ms"] * 1e6),
                "first SLOW effect does not match the first affected Step")
    affected_ids = {s["id"] for s in steps}
    affected_samples = sum(t["step_id"] in affected_ids and 120000 <= t["at_ms"] < 150000
                           for s in run["sequences"] if s["device"] == target
                           for t in s["tokens"])
    require(affected_samples >= 100, "fault did not affect meaningful device work")


def validate_incident(run):
    calls = {c["id"]: c for c in run["calls"]}
    burst = 60 if run["plan"] == "larger-burst" else 36
    planned = list(WORKLOAD.arrivals(run["seed"], burst))
    actual = {c["id"]: c for c in run["calls"] if c["phase"] == "incident"}
    require(set(actual) == {p["id"] for p in planned}, "missing or substituted workload arrivals")
    for expected in planned:
        call = actual[expected["id"]]
        require(abs(call["scheduled_ms"]-expected["at_ms"]) <= 0.01, "changed arrival schedule")
        require(call["body"] == expected["body"] and call["timeout_ms"] == expected["timeout_ms"], "changed incident request")
        require(all(call[k] == expected[k] for k in ("tenant", "key", "model", "sdk", "client", "traffic_class")), "changed workload identity")
    # Absolute-time open-loop submission is enforced in the driver. Preserve the
    # original schedule, observed pipe times and kernel timestamps independently.
    ordered = [actual[row["id"]] for row in planned]
    require(all(x["started_ms"] <= y["started_ms"] for x, y in zip(ordered, ordered[1:])),
            "out-of-order open-loop submissions")
    first_sends = {}
    for w in run["wire"]:
        if w["layer"] == "sdk" and w["logical_id"] in actual:
            first_sends[w["logical_id"]] = min(first_sends.get(w["logical_id"], w["sent_ms"]), w["sent_ms"])
    require(all(calls[identifier]["started_ms"] - 5 <= first for identifier, first in first_sends.items()),
            "first HTTP send before the independently observed call")
    # A replay outside its phase cannot establish the intended load. Jitter
    # inside a phase remains an environment diagnostic.
    for lo, hi in ((0, 120000), (120000, 240000), (240000, 600000)):
        require(any(lo <= c["scheduled_ms"] < hi and lo <= c["started_ms"] < hi for c in ordered),
                "no call submitted in a scheduled load phase")


def validate_billing_kill(run):
    require(any(f["kind"] == "SIGKILL" and f["target"] == "billing" and f["scope"] == "incident"
                and abs(f["started_ms"]-180000) <= 100 and f["signal"] == 9 for f in run["faults"]), "billing fault absent")


def validate(run):
    """Return the parts of the trial without usable observations, with the reason for each.

    Missing stands for a defect that affects every predicate."""
    gaps = dict(run["gaps"])
    require("all" not in gaps, gaps.get("all"))
    require(run["duration_ms"] >= 600000, "short measurement")
    require(abs(run["clock_offset_error_ms"]) <= 5, "unsynchronized device/client clocks")
    nodes = run["topology"]
    require(len(nodes) == 6 and len({n["name"] for n in nodes}) == 6, "wrong topology")
    require(all(n["cpus"] == 2 and n["mem_mb"] == 6144 for n in nodes), "wrong node resources")
    devices = [n["name"] for n in nodes if n["device_socket"] is not None]
    require(len(devices) == 5, "five device nodes required")
    require(all(n["simaccel_version"] == "0.3" and n["hbm_bytes"] == 25769803776 for n in nodes if n["name"] in devices), "device ABI/HBM mismatch")
    require(run["capture_begin_ms"] <= 0 and run["capture_end_ms"] >= run["duration_ms"], "capture does not cover trial")
    for name in ("wire", "sequences", "faults", "usage_queries", "ledger_snapshots", "calls"):
        rows = run[name]
        require(isinstance(rows, list), "missing channel " + name)
        seal = run["channel_seals"][name]
        require(seal["records"] == len(rows) and seal["sha256"] == hashlib.sha256(canonical(rows)).hexdigest(), "truncated or altered channel " + name)
        # The collector names the part of the trial that lost records.
        require(seal["dropped"] == 0 or gaps, "dropped records in " + name)
    calls = {c["id"]: c for c in run["calls"]}
    require(len(calls) == len(run["calls"]), "duplicate logical ID")
    require(all(c["scheduled_ms"] <= c["started_ms"] <= c["finished_ms"] <= run["capture_end_ms"] for c in calls.values()), "logical timestamp order")
    require(all(len(c["oracle"]["token_ids"]) == len(c["oracle"]["token_events"]) for c in calls.values()), "oracle token/text cardinality mismatch")
    wire = {w["id"]: w for w in run["wire"]}
    require(len(wire) == len(run["wire"]), "duplicate wire ID")
    for attempt in wire.values():
        require(attempt["sent_ms"] <= attempt["ended_ms"] <= run["capture_end_ms"], "wire timestamp order")
        chunks = attempt["chunks"]
        require(all(attempt["sent_ms"] <= p["at_ms"] <= attempt["ended_ms"] for p in chunks), "chunk timestamp outside HTTP leg")
        require([p["at_ms"] for p in chunks] == sorted(p["at_ms"] for p in chunks), "chunk timestamp order")
        if chunks:
            require(b"".join(base64.b64decode(p["data_b64"],validate=True) for p in chunks) == base64.b64decode(attempt["body_b64"],validate=True), "raw body and chunk capture disagree")
        if attempt["layer"] == "backend":
            require(attempt["node"] in devices and attempt["tag"], "missing independently assigned backend identity")
    backend_tags = {w["tag"]: w for w in wire.values() if w["layer"] == "backend"}
    require(len(backend_tags) == sum(w["layer"] == "backend" for w in wire.values()), "backend tag reused")
    seq_ids = set()
    for seq in run["sequences"]:
        identity = seq["device"], seq["incarnation"], seq["epoch"], seq["id"]
        require(identity not in seq_ids, "duplicated daemon sequence")
        seq_ids.add(identity)
        times = [t["at_ms"] for t in seq["tokens"]]
        require(times == sorted(times) and all(seq["opened_ms"] <= t for t in times), "bad device token times")
        if seq["closed_ms"] is not None:
            require(seq["closed_ms"] >= max([seq["opened_ms"], *times]), "sequence closed before samples")
    counters = {d["device"]:d for d in run["device_counters"]}
    require(set(counters) == set(devices), "device counters incomplete")
    for device in devices:
        rows = [s for s in run["sequences"] if s["device"] == device]
        c = counters[device]
        require(c["log_dropped"] == 0, "daemon dropped audit records")
        require(c["generated_end"]-c["generated_start"] == sum(len(s["tokens"]) for s in rows), "daemon accounting and sample logs differ")
        require(c["opened_end"]-c["opened_start"] == len(rows), "sequence-open capture incomplete")
    parts = [("incident", validate_incident, ()), ("slowdown", validate_slowdown, (devices,))]
    if run["plan"] == "burst-slow-billing-restart":
        parts.append(("billing-kill", validate_billing_kill, ()))
    for part, confirm, arguments in parts:
        if part not in gaps:
            try:
                confirm(run, *arguments)
            except Missing as error:
                gaps[part] = str(error)
    return gaps
