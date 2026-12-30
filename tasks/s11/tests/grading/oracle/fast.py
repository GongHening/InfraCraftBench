"""Short single-host schedule derived from the public S11 workload generators."""
import json
from pathlib import Path
import random

from oracle import generate as canonical
from oracle.generate import migration_trigger

PLANS = {plan["id"]: plan for plan in json.loads(Path(__file__).with_name("fast-plans.json").read_text())["plans"]}
MIXED_MEASURE_FROM_MS = PLANS["mixed"]["measure_from_ms"]
MIXED_DURATION_MS = PLANS["mixed"]["duration_ms"]
BURST_START_MS = 170000


def wl_mixed(seed):
    rows = []
    for offset, kind, cls, body in canonical.wl_mixed(seed):
        if kind == "trace" and offset >= MIXED_DURATION_MS:
            continue
        if kind == "burst":
            offset += BURST_START_MS - 420000
        elif kind == "probe":
            offset = 75000 + 4500 * ((offset - 300000) // 4000)
        rows.append((offset, kind, cls, body))
    return sorted(rows, key=lambda row: row[0])


def wl_cancel(seed):
    spec = PLANS["cancel"]
    rows = []
    for offset, kind, cls, body, cancel in canonical.wl_cancel(seed):
        if kind == "cancel":
            index, jitter = divmod(offset, 1000)
            if index >= spec["cancel_calls"]:
                continue
            offset = index * spec["cancel_spacing_ms"] + jitter
        elif offset >= spec["duration_ms"]:
            continue
        rows.append((offset, kind, cls, body, cancel))
    return sorted(rows, key=lambda row: row[0])


def existing_calls(seed):
    calls = []
    for phase in ("ex-coloc", "ex-disagg"):
        for i, case in enumerate(canonical.existing_cases()):
            calls.append({"id": f"s11-{seed}-{phase}-{case['name']}", "phase": phase, "offset_ms": 2000 * i,
                          "kind": "existing", "class": "case", "case": case["name"], "tenant": "acme",
                          "body": case["body"], "expect": case["expect"], "cancel": None})
    return calls


def base_calls(plan, phase, seed, rows):
    """Assign stable identities and tenants to the requests of a phase."""
    calls = []
    tenants = canonical._rng("tenant", plan, phase, seed)
    for n, row in enumerate(rows):
        offset, kind, cls, body = row[:4]
        cancel = row[4] if len(row) > 4 else None
        calls.append({"id": "s11-%d-%s-%05d" % (seed, phase, n), "phase": phase, "offset_ms": offset, "kind": kind,
                      "class": cls, "case": None, "tenant": canonical.rng_choice(tenants), "body": body,
                      "expect": "valid", "cancel": cancel})
    return calls


def plan_calls(plan, seed):
    spec = PLANS[plan]
    if plan == "mixed":
        return base_calls(plan, "disagg", seed, wl_mixed(seed))
    if plan == "cancel":
        return base_calls(plan, "cancel", seed, wl_cancel(seed))
    if plan == "decode-migrate":
        return base_calls(plan, "migrate", seed, canonical.wl_migrate(seed))

    rng = random.Random(f"s11-single-host-{plan}-{seed}")

    def append_probes(calls, phase, label, index, when, offsets, cls, max_tokens=None, seedless=False):
        for i, offset in enumerate(offsets):
            body = canonical.make_body(rng, cls, stream=True, stops=False)
            if max_tokens is not None:
                body["max_tokens"] = max_tokens
                body["stream_options"] = {"include_usage": True}
            if seedless and i % 2:
                # Sampled with a seed that the server draws. The stream must keep it on every device.
                body.pop("seed", None)
                body["temperature"] = 0.9
            calls.append({
                "id": f"s11-{seed}-{phase}-{label}-{index}-{i:02d}", "phase": phase,
                "offset_ms": when + offset, "kind": label, "class": cls, "case": None,
                "tenant": "acme" if i % 2 == 0 else "globex", "body": body,
                "expect": "valid", "cancel": None,
            })

    if plan == "ratio":
        phase = "ratio"
        calls = base_calls(plan, phase, seed, canonical.wl_steady(seed, spec["duration_ms"]))
        # Long streams still open at each version change.
        for index, change in enumerate(spec["config_changes_ms"]):
            append_probes(calls, phase, "config-probe", index, change["at"], (-800, -700, -600, -500), "long", 384)
        return existing_calls(seed) + sorted(calls, key=lambda call: call["offset_ms"])

    schedule = []
    for phase in spec["phases"]:
        name = phase["name"]
        calls = base_calls(plan, name, seed, canonical.wl_steady(seed, phase["duration_ms"], label=name))
        for index, fault in enumerate(phase["faults"]):
            target, kind, at = fault["target"], fault["kind"], fault["start_ms"]
            if kind != "LINK_DOWN" and target != "prefill-device":
                # Every medium prompt has at least 1024 tokens, so these streams decode on decode-role devices.
                # With 12 of them on 3 devices, one device decodes at least 4, whichever way they are placed.
                # Where a second failure follows, they must still be decoding on the device that took them over.
                append_probes(calls, name, "fault-probe", index, at, range(-3200, -1280, 160), "medium",
                              768 if "then" in fault else 384, seedless=True)
                continue
            if kind == "LINK_DOWN":
                recovery = fault["end_ms"] + 31000
            else:
                # Long prompts already in prefill at each disruption.
                append_probes(calls, name, "fault-probe", index, at, (-200, -160, -120, -80), "long")
                recovery = at + (75000 if kind == "DEVICE_ERROR" else 101000)
            # Sample placement after the recovery interval on the actual ready topology.
            append_probes(calls, name, "recovery-probe", index, recovery, range(0, 21000, 1400), "long")
        schedule.extend(sorted(calls, key=lambda call: call["offset_ms"]))
    return schedule
