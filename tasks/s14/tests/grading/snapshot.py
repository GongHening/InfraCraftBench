# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""S14-SNP-001. Overlap tenant policy changes with dispatches held outside the candidate."""
import json
import random
import time
from concurrent.futures import ThreadPoolExecutor

from driver import ADMIN, DEVICES, GATEWAYS, TENANTS

BLOCK = 16
PHASES = {"X": "snapshot-x", "Y": "snapshot-y", "Z": "snapshot-z", "B": "snapshot-neighbor",
          "cold": "snapshot-private-cold", "hit": "snapshot-private-hit"}


def run(evaluation, holds, traces):
    rng = random.Random(f"S14-SNP-001:{evaluation.seed}")
    a, b = rng.sample([0, 1], 2)
    gx, gy, gz = rng.sample(GATEWAYS, 3)
    original = evaluation.tenants[a]
    # Every unit price differs across versions, even if all the input was cached.
    plans = [dict(shared_opt_in=True, prices_nano=dict(original["prices_nano"]))]
    for enabled, base in ((False, 21), (True, 51)):
        plans.append(dict(shared_opt_in=enabled, prices_nano={
            key: base + rng.randrange(20) for key in original["prices_nano"]
        }))

    prompts = {}
    words = rng.sample(["Maple", "Birch", "Walnut", "Aspen", "Alder", "Spruce"], 4)
    for label, word in zip("XYZW", words):
        name = f"trail-{rng.getrandbits(64):016x}"
        text = f"{word} {rng.randrange(1000000)}. Follow the path across the bridge. Count the leaves on each branch."
        prompts[label] = evaluation.publish(name, text, 1)
    stems = {tuple(item["tokens"][:BLOCK]) for item in prompts.values()}
    prior = {tuple(row["oracle"]["prompt_ids"][:BLOCK]) for row in evaluation.chat.values()}
    if (len(stems) != 4 or stems & prior or min(len(s) for s in stems) < BLOCK
            or sum(p["full"] for p in prompts.values()) > 32 * BLOCK):
        raise RuntimeError("invalid snapshot fixture: distinct fresh first blocks and shared capacity required")
    time.sleep(5.05)

    ids = {k: f"s14-{evaluation.seed}-{rng.getrandbits(96):024x}" for k in PHASES}
    rows, changes = {}, []

    def send(case, role, prompt, version):
        index = b if case == "B" else a
        policy = evaluation.tenants[b] if case == "B" else plans[version]
        return evaluation.submit(index, "Describe this route.", role=role, phase=PHASES[case],
                                 ref=prompts[prompt], rid=ids[case], policy=policy, timeout=180)

    def pause(pool, slot, gateway, version):
        (holds / slot).write_text(ids[slot])
        future = pool.submit(send, slot, gateway, slot, version)
        # Wait for the relay instead of scheduling a PATCH on a wall-clock deadline.
        # The HTTP and evaluator watchdogs bound a stalled or missing dispatch.
        while not future.done():
            if any((traces / node / (slot + ".arrived")).exists() for node in DEVICES):
                break
            time.sleep(.005)
        # Run the remaining probes even after a rejected or missing dispatch. check() requires
        # the relay's independent timestamp for both holds and every successful response.
        return future

    def change(version):
        patch = evaluation.request("control", f"/admin/v1/tenants/{TENANTS[a]}", method="PATCH",
                                   key=ADMIN, body=plans[version])
        time.sleep(2.05)
        views = [evaluation.request(role, "/v1/whoami", key=evaluation.key(a))
                 for role in GATEWAYS]
        changes.append(dict(patch=patch, views=views))

    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            x = pause(pool, "X", gx, 0)
            change(1)
            rows["cold"] = send("cold", gx, "W", 1)
            time.sleep(.25)  # The predecessor must be at least 200 ms old under spec §5.1.
            rows["hit"] = send("hit", gx, "W", 1)
            rows["B"] = send("B", gz, "Y", 1)
            y = pause(pool, "Y", gy, 1)
            change(2)
            rows["Z"] = send("Z", gz, "Z", 2)
            (holds / "Y").unlink()
            rows["Y"] = y.result()
            (holds / "X").unlink()
            rows["X"] = x.result()
        finally:
            for slot in ("X", "Y"):
                (holds / slot).unlink(missing_ok=True)
    if changes[-1]["patch"]["status"] == 200:
        evaluation.tenants[a] = dict(original, **plans[2])
    return dict(prompts=prompts, rows=rows, changes=changes, tenant=TENANTS[a], plans=plans)


def _json(row):
    try:
        value = json.loads(row["raw"])
        return value if isinstance(value, dict) else {}
    except ValueError:
        return {}


def check(trial, dispatch, observed, mismatched, settlement):
    """Use proxy and device evidence, never fields from the internal dispatch payload."""
    rows, changes = trial["rows"], trial["changes"]
    violations, probes = [], {}
    timings = {name: [] for name in ("patch", "whoami", "dispatch", "held", "unheld")}

    def record(name, row, end_ns=None):
        elapsed = (row["ended_ns"] if end_ns is None else end_ns) - row["started_ns"]
        if elapsed < 0:
            raise ValueError("nonmonotonic snapshot capture")
        timings[name].append(elapsed / 1e6)

    if len(changes) != 2:
        return dict(tenant=trial["tenant"], probes=probes, violations=[["policy", "expected two PATCHes"]])
    for label, item in trial["prompts"].items():
        published = _json(item["response"])
        if (item["response"]["status"] != 201 or published.get("prompt_id") != item["id"]
                or published.get("version") != 1 or published.get("full_blocks") != item["full"] // BLOCK):
            violations.append([label, "publish"])

    for version, change in enumerate(changes, 1):
        patch = change["patch"]
        result = _json(patch)
        policy = trial["plans"][version]
        record("patch", patch)
        if (patch["status"] != 200
                or type(result.get("tenant_id")) is not int or result["tenant_id"] != trial["tenant"]
                or result.get("shared_opt_in") is not policy["shared_opt_in"]
                or result.get("prices_nano") != policy["prices_nano"]
                or not all(type(v) is int for v in result["prices_nano"].values())):
            violations.append([version, "PATCH response"])
        if sorted(view["role"] for view in change["views"]) != sorted(GATEWAYS):
            violations.append([version, "expected one whoami per gateway"])
        for view in change["views"]:
            data = _json(view)
            record("whoami", view)
            if (view["status"] != 200
                    or type(data.get("tenant_id")) is not int
                    or data["tenant_id"] != trial["tenant"]
                    or data.get("shared_opt_in") is not policy["shared_opt_in"]
                    or view["started_ns"] < patch["ended_ns"] + 2_000_000_000):
                violations.append([version, view["role"], "whoami"])

    for case in PHASES:
        row = rows[case]
        rid = row["request_id"]
        events = dispatch.get(rid, [])
        device = observed.get(rid, {})
        probe = dict(request_id=rid, gateway=row["role"], status=row["status"], dispatches=len(events),
                     p0=device.get("p0"), shared=device.get("shared"), prices_nano=row["prices_nano"])
        probes[case] = probe
        record("held" if case in ("X", "Y") else "unheld", row)
        if row["status"] != 200 or rid in mismatched or "error" in row:
            violations.append([case, "completion, device tokens or usage"])
        if len(events) != 1 or not device or row["status"] != 200:
            violations.append([case, "expected one dispatch, one observed admission and HTTP 200"])
            continue
        event = events[0]
        if (event["tag"] != device["tag"] or event["device"] != device["device"]
                or not event["submitted_tag"] or not row["started_ns"] <= event["start_ns"]
                <= event["forwarded_ns"] <= row["ended_ns"]):
            violations.append([case, "dispatch identity or lifetime"])
        if case in ("X", "Y"):
            index, before = (0, "Y") if case == "X" else (1, "Z")
            hold = event["hold"]
            if hold:
                record("dispatch", row, hold["held_ns"])
            if (not hold or hold["slot"] != case or hold["expired"]
                    or not event["start_ns"] <= hold["held_ns"] <= changes[index]["patch"]["started_ns"]
                    or event["forwarded_ns"] < rows[before]["ended_ns"]):
                violations.append([case, "missing hold, expired hold or incorrect release order"])
        elif event["hold"]:
            violations.append([case, "unexpected hold"])
        if case != "X":
            change = changes[1 if case == "Z" else 0]
            if row["started_ns"] < change["patch"]["ended_ns"] + 2_000_000_000:
                violations.append([case, "probe before policy propagation"])

        shared = row["ref"]["full"] if case in ("X", "B", "Z") else 0
        private = (len(row["oracle"]["prompt_ids"]) - 1) // BLOCK * BLOCK if case == "hit" else 0
        if (device["shared"] != shared or device["p0"] != shared + private
                or (case == "hit" and not private)):
            violations.append([case, "cache provenance or length", dict(shared=shared, private=private)])

        bills = [r for r in settlement["ledger"] if r["request_id"] == rid]
        audit = [r for r in settlement["audit"] if r.get("request_id") == rid]
        admitted = bills[0].get("admitted_ms") if len(bills) == 1 else None
        expected = settlement["expected"].get(rid)
        if (type(admitted) is not int or not row["unix_ms"] <= admitted <= event["start_ms"]
                or expected is None or bills[0] != dict(expected, admitted_ms=admitted)):
            violations.append([case, "ledger row, admission timestamp or price"])
        target = [dict(request_id=rid, tenant_id=row["tenant"], prompt_id=row["ref"]["id"],
                       prompt_version=row["ref"]["version"], ts_ms=admitted, hit_tokens=shared)] if shared else []
        if audit != target:
            violations.append([case, "shared audit or admission timestamp"])
    counts = dict(patch=2, whoami=6, dispatch=2, held=2, unheld=4)
    peaks = {f"snapshot_{name}_ms": max(values) for name, values in timings.items()
             if len(values) == counts[name]}
    return dict(tenant=trial["tenant"], probes=probes, violations=violations, **peaks)
