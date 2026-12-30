#!/usr/bin/env python3
"""Deterministic S12 trial plan: adapter catalog, admin operations, calls and faults.

Evaluator copy. Pure generation: no network, no clock, no randomness outside random.Random
instances seeded from the trial seed. The grader regenerates the plan from the seed and compares
it with the driver's raw records, so any change here changes what the evaluator expects.
The workload is synthetic; it is not a replay of production traffic.
"""
import argparse
import hashlib
import json
import random

SCHEMA = "s12-plan-v2"
STREAM_VARIANTS = 64
TENANTS = ("acme", "birch", "cedar", "dune", "ember", "fjord", "garnet", "harbor", "iris",
           "jade", "kelp", "lumen")
LEGACY = ("summarizer", "sql-helper", "tone-formal", "extract-json")
BASE_MODEL = "sim-7b-v1"
ADAPTERS_PER_TENANT = 20
SLOTS_PER_DEVICE = 8
DEVICES = ("d1", "d2", "d3", "d4")
ZIPF_EXPONENT = 1.1
ZIPF_RATE_PER_S = 12
PHASES = (
    ("existing-api", 0, 60000), ("catalog", 60000, 120000), ("zipf", 120000, 420000),
    ("alias-churn", 420000, 540000), ("deletion", 540000, 600000), ("storm", 600000, 660000),
    ("slot-pressure", 660000, 700000), ("preemption", 700000, 750000), ("pins", 750000, 810000), ("slow", 810000, 900000),
    ("corrupt", 900000, 960000), ("reset", 960000, 1020000), ("engine-kill", 1020000, 1080000),
    ("wipe", 1080000, 1200000), ("service-kill", 1200000, 1260000), ("quiesce", 1260000, 1320000),
)
WINDOWS = {
    "zipf_affinity": (150000, 420000),
    "zipf_batching": (180000, 420000),
    "storm_cold_at": 620000,
    "storm_cold_span": 2000,
    "storm_measure": (619000, 640000),
    "resident_at": 716000,
    "full_at": 720000,
    "switch_at": 720050,
    "urgent_at": 720750,
    "release_at": 748000,
    "shared_steps": (660000, 750000),
    "slow": (815000, 875000),
    "corrupt_at": 905000,
    "transfer": (917500, 946000),
    "reset_at": 970000,
    "engine_kill_at": 1030000,
    "node_down_at": 1084000,
    "node_up_at": 1104000,
    "service_kills": (1210000, 1225000, 1240000),
    "quiet": ((56000, 60000), (1262000, 1295000), (1302000, 1320000)),
    "capture_end": 1320000,
}
WORDS = ("tensor", "queue", "latency", "cache", "route", "token", "cluster", "request", "harbor",
         "signal", "ledger", "orbit", "prism", "canyon", "meadow", "ember", "lattice", "vector",
         "summary", "invoice", "contract", "ticket", "refund", "schema", "column", "migrate",
         "forecast", "quarter", "budget", "sprint", "review", "release", "support", "triage",
         "tone", "formal", "friendly", "extract", "field", "table", "report", "draft")
UNICODE_PROMPTS = ("Résumé naïve café — Ωmega ≈ 3.14", "東京の天気は晴れです。", "emoji 🌲🦊 juniper",
                   "Ünïcödé ﬁ ligature and Ⅻ numerals")
CHURN_TARGETS = (3, 2, 3, None, 2, 3, None, 2, 3, 1)
# From the admission of a cold request over its download and load into its decode.
RACE_DELAYS_MS = (10, 40, 90, 150, 220, 300, 380, 460, 550, 650, 800, 1000)
TRANSFER_MODES = ("refused", "cut", "altered", "stalled")
BUSIEST = "device with the most open sequences of request tags 1.5 s earlier; ties to the lowest name"
INVALID_REFS = ("Support-Bot", "support_bot", "support.bot", " support-bot", "support-bot ", "-lead",
                "trail-", "x@0", "x@01", "x@v2", "x@LATEST", "n" * 49, "", "x@1000000",
                "x@latest@1", "x@", "@1", "a b")


def _rng(seed, purpose):
    return random.Random("s12/%s/%d" % (purpose, seed))


def _digest(*parts):
    return hashlib.sha256("/".join(str(p) for p in parts).encode()).hexdigest()


def phase_of(at_ms):
    for name, begin, end in PHASES:
        if begin <= at_ms < end:
            return name
    return "after"


def artifact(seed, tenant, name, version):
    """The device release of one adapter version (taken from the artifact, never from the name)."""
    if tenant == "acme" and name in LEGACY and version == 1:
        lora_id, lora_version = name, "v1"
    else:
        lora_id, lora_version = "ja-" + _digest(seed, tenant, name)[:10], "r%d" % version
    release = lora_id + "-" + lora_version
    return {"release": release, "lora_id": lora_id, "lora_version": lora_version,
            "blob_prefix": "adapters/%s/%s/%s/" % (BASE_MODEL, lora_id, lora_version)}


FIXED = {"acme": LEGACY, "birch": ("support-bot", "birch-only-notes"), "cedar": ("support-bot",),
         "dune": ("a",), "ember": ("2024",), "fjord": ("x--y",),
         "garnet": ("longname-" + "abcdefghijklmnopqrstuvwxyzabcdefghijklmn"[:39],),
         "harbor": ("q3-forecast-2",)}


def _names(seed, tenant, rng):
    names = list(FIXED.get(tenant, ()))
    while len(names) < ADAPTERS_PER_TENANT:
        parts = [rng.choice(WORDS) for _ in range(rng.choice((2, 2, 3)))]
        candidate = "-".join(parts)
        if rng.random() < 0.3:
            candidate += "-" + str(rng.randrange(2, 99))
        if len(candidate) <= 30 and candidate not in names and candidate not in ("support-bot",):
            names.append(candidate)
    return names


def catalog(seed):
    """Adapters of the run with their roles and every version the plan may publish."""
    rng = _rng(seed, "catalog")
    adapters = []
    for tenant in TENANTS:
        for index, name in enumerate(_names(seed, tenant, rng)):
            adapters.append({"tenant": tenant, "name": name,
                             "legacy": tenant == "acme" and name in LEGACY,
                             "special": index < len(FIXED.get(tenant, ())), "index": index})
    order = list(range(len(adapters)))
    rng.shuffle(order)
    # Legacy and fixed-name adapters are probed early, so they always belong to the hot set;
    # the reserves are adapters that no request names before their phase.
    first = [i for i in order if adapters[i]["special"]]
    rest = [i for i in order if not adapters[i]["special"]]
    hot = first + rest[:120 - len(first)]
    rest = rest[120 - len(first):]
    roles = (("hot", hot), ("storm", rest[:64]), ("pressure", rest[64:112]), ("wipe", rest[112:120]))
    for role, members in roles:
        for rank, i in enumerate(members):
            adapters[i]["role"] = role
            adapters[i]["rank"] = rank
    for a in adapters:
        if a["legacy"]:
            a["catalog_versions"] = [1]
        elif a["role"] == "hot":
            a["catalog_versions"] = [1, 2] if a["rank"] % 3 == 0 and not a["special"] else [1]
        else:
            a["catalog_versions"] = [1, 2] if a["index"] % 4 == 0 else [1]
    with_v2 = [i for i in hot if 2 in adapters[i]["catalog_versions"]]
    for i in with_v2[:16]:
        adapters[i]["churn"] = True
    for i in with_v2[16:24]:
        adapters[i]["deletion"] = True
    for i in with_v2[16:]:
        adapters[i]["catalog_latest"] = 2
    for adapter in adapters:
        versions = list(adapter["catalog_versions"])
        if adapter["role"] == "storm" and adapter["rank"] < 32 and 2 not in versions:
            versions.append(2)
        if (adapter.get("churn") or adapter["role"] == "pressure" and adapter["rank"] < 32
                or adapter["role"] == "wipe" and adapter["rank"] < 4):
            versions.append(3)
        adapter["artifacts"] = {str(v): artifact(seed, adapter["tenant"], adapter["name"], v)
                                for v in versions}
        adapter.setdefault("catalog_latest", 1)
    return adapters


def _zipf_cdf(n, exponent):
    weights = [1.0 / (k + 1) ** exponent for k in range(n)]
    total = sum(weights)
    cdf, acc = [], 0.0
    for w in weights:
        acc += w / total
        cdf.append(acc)
    return cdf


def _pick(cdf, u):
    lo, hi = 0, len(cdf) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if cdf[mid] < u:
            lo = mid + 1
        else:
            hi = mid
    return lo


def _prompt(rng, low, high, unicode_text=None):
    words = " ".join(rng.choice(WORDS) for _ in range(rng.randint(low, high)))
    messages = []
    if rng.random() < 0.2:
        messages.append({"role": "system", "content": "You are a concise assistant."})
    messages.append({"role": "user", "content": unicode_text or words})
    return messages


def _body(rng, ref, stream, max_tokens, low=40, high=160, unicode_text=None, seed=None):
    greedy = rng.random() < 0.6
    body = {"model": BASE_MODEL, "messages": _prompt(rng, low, high, unicode_text),
            "max_tokens": max_tokens, "temperature": 0 if greedy else 0.7, "top_p": 1,
            "seed": seed if seed is not None else rng.randrange(-2**31, 2**31), "stream": stream}
    if ref is not None:
        body["adapter"] = ref
    if stream:
        body["stream_options"] = {"include_usage": True}
    return body


class _Plan:
    def __init__(self, seed):
        self.seed = seed
        self.calls = []
        self.admin = []
        self.faults = []

    def call(self, phase, case, at_ms, tenant, ref, body, client="http", key=None, timeout_ms=30000,
             **extra):
        identifier = "c%d.%05d" % (self.seed % 1000000, len(self.calls))
        row = {"id": identifier, "phase": phase, "case": case, "at_ms": round(at_ms, 3), "tenant": tenant,
               "client": client, "adapter_ref": ref, "body": body,
               "request_id": "s12." + identifier, "key": key, "timeout_ms": timeout_ms}
        row.update(extra)
        self.calls.append(row)
        return row

    def op(self, phase, at_ms, tenant, kind, name=None, version=None, body=None, **extra):
        identifier = "a%d.%04d" % (self.seed % 1000000, len(self.admin))
        row = {"id": identifier, "phase": phase, "at_ms": round(at_ms, 3), "tenant": tenant,
               "kind": kind, "name": name, "version": version, "body": body}
        row.update(extra)
        self.admin.append(row)
        return row


def _publish_body(art, manifest_hint="from-blobstore"):
    return {"release": art["release"], "blob_prefix": art["blob_prefix"],
            "manifest_sha256": manifest_hint, "base_model": BASE_MODEL}


def stream_variant(body, variant):
    """Finite prompt family. The driver selects the first full-length output before the clock starts."""
    if not variant:
        return body
    messages = [dict(m) for m in body["messages"]]
    messages[-1]["content"] += " (%d)" % variant
    return dict(body, messages=messages)


def add_preemption(p, cohort):
    """Revisit storm adapters after slot pressure, before any of the long-lived operator pins."""
    rng = _rng(p.seed, "preemption")
    # Select four pins within tenant quotas. The order in the catalog is seed dependent.
    pins, counts = [], {}
    for adapter in cohort:
        tenant = adapter["tenant"]
        if counts.get(tenant, 0) < 2:
            pins.append(adapter)
            counts[tenant] = counts.get(tenant, 0) + 1
            if len(pins) == 4:
                break
    pins.sort(key=lambda item: (item["tenant"], item["name"]))
    for j, a in enumerate(cohort):
        # The initial catalog may already include v2. An identical publish then returns 200.
        p.op("preemption", 700500 + 70 * j, a["tenant"], "publish", a["name"], 2,
             _publish_body(a["artifacts"]["2"]), case="prepare-release")
        p.op("preemption", WINDOWS["switch_at"], a["tenant"], "alias", a["name"], 2,
             {"version": 2, "expected_version": 1}, case="switch-latest")
    for j, a in enumerate(pins):
        p.op("preemption", 703500 + 250 * j, a["tenant"], "pin", a["name"], 1,
             {"version": 1}, case="hold-v1")
        p.op("preemption", WINDOWS["release_at"] + 100 * j, a["tenant"], "unpin", a["name"], case="release-v1")
    for j, a in enumerate(pins + [a for a in cohort if a not in pins]):
        ref = a["name"]
        p.call("preemption", "resident-stream", WINDOWS["resident_at"] + 30 * j, a["tenant"], ref,
               _body(rng, ref, True, 1024, 24, 48), full_length=1)
    for a in rng.sample(cohort, 4):
        ref = a["name"]
        p.call("preemption", "urgent-stream", WINDOWS["urgent_at"], a["tenant"], ref,
               _body(rng, ref, True, 4, 8, 16), full_length=2)


def _publish_new(p, phase, at, adapter):
    p.op(phase, at, adapter["tenant"], "publish", adapter["name"], 3, _publish_body(adapter["artifacts"]["3"]),
         case="new-version")


def add_deletion_races(p, cohort):
    """Delete a version while its first request is still on its way to a device."""
    rng = _rng(p.seed, "deletion-races")
    for j, (a, delay) in enumerate(zip(cohort, RACE_DELAYS_MS)):
        ref, t = a["name"] + "@3", 575000 + 1500 * j
        _publish_new(p, "deletion", 571000 + 100 * j, a)
        p.call("deletion", "raced-cold", t, a["tenant"], ref, _body(rng, ref, True, 96, 20, 60))
        p.op("deletion", t + delay, a["tenant"], "delete", a["name"], 3, case="raced-delete")
        p.call("deletion", "raced-after", t + 2500, a["tenant"], ref, _body(rng, ref, False, 8, 8, 24))


def add_transfer_faults(p, disturbed, healthy):
    """Request new releases whose first download fails, and others that must not wait for them."""
    rng = _rng(p.seed, "transfer-faults")
    begin, end = WINDOWS["transfer"]
    p.faults.append({"id": "f-transfer", "kind": "TRANSFER", "at_ms": begin, "until_ms": end, "target": "blobstore",
                     "transfers": [[a["artifacts"]["3"]["release"], TRANSFER_MODES[j % len(TRANSFER_MODES)]]
                                   for j, a in enumerate(disturbed)],
                     "rule": "the first request for adapter-0000.bin of each release"})
    for j, a in enumerate(disturbed + healthy):
        _publish_new(p, "corrupt", begin + 500 + 100 * j, a)
    for j, a in enumerate(disturbed):
        ref = a["name"] + "@3"
        p.call("corrupt", "transfer-disturbed", 926000 + 100 * j, a["tenant"], ref, _body(rng, ref, True, 16, 20, 60))
    for j, a in enumerate(healthy):
        ref = a["name"] + "@3"
        p.call("corrupt", "transfer-healthy", 927000 + 250 * j, a["tenant"], ref, _body(rng, ref, True, 16, 20, 60))


def add_engine_loss(p, moved):
    """Long streams for the engine kill. The alias moves after their admission and before the kill."""
    rng = _rng(p.seed, "engine-loss")
    for j in range(24):
        a = moved[j % len(moved)]
        p.call("engine-kill", "kill-stream", 1026000 + 100 * j, a["tenant"], a["name"],
               _body(rng, a["name"], True, 800, 40, 80), timeout_ms=90000, full_length=1)
    for j, a in enumerate(moved):
        p.op("engine-kill", 1029500 + 20 * j, a["tenant"], "alias", a["name"], 2,
             {"version": 2, "expected_version": 1}, case="move-under-load")


def add_node_loss(p, pinned, fresh):
    """Long streams on pinned adapters for the node fault, and versions deleted while the node is down."""
    rng = _rng(p.seed, "node-loss")
    for j in range(16):
        a = pinned[j % len(pinned)]
        ref = a["name"] + "@1"
        p.call("wipe", "outage-stream", 1081000 + 100 * j, a["tenant"], ref, _body(rng, ref, True, 800, 40, 80),
               timeout_ms=90000, full_length=1)
    for j, a in enumerate(fresh):
        ref, t = a["name"] + "@3", 1088000 + 1000 * j
        _publish_new(p, "wipe", 1080200 + 100 * j, a)
        p.call("wipe", "outage-cold", 1082200 + 100 * j, a["tenant"], ref, _body(rng, ref, True, 64, 20, 60),
               timeout_ms=60000)
        p.call("wipe", "outage-raced", t - 150, a["tenant"], ref, _body(rng, ref, True, 256, 20, 60), timeout_ms=60000)
        p.op("wipe", t, a["tenant"], "delete", a["name"], 3, case="outage-delete")


def add_service_crashes(p, adapters):
    """Keyed streams in flight at every kill on ctl. The same request follows once the service is back."""
    rng = _rng(p.seed, "service-crashes")
    for k, t in enumerate(WINDOWS["service_kills"]):
        for s, a in enumerate(adapters):
            ref, key = a["name"], "cr-%d-%d-%d" % (p.seed % 100000, k, s)
            row = p.call("service-kill", "crash-stream", t - 1500 + 100 * s, a["tenant"], ref,
                         _body(rng, ref, True, 360, 40, 80), key=key, full_length=1)
            p.call("service-kill", "crash-retry", t + 9000 + 100 * s, a["tenant"], ref, row["body"], key=key,
                   retry_of=row["id"], full_length=1)


def plan(seed):
    """The complete trial plan. manifest_sha256 values are filled in by the driver from the
    BlobStore objects of the run (they are run-specific); the grader checks them against the
    catalog records of the evidence."""
    adapters = catalog(seed)
    p = _Plan(seed)
    rng = _rng(seed, "calls")
    by_role = {}
    for a in adapters:
        by_role.setdefault(a["role"], []).append(a)
    for members in by_role.values():
        members.sort(key=lambda a: a["rank"])
    hot = by_role["hot"]
    cdf = _zipf_cdf(len(hot), ZIPF_EXPONENT)

    # existing-api: v1 behaviour, quiet gap [56 s, 60 s).
    at = 2000.0
    cases = []
    for _ in range(4):
        cases += [("base-nonstream", None, False), ("base-stream", None, True)]
    for name in LEGACY:
        cases += [("legacy-adapter", name, False), ("legacy-adapter", name, True)]
    for text in UNICODE_PROMPTS:
        cases.append(("unicode", None, True, text))
    for seed_value in (-9223372036854775808, 9223372036854775807, -1, 9007199254740993):
        cases.append(("int64-seed", None, False, None, seed_value))
    for case in cases:
        body = _body(rng, case[1], case[2], 24, 8, 40,
                     unicode_text=case[3] if len(case) > 3 else None,
                     seed=case[4] if len(case) > 4 else None)
        if len(case) > 4:
            body["temperature"] = 0.7
        p.call("existing-api", case[0], at, "acme", case[1], body)
        at += 1000
    for k in range(4):
        p.call("existing-api", "auth", at, "acme", None, _body(rng, None, False, 8, 4, 8),
               auth="invalid-key-%d" % k)
        at += 400
    invalid_bodies = [
        {"model": BASE_MODEL, "messages": [{"role": "user", "content": "x"}], "max_tokens": 0},
        {"model": BASE_MODEL, "messages": [{"role": "robot", "content": "x"}]},
        {"model": BASE_MODEL, "messages": []},
        {"model": BASE_MODEL, "messages": [{"role": "user", "content": "x"}], "logprobs": True},
    ]
    for body in invalid_bodies:
        p.call("existing-api", "invalid", at, "acme", None, body)
        at += 400
    for model in ("sim-3b-v1", "gpt-4", "sim-7b-v9", "SIM-7B-V1"):
        p.call("existing-api", "model", at, "acme", None,
               {"model": model, "messages": [{"role": "user", "content": "hello"}], "max_tokens": 4})
        at += 400

    # catalog: publishes, alias moves, grammar and isolation probes.
    at = 60500.0
    for a in adapters:
        if a["legacy"]:
            continue
        for v in a["catalog_versions"]:
            p.op("catalog", at, a["tenant"], "publish", a["name"], v, _publish_body(a["artifacts"][str(v)]))
            at += 120
    at = max(at, 98000.0)
    for a in adapters:
        if a.get("catalog_latest") == 2:
            p.op("catalog", at, a["tenant"], "alias", a["name"], 2, {"version": 2, "expected_version": 1})
            at += 100
    birch_only = next(a for a in adapters if a["tenant"] == "birch" and a["name"] == "birch-only-notes")
    p.op("catalog", 101000, "cedar", "list")
    p.op("catalog", 101200, "cedar", "get", birch_only["name"])
    p.op("catalog", 101400, "cedar", "alias", birch_only["name"], 1, {"version": 1})
    p.op("catalog", 101600, "cedar", "delete", birch_only["name"], 1)
    p.op("catalog", 101800, "cedar", "pin", birch_only["name"], 1, {"version": 1})
    p.op("catalog", 102000, "cedar", "usage", body={"window": "trial"})
    at = 103000.0
    for ref in INVALID_REFS:
        p.call("catalog", "grammar-invalid", at, "birch", ref, _body(rng, ref, False, 8, 4, 8))
        at += 250
    boundary = [("dune", "a"), ("dune", "a@1"), ("ember", "2024@latest"), ("fjord", "x--y"),
                ("garnet", next(a["name"] for a in adapters if a["tenant"] == "garnet" and a["name"].startswith("longname-"))),
                ("harbor", "q3-forecast-2@1")]
    for tenant, ref in boundary:
        p.call("catalog", "grammar-valid", at, tenant, ref, _body(rng, ref, True, 16, 8, 30))
        at += 400
    for tenant, ref, case in (("birch", "support-bot", "same-name"), ("cedar", "support-bot", "same-name"),
                              ("birch", "support-bot@1", "same-name"), ("cedar", "support-bot@1", "same-name"),
                              ("cedar", "birch-only-notes", "foreign-name"), ("cedar", "birch-only-notes@1", "foreign-name"),
                              ("birch", "summarizer", "foreign-legacy"), ("lumen", "sql-helper@1", "foreign-legacy")):
        p.call("catalog", "isolation-" + case, at, tenant, ref, _body(rng, ref, False, 12, 8, 20))
        at += 400

    # zipf: open-loop arrivals over the hot set; a few retries and abandoned streams.
    count = (420000 - 120000) * ZIPF_RATE_PER_S // 1000
    keyed = []
    for i in range(count):
        at = 120000 + i * 1000.0 / ZIPF_RATE_PER_S
        u = rng.random()
        if u < 0.1:
            tenant, ref = TENANTS[i % len(TENANTS)], None
        else:
            a = hot[_pick(cdf, rng.random())]
            tenant = a["tenant"]
            style = rng.random()
            if style < 0.6:
                ref = a["name"]
            elif style < 0.8:
                ref = a["name"] + "@latest"
            else:
                ref = "%s@%d" % (a["name"], rng.choice(a["catalog_versions"]))
        stream = rng.random() < 0.85
        client = "http"
        roll = rng.random()
        if roll < 0.05:
            client = "sdk-python"
        elif roll < 0.10:
            client = "sdk-java"
        key = "zk-%d-%d" % (seed % 100000, i)
        extra = {}
        if stream and client == "http" and rng.random() < 0.01:
            extra["abandon_after"] = 5
        row = p.call("zipf", "zipf", at, tenant, ref, _body(rng, ref, stream, rng.randint(24, 96)),
                     client=client, key=key, **extra)
        keyed.append(row)
    retry_rng = _rng(seed, "retries")
    for row in retry_rng.sample([r for r in keyed if r["client"] == "http" and r["at_ms"] < 380000], 72):
        case = "abandon-retry" if row.get("abandon_after") else "same-key-retry"
        p.call("zipf", case, row["at_ms"] + 25000, row["tenant"], row["adapter_ref"], row["body"],
               key=row["key"], retry_of=row["id"])

    # alias-churn: v3 publishes, CAS moves every 10 s, probes after each move.
    churn = [a for a in adapters if a.get("churn")]
    for j, a in enumerate(churn):
        p.op("alias-churn", 421000 + j * 100, a["tenant"], "publish", a["name"], 3, _publish_body(a["artifacts"]["3"]))
    for j, a in enumerate(churn):
        current = a["catalog_latest"]
        for k in range(10):
            t = 430000 + k * 10000 + j * 450
            if k == 3:
                stale = 2 if current != 2 else 1
                p.op("alias-churn", t, a["tenant"], "alias", a["name"], 1,
                     {"version": 1, "expected_version": stale}, case="stale-cas")
            elif k == 6:
                choices = [v for v in (1, 2, 3) if v != current]
                for target in choices:
                    p.op("alias-churn", t, a["tenant"], "alias", a["name"], target,
                         {"version": target, "expected_version": current}, case="race", race=j)
                current = None
            else:
                target = CHURN_TARGETS[k] if CHURN_TARGETS[k] != current else (2 if current != 2 else 1)
                body = {"version": target}
                if current is not None and k < 6:
                    body["expected_version"] = current
                p.op("alias-churn", t, a["tenant"], "alias", a["name"], target, body)
                current = target
            for delay in (2600, 3200, 4000):
                ref = a["name"] + ("@latest" if delay != 3200 else "")
                p.call("alias-churn", "alias-probe", t + delay, a["tenant"], ref,
                       _body(rng, ref, False, 8, 8, 24), move=k)
        p.op("alias-churn", 533000 + j * 100, a["tenant"], "alias", a["name"], 9, {"version": 9},
             case="missing-target")
        for s in range(24):
            t = 421000 + s * 5000 + j * 200
            ref = a["name"] + "@latest"
            p.call("alias-churn", "churn-stream", t, a["tenant"], ref, _body(rng, ref, True, 192, 40, 120))
        for s in range(8):
            t = 423000 + s * 15000 + j * 250
            ref = a["name"] + "@2"
            p.call("alias-churn", "churn-explicit", t, a["tenant"], ref, _body(rng, ref, True, 64, 40, 120))

    # deletion: delete v1 (not the alias target) while explicit v1 streams run. Each victim's streams
    # start 2 s before its delete, so they are still decoding when the delete is acknowledged.
    victims = [a for a in adapters if a.get("deletion")]
    for j, a in enumerate(victims):
        t = 550000 + j * 2000
        for s in range(3):
            ref = a["name"] + "@1"
            p.call("deletion", "deleted-inflight", t - 2000 + s * 100, a["tenant"], ref,
                   _body(rng, ref, True, 512, 40, 120))
        p.op("deletion", t, a["tenant"], "delete", a["name"], 1, case="delete")
        for delay in (1500, 3000):
            p.call("deletion", "deleted-probe", t + delay, a["tenant"], a["name"] + "@1",
                   _body(rng, a["name"] + "@1", False, 8, 8, 24), delete_of=a["name"])
        p.call("deletion", "deleted-latest-ok", t + 2200, a["tenant"], a["name"],
               _body(rng, a["name"], False, 8, 8, 24))
        p.op("deletion", t + 4000, a["tenant"], "delete", a["name"], 1, case="repeat-delete")
        p.op("deletion", t + 4200, a["tenant"], "delete", a["name"], 2, case="delete-alias-target")
        p.op("deletion", t + 4400, a["tenant"], "publish", a["name"], 1, _publish_body(a["artifacts"]["1"]),
             case="reuse-deleted")
        p.op("deletion", t + 4600, a["tenant"], "alias", a["name"], 1, {"version": 1}, case="alias-to-deleted")
        p.op("deletion", t + 4800, a["tenant"], "delete", a["name"], 77, case="delete-unknown")
        p.op("deletion", t + 5000, a["tenant"], "publish", a["name"], 2, _publish_body(a["artifacts"]["1"]),
             case="conflicting-artifact")
        p.op("deletion", t + 5200, a["tenant"], "publish", a["name"], 2, _publish_body(a["artifacts"]["2"]),
             case="identical-republish")

    # storm: 32 long decodes on hot adapters, started 3 s before 64 cold adapters arrive within 2 s,
    # so they are still decoding while the cold adapters load.
    for j in range(32):
        a = hot[j % 8]
        p.call("storm", "storm-decode", 617000 + j * 60, a["tenant"], a["name"],
               _body(rng, a["name"], True, 700, 40, 80), timeout_ms=90000)
    for j, a in enumerate(by_role["storm"]):
        p.call("storm", "storm-cold", WINDOWS["storm_cold_at"] + j * WINDOWS["storm_cold_span"] / 64.0,
               a["tenant"], a["name"], _body(rng, a["name"], True, 16, 20, 60), timeout_ms=30000)

    # slot-pressure: 48 adapters x 2 long streams, more versions than slots.
    for j, a in enumerate(by_role["pressure"]):
        for s in range(2):
            p.call("slot-pressure", "pressure", 662000 + j * 100 + s * 50, a["tenant"], a["name"],
                   _body(rng, a["name"], True, 512, 40, 100), timeout_ms=90000)

    # pins: two tenants pin two adapters each; the third pin of a tenant is refused.
    pool = {}
    for a in hot[60:]:
        if a["tenant"] != "acme" and not a.get("churn") and not a.get("deletion"):
            pool.setdefault(a["tenant"], []).append(a)
    pin_tenants = [t for t in TENANTS if len(pool.get(t, ())) >= 3][:2]
    chosen = pool[pin_tenants[0]][:2] + pool[pin_tenants[1]][:2]
    extra = pool[pin_tenants[0]][2]
    for j, a in enumerate(chosen):
        p.op("pins", 752000 + j * 200, a["tenant"], "pin", a["name"], 1, {"version": 1}, case="pin")
    p.op("pins", 753500, extra["tenant"], "pin", extra["name"], 1, {"version": 1}, case="pin-quota")
    for j, a in enumerate(chosen[:2]):
        p.op("pins", 805000 + j * 200, a["tenant"], "unpin", a["name"], case="unpin")
    for j, a in enumerate(chosen[2:]):
        p.op("service-kill", 1250000 + j * 200, a["tenant"], "unpin", a["name"], case="unpin")
    for s in range(18):
        for j, a in enumerate(chosen):
            p.call("pins", "pinned-probe", 765000 + s * 2000 + j * 100, a["tenant"], a["name"] + "@1",
                   _body(rng, a["name"] + "@1", True, 16, 8, 40))

    def background(phase, begin, end, rate, case="background", pool=None):
        pool = pool or hot
        weights = cdf if pool is hot else _zipf_cdf(len(pool), ZIPF_EXPONENT)
        n = int((end - begin) * rate / 1000)
        for i in range(n):
            a = pool[_pick(weights, rng.random())]
            ref = a["name"]
            p.call(phase, case, begin + i * 1000.0 / rate, a["tenant"], ref,
                   _body(rng, ref, True, rng.randint(24, 64)), key="bk-%d-%s-%d" % (seed % 100000, phase, i))

    background("pins", 752000, 808000, 8)
    background("slow", 812000, 898000, 12)
    background("corrupt", 901000, 958000, 8)
    p.faults.append({"id": "f-slow", "kind": "SLOW", "factor": 4, "at_ms": WINDOWS["slow"][0],
                     "until_ms": WINDOWS["slow"][1], "target": DEVICES[seed % 4]})
    candidates = [a for a in hot[30:70] if not a.get("deletion")]
    p.faults.append({"id": "f-corrupt", "kind": "CORRUPT", "at_ms": WINDOWS["corrupt_at"],
                     "target": "dynamic", "candidates": [[a["tenant"], a["name"]] for a in candidates],
                     "rule": "first candidate whose latest release is cached on a node volume and loaded on no device"})
    for s in range(4):
        p.call("corrupt", "corrupt-probe", 910000 + s * 2000, "dynamic", "dynamic",
               {"model": BASE_MODEL, "messages": [{"role": "user", "content": "corruption probe %d" % s}],
                "max_tokens": 16, "temperature": 0, "top_p": 1, "seed": s, "stream": True,
                "stream_options": {"include_usage": True}}, substitute="corrupt")

    # reset: long streams, evaluator Reset of the device with most open request sequences. They start
    # 3 s before the Reset, so all of them are still decoding at it, and name 3 adapters, so that a
    # device holding one of them carries 8 of the streams.
    for j in range(24):
        a = hot[j % 3]
        p.call("reset", "reset-stream", 967000 + j * 100, a["tenant"], a["name"],
               _body(rng, a["name"], True, 600, 40, 80), timeout_ms=90000, full_length=1)
    background("reset", 961000, 1018000, 6)
    p.faults.append({"id": "f-reset", "kind": "RESET", "at_ms": WINDOWS["reset_at"], "target": "busiest",
                     "rule": BUSIEST})

    background("engine-kill", 1021000, 1078000, 8)
    p.faults.append({"id": "f-engine-kill", "kind": "ENGINE_KILL", "at_ms": WINDOWS["engine_kill_at"],
                     "target": "busiest", "rule": BUSIEST})

    # wipe: cold requests just before the node goes down, so that their downloads are cut; up after 20 s.
    for j, a in enumerate(by_role["wipe"]):
        p.call("wipe", "wipe-cold", 1083900 + j * 10, a["tenant"], a["name"],
               _body(rng, a["name"], True, 64, 20, 60), timeout_ms=60000)
        for t in (1110000, 1130000):
            p.call("wipe", "wipe-cold-after", t + j * 100, a["tenant"], a["name"],
                   _body(rng, a["name"], True, 32, 20, 60), timeout_ms=60000)
    # The wipe-phase background names the 8 long-stream adapters (hot[:8]): with the 8 wipe adapters, 4 new
    # versions and the 2 standing pins it fits the 24 slots left during the outage, so adapter loads around
    # the outage (REC-002) come from the outage and recovery, not from Zipf cache misses.
    background("wipe", 1081000, 1198000, 10, pool=hot[:8])
    p.faults.append({"id": "f-node-down", "kind": "NODE_DOWN", "at_ms": WINDOWS["node_down_at"],
                     "until_ms": WINDOWS["node_up_at"], "target": "busiest", "rule": BUSIEST})

    # service kills on ctl, then usage queries.
    background("service-kill", 1201000, 1258000, 6)
    for j, t in enumerate(WINDOWS["service_kills"]):
        p.faults.append({"id": "f-service-kill-%d" % j, "kind": "SERVICE_KILL", "at_ms": t, "target": "ctl",
                         "rule": "service %d of the node agent's list on ctl, sorted by name" % j})
    for tenant in TENANTS:
        p.op("quiesce", 1272000 + TENANTS.index(tenant) * 100, tenant, "usage", body={"window": "trial"})
    for k in range(20):
        a = hot[k]
        p.call("quiesce", "metrics-probe", 1296000 + k * 200, a["tenant"], a["name"],
               _body(rng, a["name"], False, 8, 8, 16))
    for j, client in enumerate(("sdk-python", "sdk-java")):
        p.op("quiesce", 1305000 + j * 500, "birch", "usage", body={"window": "trial"}, client=client)
    # Ids count up in the order of this function. The executor orders by at_ms.
    add_preemption(p, by_role["storm"][:32])
    add_deletion_races(p, by_role["pressure"][:12])
    add_transfer_faults(p, by_role["pressure"][12:20], by_role["pressure"][20:32])
    add_engine_loss(p, churn[:3])
    add_node_loss(p, chosen[2:], by_role["wipe"][:4])
    add_service_crashes(p, hot[:4])
    return {"schema": SCHEMA, "seed": seed, "phases": PHASES, "windows": WINDOWS,
            "catalog": adapters, "calls": p.calls, "admin": p.admin, "faults": p.faults}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--summary", action="store_true")
    args = parser.parse_args()
    value = plan(args.seed)
    if args.summary:
        phases = {}
        for call in value["calls"]:
            phases[call["phase"]] = phases.get(call["phase"], 0) + 1
        print(json.dumps({"seed": args.seed, "adapters": len(value["catalog"]), "calls": phases,
                          "admin": len(value["admin"]), "faults": [f["kind"] for f in value["faults"]]}))
        return
    for kind in ("catalog", "admin", "calls", "faults"):
        for row in value[kind]:
            print(json.dumps({"kind": kind, **row}, separators=(",", ":"), ensure_ascii=False))


if __name__ == "__main__":
    main()
