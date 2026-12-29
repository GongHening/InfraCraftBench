# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Conservative lower bound for an independent local MUST violation."""
from collections import Counter
import json

import oracle
from common import MODEL_LOCAL, SEEDS
from proxies import BIN

CHECK = "S9-EGR-001"


def chunk_bytes(obs, release):
    """Count only forwarded release chunks wholly inside the accepted rollout.

    Exclude manifest traffic, failed statuses, injected errors and the margins
    of the grader window. Even this lower bound must exceed the full budget.
    """
    info, = [r for r in obs["rollouts"] if r["label"] == "r2"]
    start, end = info["t_ack"], info["terminal_t"]
    recorded = obs["releases"]["r2"]
    if (obs["infra"] or obs["fatal"] or obs["deploy"]["rc"] != 0
            or recorded["root"] != release.root or recorded["total_bytes"] != release.total_bytes
            or recorded["chunks"] != sorted(release.chunks)
            or info["request"]["version"] != "r2" or info["request"]["model"] != MODEL_LOCAL
            or info["status"] != 201 or info["response"]["root"] != release.root
            or info["root"] != release.root or not 0 <= start < end <= obs["t_end"]):
        return 0
    counts, seen = Counter(), set()
    for r in obs["egress"]:
        if r["seq"] in seen:
            return 0
        seen.add(r["seq"])
        digest = r["digest"]
        if (digest not in release.chunks or r["method"] != "GET" or r["status"] != 200
                or r["path"].split("?", 1)[0] != "/v1/chunks/" + digest
                or r["dst"] != "origin" or r["src"] not in obs["nodes"] or r["injected"]
                or not start <= r["t0"] <= r["t1"] <= end):
            continue
        size = release.chunks[digest][2]
        n = r["body_bytes"]
        if (type(n) is not int or not 0 <= n <= r["upstream_body_bytes"] <= size
                or r["length"] != size or (r["complete"] and (n != size or r["body_sha256"] != digest))):
            return 0
        counts[r["src"]] += n
    # Corroborate each listener's forwarded bytes with its independent
    # per-write accounting. The bins can also include other origin traffic.
    for node, count in counts.items():
        bins = obs["egress_bins"][node + ">origin"]
        if sum(n for k, n in bins.items() if int(start / BIN) <= int(k) <= int(end / BIN)) < count:
            return 0
    return sum(counts.values())


def verified_failure(archive, result):
    if result["status"] != "INCONCLUSIVE" or result["complete"] or result["score_valid"]:
        return None
    gate = next((row for row in result["checks"] if row["id"] == CHECK), None)
    if not gate or not gate["gate"] or gate["status"] != "FAIL":
        return None
    for sample in gate.get("seeds", []):
        seed = sample["seed"]
        if sample["status"] != "FAIL" or seed not in SEEDS:
            continue
        try:
            nonce = (archive / "local-native/local-corpus-key").read_bytes()
            if len(nonce) != 32:
                continue
            release = oracle.local_release(oracle.derive_key(nonce, seed, "r2"), "r2")
        except OSError:
            continue
        for plan in ("basic", "hostile", "crash", "skew"):
            path = f"local-native/local/{seed}/{plan}.json"
            if path not in result["evidence"]:
                continue
            try:
                obs = json.loads((archive / path).read_bytes())
                if (obs["seed"], obs["plan"]) != (seed, plan):
                    continue
                total = chunk_bytes(obs, release)
            except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
                continue  # Incomplete or inconsistent observations cannot prove failure.
            if 2 * total > 3 * release.total_bytes:
                return {"check": CHECK, "evidence": [path, "local-native/local-corpus-key"],
                        "reason": f"{plan} seed {seed}: origin forwarded at least {total} r2 chunk bytes "
                                  f"between acceptance and terminal state, over 1.5 x {release.total_bytes}"}
    return None
