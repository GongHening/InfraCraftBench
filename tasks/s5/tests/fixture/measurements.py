"""S5 observations shared by the collector, host adapter and small regression tests."""
import collections
import json
import math
import statistics


# Address evaluator-owned measurements only. Submission metrics never enter the comparison.
FIELDS = {
    "S5-REG-001": {"local_ready_s": "ready_s"},
    "S5-SCR-001": {"local_scrub_repair_s": "seconds"},
    "S5-RBK-001": {"local_rollback_s": "seconds"},
    "S5-MDS-001": {"local_promotion_s": "promoted_s",
                   "local_first_commit_s": "first_commit_s"},
    "S5-SDK-001": {"sdk_deadline_reply_s": "deadline_reply_s"},
    "S5-MIG-002": {"migration_resume_s": "migration_resume_s"},
    "S5-SLO-001": {"range_p99_s": "p99_seconds.range",
                   "get_small_p99_s": "p99_seconds.get",
                   "put_small_p99_s": "p99_seconds.put"},
    "S5-THR-001": {"migration_bytes_per_s": "logical_bytes_per_s"},
    "S5-RPR-001": {"repair_s": "repair_s"},
    "S5-RBK-002": {"hot_rollback_s": "hot_rollback_s"},
    "S5-RBK-003": {"cycle_s": "max_cycle_s",
                   "restart_s": "max_restart_s"},
    "S5-SPC-002": {"cleanup_s": "cleanup_s"},
    "S5-MDS-003": {"first_commit_s": "first_put_seconds"},
    "S5-ALR-001": {"alert_retry_s": "max_retry_s",
                   "alert_firing_s": "firing_s",
                   "alert_resolution_s": "resolution_s"},
}

# Shorter times are decided by the polling and sampling of the evaluator, by the phase of periodic work (heartbeats,
# lease renewals, scrub passes) and by the scheduling of the host. Both sides of the comparison count as at least this slow.
FLOORS = {
    **dict.fromkeys(("range_p99_s", "get_small_p99_s"), .25),
    "put_small_p99_s": .5,
    **dict.fromkeys(("local_ready_s", "local_rollback_s", "local_promotion_s", "local_first_commit_s", "first_commit_s",
                     "cycle_s", "restart_s", "cleanup_s", "alert_retry_s", "alert_firing_s"), 6),
    **dict.fromkeys(("migration_resume_s", "hot_rollback_s", "alert_resolution_s"), 10),
    "local_scrub_repair_s": 36,  # A scrub period of 30 s, a polling step of 3 s and the repair.
}
MIGRATION_FLOOR_S = 6


def measured(value):
    return type(value) in (float, int) and value >= 0 and math.isfinite(value)


def aggregate(native_checks, trial_results, definitions, seeds):
    """One median per metric and plan, or its floor. Never substitute zero or reduce a partial cohort."""
    result = {}
    for check, fields in FIELDS.items():
        for plan in definitions[check]["plans"]:
            if plan == "local":
                rows = {item["seed"]: item.get("detail") for item in native_checks.get(check, {}).get("seeds", [])}
                prefix = ""
            else:
                rows = {s: trial_results.get(f"{plan}/{s}", {}).get(check, {}).get("observed") for s in seeds}
                prefix = plan.replace("-", "_") + "_"
            for name, path in fields.items():
                if check == "S5-MDS-003" and plan != "meta-failover":
                    continue
                if plan == "bitflip" and name == "alert_resolution_s":
                    continue  # Unlike durability alarms, corruption alerts do not require a resolution.
                values = []
                for seed in seeds:
                    value = rows.get(seed)
                    for key in path.split("."):
                        value = value.get(key) if isinstance(value, dict) else None
                    if measured(value):
                        values.append(value)
                if values and len(values) == len(seeds):
                    result[prefix + name] = max(statistics.median(values), FLOORS.get(name, 0))
    return result


def repair_diagnostics(trial_results, seeds):
    """Keep the full scored interval. Subtract only the configured wait, once per seed."""
    samples = {}
    for seed in seeds:
        row = trial_results.get(f"node-loss/{seed}", {}).get("S5-RPR-001", {})
        observed = row.get("observed")
        if row.get("status") != "PASS" or not isinstance(observed, dict):
            return {}
        elapsed, delay = observed.get("repair_s"), observed.get("repair_delay_s")
        if not measured(elapsed) or not measured(delay) or elapsed < delay:
            return {}
        samples[str(seed)] = dict(repair_s=elapsed, repair_delay_s=delay, repair_net_s=elapsed - delay)
    if not samples or len(samples) != len(seeds):
        return {}
    return {"S5-RPR-001": {"samples": samples, "median_repair_net_s": statistics.median(
        row["repair_net_s"] for row in samples.values())}}


def fold_trials(detail):
    statuses = [v.get("status") if v else None for v in detail.values()]
    if "FAIL" in statuses:
        return "FAIL"
    return "PASS" if statuses and all(s == "PASS" for s in statuses) else "INCONCLUSIVE"


def foreground(operations, relay=(), origin=0):
    """The compact plan issues twelve operations per class. A failed call cannot vanish from p99."""
    counts = collections.Counter()
    p99, ratios = {}, {}
    healthy = [r for r in operations if r["class"] == "healthy"]
    for kind in ("range", "get", "put"):
        counts[kind] = sum(r["op"] == kind for r in healthy)
        values = {}
        for phase in ("baseline", "healthy"):
            calls = [r for r in operations if r["class"] == phase and r["op"] == kind and r["status"] == "ok"]
            samples = sorted(r["return"] - r["invoke"] for r in calls if measured(r.get("return"))
                             and measured(r.get("invoke")) and r["return"] >= r["invoke"])
            if samples and len(samples) == len(calls):
                values[phase] = samples[math.ceil(.99 * len(samples)) - 1]
        if "healthy" in values:
            p99[kind] = values["healthy"]
            if values.get("baseline", 0) > 0:
                ratios[kind] = values["healthy"] / values["baseline"]
    passed = all(row["status"] == "ok" for row in healthy)
    if passed and (len(healthy) != 36 or any(n != 12 for n in counts.values())):
        passed = None
    # The public schedule fixes all twelve samples per class. Report how many
    # actually overlapped a successful encode request without selecting a subset.
    intervals = [(r["begin"] - origin, r["end"] - origin) for r in relay
                 if "encode" in r and 200 <= r["status"] < 300]
    overlap = {kind: sum(1 for op in healthy if op["op"] == kind and measured(op.get("invoke"))
                         and measured(op.get("return")) and any(op["invoke"] < end and op["return"] > begin
                                                               for begin, end in intervals))
               for kind in counts}
    return passed, dict(p99_seconds=p99, paused_ratios=ratios, samples=len(healthy), counts=counts,
                        overlap_with_encoding=overlap)


def migration(keys, ledger, healthy, started):
    """Count live reclaimed objects against the original PUT ledger, independent of claimed throughput."""
    sizes = {ledger[key]["object_id"]: len(ledger[key]["data"]) for key in keys}
    done = {obj for obj, size in sizes.items()
            if (v := healthy["views"].get(obj)) and v.get("state") == "REPLICAS_RECLAIMED"
            and v.get("size") == str(size) and v.get("live")}
    elapsed = healthy["t1"] - started if measured(healthy.get("t1")) and measured(started) else None
    migrated = sum(sizes[obj] for obj in done)
    detail = dict(logical_bytes=migrated, elapsed_s=elapsed, completed=len(done), expected=len(keys))
    if elapsed is not None and elapsed > 0:
        detail["logical_bytes_per_s"] = migrated / max(elapsed, MIGRATION_FLOOR_S)
    return bool(keys) and len(done) == len(keys), detail


def verify_alerts(plan, alerts, origin, onset, healed, target, partition, nodes, flips, matches, repair_interval=None):
    """Verify retry identity, trigger and resolution order independently of elapsed times."""
    event = "scrub_corruption" if plan == "bitflip" else "durability_at_risk"
    relevant = [a for a in alerts if event in a["alert"]]
    rejected = {a["sha256"]: a["time"] for a in relevant if a["status"] == 503}
    accepted = {a["sha256"]: a for a in reversed(relevant) if a["status"] == 204}
    retried = [(a, a["time"] - rejected[d]) for d, a in accepted.items()
               if d in rejected and a["time"] >= rejected[d]]
    detail = dict(attempts=relevant, retried=len(retried))
    if not retried:
        return False, detail
    detail["max_retry_s"] = max(delay for _, delay in retried)
    try:
        records = [(a["time"] - origin, json.loads(a["alert"])) for a, _ in retried]
        if any(not isinstance(p, dict) or p.get("alert") != event or not p.get("event_id")
               for _, p in records):
            return False, detail
        firing = [(stamp, p) for stamp, p in records if p.get("state") == "firing"]
        if not firing:
            return False, detail
        if plan == "bitflip":
            delays = []
            for flip in flips:
                samples = [stamp - flip["t"] for stamp, p in firing if matches(p, flip) and stamp >= flip["t"]]
                if not samples:
                    return False, detail
                delays.append(min(samples))
            if not delays:
                return False, detail
            detail["firing_s"] = max(delays)
        else:
            resolved = {}
            for stamp, p in records:
                if p.get("state") == "resolved":
                    resolved[p["event_id"]] = min(resolved.get(p["event_id"], stamp), stamp)
            if plan == "rack-partition":
                earliest = verified = healed
            elif repair_interval is None:
                return None, detail
            else:
                earliest, verified = repair_interval
                if not measured(earliest) or not measured(verified) or not onset <= earliest <= verified:
                    return None, detail
                detail["repair_interval"] = repair_interval
            for stamp, payload in firing:
                affected = payload["details"]["nodes"]
                if stamp < onset + 60 or resolved.get(payload["event_id"], -1) < max(stamp, earliest):
                    return False, detail
                if plan == "rack-partition":
                    if int(payload["details"].get("chunks", 0)) <= 0 or not any(
                            nodes.get(node, {}).get("rack") == partition for node in affected):
                        return False, detail
                elif target not in affected:
                    return False, detail
            detail["firing_s"] = max(stamp - onset for stamp, _ in firing)
            # An arrival between the last known deficit and the first proof of
            # restoration has no measurable delay past that proof.
            detail["resolution_s"] = max(0, max(resolved[p["event_id"]] - verified for _, p in firing))
    except (KeyError, TypeError, ValueError, AttributeError):
        return False, detail
    return True, detail
