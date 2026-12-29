"""Extract measured values only from complete, successful evaluator records."""
import math


# A family filter selects one operation of a multi-family check. The check
# itself must still have passed across every required family and seed.
SOURCES = {
    "client_build_s": (None, "duration_s"),
    "sdk_retry_wait_s": (None, "detail.retry_wait_s"),
    "deployment_startup_s": ("steady", "detail.startup_s"),
    "marker_p95_s": (None, "detail.p95_s"),
    "marker_max_s": (None, "detail.max_s"),
    "partition_catchup_s": (None, "detail.catchup_s"),
    "partition_write_gap_s": (None, "detail.max_gap_s"),
    "partition_inference_success": (None, "detail.success"),
    "switchover_write_gap_s": (None, "detail.write_gap_s"),
    "switchover_completion_s": (None, "detail.completed_s"),
    "switchover_inference_success": (None, "detail.success"),
    "switchover_first_step_s": (None, "detail.first_step_s"),
    "failover_rto_s": (None, "detail.rto_s"),
    "failover_inference_success": (None, "detail.success"),
    "failover_first_step_s": (None, "detail.first_step_s"),
    "device_fault_inference_success": (None, "detail.success"),
    "failback_write_gap_s": (None, "detail.failback.write_gap_s"),
    "failback_completion_s": (None, "detail.failback.completed_s"),
    "drill_write_gap_s": ("switchover", "detail.write_gap_s"),
    "drill_completion_s": ("switchover", "detail.completed_s"),
    "commit_span_export_s": (None, "detail.commit_export_s"),
    "apply_span_export_s": (None, "detail.apply_export_s"),
    "upgrade_inference_success": (None, "pinned_native.detail.success"),
    "mixed_version_marker_max_s": (None, "pinned_native.detail.max_s"),
    "upgrade_negotiation_s": (None, "command_deadline.detail.negotiation_s"),
    "rejected_batch_recovery_s": (None, "detail.max_recovery_s"),
}


def _measurement(item, path):
    for key in path.split("."):
        if not isinstance(item, dict) or key not in item:
            return None
        item = item[key]
    if type(item) in (int, float) and 0 <= item < math.inf:
        return item
    return None


def collect_metrics(rows, definitions, policy):
    """Take the worst observed value, without substituting for missing evidence."""
    checks = {row["id"]: row for row in rows}
    declared = {check["id"]: check for check in definitions}
    result = {}
    for name, rule in policy.items():
        identity = rule["check"]
        check, definition = checks.get(identity), declared.get(identity)
        if not definition or not definition["gate"] or not check or not check["gate"] or check["status"] != "PASS":
            continue
        items = check.get("detail")
        if not isinstance(items, list) or not items or not all(
                isinstance(item, dict) and item.get("status") == "PASS" for item in items):
            continue
        required = {(family, seed) for family in definition.get("cases", [None]) for seed in definition["seeds"]}
        actual = {(item.get("family"), item.get("seed")) for item in items}
        if actual != required or len(items) != len(required):
            continue
        family, path = SOURCES[name]
        samples = [_measurement(item, path) for item in items if family is None or item.get("family") == family]
        if samples and None not in samples:
            result[name] = (max if rule["direction"] == "lower" else min)(samples)
    return result
