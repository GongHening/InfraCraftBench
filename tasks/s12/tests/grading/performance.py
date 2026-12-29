"""Per-seed observations shared by the native grader and the single-host adapter."""
import json
import math
from pathlib import Path


VOLUME_WARM_MIN = 30
ADAPTER_STREAM_MIN = 20
STEADY_GAP_MIN = 5000
RESET_STREAM_MIN = 8


def measurements(by_check, seeds):
    """Keep the worst observed seed for each metric, as correctness holds for every seed.

    A missing value is never a zero. Conditional populations may exist on only some
    seeds. Never reduce a partial run or substitute the value of a failed predicate.
    """
    rules = json.loads((Path(__file__).resolve().parents[1] / "performance.json").read_text())
    out = {}
    for name, rule in rules.items():
        rows = by_check.get(rule["check"], {})
        if any(seed not in rows or rows[seed][0] != "PASS" for seed in seeds):
            continue
        values = [rows[seed][1].get(name) for seed in seeds]
        if rule.get("optional"):
            values = [value for value in values if value is not None]
        if values and all(type(v) in (float, int) and math.isfinite(v) and v >= 0 for v in values):
            out[name] = (max if rule["direction"] == "lower" else min)(values)
    return out


def _no_volume_population(detail):
    count = detail.get("volume_warm_samples")
    missing = detail.get("cold_with_missing_snapshots")
    population = detail.get("volume-warm", {})
    return (type(count) is int and 0 <= count < VOLUME_WARM_MIN
            and type(missing) is int and missing == 0
            and isinstance(population, dict) and population.get("n", 0) == count)


def _no_adapter_population(detail):
    samples = detail.get("gap_samples")
    largest = detail.get("max_adapter_streams")
    # A zero median can make a ratio undefined even when an eligible adapter exists.
    return (type(samples) is int and samples >= STEADY_GAP_MIN
            and type(largest) is int and 0 <= largest < ADAPTER_STREAM_MIN
            and detail.get("worst_adapter_median_ms", "missing") is None)


def _no_reset_content(detail):
    streams = detail.get("streams")
    completed = detail.get("complete_before_reset")
    return (type(streams) is int and streams >= RESET_STREAM_MIN
            and type(completed) is int and completed == streams)


CONDITIONAL = {
    "S12-LOD-002": ("volume_warm_ttft_p95_ms", _no_volume_population,
                    f"Fewer than {VOLUME_WARM_MIN} volume-warm requests with complete snapshot coverage."),
    "S12-BAT-001": ("adapter_gap_ratio", _no_adapter_population,
                    f"No adapter had {ADAPTER_STREAM_MIN} streams with token gaps in the steady window."),
    "S12-REC-003": ("reset_resume_max_ms", _no_reset_content,
                    "All affected streams delivered every token before Reset."),
}


def optional_evidence(by_check, seeds, metrics, *, reference):
    """Only positive evidence from every successful reference seed can excuse a missing metric."""
    diagnostics, exemptions = {}, {}
    for owner, (name, absent, reason) in CONDITIONAL.items():
        rows = by_check.get(owner, {})
        if not seeds or any(seed not in rows or rows[seed][0] != "PASS" for seed in seeds):
            continue
        details = {str(seed): rows[seed][1] for seed in seeds}
        if not all(isinstance(d, dict) for d in details.values()):
            continue
        diagnostics[owner] = details
        if reference and name not in metrics and all(d.get(name) is None and absent(d) for d in details.values()):
            exemptions[name] = reason
    result = {"performance_diagnostics": diagnostics}
    if exemptions:
        result["performance_exemptions"] = exemptions
    return result
