"""Joint write-throughput and latency comparison for F1-D5."""
from infracraftbench.scoring.comparison import ReferenceError, compare_scalar, valid_number

W_METRICS = ("w_put_ops_s", "w_put_p99_ms")


def validate_policy(policy):
    for name, direction in zip(W_METRICS, ("higher", "lower")):
        if policy.get(name) != {"check": "F1-D5-SLO-001", "direction": direction}:
            raise ValueError(f"missing or invalid W policy for {name}")


def _windows(data, metrics):
    windows = data.get("performance_windows")
    if not isinstance(windows, list) or len(windows) != 3:
        return None
    for row in windows:
        if (not isinstance(row, dict) or set(row) != {*W_METRICS, "errors"}
                or type(row["errors"]) is not int or row["errors"] < 0
                or not all(valid_number(row[name]) for name in W_METRICS)
                or row["errors"] == 0 and row["w_put_ops_s"] == 0):
            return None
    # The separately reported medians are bound to the three raw windows,
    # but never compared as the basis for awarding credit.
    for name in W_METRICS:
        if not valid_number(metrics.get(name)) or sorted(w[name] for w in windows)[1] != metrics[name]:
            return None
    return windows


def compare_metrics(report, policy, candidate, reference, measured, baseline):
    ref = _windows(reference, baseline)
    if ref is None or sum(row["errors"] == 0 for row in ref) < 2:
        raise ReferenceError("F1-D5 requires three W windows and at least two error-free reference windows")
    sub = _windows(candidate, measured)
    rows = report["windows"] = []
    if sub is not None:
        for i, (c, r) in enumerate(zip(sub, ref), 1):
            metrics = {name: compare_scalar(policy[name], c[name], r[name]) for name in W_METRICS}
            passed = c["errors"] == r["errors"] == 0 and all(m["status"] == "PASS" for m in metrics.values())
            rows.append(dict(window=i, submission_errors=c["errors"], reference_errors=r["errors"],
                             metrics=metrics, status="PASS" if passed else "FAIL"))
    passed = sum(row["status"] == "PASS" for row in rows) >= 2
    for name in W_METRICS:
        row = dict(policy[name], aggregation="joint_2_of_3", reference=baseline[name],
                   status="PASS" if passed else "FAIL", attainment=None)
        if sub is None:
            row["reason"] = "missing or invalid submission W windows"
        else:
            row["submission"] = measured[name]
        report["metrics"][name] = row
