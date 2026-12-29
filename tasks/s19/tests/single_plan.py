"""Portable workload sizes and fault steps for the same authored case matrix."""
from copy import deepcopy

import plan


def request():
    result = plan.request()
    for case in result["cases"]:
        kind, spec = case["kind"], case["spec"]
        original_steps = spec["max_steps"]
        if kind == "perf":
            spec["max_steps"] = 16
            spec["checkpoint"]["interval_steps"] = 8
        elif kind == "long":
            spec["max_steps"] = 3
            spec["checkpoint"]["interval_steps"] = 3
        elif case["id"] == f"pp-m6-{case['seed']}":
            # Cross the immutable evaluator's step-39 evaluation boundary.
            spec["max_steps"] = 41
        elif kind in ("pipeline", "gpipe", "recompute", "slowlink"):
            spec["max_steps"] = 6
            spec["checkpoint"]["interval_steps"] = 3
        elif kind == "local":
            # Keep evaluation 39, the split at 40 and the independent final evaluation.
            spec["max_steps"] = original_steps
        elif kind == "v1":
            spec["max_steps"] = 6
        else:
            spec["max_steps"] = 12
            spec["checkpoint"]["interval_steps"] = 2 if kind != "crashloop" else 8
            spec["checkpoint"]["keep_last"] = 3
            for fault in case["faults"]:
                if "trigger_step" in fault:
                    fault["trigger_step"] = 4 + fault["trigger_step"] % 3
                    if kind == "corrupt":
                        fault["trigger_step"] = 9
                if kind == "ckptrace" and "checkpoint_step" in fault:
                    fault["checkpoint_step"] = 5
                if kind == "corrupt" and "checkpoint_step" in fault:
                    fault["checkpoint_step"] = 7
        case["original_max_steps"] = original_steps
        case["timeout_seconds"] = 140 + 30 * spec["max_steps"] + 120 * len(case["faults"])
        case["quiescence_seconds"] = 65 if kind in (*plan.FAULT_KINDS, "controller", "cancel") else 3
    return result


def reference_key(spec):
    cfg = plan.normalized(spec)
    return cfg["seed"], cfg["micro_batches"], cfg["seq_len"], cfg["max_steps"]


def comparator_case(case):
    pair = deepcopy(case)
    pair["id"] += "-baseline"
    pair["plan_id"] = case["id"]
    return pair
