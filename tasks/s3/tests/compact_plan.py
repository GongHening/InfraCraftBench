"""Translate the immutable case matrix to the single-host fixture."""
from copy import deepcopy

from plan import cases, invalid_jobs


def case_matrix():
    result = []
    for original in cases():
        case = deepcopy(original)
        job = case["job"]
        if case["id"] == "sut-clean-31":
            # JSON Schema maxLength counts Unicode characters, not UTF-8 bytes.
            case["fallback_name"] = job["name"]
            job["name"] = "训练" * 48
        compact = case["kind"] not in {"clean", "mixed"}
        if compact:
            job["max_steps"] //= 5
            job["checkpoint"]["interval_steps"] //= 5
        job["state_pad_mb"] = 16
        job["ckpt_quota_gb"] = {8.0: .225, 12.0: .350, 16.0: .350}[job["ckpt_quota_gb"]]
        for fault in case["faults"]:
            if compact:
                for step in ("trigger_step", "checkpoint_step", "release_step"):
                    if fault.get(step) is not None:
                        fault[step] //= 5
                if "duration_seconds" in fault:
                    fault["duration_seconds"] = max(2, fault["duration_seconds"] / 5)
        case["timeout_seconds"] = 180 if compact else 480
        case["cleanup_observation_seconds"] = 7
        result.append(case)
    return result


def stop_case():
    """One job that every node is told to stop while its ranks train. It belongs to S3-DEPLOY alone."""
    case = deepcopy(next(case for case in case_matrix() if case["kind"] == "quota"))
    seed = case["job"]["seed"]
    case.update(id=f"stop-running-{seed}", kind="stop_running", timeout_seconds=90)
    return case


def invalid_matrix():
    result = invalid_jobs()
    for probe in result:
        body = probe["body"]
        if probe["id"] != "invalid-state_pad_mb":
            body["state_pad_mb"] = 16
        if probe["id"] != "invalid-ckpt_quota_gb":
            body["ckpt_quota_gb"] = .350
        if probe["id"] != "invalid-max_steps":
            body["max_steps"] //= 5
        if probe["id"] != "invalid-interval":
            body["checkpoint"]["interval_steps"] //= 5
    valid = next(case for case in case_matrix() if case["id"] == "sut-clean-31")["job"]
    for name, change in (("unknown_field", {"gpu_type": "none"}), ("max_steps_type", {"max_steps": "44"}),
                         ("name_length", {"name": "训" * 97})):
        result.append({"id": "invalid-" + name, "body": {**valid, **change}, "status": 400})
    return result
