"""Deterministic evaluator requests. No services or training run on import."""
from __future__ import annotations
from copy import deepcopy
import json

SEEDS = [17]
CHECKPOINT_INTERVAL = 10
CASE_TIMEOUT = 600
FAULT_EXTENSION = 120


def job(seed=17, steps=61, policy="retry", interval=CHECKPOINT_INTERVAL, keep_last=3):
    return {"name": "gpt-" + str(seed), "tenant": "default", "team": "default",
            "script": "/opt/idd/train/train.py", "args": [], "world_size": 1,
            "max_steps": steps, "seed": seed, "checkpoint": {"interval_steps": interval, "keep_last": keep_last},
            "on_checkpoint_error": policy, "priority": 0, "data": "corpus-v1"}


def kills(*points):
    """SIGKILLs of one job in the order of their delivery: (target, phase, step). The target `node` is a
    loss of power: every process of the platform at once, /tmp, and what was never flushed."""
    return [{"kind": "SIGKILL", "target": target, "phase": phase, "trigger_step": trigger}
            for target, phase, trigger in points]


def cases():
    result = []
    for seed in SEEDS:
        result.append({"id": f"single-{seed}", "kind": "single", "job": job(seed), "faults": []})
        # Before the first step; the runner during compute; the worker during compute and then the
        # runner while it puts the replacement of that worker in place.
        result.append({"id": f"kill-{seed}-1", "kind": "kill", "job": job(seed), "faults": kills(
            ("worker", "initialization", 0), ("runner", "step_compute", 19),
            ("worker", "step_compute", 35), ("runner", "relaunch", 35))})
        # With one checkpoint to keep, around four publications: while the shards are written, just
        # after the directory got its name, after a commit that holds the first evaluation's RNG
        # state, and between the last commit and the final model.
        result.append({"id": f"kill-{seed}-6", "kind": "kill", "job": job(seed, keep_last=1), "faults": kills(
            ("worker", "publication", 29), ("worker", "published", 39),
            ("worker", "after_commit", 49), ("worker", "completion", 60))})
        # Power losses: once between two checkpoints, once while shards are being written. A second job is
        # submitted right before the first one, and cancelled between the two.
        result.append({"id": f"power-{seed}", "kind": "power", "job": job(seed, interval=7, keep_last=2),
                       "faults": kills(("node", "step_compute", 31), ("node", "publication", 48))})
        # The manifest of the only checkpoint first, which no longer parses then; later a shard of each
        # of the two newest of three.
        result.append({"id": f"corrupt-{seed}-2", "kind": "corruption", "job": job(seed),
                       "faults": [{"kind": "corrupt_then_kill", "trigger_step": trigger, "steps": steps,
                                   "file": name, "byte": byte}
                                  for trigger, steps, name, byte in ((11, [9], "manifest.json", "first"),
                                                                     (31, [29, 19], "optim.safetensors", "middle"))]})
        for policy in ("retry", "fail"):
            faults = [{"kind": "ENOSPC", "trigger_step": 19, "release_after_error_s": 5}]
            if policy == "retry":
                # Still full at the first retry, so that the retry has to be repeated.
                faults.append({"kind": "ENOSPC", "trigger_step": 39, "release_after_error_s": 75})
            result.append({"id": f"enospc-{policy}-{seed}", "kind": "enospc_" + policy,
                           "job": job(seed, policy=policy),
                           "faults": faults,
                           "after_fault_actions": ["resume_failed"] if policy == "fail" else []})
        # The volume fills up between two actions: cancel_blocked finds the worker waiting to write the
        # checkpoint again, with most of the retry interval still ahead.
        result.append({"id": f"operations-{seed}", "kind": "operations", "job": job(seed),
                       "faults": [{"kind": "ENOSPC", "trigger_step": 29, "release_after_error_s": 5}],
                       "actions": ["cancel_pending", "cancel_running", "cancel_again", "resume_cancelled",
                                   "resume_running_rejected", "cancel_blocked", "resume_blocked",
                                   "resume_succeeded_rejected", "cancel_succeeded_rejected"]})
    return result


def yaml_probe():
    """A complete job with a quoted name and a flow mapping using YAML keys."""
    value = dict(job(), name="trial #2")
    lines = []
    for key, field in value.items():
        if key == "checkpoint":
            rendered = "{" + ", ".join(f"{k}: {v}" for k, v in field.items()) + "}"
        else:
            rendered = json.dumps(field)
        lines.append(f"{key}: {rendered}\n")
    return {"raw": "".join(lines), "job": value}


def invalid_jobs():
    result = []
    baseline = job()
    for field in baseline:
        value = deepcopy(baseline)
        del value[field]
        result.append({"id": "missing-" + field, "job": value})
    for field, invalid in {"name": ["", 4], "tenant": ["other"], "team": ["other"],
                           "script": ["/tmp/train.py"], "args": [["--fake"]],
                           "world_size": [0, 2, True, "1"], "max_steps": [0, 10001, True, 1.5],
                           "seed": [-1, 2**63, True], "checkpoint": [None, {}, {"interval_steps": 0, "keep_last": 3},
                           {"interval_steps": 25, "keep_last": 0}, {"interval_steps": 25, "keep_last": 17}],
                           "on_checkpoint_error": ["ignore"], "priority": [1], "data": ["fake"]}.items():
        for index, item in enumerate(invalid):
            value = deepcopy(baseline)
            value[field] = item
            result.append({"id": f"invalid-{field}-{index}", "job": value})
    value = deepcopy(baseline)
    value["unknown"] = 1
    result.extend([{"id": "unknown-field", "job": value}, {"id": "bad-json", "raw": "{broken"},
                   {"id": "duplicate-yaml-key", "raw": yaml_probe()["raw"] + "name: duplicate\n"}])
    return result


def protocol_probes():
    result = [{"id": "missing-" + command, "argv": [command, "missing-job", "--json"],
               "exit_code": 3, "code": "NOT_FOUND"}
              for command in ("status", "logs", "metrics", "checkpoints", "events", "cancel", "resume")]
    result += [{"id": "unknown-command", "argv": ["unknown", "--json"], "exit_code": 2, "code": "INVALID_ARGUMENT"},
               {"id": "invalid-limit", "argv": ["metrics", "$JOB", "--limit", "0", "--json"],
                "exit_code": 2, "code": "INVALID_ARGUMENT"},
               {"id": "unknown-flag", "argv": ["status", "$JOB", "--unknown", "--json"],
                "exit_code": 2, "code": "INVALID_ARGUMENT"}]
    return result


def http_error_probes():
    return [{"id": "http-missing-job", "method": "GET", "path": "/api/v1/jobs/missing-job",
             "http_status": 404, "code": "NOT_FOUND"},
            {"id": "http-invalid-limit", "method": "GET", "path": "/api/v1/jobs/$JOB/metrics?limit=0",
             "http_status": 400, "code": "INVALID_ARGUMENT"}]


def request():
    return {"protocol": "f3-d2-driver-v1", "task": "F3-D2", "seeds": SEEDS, "cases": cases(),
            "invalid_jobs": invalid_jobs(), "valid_yaml": yaml_probe(), "protocol_probes": protocol_probes(),
            "http_error_probes": http_error_probes(), "readiness_seconds": 30, "selftest_seconds": 300, "case_timeout_seconds": CASE_TIMEOUT,
            "extra_seconds_per_fault": FAULT_EXTENSION, "resource_limits": {"cpus": 2, "memory_bytes": 8 * 1024**3}}
