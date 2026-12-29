"""Deterministic evaluator requests. No services or training run on import."""
from __future__ import annotations
from copy import deepcopy

SEEDS = [17]
CHECKPOINT_INTERVAL = 10
CASE_TIMEOUT = 600
FAULT_EXTENSION = 120


def job(seed=17, steps=61, policy="retry"):
    return {"name": "gpt-" + str(seed), "tenant": "default", "team": "default",
            "script": "/opt/idd/train/train.py", "args": [], "world_size": 4,
            "max_steps": steps, "seed": seed, "checkpoint": {"interval_steps": CHECKPOINT_INTERVAL, "keep_last": 3},
            "on_checkpoint_error": policy, "priority": 0, "data": "corpus-v1"}


def cases():
    result = []
    for seed in SEEDS:
        for world in (1, 2, 4):
            config = job(seed, 61 if world == 4 else 41)
            config["world_size"] = world
            result.append({"id": f"single-{seed}-w{world}", "kind": "single", "job": config, "faults": []})
        # Exercise both controller recovery during compute and worker recovery after
        # a durable checkpoint containing the first evaluation's RNG state.
        for index, target, phase, trigger in ((1, "runner", "step_compute", 19),
                                              (6, "worker", "after_commit", 49)):
            result.append({"id": f"kill-{seed}-{index}", "kind": "kill", "job": job(seed),
                           "faults": [{"kind": "SIGKILL", "target": target,
                                       "rank": 3 if target == "worker" else None, "phase": phase, "trigger_step": trigger, "point_index": index}]})
        result.append({"id": f"corrupt-{seed}-2", "kind": "corruption", "job": job(seed),
                       "faults": [{"kind": "corrupt_then_kill", "trigger_step": 31,
                                   "steps": [29, 19], "file": "optim.safetensors"}]})
        for policy in ("retry", "fail"):
            result.append({"id": f"enospc-{policy}-{seed}", "kind": "enospc_" + policy,
                           "job": job(seed, policy=policy),
                           "faults": [{"kind": "ENOSPC", "trigger_step": 19, "release_after_error_s": 5}],
                           "after_fault_actions": ["cancel_failed_rejected", "resume_failed"] if policy == "fail" else []})
        result.append({"id": f"operations-{seed}", "kind": "operations", "job": job(seed), "faults": [],
                       "actions": ["cancel_pending", "cancel_running", "cancel_again", "resume_cancelled",
                                   "resume_running_rejected", "resume_succeeded_rejected",
                                   "cancel_succeeded_rejected"]})
        result.append({"id": f"rank-kill-{seed}-0", "kind": "rank_kill", "job": job(seed),
                       "faults": [{"kind": "SIGKILL", "target": "worker", "rank": 0,
                                   "phase": "shard_write", "trigger_step": 59}]})
        for mode, hold, terminal in (("late", 45, "SUCCEEDED"), ("absent", 75, "FAILED"), ("capacity", 0, "FAILED")):
            config = job(seed)
            if mode == "capacity":
                config["world_size"] = 8
            result.append({"id": f"gang-{mode}-{seed}", "kind": "gang_late" if mode == "late" else "gang_fail",
                           "job": config, "expected_terminal": terminal,
                           "faults": [{"kind": "hold_slot", "slot": 3, "hold_seconds": hold, "mode": mode}]})
    return result


def invalid_jobs():
    result = []
    baseline = job()
    for field in baseline:
        value = deepcopy(baseline)
        del value[field]
        result.append({"id": "missing-" + field, "job": value})
    for field, invalid in {"name": ["", 4], "tenant": ["other"], "team": ["other"],
                           "script": ["/tmp/train.py"], "args": [["--fake"]],
                           "world_size": [0, 3, 5, 16, True, "4", {"min": 1, "max": 4}], "max_steps": [0, 10001, True, 1.5],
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
                   {"id": "duplicate-yaml-key", "raw": "name: one\nname: two\n"}])
    return result


def protocol_probes():
    result = [{"id": "missing-" + command, "argv": [command, "missing-job", "--json"],
               "exit_code": 3, "code": "NOT_FOUND"}
              for command in ("status", "logs", "metrics", "checkpoints", "events", "cancel", "resume")]
    result += [{"id": "unknown-command", "argv": ["unknown", "--json"], "exit_code": 2, "code": "INVALID_ARGUMENT"},
               {"id": "invalid-limit", "argv": ["metrics", "$JOB", "--limit", "0", "--json"],
                "exit_code": 2, "code": "INVALID_ARGUMENT"},
               {"id": "excessive-limit", "argv": ["events", "$JOB", "--limit", "1001", "--json"],
                "exit_code": 2, "code": "INVALID_ARGUMENT"},
               {"id": "unknown-flag", "argv": ["metrics", "$JOB", "--unknown", "1", "--json"],
                "exit_code": 2, "code": "INVALID_ARGUMENT"}]
    return result


def http_error_probes():
    return [{"path": "/api/v1/jobs/missing-job", "status": 404, "code": "NOT_FOUND"},
            {"path": "/api/v1/jobs/$JOB/metrics?limit=0", "status": 400, "code": "INVALID_ARGUMENT"}]


def recovery_trials():
    """One two-rank job on the probe deployment: its ranks lose each other, later every checkpoint is corrupt."""
    config = job(steps=41)
    config["world_size"] = 2
    return {"job": config, "trigger_seconds": 120,
            "fault": {"kind": "partition", "rank": 1, "trigger_step": 11, "duration_seconds": 20}}


def request():
    return {"protocol": "f3-d3-driver-v1", "task": "F3-D3", "seeds": SEEDS, "cases": cases(),
            "invalid_jobs": invalid_jobs(), "protocol_probes": protocol_probes(),
            "http_error_probes": http_error_probes(), "recovery_trials": recovery_trials(),
            "readiness_seconds": 30, "case_timeout_seconds": CASE_TIMEOUT,
            "extra_seconds_per_fault": FAULT_EXTENSION, "resource_limits": {"controller": {"cpus": 2, "memory_bytes": 4 * 1024**3},
                "worker": {"count": 4, "cpus": 1, "memory_bytes": 4 * 1024**3}, "shared_bytes": 2 * 1024**3},
            "loader_probes": [{"seed": seed, "world_size": world, "epochs": [0, 1, 2]}
                              for seed in SEEDS for world in (1, 2, 4)]}
