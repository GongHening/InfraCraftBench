"""Deterministic evaluator requests. No services or training run on import."""
from __future__ import annotations
from copy import deepcopy

SEEDS = [17]
CHECKPOINT_INTERVAL = 10
CASE_TIMEOUT = 600
FAULT_EXTENSION = 120


def job(seed=17, steps=61, policy="retry", interval=CHECKPOINT_INTERVAL, keep_last=3):
    return {"name": "gpt-" + str(seed), "tenant": "default", "team": "default",
            "script": "/opt/idd/train/train.py", "args": [], "world_size": 4,
            "max_steps": steps, "seed": seed, "checkpoint": {"interval_steps": interval, "keep_last": keep_last},
            "on_checkpoint_error": policy, "priority": 0, "data": "corpus-v1"}


def signals(*points, kind="SIGKILL"):
    """Signals to one job in the order of their delivery: (target, phase, step).

    The target is a rank, `runner` for the controller daemon, or `nodes` for a loss of power on all nodes:
    every process of the platform at once, /tmp, and what was never flushed to the shared volume."""
    return [{"kind": kind, "target": "worker" if type(target) is int else target,
             "rank": target if type(target) is int else None, "phase": phase, "trigger_step": trigger}
            for target, phase, trigger in points]


def cases():
    result = []
    for seed in SEEDS:
        for world in (1, 2, 4):
            config = job(seed, 61 if world == 4 else 41)
            config["world_size"] = world
            result.append({"id": f"single-{seed}-w{world}", "kind": "single", "job": config, "faults": []})
        # The controller during compute; one rank during compute and then the controller while it starts the
        # next cohort. Hold the fourth distinct launch target so a sequential launcher can make progress.
        *kills, relaunch = signals(("runner", "step_compute", 19), (1, "step_compute", 45), ("runner", "relaunch", 45))
        result.append({"id": f"kill-{seed}-1", "kind": "kill", "job": job(seed),
                       "faults": [*kills, {**relaunch, "hold_order": 4}]})
        # With one checkpoint to keep, around three publications: just after the directory got its name, after
        # a commit that holds the first evaluation's RNG state, and between the last commit and the final model.
        # The interval keeps the last two commits apart: the evaluator has to copy each one before it is deleted.
        result.append({"id": f"kill-{seed}-6", "kind": "kill", "job": job(seed, interval=13, keep_last=1),
                       "faults": signals((0, "published", 38), (3, "after_commit", 51), (0, "completion", 60))})
        # Two losses of power: between two checkpoints, and when a checkpoint has its name but no flush of it.
        # A second job is submitted right before the first one and cancelled between the two.
        result.append({"id": f"power-{seed}", "kind": "power", "job": job(seed, interval=7, keep_last=2),
                       "faults": signals(("nodes", "step_compute", 31), ("nodes", "published", 48))})
        # The manifest of the only checkpoint first, which no longer parses then; later a shard of each
        # of the two newest of three.
        result.append({"id": f"corrupt-{seed}-2", "kind": "corruption", "job": job(seed),
                       "faults": [{"kind": "corrupt_then_kill", "trigger_step": trigger, "steps": steps,
                                   "file": name, "byte": byte}
                                  for trigger, steps, name, byte in ((11, [9], "manifest.json", "first"),
                                                                     (31, [29, 19], "optim.safetensors", "middle"))]})
        for policy in ("retry", "fail"):
            result.append({"id": f"enospc-{policy}-{seed}", "kind": "enospc_" + policy,
                           "job": job(seed, policy=policy),
                           "faults": [{"kind": "ENOSPC", "trigger_step": 19, "release_after_error_s": 5}],
                           "after_fault_actions": ["cancel_failed_rejected", "resume_failed"] if policy == "fail" else []})
        # The volume fills up between two actions: cancel_blocked finds the ranks waiting to write the
        # checkpoint again, with most of the retry interval still ahead.
        result.append({"id": f"operations-{seed}", "kind": "operations", "job": job(seed),
                       "faults": [{"kind": "ENOSPC", "trigger_step": 29, "release_after_error_s": 5}],
                       "actions": ["cancel_pending", "cancel_running", "cancel_again", "resume_cancelled",
                                   "resume_running_rejected", "cancel_blocked", "resume_blocked",
                                   "resume_succeeded_rejected", "cancel_succeeded_rejected"]})
        # Hold rank zero at the manifest flush twice: first stop the writer, then kill a peer.
        # Finally kill the writer during a shard write.
        result.append({"id": f"rank-kill-{seed}-0", "kind": "rank_kill", "job": job(seed),
                       "faults": [*signals((0, "before_publish", 39), kind="SIGSTOP"),
                                  *signals((2, "before_publish", 49), (0, "shard_write", 59))]})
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
    # One partition and one mutation of all commits. Both share a single job budget.
    return {"job": config, "trigger_seconds": CASE_TIMEOUT + 2 * FAULT_EXTENSION,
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
