"""Frozen deterministic S3 p000 scenarios; contains no measured outcomes."""
SEEDS = (31, 73, 127)


def job(seed, steps=220, interval=40, keep=2, quota=16.0, error="retry"):
    return {"name": "juniper-s3", "tenant": "default", "team": "default", "script": "/opt/idd/train/train.py",
            "args": [], "world_size": 4, "max_steps": steps, "seed": seed,
            "checkpoint": {"interval_steps": interval, "keep_last": keep}, "on_checkpoint_error": error,
            "priority": 0, "data": "corpus-v1", "state_pad_mb": 1536, "ckpt_quota_gb": quota}


def cases():
    result = []
    def add(kind, seed, config=None, faults=None, role="sut", terminal="COMPLETED"):
        result.append({"id": f"{role}-{kind}-{seed}", "kind": kind, "role": role,
                       "job": config or job(seed), "faults": faults or [],
                       "expected_terminal": terminal, "timeout_seconds": 2400,
                       "cleanup_observation_seconds": 601})
    for seed in SEEDS:
        clean = job(seed, 600, 50)
        add("clean", seed, clean)
        add("clean", seed, clean, role="baseline")
        rank = seed % 4
        for kind, phase in (("kill_snapshot", "after_snapshot_before_return"),
                            ("kill_write", "padding_write_25_percent"),
                            ("kill_publish", "all_files_synced_before_manifest"),
                            ("kill_after", "manifest_durable_before_next_step")):
            add(kind, seed, faults=[{"kind": "SIGKILL", "target": "worker", "rank": rank,
                                    "trigger_step": 79, "phase": phase}])
        for window, phase in (("ack_before", "manifest_before_install"),
                              ("ack_after", "manifest_after_install")):
            add(window, seed, faults=[{"kind": "manifest_ack", "target": "blobstore", "rank": 0,
                                       "trigger_step": 79, "phase": phase, "kill_io_service": True,
                                       "release_after_replacement": window == "ack_before"}])
        add("io_crash", seed, faults=[{"kind": "SIGKILL", "target": "io_service", "rank": None,
                                      "trigger_step": 79, "phase": "padding_write_25_percent"}])
        add("blob_errors", seed, faults=[{"kind": "blob_503", "target": "blobstore", "rank": None,
                                         "trigger_step": 79, "phase": "first_shard_put", "duration_seconds": 12}])
        add("enospc", seed, faults=[{"kind": "ENOSPC", "target": "shared_volume", "rank": None,
                                    "trigger_step": 79, "phase": "padding_write_25_percent", "duration_seconds": 12}])
        add("corrupt", seed, faults=[{"kind": "corrupt", "target": "both_tiers", "rank": rank,
                                      "trigger_step": 89, "checkpoint_step": 79,
                                      "file": f"rank-{rank}/padding.bin", "byte_offset": 1048583,
                                      "xor": 128, "phase": "after_step_end"},
                                     {"kind": "SIGKILL", "target": "worker", "rank": rank,
                                      "trigger_step": 90, "phase": "after_step_begin"}])
        add("cleanup_race", seed, faults=[{"kind": "hold_storage", "target": "rank_shard", "rank": rank,
                                            "trigger_step": 79, "phase": "before_fsync", "duration_seconds": 20},
                                           {"kind": "SIGKILL", "target": "worker", "rank": (rank + 1) % 4,
                                            "trigger_step": 80, "phase": "after_step_begin"},
                                           {"kind": "hold_restore", "target": "worker", "rank": rank,
                                            "trigger_step": 39, "phase": "after_first_state_read", "duration_seconds": 15}])
        mixed = [{"kind": "SIGKILL", "target": "worker", "rank": rank, "trigger_step": 43, "phase": "after_step_begin"},
                 {"kind": "blob_503", "target": "blobstore", "rank": None, "trigger_step": 79, "phase": "first_shard_put", "duration_seconds": 12},
                 {"kind": "SIGKILL", "target": "worker", "rank": (rank + 2) % 4, "trigger_step": 163, "phase": "after_step_begin"}]
        add("mixed", seed, faults=mixed)
        add("mixed", seed, faults=mixed, role="reference")
        add("quota", seed, job(seed, keep=1, quota=8.0))
        add("io_fail", seed, job(seed, error="fail"), faults=[{"kind": "ENOSPC", "target": "shared_volume", "rank": None,
                "trigger_step": 79, "phase": "padding_write_25_percent", "duration_seconds": 12}], terminal="FAILED")
        add("cancel", seed, faults=[{"kind": "cancel", "target": "job_api", "rank": None,
                                     "trigger_step": 79, "phase": "padding_write_25_percent"}], terminal="CANCELLED")
    return result


def invalid_jobs():
    baseline = job(SEEDS[0])
    probes = []
    for key, value in (("world_size", 3), ("state_pad_mb", 0), ("ckpt_quota_gb", 0),
                       ("max_steps", 0), ("script", "/bin/true"), ("args", ["--fake"]),
                       ("on_checkpoint_error", "ignore"), ("seed", -1)):
        probes.append({"id": "invalid-" + key, "body": {**baseline, key: value}, "status": 400})
    probes.append({"id": "invalid-interval", "body": {**baseline, "checkpoint": {"interval_steps": 0, "keep_last": 2}}, "status": 400})
    return probes


def request():
    return {"protocol": "s3-driver-v2", "cases": cases(), "invalid_jobs": invalid_jobs(),
            "pair_order": "baseline first for odd seed index; candidate first otherwise",
            "warmup_steps": 20, "warmup_processes_discarded": True,
            "raw_clock": "CLOCK_MONOTONIC of the grading host, shared by all nodes",
            "storage": {"aggregate_bytes_per_second": 400000000, "connection_bytes_per_second": 100000000}}
