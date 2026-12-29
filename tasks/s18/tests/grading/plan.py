"""Invalid API requests with their expected answers, and the seeded corruption offset."""
from __future__ import annotations

import hashlib

MAX_STEPS = 120
WARMUP = 20
ROWS = 18


def job(seed: int, *, world: int, rows: int, interval: int = 20, keep: int = 3, init_from=None) -> dict:
    spec = {"name": "osprey-s18", "seed": seed, "max_steps": MAX_STEPS, "world_size": world,
            "model": {"memory_log2_rows": rows, "memory_warmup_steps": WARMUP},
            "checkpoint": {"interval_steps": interval, "keep_last": keep}}
    if init_from is not None:
        spec["init_from"] = init_from
    return spec


def flip_offset(seed: int) -> int:
    """Seeded byte offset inside the exp_avg_sq section (relative to the section start)."""
    digest = hashlib.sha256(b"s18-flip" + seed.to_bytes(8, "little")).digest()
    return int.from_bytes(digest[:8], "little")


def invalid_submissions(seed: int) -> list[dict]:
    base = job(seed, world=4, rows=ROWS)

    def variant(**changes):
        value = {**base, **changes}
        return value

    probes = [
        ("world-5", variant(world_size=5), 400, "invalid_world_size"),
        ("world-8", variant(world_size=8), 400, "invalid_world_size"),
        ("world-12", variant(world_size=12), 409, "insufficient_workers"),
        ("max-steps-0", variant(max_steps=0), 400, "invalid_job"),
        ("unknown-field", variant(fp16=True), 400, "invalid_job"),
        ("rows-21", variant(model={"memory_log2_rows": 21, "memory_warmup_steps": WARMUP}), 400, "invalid_job"),
        ("interval-0", variant(checkpoint={"interval_steps": 0, "keep_last": 3}), 400, "invalid_job"),
        ("keep-0", variant(checkpoint={"interval_steps": 20, "keep_last": 0}), 400, "invalid_job"),
        ("init-outside", variant(init_from={"format": "osprey-ckpt-v1", "path": "/etc/osprey"}), 400,
         "invalid_init_from"),
        ("seed-negative", variant(seed=-1), 400, "invalid_job"),
        ("unknown-parity", variant(checkpoint={"interval_steps": 4, "keep_last": 3, "parity": "xor-v2"}),
         400, "invalid_job"),
        ("v3-without-parity", variant(init_from={"format": "osprey-ckpt-v3",
                                    "path": "/shared/osprey/import/foreign/step-00000007"}), 400, "invalid_job"),
    ]
    return [{"id": i, "body": body, "status": status, "error": error} for i, body, status, error in probes]


def invalid_resizes() -> list[dict]:
    """Executed against the reshard case job while RUNNING unless stated."""
    return [{"id": "unknown-job", "job": "j-000000000000", "body": {"world_size": 3}, "status": 404,
             "error": "job_not_found"},
            {"id": "world-5", "job": "running", "body": {"world_size": 5}, "status": 400,
             "error": "invalid_world_size"},
            {"id": "bad-body", "job": "running", "body": {"world_size": "three"}, "status": 400,
             "error": "invalid_world_size"},
            {"id": "world-12", "job": "running", "body": {"world_size": 12}, "status": 409,
             "error": "insufficient_workers"},
            {"id": "same", "job": "running", "body": {"world_size": 4}, "status": 409, "error": "same_world_size"},
            {"id": "completed", "job": "completed", "body": {"world_size": 3}, "status": 409,
             "error": "job_not_running"}]


# Sent right after an accepted resize whose checkpoint is still held.
RESIZE_DURING_RESIZE = {"id": "second", "job": "running", "body": {"world_size": 3}, "status": 409,
                        "error": "resize_in_progress"}


def invalid_requests() -> list[dict]:
    """Requests other than a well-formed submission or resize. A missing body makes a GET."""
    return [{"id": "malformed-json", "path": "/v1/jobs", "body": b'{"name": "osprey-s18",', "status": 400,
             "error": "invalid_job"},
            {"id": "unknown-route", "path": "/v1/nothing", "body": None, "status": 404, "error": "not_found"},
            {"id": "unknown-job", "path": "/v1/jobs/j-000000000000", "body": None, "status": 404,
             "error": "job_not_found"}]
