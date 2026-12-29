"""Compressed task schedule. All checkpoint indices are zero-based."""
from collections import Counter
import hashlib

SEEDS = (17, 29, 43)
ROWS = 12
WARMUP = 2
STEPS = 24
IMPORT_STEP = 7


def spec(seed, world=4, interval=4, keep=10):
    return dict(name="osprey-s18", seed=seed, max_steps=STEPS, world_size=world,
                model=dict(memory_log2_rows=ROWS, memory_warmup_steps=WARMUP),
                checkpoint=dict(interval_steps=interval, keep_last=keep))


def stripe_spec(seed, world, interval):
    value = spec(seed, world, interval)
    value["checkpoint"]["parity"] = "xor-v1"
    return value


def cases(seed):
    return {
        "clean": dict(spec=spec(seed), holds=[3, 7, 11, 15, 19]),
        "reshard": dict(spec=spec(seed), resize=[("completed", 5, 3), ("completed", 13, 6)]),
        "kill_save": dict(spec=spec(seed), faults=[(seed % 4, "kill", "written", 11, 0)]),
        "kill_ckptd": dict(spec=spec(seed), writer=(seed + 1) % 4),
        "eio_retry": dict(spec=spec(seed, 6), faults=[
            ((seed + 2) % 6, "eio", "write", 7, 0), ((seed + 3) % 6, "hold", "fsync", 15, 4000)]),
        "corrupt": dict(spec=spec(seed, interval=6), corrupt=(11, (seed + 3) % 4, "checksum"), kill=(14, 0)),
        "truncate": dict(spec=spec(seed, 6, interval=6), corrupt=(11, seed % 6, "size"), kill=(14, 5)),
        "resize_inflight": dict(spec=spec(seed), resize=[("write", 7, 6)], faults=[(0, "hold", "fsync", 7, 4500)]),
        "v1_import": dict(spec={**spec(seed, 3), "init_from": {
            "format": "osprey-ckpt-v1", "path": f"/shared/osprey/import/v1-{seed}/step-{IMPORT_STEP}"}}),
        "retention": dict(spec=spec(seed, 6, interval=3, keep=2), kill=(19, 1),
                          hold_restore=(17, 1000)),
        "stripe_import": dict(spec={**stripe_spec(seed, 3, 4), "init_from": {
            "format": "osprey-ckpt-v3", "path": f"/shared/osprey/import/v3-{seed}/step-{IMPORT_STEP:08d}"}},
            resize=[("completed", 13, 6)]),
        "stripe_fallback": dict(spec=stripe_spec(seed, 4, 6), stripe_steps=(5, 11), kill=(14, 0)),
    }


def fault_key(job, *parts):
    return hashlib.sha256(repr((job, *parts)).encode()).hexdigest()[:20]


EVERY_CASE = ("API-001", "LAY-001", "DET-001", "DET-002", "DET-003", "CKP-001", "CKP-002", "CKP-003",
              "MEM-001", "MEM-003", "INS-004", "OBS-001", "OBS-002", "OBS-003")
CASE_CHECKS = {
    "clean": ("MEM-002", "ASY-001", "ASY-002", "PRF-001"),
    "reshard": ("MEM-002", "RSH-001", "RSH-002", "RSH-004", "PRF-002"),
    "kill_save": ("REC-002", "CKP-004"),
    "kill_ckptd": ("REC-002", "CKP-005"),
    "eio_retry": ("CKP-005",),
    "corrupt": ("REC-001", "CKP-004"),
    "truncate": ("REC-001",),
    "resize_inflight": ("RSH-001", "RSH-003"),
    "v1_import": ("REC-003",),
    "retention": ("REC-002", "CKP-004"),
    "stripe_import": ("RSH-001", "XOR-001", "XOR-002"),
    "stripe_fallback": ("REC-002", "XOR-001", "XOR-003"),
}
# Checks that say nothing about the submission unless the fault of the case was delivered.
FAULT_CHECKS = {
    "clean": ("ASY-001", "ASY-002"),
    "kill_save": ("REC-002", "CKP-004"),
    "kill_ckptd": ("REC-002", "CKP-005"),
    "eio_retry": ("CKP-005",),
    "corrupt": ("REC-001", "CKP-004"),
    "truncate": ("REC-001",),
    "resize_inflight": ("RSH-003",),
    "retention": ("REC-002", "CKP-004"),
    "stripe_import": ("XOR-002",),
    "stripe_fallback": ("REC-002", "XOR-003"),
}
SEED_CHECKS = ("OPS-001", "API-001")
FIXTURE_SEEDS = (3, 31, 59)
FIXTURE_CHECKS = ("INS-001", "INS-002", "INS-003", "XOR-004")
RUN_CHECKS = ("DEP-001", "DEP-002", "OPS-002")


def case_checks(kind):
    """Checks that take one observation from every run of this case."""
    return EVERY_CASE + CASE_CHECKS[kind]


def expected_counts():
    """Coverage expected from a complete profile invocation."""
    counts = Counter(RUN_CHECKS)
    for _seed in FIXTURE_SEEDS:
        counts.update(FIXTURE_CHECKS)
    for seed in SEEDS:
        counts.update(SEED_CHECKS)
        for kind in cases(seed):
            counts.update(case_checks(kind))
    return dict(counts)
