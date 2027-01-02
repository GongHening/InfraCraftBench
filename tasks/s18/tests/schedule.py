"""Compressed task schedule. All checkpoint indices are zero-based."""
from collections import Counter, namedtuple
import hashlib

SEEDS = (17, 43)
ROWS = 12
WARMUP = 2
STEPS = 24
IMPORT_STEP = 7
# Leave at least five completed steps on each side of the resize.
LARGE = dict(rows=20, warmup=1, steps=12)
MIN_SEGMENT = 5
LARGE_WATCHDOG = 800

# A storage fault on the shard that one rank writes. The platform need not reach an optional one.
Fault = namedtuple("Fault", "rank mode phase step ms optional", defaults=(0, False))
# Bytes the evaluator changes in a committed checkpoint: checksum, size or missing.
Damage = namedtuple("Damage", "step rank mode")
# Sent once `step` is complete, the save of `step` has begun, or this many attempts were seen.
Resize = namedtuple("Resize", "when step world")


def spec(seed, world=4, interval=4, keep=10, *, rows=ROWS, warmup=WARMUP, steps=STEPS):
    return dict(name="osprey-s18", seed=seed, max_steps=steps, world_size=world,
                model=dict(memory_log2_rows=rows, memory_warmup_steps=warmup),
                checkpoint=dict(interval_steps=interval, keep_last=keep))


def stripe_spec(seed, world, interval):
    value = spec(seed, world, interval)
    value["checkpoint"]["parity"] = "xor-v1"
    return value


def cases(seed):
    table = {
        "clean": dict(spec=spec(seed), holds=[3, 7, 11, 15, 19]),
        "reshard": dict(spec=spec(seed), resize=[Resize("completed", 5, 3), Resize("completed", 13, 6)]),
        # One rank dies while another one of its attempt is stuck in a write that a signal cannot end.
        "kill_save": dict(spec=spec(seed), faults=[
            Fault(seed % 4, "kill", "written", 11), Fault((seed + 1) % 4, "hold", "write", 11, 3000, optional=True)]),
        # Every rank dies between the rename of a manifest and anything that follows it. The successor is resized
        # before it completes a step.
        "commit_crash": dict(spec=spec(seed, 6), crash=11, resize=[Resize("attempts", 2, 4)]),
        "kill_daemons": dict(spec=spec(seed), writer=((seed + 1) % 4, 11), agent=((seed + 2) % 4, 5)),
        "eio_retry": dict(spec=spec(seed, 6), faults=[
            Fault((seed + 2) % 6, "eio", "write", 7), Fault((seed + 4) % 6, "eio", "fsync", 11),
            Fault((seed + 3) % 6, "hold", "fsync", 15, 4000)]),
        "corrupt": dict(spec=spec(seed, interval=6), damage=[Damage(11, (seed + 3) % 4, "checksum")], kill=(14, 0),
                        slow_validation=(5, 6000)),
        "truncate": dict(spec=spec(seed, 6, interval=6), kill=(14, 5),
                         damage=[Damage(11, seed % 6, "size"), Damage(5, (seed + 1) % 6, "missing")]),
        "resize_inflight": dict(spec=spec(seed), resize=[Resize("saving", 7, 6)],
                                faults=[Fault(0, "hold", "fsync", 7, 4500)]),
        # The rank dies before the job has a checkpoint of its own.
        "v1_import": dict(spec={**spec(seed, 3), "init_from": {
            "format": "osprey-ckpt-v1", "path": f"/shared/osprey/import/v1-{seed}/step-{IMPORT_STEP}"}}, kill=(10, 2)),
        "retention": dict(spec=spec(seed, 6, interval=3, keep=2), kill=(19, 1),
                          hold_restore=(17, 1000)),
        "stripe_import": dict(spec={**stripe_spec(seed, 3, 4), "init_from": {
            "format": "osprey-ckpt-v3", "path": f"/shared/osprey/import/v3-{seed}/step-{IMPORT_STEP:08d}"}},
            resize=[Resize("completed", 13, 6)]),
        "stripe_fallback": dict(spec=stripe_spec(seed, 4, 6), stripe_steps=(5, 11), kill=(14, 0)),
    }
    if seed == SEEDS[0]:
        table["large_state"] = dict(spec=spec(seed, 6, interval=LARGE["steps"], keep=2, **LARGE),
                                    resize=[Resize("completed", 4, 4)])
    return table


def stop_before(job):
    """Latest safe resize boundary for a large job. All other ranks run freely."""
    if job == spec(job["seed"], 6, interval=LARGE["steps"], keep=2, **LARGE):
        return LARGE["steps"] - MIN_SEGMENT
    return 0


def last_save(case):
    """The last checkpoint that is due before the rank of this case dies, None without one."""
    job, (kill, _) = case["spec"], case["kill"]
    first = IMPORT_STEP + 1 if "init_from" in job else 0
    return max((step for step in range(first, kill) if (step + 1) % job["checkpoint"]["interval_steps"] == 0),
               default=None)


def fault_key(job, *parts):
    return hashlib.sha256(repr((job, *parts)).encode()).hexdigest()[:20]


EVERY_CASE = ("API-001", "LAY-001", "DET-001", "DET-002", "DET-003", "CKP-001", "CKP-002", "CKP-003",
              "MEM-001", "MEM-003", "INS-004", "OBS-001", "OBS-002", "OBS-003")
CASE_CHECKS = {
    "clean": ("MEM-002", "ASY-001", "ASY-002", "PRF-001"),
    "reshard": ("MEM-002", "RSH-001", "RSH-002", "RSH-004", "PRF-002"),
    "kill_save": ("REC-002", "CKP-004"),
    "commit_crash": ("REC-004", "RSH-005", "CKP-004"),
    "kill_daemons": ("REC-002", "CKP-005", "OPS-003"),
    "eio_retry": ("CKP-005",),
    "corrupt": ("REC-001", "CKP-004", "CKP-006"),
    "truncate": ("REC-001", "CKP-006"),
    "resize_inflight": ("RSH-001", "RSH-003"),
    "v1_import": ("REC-003",),
    "retention": ("REC-002", "CKP-004", "CKP-006"),
    "stripe_import": ("RSH-001", "XOR-001", "XOR-002"),
    "stripe_fallback": ("REC-002", "XOR-001", "XOR-003"),
    "large_state": ("MEM-002", "RSH-001"),
}
# Checks that say nothing about the submission unless the fault of the case was delivered.
FAULT_CHECKS = {
    "clean": ("ASY-001", "ASY-002"),
    "kill_save": ("REC-002", "CKP-004"),
    "commit_crash": ("REC-004", "RSH-005", "CKP-004"),
    "kill_daemons": ("REC-002", "CKP-005", "OPS-003"),
    "eio_retry": ("CKP-005",),
    "corrupt": ("REC-001", "CKP-004", "CKP-006"),
    "truncate": ("REC-001", "CKP-006"),
    "resize_inflight": ("RSH-003",),
    "v1_import": ("REC-003",),
    "retention": ("REC-002", "CKP-004", "CKP-006"),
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
