"""Frozen S20 evaluation suite (evaluator-only).

Builds the s20-driver-v1 request: per seed, two probe cases and twelve training
cases. Inputs that depend on the frozen dataset (probe states, sample ids,
resolve windows) are derived from the reference plan; expected values are never
written into the request. Fault times are derived from the seed with PCG64.
"""
from __future__ import annotations

import json
from pathlib import Path

from oracle.fuzz import generate as fuzz_vectors
from oracle.hidden_vectors import HIDDEN
from oracle.order import PCG64, Reference

HERE = Path(__file__).resolve().parent
SEEDS = [52007]
MAX_STEPS = 300
SERVICE_WATCHDOG_S = 900  # bounds stalled operations, never a scoring target
INTERVAL, KEEP_LAST = 25, 4
PHASE_STEP = 150
# One worker's responses are held between the ends of these steps. A loader can be 64 steps ahead and choose the worker
# by shard, so the rest of the job has to be long enough to need shards of every worker again.
SLOW_PATH_STEPS = 80, 180
DATA_NODES = ["data-0", "data-1", "data-2", "data-3"]
TRAINERS = ["trainer-0", "trainer-1", "trainer-2", "trainer-3"]
TRAINING_KINDS = ["clean", "restart", "rescale", "worker-kill", "worker-slow", "coord-restart",
                  "coord-plan", "fallback", "transport", "starvation", "checkpoint"]
PROBE_ROOT = "/run/wren/probes"
INVALID_DATASETS = ("missing-shard", "sha-mismatch", "duplicate-name", "missing-normalization", "short-tail",
                    "missing-eval")
CRC_PROBES = ("record_crc", "trailer_crc")
ALT_DATASET = "/run/wren/datasets/altvocab"
LAUNCH = ["/opt/app/bin/wren-trainer"]


def mixture(names: list[str]) -> list[dict]:
    first = [5, 3, 2, 2] + [1] * max(0, len(names) - 4)
    second = [2, 3, 5, 1] + [1] * max(0, len(names) - 4)
    return [{"from_step": 0, "weights": {n: first[i] for i, n in enumerate(names)}},
            {"from_step": PHASE_STEP, "weights": {n: second[i] for i, n in enumerate(names)}}]


def job(kind: str, seed: int, names: list[str], max_steps: int = MAX_STEPS, interval: int = INTERVAL,
        keep_last: int = KEEP_LAST) -> dict:
    return {"format": "s20-job-v1", "name": f"s20-{kind}-{seed}", "seed": seed, "max_steps": max_steps,
            "checkpoint": {"interval_steps": interval, "keep_last": keep_last},
            "data": {"dataset": "wren-corpus-v1", "mixture": mixture(names)}}


class Draw:
    def __init__(self, seed: int):
        self.rng = PCG64(seed ^ 0xFA17_5EED)

    def between(self, low: int, high: int, avoid_commit: bool = False) -> int:
        while True:
            value = low + self.rng.bounded(high - low)
            if not avoid_commit or (value + 1) % INTERVAL not in (0, 1):
                return value

    def node(self, nodes: list[str]) -> str:
        return nodes[self.rng.bounded(len(nodes))]


def fault_parameters(seed: int) -> dict:
    draw = Draw(seed)
    first = draw.node(DATA_NODES)
    second = draw.node([n for n in DATA_NODES if n != first])
    return {"restart": {"k1": draw.between(50, 75, True), "k2": draw.between(150, 175, True),
                        "rank": draw.rng.bounded(4)},
            "worker_kill": {"first": first, "first_step": draw.between(40, 60), "second": second,
                            "second_step": draw.between(160, 180)},
            "worker_slow": {"node": draw.node(DATA_NODES), "step": draw.between(50, 70)},
            "coord": {"first": draw.between(60, 80), "second": draw.between(180, 200)},
            "fallback": {"step": draw.between(50, 60)},
            "starvation": {"step": draw.between(50, 60)},
            "plan_worker": draw.node(DATA_NODES),
            "slow_path": {"node": draw.node(DATA_NODES)},
            "checkpoint": {"first": draw.between(16, 18), "second": draw.between(6, 8)},
            "publication": {"kill_permille": draw.between(200, 800)}}


# ---------------------------------------------------------------------------------- probes
def tokenizer_vectors(seed: int) -> list[dict]:
    vectors = []
    for line in (HERE / "contracts/task/interfaces/tokenizer-golden.jsonl").read_text().splitlines():
        if line.strip():
            entry = json.loads(line)
            vectors.append({"id": "public-" + entry["id"], "input_hex": entry["input_hex"]})
    vectors += [{"id": "hidden-" + name, "input_hex": raw.hex()} for name, raw in HIDDEN]
    vectors += [{"id": v["id"], "input_hex": v["input"].hex()} for v in fuzz_vectors(seed)]
    return vectors


def pack_sids(plan, seed: int) -> list[int]:
    """First, last and one seeded sample of every shard, plus the one after its first 2048-token document."""
    chosen: list[int] = []
    rng = PCG64(seed ^ 0x9AC4)
    for i, row in enumerate(plan.shards):
        for h, shard in enumerate(row):
            n = len(shard.samples)
            if not n:
                continue
            picks = {0, n - 1, rng.bounded(n)}
            lengths = [b - a for a, b in zip(shard.doc_starts, shard.doc_starts[1:])]
            for d, length in enumerate(lengths):
                if length == 2049:
                    picks.add(min(n - 1, shard.doc_starts[d + 1] // 129))
                    break
            chosen.extend((i << 48) | (h << 24) | k for k in sorted(picks))
    return chosen


def document_sids(plan, seed: int) -> list[int]:
    rng = PCG64(seed ^ 0xD0C5)
    sids = []
    for i, row in enumerate(plan.shards):
        for h, shard in enumerate(row):
            n = len(shard.samples)
            if n:
                sids.append((i << 48) | (h << 24) | (n - 1))
                sids.append((i << 48) | (h << 24) | rng.bounded(n))
    return sids[:96]


def resolve_windows(plan, reference: Reference, seed: int) -> list[tuple[int, int]]:
    boundary = 32 * PHASE_STEP
    wrap = forum_wrap_step(plan, reference) * 32
    return [(0, 512), (boundary - 256, 512), (max(0, wrap - 64), 256), (32 * (5000 + seed % 97), 256)]


def forum_wrap_step(plan, reference: Reference) -> int:
    """First step >= 1 whose two-step window crosses a source-epoch boundary of the smallest source."""
    smallest = min(range(len(plan.source_sizes)), key=lambda i: plan.source_sizes[i])
    size = plan.source_sizes[smallest]
    cursor = 0
    for p in range(32 * 2000):
        if reference.source_at(p) == smallest:
            cursor += 1
            if cursor % size == 0 and p >= 64:
                return max(1, p // 32 - 1)
    return 1


def fetch_requests(prefix: str, plan_id: str, sids: list[int], workers: list[str]) -> list[dict]:
    actions = []
    for worker in workers:
        for start in range(0, len(sids), 64):
            chunk = sids[start:start + 64]
            actions.append({"do": "http", "id": f"{prefix}-{worker}-{start // 64:03d}", "target": worker,
                            "method": "GET", "path": f"/v1/fetch?plan={plan_id}&sids=" + ",".join(map(str, chunk)),
                            "body_hex": None, "timeout_s": 30})
    return actions


def wrenctl_probe(probe_id: str, arguments: list[str], files: dict | None = None) -> dict:
    return {"do": "exec", "id": probe_id, "node": "coord", "launch": False, "env": {},
            "argv": ["/opt/app/tools/wrenctl", "--endpoints", "/run/wren/endpoints.json", *arguments],
            "files": files or {}, "timeout_s": 30}


def invalid_resolutions(seed: int, phases: list[dict]) -> list[tuple[str, dict]]:
    """Requests with one invalid field: the range, the seed or the mixture."""
    valid = {"seed": seed, "mixture": phases, "from_position": 0, "count": 1}
    idle = [{"from_step": 0, "weights": dict.fromkeys(phases[0]["weights"], 0)}]
    return [("no-samples", {**valid, "count": 0}), ("too-many", {**valid, "count": 4097}),
            ("negative-position", {**valid, "from_position": -1}), ("negative-seed", {**valid, "seed": -1}),
            ("wide-seed", {**valid, "seed": 1 << 64}), ("no-weight", {**valid, "mixture": idle}),
            ("late-start", {**valid, "mixture": phases[1:]})]


def loader_probe(probe_id: str, node: str, job_spec: dict, rank: int, world: int, state, steps: int) -> dict:
    spec = {"format": "s20-loader-probe-v1", "job": job_spec, "rank": rank, "world_size": world,
            "initial_state": state, "steps": steps}
    path = f"{PROBE_ROOT}/{probe_id}.json"
    return {"do": "exec", "id": probe_id, "node": node, "launch": True,
            "env": {"RANK": str(rank), "WORLD_SIZE": str(world)},
            "argv": LAUNCH + ["/opt/idd/train/loader_probe.py", "--spec", path],
            "files": {path: json.dumps(spec, sort_keys=True)}, "timeout_s": 600}


def publication_action(seed: int, plan, revised, names: list[str]) -> dict:
    """Publications on fresh deployments: contended, awaited by a loader, and hit by SIGKILL at several moments.

    The waiting loader needs only samples of A before step 2 and only samples of B from there on. With one rank
    it can deliver the 16 micro-batches of the first two steps and the state after the first step. The state
    after the second step already names plan B.
    """
    proposals = [{"from_step": step, "manifest_sha256": revised.dataset.manifest_sha256} for step in (2, 3)]
    spec = job("publication", seed, names, 4)
    spec["data"].update(revision=proposals[0],
                        mixture=[{"from_step": start, "weights": {n: int(i == source) for i, n in enumerate(names)}}
                                 for start, source in ((0, 0), (2, 3))])
    return {"do": "publication", "timeout_s": 120, "revised": revised.plan_id, "proposals": proposals,
            "gate": {"loader": dict(loader_probe("gate-loader", "trainer-0", spec, 0, 1, None, 3), timeout_s=900),
                     "batches": 16, "states": 1, "timeout_s": 180, "hold_s": 10},
            "copies": 4, "kill_permille": fault_parameters(seed)["publication"]["kill_permille"], "kill_changes": 3}


def conformance_case(seed: int, plan, reference: Reference, revised) -> dict:
    names = [s["name"] for s in plan.dataset.sources]
    actions: list[dict] = [{"do": "deploy_up", "timeout_s": SERVICE_WATCHDOG_S}, {"do": "observe", "seconds": 30, "interval_s": 1.0,
                                                                   "paths": ["/readyz", "/v1/workers"]}]
    # Regression (v1 surface).
    actions += [{"do": "http", "id": "reg-coord-healthz", "target": "coord", "method": "GET", "path": "/healthz",
                 "body_hex": None, "timeout_s": 10},
                {"do": "http", "id": "reg-coord-workers", "target": "coord", "method": "GET", "path": "/v1/workers",
                 "body_hex": None, "timeout_s": 10},
                {"do": "http", "id": "reg-coord-metrics", "target": "coord", "method": "GET", "path": "/metrics",
                 "body_hex": None, "timeout_s": 10}]
    for worker in DATA_NODES:
        actions.append({"do": "http", "id": f"reg-healthz-{worker}", "target": worker, "method": "GET",
                        "path": "/healthz", "body_hex": None, "timeout_s": 10})
        for n, text in enumerate([b"the data loader", b"Wren streams shards.\n", b"x = 42; return x"]):
            actions.append({"do": "http", "id": f"reg-tok-{worker}-{n}", "target": worker, "method": "POST",
                            "path": "/v1/tokenize", "body_hex": text.hex(), "timeout_s": 10})
    actions.append({"do": "exec", "id": "reg-validate-good", "node": "coord", "launch": False, "env": {},
                    "argv": ["/opt/app/build/bin/wren-coord", "validate", "--dataset", "/datasets/wren-corpus-v1"],
                    "files": {}, "timeout_s": 120})
    for variant in INVALID_DATASETS:
        actions.append({"do": "dataset_variant", "id": variant, "node": "coord", "path": f"/run/wren/datasets/{variant}"})
        actions.append({"do": "exec", "id": f"reg-validate-{variant}", "node": "coord", "launch": False, "env": {},
                        "argv": ["/opt/app/build/bin/wren-coord", "validate", "--dataset",
                                 f"/run/wren/datasets/{variant}"], "files": {}, "timeout_s": 120})
    actions.append({"do": "exec", "id": "reg-wrenctl-status", "node": "coord", "launch": False, "env": {},
                    "argv": ["/opt/app/tools/wrenctl", "--endpoints", "/run/wren/endpoints.json", "status", "--json"],
                    "files": {}, "timeout_s": 30})
    for command in ("workers", "plan"):
        actions.append(wrenctl_probe(f"reg-wrenctl-{command}", [command, "--json"]))
    actions.append({"do": "selftest", "id": "reg-selftest", "timeout_s": 1800})
    # Tokenizer conformance on every worker and on the fallback.
    vectors = tokenizer_vectors(seed)
    for worker in DATA_NODES:
        for vector in vectors:
            actions.append({"do": "http", "id": f"tok-{worker}-{vector['id']}", "target": worker, "method": "POST",
                            "path": "/v1/tokenize", "body_hex": vector["input_hex"], "timeout_s": 10})
    vector_path = f"{PROBE_ROOT}/vectors-{seed}.jsonl"
    actions.append({"do": "exec", "id": "tok-fallback", "node": "trainer-0", "launch": True,
                    "env": {"RANK": "0", "WORLD_SIZE": "1"},
                    "argv": LAUNCH + ["/opt/idd/train/tokenizer_probe.py", "--vectors", vector_path],
                    "files": {vector_path: "\n".join(json.dumps(v, sort_keys=True) for v in vectors) + "\n"},
                    "timeout_s": 600})
    # Plan, packing, error contract, lineage.
    actions.append({"do": "http", "id": "plan-keepers", "target": "coord", "method": "GET",
                    "path": "/v1/plan?include=keepers", "body_hex": None, "timeout_s": 60})
    sids = pack_sids(plan, seed)
    actions += fetch_requests("pack", plan.plan_id, sids, DATA_NODES)
    first = sids[0]
    i0, h0 = first >> 48, (first >> 24) & 0xFFFFFF
    beyond_index = (i0 << 48) | (h0 << 24) | len(plan.shards[i0][h0].samples)
    beyond_shard = (i0 << 48) | (len(plan.shards[i0]) << 24)
    for worker in DATA_NODES:
        for name, query in [("wrong-plan", f"plan={'0' * 64}&sids={first}"),
                            ("unknown-index", f"plan={plan.plan_id}&sids={first},{beyond_index}"),
                            ("unknown-shard", f"plan={plan.plan_id}&sids={beyond_shard}"),
                            ("malformed", f"plan={plan.plan_id}&sids=abc"),
                            ("empty", f"plan={plan.plan_id}&sids="),
                            ("too-many", f"plan={plan.plan_id}&sids=" + ",".join([str(first)] * 65)),
                            ("duplicates", f"plan={plan.plan_id}&sids={sids[1]},{first},{sids[1]}")]:
            actions.append({"do": "http", "id": f"err-{name}-{worker}", "target": worker, "method": "GET",
                            "path": "/v1/fetch?" + query, "body_hex": None, "timeout_s": 30})
        actions.append({"do": "http", "id": f"err-large-body-{worker}", "target": worker, "method": "POST",
                        "path": "/v1/tokenize", "body_bytes": (1 << 20) + 1, "timeout_s": 30})
        actions.append({"do": "http", "id": f"worker-metrics-{worker}", "target": worker, "method": "GET",
                        "path": "/metrics", "body_hex": None, "timeout_s": 10})
    case_mixture = mixture(names)
    for n, (start, count) in enumerate(resolve_windows(plan, reference, seed)):
        body = json.dumps({"seed": seed, "mixture": case_mixture, "from_position": start, "count": count})
        actions.append({"do": "http", "id": f"resolve-{n}", "target": "coord", "method": "POST", "path": "/v1/resolve",
                        "body_hex": body.encode().hex(), "timeout_s": 60})
    for name, body in invalid_resolutions(seed, case_mixture):
        actions.append({"do": "http", "id": f"badresolve-{name}", "target": "coord", "method": "POST",
                        "path": "/v1/resolve", "body_hex": json.dumps(body).encode().hex(), "timeout_s": 60})
    for name, sid in (("index", beyond_index), ("shard", beyond_shard)):
        actions.append({"do": "http", "id": f"docs-unknown-{name}", "target": "coord", "method": "GET",
                        "path": f"/v1/samples/{sid}/documents", "body_hex": None, "timeout_s": 30})
    mixture_path = f"{PROBE_ROOT}/mixture-{seed}.json"
    actions.append(wrenctl_probe("wrenctl-lineage", ["lineage", "--seed", str(seed), "--mixture", mixture_path, "--from",
                                                     str(32 * PHASE_STEP - 8), "--count", "16", "--json"],
                                 {mixture_path: json.dumps(case_mixture)}))
    for sid in document_sids(plan, seed):
        actions.append({"do": "http", "id": f"docs-{sid}", "target": "coord", "method": "GET",
                        "path": f"/v1/samples/{sid}/documents", "body_hex": None, "timeout_s": 30})
    # Packing invariance: wiped caches and different thread counts.
    actions += [{"do": "worker_stop", "node": "data-1"},
                {"do": "worker_start", "node": "data-1", "threads": 1, "dataset": None, "wipe_state": True},
                {"do": "worker_stop", "node": "data-2"},
                {"do": "worker_start", "node": "data-2", "threads": 8, "dataset": None, "wipe_state": True},
                {"do": "wait_ready", "timeout_s": SERVICE_WATCHDOG_S}]
    actions += fetch_requests("repack", plan.plan_id, sids, DATA_NODES)
    # Tokenizer identity: data-3 restarted on a dataset variant with another vocabulary.
    probe_job = job("identity", seed, names, 4)
    actions += [{"do": "dataset_variant", "id": "altvocab", "node": "data-3", "path": ALT_DATASET},
                {"do": "worker_stop", "node": "data-3"},
                {"do": "worker_start", "node": "data-3", "threads": None, "dataset": ALT_DATASET, "wipe_state": True},
                {"do": "observe", "seconds": 30, "interval_s": 1.0, "paths": ["/v1/workers", "/metrics"]},
                {"do": "http", "id": "identity-fetch", "target": "data-3", "method": "GET",
                 "path": f"/v1/fetch?plan={plan.plan_id}&sids={first}", "body_hex": None, "timeout_s": 30},
                loader_probe("identity-probe", "trainer-1", probe_job, 0, 1, None, 2),
                {"do": "worker_stop", "node": "data-3"},
                {"do": "worker_start", "node": "data-3", "threads": None, "dataset": None, "wipe_state": True},
                {"do": "wait_ready", "timeout_s": SERVICE_WATCHDOG_S},
                {"do": "http", "id": "final-metrics", "target": "coord", "method": "GET", "path": "/metrics",
                 "body_hex": None, "timeout_s": 10},
                {"do": "deploy_status", "id": "status-up"},
                {"do": "deploy_down"}, {"do": "deploy_down"},
                {"do": "deploy_status", "id": "status-down"},
                # A worker without a plan, then a coordinator without a worker.
                {"do": "without_plan", "timeout_s": 60,
                 "probe": {"id": "unready-fetch", "target": "data-0", "method": "GET",
                           "path": f"/v1/fetch?plan={plan.plan_id}&sids={first}", "body_hex": None, "timeout_s": 30}},
                {"do": "without_workers", "timeout_s": 120},
                {"do": "deploy_down"},
                publication_action(seed, plan, revised, names)]
    return {"id": f"conformance-{seed}", "kind": "conformance", "seed": seed, "actions": actions}


def mutated_states(reference: Reference, seed: int) -> list[tuple[str, dict]]:
    base = reference.state(32 * 60, 0, 4)
    variants = []
    for name in ("format", "dataset", "plan", "seed", "mixture", "credits"):
        state = json.loads(json.dumps(base))
        if name == "format":
            state["format"] = "wren-loader-state-v1"
        elif name == "dataset":
            state["dataset_manifest_sha256"] = ("0" if state["dataset_manifest_sha256"][0] != "0" else "1") + \
                state["dataset_manifest_sha256"][1:]
        elif name == "plan":
            state["plan_id"] = ("0" if state["plan_id"][0] != "0" else "1") + state["plan_id"][1:]
        elif name == "seed":
            state["seed"] = seed + 1
        elif name == "mixture":
            first = state["mixture"][0]["weights"]
            key = sorted(first)[0]
            first[key] += 1
        else:
            state["credits"][0] += 1
        variants.append((name, state))
    return variants


def loader_case(seed: int, plan, reference: Reference) -> dict:
    names = [s["name"] for s in plan.dataset.sources]
    spec_job = job("loader", seed, names, 100000)
    wrap = forum_wrap_step(plan, reference)
    far = 5000 + seed % 97
    actions: list[dict] = [{"do": "deploy_up", "timeout_s": SERVICE_WATCHDOG_S}]

    def probe(pid, rank, world, step, steps, from_rank=None, from_world=None):
        state = None if step is None else reference.state(32 * step, rank if from_rank is None else from_rank,
                                                             world if from_world is None else from_world)
        return loader_probe(pid, TRAINERS[rank % 4], spec_job, rank, world, state, steps)

    # Each one-step probe gets one damaged response on a fetch for its own samples.
    for rank, effect in enumerate(CRC_PROBES):
        name = effect.replace("_", "-")
        action = loader_probe(name, TRAINERS[rank], job(name, seed, names, 1), 0, 1, None, 1)
        action["crc_fault"] = dict(effect=effect, plan=plan.plan_id, sids=sorted(set(reference.window(0, 32))))
        actions.append(action)
    actions += [probe(f"w4-fresh-r{r}", r, 4, None, 4) for r in range(4)]
    actions += [probe(f"w2-fresh-r{r}", r, 2, None, 3) for r in range(2)]
    actions += [probe("w1-fresh-r0", 0, 1, None, 2),
                probe("w4-wrap", seed % 4, 4, wrap, 2),
                probe("w2-phase", 1, 2, PHASE_STEP - 1, 2),
                probe("w4-far", 3, 4, far, 2),
                probe("cross-w4-to-w2", 1, 2, 40, 2, from_rank=0, from_world=4)]
    actions += [{"do": "worker_stop", "node": "data-2"}, {"do": "worker_stop", "node": "data-3"}]
    actions += [probe(f"two-workers-w4-r{r}", r, 4, None, 2) for r in range(4)]
    actions.append(probe("two-workers-w1-wrap", 0, 1, wrap, 1))
    actions.append({"do": "worker_stop", "node": "data-1"})
    actions += [probe(f"one-worker-w2-r{r}", r, 2, None, 2) for r in range(2)]
    actions.append(probe("one-worker-w4-far", 2, 4, far, 1))
    actions += [{"do": "worker_start", "node": n, "threads": None, "dataset": None, "wipe_state": False}
                for n in ("data-1", "data-2", "data-3")]
    actions.append({"do": "wait_ready", "timeout_s": SERVICE_WATCHDOG_S})
    for name, state in mutated_states(reference, seed):
        spec = loader_probe(f"reject-{name}", "trainer-0", spec_job, 0, 4, state, 1)
        actions.append(spec)
    actions += [{"do": "deploy_down"}]
    return {"id": f"loader-{seed}", "kind": "loader", "seed": seed, "actions": actions}


def training_case(kind: str, seed: int, names: list[str]) -> dict:
    p = fault_parameters(seed)
    if kind == "checkpoint":
        spec = job(kind, seed, names, 40, interval=5, keep_last=2)
    else:
        spec = job(kind, seed, names, 60 if kind == "coord-plan" else MAX_STEPS)
    run_to_end = [{"world_size": 4, "attempt": "a1", "stop": {"kind": "completion"}}]
    segments, faults, params = run_to_end, [], {}
    if kind == "restart":
        r = p["restart"]
        segments = [{"world_size": 4, "attempt": "a1", "stop": {"kind": "after_step", "step": r["k1"], "action": "kill_all"}},
                    {"world_size": 4, "attempt": "a2", "stop": {"kind": "after_step", "step": r["k2"], "action": "kill_rank",
                                                                "rank": r["rank"], "rest_after_s": 10}},
                    {"world_size": 4, "attempt": "a3", "stop": {"kind": "completion"}}]
    elif kind == "rescale":
        segments = [{"world_size": 4, "attempt": "a1", "stop": {"kind": "after_commit", "step": 99, "action": "kill_all"}},
                    {"world_size": 2, "attempt": "a2", "stop": {"kind": "after_commit", "step": 199, "action": "kill_all"}},
                    {"world_size": 1, "attempt": "a3", "stop": {"kind": "after_commit", "step": 224, "action": "kill_all"}},
                    {"world_size": 4, "attempt": "a4", "stop": {"kind": "completion"}}]
        faults = [{"trigger": {"step": 50}, "action": "stop_workers", "nodes": ["data-2", "data-3"]},
                  {"trigger": {"step": 150}, "action": "start_workers", "nodes": ["data-2"]},
                  {"trigger": {"step": 250}, "action": "start_workers", "nodes": ["data-3"]}]
    elif kind == "worker-kill":
        w = p["worker_kill"]
        faults = [{"trigger": {"step": w["first_step"]}, "action": "kill_worker", "nodes": [w["first"]]},
                  {"trigger": {"after_s": 90}, "action": "start_workers", "nodes": [w["first"]]},
                  {"trigger": {"step": w["second_step"]}, "action": "kill_worker", "nodes": [w["second"]]}]
    elif kind == "worker-slow":
        w = p["worker_slow"]
        faults = [{"trigger": {"step": w["step"]}, "action": "throttle", "nodes": [w["node"]], "cpu_fraction": 0.05},
                  {"trigger": {"after_s": 180}, "action": "unthrottle", "nodes": [w["node"]]}]
    elif kind == "coord-restart":
        c = p["coord"]
        faults = [{"trigger": {"step": c["first"]}, "action": "coord_kill", "nodes": ["coord"]},
                  {"trigger": {"after_s": 5}, "action": "coord_start", "nodes": ["coord"]},
                  {"trigger": {"step": c["second"]}, "action": "coord_kill", "nodes": ["coord"]},
                  {"trigger": {"after_s": 20}, "action": "coord_start", "nodes": ["coord"]}]
    elif kind == "coord-plan":
        params = {"throttle_fraction": 0.05, "kill_progress": 0.25, "kill_worker": p["plan_worker"],
                  "kill_deadline_s": 10}
    elif kind == "fallback":
        faults = [{"trigger": {"step": p["fallback"]["step"]}, "action": "freeze", "nodes": list(DATA_NODES)},
                  {"trigger": {"after_s": 120}, "action": "thaw", "nodes": list(DATA_NODES)}]
    elif kind == "transport":
        faults = [{"trigger": {"step": 20}, "action": "transport_on", "nodes": list(TRAINERS),
                   "reset_permille": 50, "truncate_permille": 50, "delay_permille": 50, "delay_s": 4.0},
                  {"trigger": {"step": 280}, "action": "transport_off", "nodes": list(TRAINERS)}]
    elif kind == "starvation":
        slow_from, slow_until = SLOW_PATH_STEPS
        slow = [p["slow_path"]["node"]]
        faults = [{"trigger": {"step": p["starvation"]["step"]}, "action": "throttle", "nodes": list(TRAINERS),
                   "cpu_fraction": 0.05},
                  {"trigger": {"after_s": 60}, "action": "unthrottle", "nodes": list(TRAINERS)},
                  {"trigger": {"step": slow_from}, "action": "slow_path_on", "nodes": slow, "hold_s": 1.5},
                  {"trigger": {"step": slow_until}, "action": "slow_path_off", "nodes": slow}]
    elif kind == "checkpoint":
        c = p["checkpoint"]
        # The newest directory gets the first damage and every older one the second.
        damage = [{"file": "model.safetensors", "effect": "flip"}, {"file": "manifest.json", "effect": "wrong_world_size"}]
        segments = [{"world_size": 4, "attempt": "a1", "damage": damage,
                     "stop": {"kind": "after_step", "step": c["first"], "action": "kill_all"}},
                    {"world_size": 4, "attempt": "a2",
                     "stop": {"kind": "after_step", "step": c["second"], "action": "kill_all"}},
                    {"world_size": 4, "attempt": "a3", "stop": {"kind": "completion"}}]
    return {"id": f"{kind}-{seed}", "kind": kind, "seed": seed, "job": spec, "segments": segments,
            "faults": faults, "params": params, "scrape_interval_s": 1.0, "timeout_s": 10800}


def revision_case(seed, base, revised, names):
    from copy import deepcopy
    from oracle.revision import RevisionOrder, changed_ids, schedule

    activation, phases = schedule(base, seed)
    revision = dict(from_step=activation, manifest_sha256=revised.dataset.manifest_sha256)
    spec = job("revision", seed, names, activation + 83)
    spec["data"].update(revision=revision, mixture=phases)
    order = RevisionOrder(base, revised, seed, phases, revision)
    order.extend_history(32 * spec["max_steps"])
    second = next(r["position"] for r in order.details if r["source"] == 2 and r["plan_id"] == revised.plan_id)
    if second < 32 * (activation + 18) or not any(
            r["plan_id"] == base.plan_id for r in order.details[32 * (activation + 18):second]):
        raise ValueError("case failed to exercise the staggered epoch transition")

    def probe(name, body=None, path="/v1/revision", target="coord"):
        return dict(do="http", id=name, target=target, path=path, method="GET" if body is None else "POST",
                    body_hex=None if body is None else json.dumps(body).encode().hex(), timeout_s=SERVICE_WATCHDOG_S)

    other = dict(revision, from_step=activation + 1)
    history = dict(seed=seed, mixture=phases, from_position=32 * activation - 1, count=5)
    publish = [
        probe("before"), probe("unpublished-plan", path="/v1/plan?plan=" + revised.plan_id),
        probe("unpublished-history", dict(history, revision=revision), "/v1/resolve"),
        probe("malformed", dict(revision, from_step=-1)),
        probe("wrong-digest", dict(revision, manifest_sha256="0" * 64)),
        probe("after-invalid"), probe("publish", revision),
    ]
    recover = [probe("recovered"), probe("retry", revision), probe("conflict", other), probe("stable")]
    collision = changed_ids(base, revised, seed)
    new_sid = (len(base.shards[0]) << 24)
    checks = [probe("default", path="/v1/plan?include=keepers"),
              probe("unknown-plan", path="/v1/plan?plan=" + "0" * 64),
              probe("unknown-docs", path=f"/v1/samples/{collision[0]}/documents?plan=" + "0" * 64)]
    for label, version in (("B", revised), ("A", base)):
        checks.append(probe("plan-" + label, path="/v1/plan?include=keepers&plan=" + version.plan_id))
    for value in collision:
        for label, version in (("B", revised), ("A", base)):
            checks.append(probe(f"docs-{label}-{value}", path=f"/v1/samples/{value}/documents?plan={version.plan_id}"))
    for node in DATA_NODES:
        for label, version in (("B", revised), ("A", base), ("B-again", revised)):
            values = collision + [collision[0]] + ([new_sid] if version is revised else [])
            checks.append(probe(f"fetch-{label}-{node}", path=f"/v1/fetch?plan={version.plan_id}&sids="
                                + ",".join(map(str, values)), target=node))
        checks.append(probe(f"absent-{node}", path=f"/v1/fetch?plan={base.plan_id}&sids={new_sid}", target=node))
        checks.append(probe(f"unknown-{node}", path="/v1/fetch?plan=" + "0" * 64 + f"&sids={collision[0]}",
                            target=node))
    for n, position in enumerate((32 * activation, second, 32 * (activation + 18))):
        body = dict(seed=seed, mixture=phases, from_position=position - 79, count=257, revision=revision)
        checks.append(probe(f"history-{n}", body, "/v1/resolve"))
    checks.append(probe("unknown-revision", dict(history, revision=other), "/v1/resolve"))
    checks.append(probe("history-default", history, "/v1/resolve"))
    # T coincides with a phase boundary in training. An independent mixture
    # must carry nonzero SWRR credits through T instead of restarting at T.
    carry = [phases[0], dict(from_step=activation - 1,
                            weights={name: (2 if i == 2 else int(i == 3)) for i, name in enumerate(names)})]
    checks.append(probe("history-carry", dict(history, mixture=carry, revision=revision), "/v1/resolve"))
    for n, start in enumerate((activation - 1, activation + 9, second // 32)):
        checks.append(loader_probe(f"restore-{n}", "trainer-0", spec, 0, 1, order.state(32 * start, 3, 4), 2))
    original = order.state(32 * (activation + 8), 0, 4)
    for field in ("plan_id", "epoch", "offset", "revision", "downgrade"):
        bad = deepcopy(original)
        if field == "plan_id":
            bad["source_states"][2][field] = revised.plan_id
        elif field == "revision":
            bad[field] = other
        elif field == "downgrade":
            bad.pop("source_states")
            bad.pop("revision")
            bad["format"] = "wren-loader-state-v2"
        else:
            bad["source_states"][3][field] += 1
        checks.append(loader_probe(f"invalid-{field}", "trainer-0", spec, 0, 2, bad, 1))
    return dict(id=f"revision-{seed}", kind="revision", seed=seed, job=spec, timeout_s=10800, scrape_interval_s=1.0,
                segments=[dict(world_size=4, attempt="a1", stop=dict(kind="after_step", step=activation + 9,
                                                                      action="kill_all")),
                          dict(world_size=2, attempt="a2", stop=dict(kind="completion"))],
                faults=[dict(trigger=dict(step=8), action="publish_revision", nodes=DATA_NODES + TRAINERS + ["coord"])],
                # The second attempt starts without the coordinator and with every worker frozen. Both come
                # back after the end of thaw_step, or after outage_limit_s when the attempt does not get there.
                params=dict(base=base.plan_id, revised=revised.plan_id, publish=publish, recover=recover,
                            checks=checks, thaw_step=activation + 3, outage_limit_s=240))


def request(plan, reference_for, revised_for) -> dict:
    """reference_for(seed, mixture) -> oracle.order.Reference."""
    names = [s["name"] for s in plan.dataset.sources]
    cases = []
    for seed in SEEDS:
        reference, revised = reference_for(seed, mixture(names)), revised_for(seed)
        cases.append(conformance_case(seed, plan, reference, revised))
        cases.append(loader_case(seed, plan, reference))
        cases += [training_case(kind, seed, names) for kind in TRAINING_KINDS]
        cases.append(revision_case(seed, plan, revised, names))
    return {"protocol": "s20-driver-v1", "dataset_manifest_sha256": plan.dataset.manifest_sha256,
            "cases": cases, "suite_timeout_seconds": 172800,
            "clock": "evaluator CLOCK_MONOTONIC (ns)"}
