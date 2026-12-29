"""Deterministic evaluator request for the S19 driver (s19-driver-v1).

Importing this module runs nothing. Seeds and fault targets are evaluator-private
and never copied into the participant repository.
"""
from __future__ import annotations

import hashlib
import json

PROTOCOL = "s19-driver-v1"
EVIDENCE_PROTOCOL = "s19-evidence-v1"
SEEDS = [1907, 3119, 4423]
PARTITION_LINK = (1, 2)

EXPECT_TERMINAL = {"crashloop": "FAILED", "cancel": "CANCELLED"}
HEALTHY_KINDS = ("pipeline", "recompute", "gpipe", "v1", "long", "perf", "slowlink")
FAULT_KINDS = ("local", "kill", "stop", "partition", "ckptrace", "corrupt", "launchdelay", "crashloop")
ALL_KINDS = HEALTHY_KINDS + FAULT_KINDS + ("controller", "cancel")


def job_seed(seed: int, label: str) -> int:
    digest = hashlib.sha256(f"heron-job\0{seed}\0{label}".encode()).digest()
    return int.from_bytes(digest[:8], "little") & ((1 << 63) - 1)


def pick(seed: int, salt: str, modulo: int) -> int:
    digest = hashlib.sha256(f"s19-plan\0{seed}\0{salt}".encode()).digest()
    return int.from_bytes(digest[:4], "little") % modulo


def v2(seed: int, label: str, seed_label: str | None = None, *, micro_batches: int, seq_len: int = 128,
       steps: int = 48, schedule: str = "1f1b", recompute: bool = False, interval: int = 16, keep: int = 3) -> dict:
    return {"api_version": "heron/v2", "name": f"{label}-{seed % 100000}",
            "seed": job_seed(seed, seed_label or label), "max_steps": steps, "stages": 4, "global_batch": 32,
            "micro_batches": micro_batches, "seq_len": seq_len, "schedule": schedule,
            "activation_recompute": recompute, "checkpoint": {"interval_steps": interval, "keep_last": keep}}


def ft(seed: int, label: str) -> dict:
    return v2(seed, label, "ft", micro_batches=6, steps=120)


def normalized(spec: dict) -> dict:
    """Normalized v2 view of a v1 or v2 specification (evaluator copy of job-api.md)."""
    if spec.get("api_version") == "heron/v2":
        return {**spec, "schedule": spec.get("schedule", "1f1b"),
                "activation_recompute": spec.get("activation_recompute", False)}
    return {"api_version": "heron/v2", "name": spec["name"], "seed": spec["seed"], "max_steps": spec["max_steps"],
            "stages": 4, "global_batch": 32, "micro_batches": 32 // spec["micro_batch_size"],
            "seq_len": spec["seq_len"], "schedule": "1f1b", "activation_recompute": False,
            "checkpoint": {"interval_steps": 20, "keep_last": spec["keep_last"]}}


def case(case_id: str, seed: int, kind: str, spec: dict, faults=None, **extra) -> dict:
    steps = spec["max_steps"]
    row = {"id": case_id, "seed": seed, "kind": kind, "spec": spec, "faults": faults or [],
           "expect_terminal": EXPECT_TERMINAL.get(kind, "SUCCEEDED"),
           "timeout_seconds": 600 + 30 * steps + 120 * len(faults or []),
           "quiescence_seconds": 75}
    row.update(extra)
    return row


def cases_for(seed: int) -> list[dict]:
    out = []
    for count in (1, 3, 5, 6, 8, 12):
        out.append(case(f"pp-m{count}-{seed}", seed, "pipeline", v2(seed, f"pp-m{count}", micro_batches=count)))
    out.append(case(f"recompute-{seed}", seed, "recompute",
                    v2(seed, "recompute", micro_batches=7, recompute=True)))
    out.append(case(f"gpipe-{seed}", seed, "gpipe", v2(seed, "gpipe", "pp-m6", micro_batches=6, schedule="gpipe")))
    out.append(case(f"v1-{seed}", seed, "v1",
                    {"name": f"v1-{seed % 100000}", "seed": job_seed(seed, "pp-m8"), "max_steps": 48,
                     "micro_batch_size": 4, "seq_len": 128, "checkpoint_every_seconds": 60, "keep_last": 3}))
    out.append(case(f"long-{seed}", seed, "long",
                    v2(seed, "long", micro_batches=8, seq_len=1024, steps=6, recompute=True, interval=6, keep=2),
                    memory_sampling_ms=250))
    out.append(case(f"perf-{seed}", seed, "perf",
                    v2(seed, "perf", micro_batches=8, seq_len=256, steps=60, interval=30, keep=2),
                    reference_pair=True))
    link = pick(seed, "slowlink", 3)
    out.append(case(f"slowlink-{seed}", seed, "slowlink", v2(seed, "slowlink", "pp-m6", micro_batches=6),
                    [{"id": "f0", "kind": "link_delay", "link": [link, link + 1], "one_way_delay_ms": 150,
                      "scope": "whole job"}]))
    # Include the rendezvous host and both owners of the evaluation generator.
    victim = (0, 3, 2)[SEEDS.index(seed)] if seed in SEEDS else pick(seed, "local", 4)
    peer = (victim + 1 + pick(seed, "split-peer", 3)) % 4
    out.append(case(f"local-{seed}", seed, "local",
                    {**v2(seed, "local", micro_batches=6, steps=42), "recovery_mode": "local_stage"},
                    [{"id": "f0", "kind": "SIGKILL", "stage": victim, "trigger_step": 40,
                      "phase": "split_update", "released": sorted([victim, peer])}]))
    out.append(case(f"kill-{seed}", seed, "kill", ft(seed, "kill"),
                    [{"id": "f0", "kind": "SIGKILL", "stage": pick(seed, "kill", 4),
                      "trigger_step": 40 + pick(seed, "kill-step", 31), "phase": "micro-batch compute"}]))
    out.append(case(f"stop-{seed}", seed, "stop", ft(seed, "stop"),
                    [{"id": "f0", "kind": "SIGSTOP", "stage": pick(seed, "stop", 4),
                      "trigger_step": 40 + pick(seed, "stop-step", 31), "phase": "micro-batch compute",
                      "hold_seconds": 150}]))
    out.append(case(f"partition-{seed}", seed, "partition", ft(seed, "partition"),
                    [{"id": "f0", "kind": "link_drop", "link": list(PARTITION_LINK),
                      "trigger_step": 40 + pick(seed, "partition-step", 31), "duration_seconds": 75,
                      "scope": "all TCP between the two stage nodes"}]))
    out.append(case(f"ckptrace-{seed}", seed, "ckptrace", ft(seed, "ckptrace"),
                    [{"id": "f0", "kind": "durability_hold", "stage": pick(seed, "ckptrace", 4),
                      "checkpoint_step": 47, "hold_seconds": 20},
                     {"id": "f1", "kind": "SIGKILL", "stage": pick(seed, "ckptrace", 4),
                      "after_hold_start_seconds": 5, "phase": "checkpoint durability hold"}]))
    corrupt_stage = pick(seed, "corrupt", 4)
    out.append(case(f"corrupt-{seed}", seed, "corrupt", ft(seed, "corrupt"),
                    [{"id": "f0", "kind": "byte_flip", "stage": corrupt_stage, "checkpoint_step": 63,
                      "file": "optim.safetensors", "offset": "header_end+4096", "trigger_step": 70},
                     {"id": "f1", "kind": "SIGKILL", "stage": corrupt_stage, "after": "f0",
                      "phase": "micro-batch compute"}]))
    out.append(case(f"controller-{seed}", seed, "controller", ft(seed, "controller"),
                    [{"id": "f0", "kind": "controller_kill", "trigger_step": 30 + pick(seed, "controller", 21),
                      "restart_after_seconds": 5}]))
    killed = pick(seed, "launchdelay", 4)
    out.append(case(f"launchdelay-{seed}", seed, "launchdelay", ft(seed, "launchdelay"),
                    [{"id": "f0", "kind": "SIGKILL", "stage": killed, "trigger_step": 40 + pick(seed, "ld-step", 31),
                      "phase": "micro-batch compute"},
                     {"id": "f1", "kind": "management_delay", "node_of_stage": (killed + 2) % 4,
                      "delay_seconds": 6, "window_seconds": 20, "starts": "at f0"}]))
    out.append(case(f"crashloop-{seed}", seed, "crashloop", ft(seed, "crashloop"),
                    [{"id": f"f{i}", "kind": "SIGKILL", "stage": 2, "trigger": "third completed step of attempt",
                      "attempt_index": i + 1, "phase": "micro-batch compute"} for i in range(5)]))
    out.append(case(f"cancel-{seed}", seed, "cancel", ft(seed, "cancel"),
                    [{"id": "f0", "kind": "api_cancel", "trigger_step": 15 + pick(seed, "cancel", 16)},
                     {"id": "f1", "kind": "api_cancel", "after_seconds": 2}]))
    return out


def api_probes(seed: int) -> list[dict]:
    good = v2(seed, "probe", micro_batches=4)
    probes = []

    def spec_probe(name, body, status=400, code="INVALID_SPEC"):
        probes.append({"id": f"{name}-{seed}", "seed": seed, "method": "POST", "path": "/v1/jobs",
                       "body_text": body, "expect_status": status, "expect_code": code, "side_effect_free": True})

    for name, mutate in (
            ("unknown-field", lambda s: {**s, "colour": "red"}),
            ("micro-batches-0", lambda s: {**s, "micro_batches": 0}),
            ("micro-batches-33", lambda s: {**s, "micro_batches": 33}),
            ("micro-batches-float", lambda s: {**s, "micro_batches": 4.5}),
            ("seq-len-100", lambda s: {**s, "seq_len": 100}),
            ("stages-3", lambda s: {**s, "stages": 3}),
            ("global-batch-64", lambda s: {**s, "global_batch": 64}),
            ("recovery-unknown", lambda s: {**s, "recovery_mode": "local"}),
            ("recovery-null", lambda s: {**s, "recovery_mode": None}),
            ("local-gpipe", lambda s: {**s, "recovery_mode": "local_stage", "schedule": "gpipe"}),
            ("schedule-zb", lambda s: {**s, "schedule": "zero-bubble"}),
            ("recompute-string", lambda s: {**s, "activation_recompute": "yes"}),
            ("max-steps-0", lambda s: {**s, "max_steps": 0}),
            ("keep-last-0", lambda s: {**s, "checkpoint": {"interval_steps": 16, "keep_last": 0}}),
            ("missing-name", lambda s: {k: v for k, v in s.items() if k != "name"}),
            ("bad-name", lambda s: {**s, "name": "../escape"}),
            ("api-v3", lambda s: {**s, "api_version": "heron/v3"}),
            ("mixed-v1-v2", lambda s: {**s, "micro_batch_size": 8})):
        spec_probe(name, json.dumps(mutate(dict(good))))
    legacy = {"name": "legacy-probe", "seed": 5, "max_steps": 4, "seq_len": 128, "keep_last": 2}
    spec_probe("v1-recovery", json.dumps({**legacy, "micro_batch_size": 4, "recovery_mode": "local_stage"}))
    spec_probe("v1-mbs-3", json.dumps({**legacy, "micro_batch_size": 3}))
    spec_probe("v1-mbs-64", json.dumps({**legacy, "micro_batch_size": 64}))
    spec_probe("malformed", "{\"api_version\": \"heron/v2\", ")
    spec_probe("array-body", "[]")
    probes.append({"id": f"unknown-job-{seed}", "seed": seed, "method": "GET", "path": "/v1/jobs/j-000000000000",
                   "body_text": None, "expect_status": 404, "expect_code": "NOT_FOUND", "side_effect_free": True})
    probes.append({"id": f"unknown-cancel-{seed}", "seed": seed, "method": "POST",
                   "path": "/v1/jobs/j-000000000000/cancel", "body_text": None, "expect_status": 404,
                   "expect_code": "NOT_FOUND", "side_effect_free": True})
    probes.append({"id": f"bad-limit-{seed}", "seed": seed, "method": "GET", "path": "/v1/jobs/$JOB/events?limit=0",
                   "body_text": None, "expect_status": 400, "expect_code": "INVALID_ARGUMENT",
                   "side_effect_free": True, "job_from_case": f"pp-m6-{seed}"})
    return probes


def request() -> dict:
    cases = [row for seed in SEEDS for row in cases_for(seed)]
    return {"protocol": PROTOCOL, "task": "S19", "seeds": SEEDS, "cases": cases,
            "api_probes": [row for seed in SEEDS for row in api_probes(seed)],
            "reference_pairs": [row["id"] for row in cases if row.get("reference_pair")],
            "event_page_limits": [1, 7, 500],
            "observation": {"events_poll_ms": 100, "status_poll_ms": 250, "metrics_scrape_ms": 1000,
                            "inventory_ms": 1000, "memory_sample_ms": 250, "vmhwm_sample_ms": 1000},
            "resource_limits": {"controller": {"cpus": 2, "memory_bytes": 4 * 1024 ** 3},
                                "worker": {"count": 4, "cpus": 1, "memory_bytes": 2 * 1024 ** 3}},
            "gloo_timeout_seconds": 600,
            "suite_timeout_seconds": 172800}
