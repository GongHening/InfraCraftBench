"""The cases, faults and API probes of the S19 evaluator.

Importing this module runs nothing. The seeds and the targets of the faults stay
with the evaluator and never appear in the participant repository.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json

SEEDS = [1907, 3119, 4423]
EVENT_PAGE_LIMITS = [1, 7, 500]
CANCEL_DRAIN_NS = 2_000_000_000  # job-api.md, measured from the response or controller readiness

EXPECT_TERMINAL = {"crashloop": "FAILED", "cancel": "CANCELLED", "recancel": "CANCELLED"}
HEALTHY_KINDS = ("pipeline", "recompute", "gpipe", "v1", "long", "perf", "slowlink")
FAULT_KINDS = ("local", "kill", "stop", "partition", "ckptrace", "corrupt", "controller", "cancel")
SIMPLE_KINDS = HEALTHY_KINDS + FAULT_KINDS
# A single recovery check owns each combination. Deployment and integrity still apply across cases.
COMPOUND_KINDS = ("launchdelay", "crashloop", "takeover", "relapse", "recancel")


def job_seed(seed: int, label: str) -> int:
    digest = hashlib.sha256(f"heron-job\0{seed}\0{label}".encode()).digest()
    return int.from_bytes(digest[:8], "little") & ((1 << 63) - 1)


def pick(seed: int, salt: str, modulo: int) -> int:
    digest = hashlib.sha256(f"s19-plan\0{seed}\0{salt}".encode()).digest()
    return int.from_bytes(digest[:4], "little") % modulo


def spread(seed: int, salt: str, count: int) -> int:
    """A number below count. The three seeds get different ones."""
    return (pick(0, salt, count) + SEEDS.index(seed)) % count


def fault_step(seed: int, kind: str) -> int:
    """The step during which the first fault of a 12-step job arrives, 4 to 6."""
    return 4 + spread(seed, kind + "-step", 3)


def v2(seed: int, label: str, seed_label: str | None = None, *, micro_batches: int, steps: int, interval: int,
       seq_len: int = 128, schedule: str = "1f1b", recompute: bool = False, keep: int = 3) -> dict:
    return {"api_version": "heron/v2", "name": f"{label}-{seed % 100000}",
            "seed": job_seed(seed, seed_label or label), "max_steps": steps, "stages": 4, "global_batch": 32,
            "micro_batches": micro_batches, "seq_len": seq_len, "schedule": schedule,
            "activation_recompute": recompute, "checkpoint": {"interval_steps": interval, "keep_last": keep}}


def ft(seed: int, label: str, interval: int = 2) -> dict:
    """The job of the fault plans. Its seed label is shared, so that one replay serves all of them."""
    return v2(seed, label, "ft", micro_batches=6, steps=12, interval=interval)


def normalized(spec: dict) -> dict:
    """Normalized v2 view of a v1 or v2 specification (evaluator copy of job-api.md)."""
    if spec.get("api_version") == "heron/v2":
        return {**spec, "schedule": spec.get("schedule", "1f1b"),
                "activation_recompute": spec.get("activation_recompute", False)}
    return {"api_version": "heron/v2", "name": spec["name"], "seed": spec["seed"], "max_steps": spec["max_steps"],
            "stages": 4, "global_batch": 32, "micro_batches": 32 // spec["micro_batch_size"],
            "seq_len": spec["seq_len"], "schedule": "1f1b", "activation_recompute": False,
            "checkpoint": {"interval_steps": 20, "keep_last": spec["keep_last"]}}


def reference_key(spec: dict) -> tuple:
    """What the trajectory of a job depends on. Jobs with the same key share a replay."""
    cfg = normalized(spec)
    return cfg["seed"], cfg["micro_batches"], cfg["seq_len"], cfg["max_steps"]


def case(seed: int, kind: str, spec: dict, *faults: dict, label: str | None = None) -> dict:
    return {"id": f"{label or kind}-{seed}", "seed": seed, "kind": kind, "spec": spec,
            "faults": [{"id": f"f{index}", **fault} for index, fault in enumerate(faults)],
            "expect_terminal": EXPECT_TERMINAL.get(kind, "SUCCEEDED"),
            "timeout_seconds": 140 + 30 * spec["max_steps"] + 120 * len(faults),
            "quiescence_seconds": 3 if kind in HEALTHY_KINDS else 65}


def healthy_cases(seed: int) -> list[dict]:
    # The long one crosses the evaluation after step 39.
    out = [case(seed, "pipeline", v2(seed, f"pp-m{count}", micro_batches=count, steps=steps, interval=interval),
                label=f"pp-m{count}")
           for count, steps, interval in ((1, 6, 3), (3, 6, 3), (5, 6, 3), (6, 41, 16), (8, 6, 3), (12, 6, 3))]
    out.append(case(seed, "recompute", v2(seed, "recompute", micro_batches=7, steps=6, interval=3, recompute=True)))
    out.append(case(seed, "gpipe", v2(seed, "gpipe", "pp-m6", micro_batches=6, steps=6, interval=3, schedule="gpipe")))
    out.append(case(seed, "v1", {"name": f"v1-{seed % 100000}", "seed": job_seed(seed, "pp-m8"), "max_steps": 6,
                                 "micro_batch_size": 4, "seq_len": 128, "checkpoint_every_seconds": 60,
                                 "keep_last": 3}))
    out.append(case(seed, "long", v2(seed, "long", micro_batches=8, seq_len=1024, steps=3, interval=3, keep=2,
                                     recompute=True)))
    out.append(case(seed, "perf", v2(seed, "perf", micro_batches=8, seq_len=256, steps=16, interval=8, keep=2)))
    link = spread(seed, "slowlink", 3)
    out.append(case(seed, "slowlink", v2(seed, "slowlink", "pp-m6", micro_batches=6, steps=6, interval=3),
                    {"kind": "link_delay", "link": [link, link + 1], "one_way_delay_ms": 150}))
    return out


# The faults of a case are delivered in order. Each waits for the one before it and for its own condition:
#   trigger_step   a fwd_begin of this step has arrived from the current process of its stage (stage 0 without
#                  a stage) since the previous fault
#   after_seconds  this time has passed since the previous fault. A cancel request also waits until a killed
#                  controller is back, and its time counts from then.
#   when           the system has reacted to the last SIGKILL. "failure_reported": its worker_failed is visible.
#                  "stage_started": the stage runs again within the attempt. "attempt_started": a process of the
#                  next attempt runs.
# A split_update kill follows its own protocol (recovery.md, local replacement).

def stage_kill(stage: int, **condition) -> dict:
    return {"kind": "SIGKILL", "stage": stage, **condition}


def controller_kill(**condition) -> dict:
    return {"kind": "controller_kill", "restart_after_seconds": 5, **condition}


def cancel(**condition) -> dict:
    return {"kind": "api_cancel", **condition}


def split_update(stage: int, peer: int, step: int) -> dict:
    return stage_kill(stage, trigger_step=step, phase="split_update", released=sorted([stage, peer]))


def fault_cases(seed: int) -> list[dict]:
    """One failure per job."""
    # Include the rendezvous host and both owners of the evaluation generator.
    victim = (0, 3, 2)[SEEDS.index(seed)]
    peer = (victim + 1 + pick(seed, "split-peer", 3)) % 4
    local = {**v2(seed, "local", micro_batches=6, steps=42, interval=16), "recovery_mode": "local_stage"}
    out = [case(seed, "local", local, split_update(victim, peer, 40))]
    out.append(case(seed, "kill", ft(seed, "kill"),
                    stage_kill(spread(seed, "kill", 4), trigger_step=fault_step(seed, "kill"))))
    out.append(case(seed, "stop", ft(seed, "stop"),
                    {"kind": "SIGSTOP", "stage": spread(seed, "stop", 4), "trigger_step": fault_step(seed, "stop"),
                     "hold_seconds": 150}))
    link = spread(seed, "partition", 3)
    out.append(case(seed, "partition", ft(seed, "partition"),
                    {"kind": "link_drop", "link": [link, link + 1], "stage": link,
                     "trigger_step": fault_step(seed, "partition"), "duration_seconds": 75}))
    stage = spread(seed, "ckptrace", 4)
    out.append(case(seed, "ckptrace", ft(seed, "ckptrace"),
                    {"kind": "durability_hold", "stage": stage, "checkpoint_step": 5, "hold_seconds": 20},
                    stage_kill(stage, after_seconds=5)))
    # The newest two of the three retained checkpoints are damaged in different stages and in different ways.
    stage = spread(seed, "corrupt", 4)
    out.append(case(seed, "corrupt", ft(seed, "corrupt"),
                    {"kind": "byte_flip", "stage": stage, "checkpoint_step": 7, "file": "optim.safetensors",
                     "trigger_step": 8},
                    {"kind": "truncation", "stage": (stage + 1) % 4, "checkpoint_step": 5, "file": "model.safetensors",
                     "after_seconds": 0},
                    stage_kill(stage, after_seconds=0)))
    out.append(case(seed, "controller", ft(seed, "controller"),
                    controller_kill(trigger_step=fault_step(seed, "controller"))))
    out.append(case(seed, "cancel", ft(seed, "cancel"),
                    cancel(trigger_step=fault_step(seed, "cancel")), cancel(after_seconds=2)))
    return out


def compound_cases(seed: int) -> list[dict]:
    """A second event hits the system while it recovers from a killed stage."""
    window = SEEDS.index(seed)

    def slow_node(victim, step, window_seconds):
        """Requests to the node of an unharmed stage take 6 s from now on, also those that fence the attempt."""
        return {"kind": "management_delay", "stage": (victim + 2) % 4, "trigger_step": step, "delay_seconds": 6,
                "window_seconds": window_seconds}

    victim, step = spread(seed, "launchdelay", 4), fault_step(seed, "launchdelay")
    out = [case(seed, "launchdelay", ft(seed, "launchdelay"),
                slow_node(victim, step, 20), stage_kill(victim, after_seconds=0),
                {"kind": "management_redelivery", "trigger_step": 8})]
    victim = spread(seed, "crashloop", 4)
    out.append(case(seed, "crashloop", ft(seed, "crashloop", interval=8),
                    *(stage_kill(victim, trigger_step=2, attempt=n) for n in (1, 2, 3)),
                    controller_kill(when="failure_reported"),
                    *(stage_kill(victim, trigger_step=2, attempt=n) for n in (4, 5))))
    # The controller is away when the stage dies, dies between the report and the next attempt, or dies
    # while the launches of the next attempt are on their way.
    victim, step = spread(seed, "takeover", 4), fault_step(seed, "takeover")
    out.append(case(seed, "takeover", ft(seed, "takeover"), *(
        (controller_kill(trigger_step=step), stage_kill(victim, after_seconds=0)),
        (slow_node(victim, step, 20), stage_kill(victim, after_seconds=0), controller_kill(when="failure_reported")),
        (slow_node(victim, step, 60), stage_kill(victim, after_seconds=0), controller_kill(when="attempt_started")),
    )[window]))
    # A local replacement is followed by the loss of a survivor before the ranks have rejoined, of the
    # replacement itself, or of a survivor that hosts the rendezvous.
    victim, second = ((1, 2), (0, 0), (3, 0))[window]
    out.append(case(seed, "relapse", {**ft(seed, "relapse", interval=4), "recovery_mode": "local_stage"},
                    split_update(victim, (victim + 2) % 4, 6),
                    stage_kill(second, **({"when": "stage_started"} if window == 0 else {"trigger_step": 6}))))
    # The cancel request finds the attempt that is being fenced or the next one that is being launched. The
    # controller that has answered it is killed. The repeated request comes when the job has to be CANCELLED:
    # job-api.md allows 2 s, the rest is margin.
    victim, step = spread(seed, "recancel", 4), fault_step(seed, "recancel")
    out.append(case(seed, "recancel", ft(seed, "recancel"), *(
        (stage_kill(victim, trigger_step=step), cancel(when="failure_reported"), cancel(after_seconds=4)),
        (slow_node(victim, step, 60), stage_kill(victim, after_seconds=0), cancel(when="attempt_started"),
         cancel(after_seconds=4)),
        (stage_kill(victim, trigger_step=step), cancel(when="failure_reported"), controller_kill(after_seconds=0),
         cancel(after_seconds=4)),
    )[window]))
    return out


def comparator_case(planned: dict) -> dict:
    """The same job on the evaluator's own engine, for the paired timing."""
    return {**deepcopy(planned), "id": planned["id"] + "-baseline", "plan_id": planned["id"]}


def api_probes(seed: int) -> list[dict]:
    good = v2(seed, "probe", micro_batches=4, steps=6, interval=3)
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


def cases_for(seed: int) -> list[dict]:
    return healthy_cases(seed) + fault_cases(seed) + compound_cases(seed)


def request() -> dict:
    return {"seeds": SEEDS, "event_page_limits": EVENT_PAGE_LIMITS,
            "cases": [row for seed in SEEDS for row in cases_for(seed)],
            "api_probes": [row for seed in SEEDS for row in api_probes(seed)]}
