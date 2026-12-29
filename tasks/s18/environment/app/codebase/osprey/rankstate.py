# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Rank-local state captured next to the replicated model/optimizer tensors."""
from __future__ import annotations

from model import GLOBAL_BATCH


def capture(engine, step: int) -> dict:
    ctx = engine.ctx
    return {"rank": ctx.rank,
            "node_id": ctx.node_id,
            "eval_rng": engine.eval_rng.get_state().numpy().tobytes().hex(),
            "slot_noise": [engine.noise[slot].state_dict() for slot in engine.local],
            "loader": {"cursor": (step + 1) * GLOBAL_BATCH}}


def restore(engine, saved: dict, step: int) -> None:
    import torch
    if saved.get("loader", {}).get("cursor") != (step + 1) * GLOBAL_BATCH:
        raise ValueError("loader cursor does not match the checkpoint step")
    engine.eval_rng.set_state(torch.tensor(list(bytes.fromhex(saved["eval_rng"])), dtype=torch.uint8))
    states = saved.get("slot_noise", [])
    if len(states) != len(engine.local):
        raise ValueError("rank state holds a different number of local slots")
    # Local slots are restored positionally: element i belongs to this rank's i-th slot.
    for slot, state in zip(engine.local, states):
        engine.noise[slot].load_state_dict({**state, "slot": slot})
