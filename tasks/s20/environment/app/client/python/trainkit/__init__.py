# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Process group setup and synchronous checkpoints for the Wren trainer.

Rank 0 writes the model/optimizer (identical on every rank) and gathers the
small per-rank state (RNG streams, loader position) from the other ranks.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
import os
from pathlib import Path

from trainkit import ckptfs as layout


@dataclass
class Context:
    job_name: str
    attempt_id: str
    rank: int
    world_size: int
    grad_accum: int
    seed: int
    max_steps: int
    resumed_from_step: int | None = None


_ctx: Context | None = None
_job: dict | None = None


def _root() -> Path:
    return layout.job_dir(os.environ.get("IDD_CKPT_ROOT", "/shared/ckpt"), _ctx.job_name)


def init(job: dict) -> Context:
    import torch.distributed as dist
    global _ctx, _job
    rank, world_size = int(os.environ["RANK"]), int(os.environ["WORLD_SIZE"])
    if world_size not in (1, 2, 4, 8) or not 0 <= rank < world_size:
        raise ValueError("invalid RANK/WORLD_SIZE")
    dist.init_process_group("gloo", init_method=os.environ["WREN_RDZV"], rank=rank, world_size=world_size,
                            timeout=timedelta(seconds=60))
    _job = job
    _ctx = Context(job["name"], os.environ.get("WREN_ATTEMPT", "attempt-0"), rank, world_size, 8 // world_size,
                   job["seed"], job["max_steps"])
    return _ctx


def restore(state: dict) -> int:
    from state import read_snapshot, restore_rank_rng, restore_shared
    found = layout.latest_valid(_root())
    if found is None:
        return 0
    step, manifest = found
    model, optim, extra = read_snapshot(_root() / str(step))
    if extra["world_size"] != _ctx.world_size or manifest["world_size"] != _ctx.world_size:
        raise RuntimeError(f"checkpoint {step} was written with world size {extra['world_size']}; "
                           f"resharding to {_ctx.world_size} is not supported")
    next_step = restore_shared(state, model, optim, extra)
    restore_rank_rng(extra["rank_states"][_ctx.rank])
    # Every rank resumes the same stream position, so rank 0's loader state is enough.
    state["loader"].load_state_dict(extra["rank_states"][0]["loader"])
    _ctx.resumed_from_step = next_step - 1
    return next_step


def _due(step: int) -> bool:
    interval = _job["checkpoint"]["interval_steps"]
    return (step + 1) % interval == 0 or step + 1 == _job["max_steps"]


def checkpoint(step: int, state: dict) -> None:
    if not _due(step):
        return
    import torch.distributed as dist
    from state import capture, write_snapshot
    model, optim, extra = capture(state, step, _ctx.rank, _ctx.world_size)
    gathered = [None] * _ctx.world_size if _ctx.rank == 0 else None
    dist.gather_object(extra["rank_state"], gathered, dst=0)
    if _ctx.rank == 0:
        root = _root()
        root.mkdir(parents=True, exist_ok=True)
        staging = root / f".staging-{step}-{_ctx.attempt_id}"
        combined = {"format": "s20-distributed-state-v1", "world_size": _ctx.world_size,
                    "completed_step": step, "next_step": step + 1, "optimizer": extra["optimizer"],
                    "scheduler": extra["scheduler"], "eval_rng_hex": extra["eval_rng_hex"],
                    "rank_states": gathered}
        if staging.exists():
            import shutil
            shutil.rmtree(staging)
        files = write_snapshot(staging, (model, optim, combined))
        manifest = {"format": layout.FORMAT, "job": _ctx.job_name, "step": step, "world_size": _ctx.world_size,
                    "attempt_id": _ctx.attempt_id, **files}
        layout.publish(staging, root, step, manifest)
        layout.retain(root, _job["checkpoint"]["keep_last"])
    dist.barrier()


def finish(state: dict) -> None:
    import torch.distributed as dist
    if _ctx.rank == 0:
        from safetensors.torch import save_file
        root = _root()
        root.mkdir(parents=True, exist_ok=True)
        temporary = root / ".final.safetensors.tmp"
        tensors = {k: v.detach().cpu().contiguous() for k, v in state["model"].state_dict().items()}
        save_file(tensors, str(temporary))
        layout.fsync_file(temporary)
        os.replace(temporary, root / "final.safetensors")
        layout.fsync_dir(root)
    dist.barrier()
    dist.destroy_process_group()
