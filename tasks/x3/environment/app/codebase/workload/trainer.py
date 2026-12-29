#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable RL trainer entry. The platform supplies the `rlrt` library (task/interfaces/rlrt.md)."""
from __future__ import annotations

from pathlib import Path

import runtime  # validates the determinism environment before torch is imported

import torch

import pg
import policy
import records
from audit import Audit
from prompts import PromptSet, file_sha256
from state import TrainerState

INT64_MAX = (1 << 63) - 1


def _context_ok(ctx) -> bool:
    return (isinstance(ctx.job_id, str) and records.JOB_ID.match(ctx.job_id) is not None
            and isinstance(ctx.attempt_id, str) and records.REQUEST_ID.match(ctx.attempt_id) is not None
            and type(ctx.seed) is int and 0 <= ctx.seed <= INT64_MAX
            and type(ctx.total_updates) is int and 1 <= ctx.total_updates <= 10000
            and type(ctx.initial_version) is int and 0 <= ctx.initial_version <= INT64_MAX - ctx.total_updates
            and type(ctx.max_staleness) is int and 0 <= ctx.max_staleness <= 8)


def main():
    frozen = runtime.check_runtime()
    import rlrt
    ctx = rlrt.trainer_context()
    if not _context_ok(ctx):
        raise RuntimeError("rlrt.trainer_context() returned an invalid context")
    prompt_set = PromptSet(runtime.DATASET)
    if prompt_set.manifest_sha256 != frozen["lock"]["dataset_manifest_sha256"]:
        raise RuntimeError("prompt set differs from the runtime lock")
    model = policy.load_initial(prompt_set)
    optimizer, scheduler = pg.components(model)
    state = TrainerState(model, optimizer, scheduler, pg.trainer_rng(ctx.seed))
    start = rlrt.restore(state)
    if type(start) is not int or not 0 <= start <= ctx.total_updates:
        raise RuntimeError("rlrt.restore() returned an invalid update index")
    audit = Audit("trainer", {"job_id": ctx.job_id, "attempt_id": ctx.attempt_id})
    audit.emit("trainer_start", seed=ctx.seed, initial_version=ctx.initial_version,
               total_updates=ctx.total_updates, max_staleness=ctx.max_staleness, start_update=start,
               workload_sha256=file_sha256(Path(__file__)), runtime=frozen["versions"],
               threads=torch.get_num_threads(), **state.digests(start, ctx.initial_version + start))
    for update in range(start, ctx.total_updates):
        if rlrt.should_stop():
            audit.emit("stopped", next_update=update)
            break
        version_in = ctx.initial_version + update
        batch = rlrt.next_batch(update)
        if not isinstance(batch, list) or len(batch) != pg.GROUPS_PER_UPDATE:
            raise RuntimeError("rlrt.next_batch() must return a list of 4 group records")
        raw = [bytes(item) for item in batch]
        groups = [records.parse_group(item) for item in raw]
        audit.emit("batch_begin", update=update, version_in=version_in,
                   groups=[{"job_id": g["job_id"], "position": g["position"], "prompt_id": g["prompt_id"],
                            "version": g["version"], "record_sha256": records.record_sha256(item)}
                           for g, item in zip(groups, raw)])
        stats = pg.update(state, groups, prompt_set)
        version_out = version_in + 1
        audit.emit("update_done", update=update, version_out=version_out,
                   **state.digests(update + 1, version_out), **stats)
        audit.emit("commit_begin", update=update, version_out=version_out)
        rlrt.commit_update(update, version_out, state)
        audit.emit("commit_done", update=update, version_out=version_out)
    else:
        rlrt.finish(state)
        audit.emit("trainer_end", updates_applied=ctx.total_updates)
    audit.close()


if __name__ == "__main__":
    main()
