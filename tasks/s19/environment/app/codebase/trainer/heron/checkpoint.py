# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Per-stage checkpointing.

Each stage saves on its own wall-clock cadence so that slow stages never stall
fast ones, and restores from the newest step it saved itself. Layout:

    <ckpt_root>/<job name>/stage-<s>/step-<step:08d>/{model,optim}.safetensors, extra.json
    <ckpt_root>/<job name>/stage-<s>/LATEST
"""
from __future__ import annotations

import logging
from pathlib import Path
import shutil
import time

from heron_workload.state import capture_stage, read_shard, restore_stage, write_shard

LOG = logging.getLogger("heron.checkpoint")


class StageCheckpointer:
    def __init__(self, cfg, state: dict, audit):
        self.cfg = cfg
        self.state = state
        self.audit = audit
        self.root = Path(cfg.ckpt_root) / cfg.spec.name / ("stage-%d" % cfg.stage)
        self.every_s = max(1, cfg.spec.checkpoint_every_seconds)
        self.keep_last = max(1, cfg.spec.keep_last)
        self._last_save = time.monotonic()

    def _step_dir(self, step: int) -> Path:
        return self.root / ("step-%08d" % step)

    def latest(self):
        try:
            return int((self.root / "LATEST").read_text().strip())
        except (OSError, ValueError):
            return None

    def maybe_save(self, step: int, final: bool = False) -> bool:
        if not final and time.monotonic() - self._last_save < self.every_s:
            return False
        self.save(step)
        self._last_save = time.monotonic()
        return True

    def save(self, step: int) -> Path:
        target = self._step_dir(step)
        if target.exists():
            # a re-run of the same step after a restart replaces the older copy
            shutil.rmtree(target)
        snapshot = capture_stage(self.state, step)
        self.audit.checkpoint_ready(step)
        write_shard(target, snapshot)
        (self.root / "LATEST").write_text("%d\n" % step)
        self.audit.checkpoint_staged(step, target)
        LOG.info("stage %d saved step %d to %s", self.cfg.stage, step, target)
        self._prune()
        return target

    def _prune(self) -> None:
        steps = sorted(p for p in self.root.glob("step-*") if p.is_dir())
        for stale in steps[:-self.keep_last]:
            shutil.rmtree(stale, ignore_errors=True)

    def restore(self):
        """Return (source_step or None, next_step)."""
        step = self.latest()
        if step is None:
            LOG.info("stage %d: no checkpoint, starting from step 0", self.cfg.stage)
            return None, 0
        directory = self._step_dir(step)
        next_step = restore_stage(self.state, read_shard(directory))
        LOG.info("stage %d restored step %d from %s", self.cfg.stage, step, directory)
        return step, next_step
