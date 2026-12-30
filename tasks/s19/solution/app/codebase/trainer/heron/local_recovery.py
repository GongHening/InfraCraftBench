# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Worker-local rollback images and a Gloo-independent optimizer barrier."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import time

from heron_workload.state import SHARD_FILES, capture_stage, read_shard, restore_stage, write_shard
from .checkpoint import digest


class LocalRecovery:
    def __init__(self, cfg):
        self.cfg = cfg
        # The agent supplies the same node-local job directory on replacement.
        rollback = Path(os.environ["HERON_JOB_SPEC"]).parent / "rollback"
        for old in rollback.glob("*"):
            if old.name != cfg.attempt_id:  # left by an attempt that was fenced
                shutil.rmtree(old)
        self.images = rollback / cfg.attempt_id / f"stage-{cfg.stage}"
        self.replacement = cfg.incarnation > 0
        self.control = cfg.ckpt_root / cfg.job_id / "meta" / f"local-{cfg.attempt_id}"
        self.control.mkdir(parents=True, exist_ok=True)

    def _manifest(self, directory, step):
        return {"job": self.cfg.job_id, "attempt": self.cfg.attempt_id,
                "stage": self.cfg.stage, "completed_step": step,
                "sha256": {name: digest(directory / name) for name in (*SHARD_FILES, "step_end.json")}}

    def save(self, state, step, engine):
        """Preserve the state after evaluation, before drawing the next batch."""
        tmp = self.images / f"{step}.tmp"
        write_shard(tmp, capture_stage(state, step))
        # The replacement runs on the same worker, so it shares our monotonic
        # clock. Keep this timestamp private to the attempt, outside the shard.
        (tmp / "step_end.json").write_text(json.dumps(engine.previous_end, allow_nan=False))
        (tmp / "local.json").write_text(json.dumps(self._manifest(tmp, step)))
        tmp.rename(self.images / str(step))
        previous = self.images / str(step - 1)
        if previous.exists():
            shutil.rmtree(previous)

    def restore(self, state, step, engine):
        directory = self.images / str(step - 1)
        if json.loads((directory / "local.json").read_text()) != self._manifest(directory, step - 1):
            raise ValueError("local rollback image failed validation")
        snapshot = read_shard(directory)
        extra = snapshot[2]
        if (extra["completed_step"] != step - 1
                or extra["dataset_manifest_sha256"] != state["dataset_manifest_sha256"]):
            raise ValueError("wrong local recovery boundary")
        state["optimizer"].zero_grad(set_to_none=True)
        if restore_stage(state, snapshot) != step:
            raise ValueError("local recovery cursor mismatch")
        # Measure the replay from the last accepted step_end, including the
        # discarded computation and the time spent reforming the group.
        engine.previous_end = json.loads((directory / "step_end.json").read_text())
        return step - 1, step

    def close(self):
        if self.images.exists():
            shutil.rmtree(self.images)

    def _publish(self, phase, step):
        # One writer per marker. Only decimal high-water marks are shared.
        path = self.control / f"{phase}-{self.cfg.stage}"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(str(step))
        tmp.replace(path)

    def _arrive(self, phase, step, *, interruptible=False, exclude=None):
        self._publish(phase, step)
        pending = {self.control / f"{phase}-{rank}" for rank in range(self.cfg.stages)
                   if rank != self.cfg.stage and rank != exclude}
        while pending:
            if interruptible and (self.control / "rejoin.json").exists():
                return False
            for path in tuple(pending):
                try:
                    if int(path.read_text()) >= step:
                        pending.remove(path)
                except FileNotFoundError:
                    pass
            if pending:
                time.sleep(0.01)
        return True

    def drained(self, step):
        # No more Gloo calls between this point and the commit decision.
        self._arrive("drained", step)

    def commit(self, step):
        # A rank may die after its own update. Require a second vote that
        # could only have been made after seeing all four completed updates.
        if (self._arrive("updated", step, interruptible=True)
                and self._arrive("accepted", step, interruptible=True)):
            return True
        failed = json.loads((self.control / "rejoin.json").read_text())["stage"]
        # All live ranks must finish their speculative step_end before any
        # one of them starts tearing down the old group.
        self._arrive("abandoned", step, exclude=failed)
        return False

    def restored(self, step):
        self._arrive("restored", step)

    def rejoin(self):
        """Called after group destruction on survivors, before init on the new rank."""
        command = self.control / "rejoin.json"
        while not command.exists():
            time.sleep(0.02)
        notice = json.loads(command.read_text())
        target, step = notice["stage"], notice["next_step"]
        if self.replacement != (target == self.cfg.stage):
            raise RuntimeError("incorrect stage replacement")
        if not self.replacement:
            self._publish("retired", step)
        for rank in range(self.cfg.stages):
            if rank != target:
                marker = self.control / f"retired-{rank}"
                while not marker.exists():
                    time.sleep(0.01)
                if int(marker.read_text()) != step:
                    raise RuntimeError("incorrect retired group")
        # A prior round's votes must never complete a barrier on the redo.
        self.control = self.control / "reformed"
        self.control.mkdir(exist_ok=True)
        return step, notice["port"]
