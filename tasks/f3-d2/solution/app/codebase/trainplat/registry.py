# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The committed checkpoints of a job: directories on the volume and rows in the store, kept in step.

The directory goes first. A checkpoint is recorded once its publication is durable, and forgotten
once its name is gone. A kill can leave either half undone; recover() completes it.
"""
from __future__ import annotations

from . import ckpt
from .store import Store


class Registry:
    """The checkpoints of a job in the hands of its current attempt, the only one that may change them."""

    def __init__(self, store: Store, job_id: str, attempt_id: str, keep_last: int):
        self.store, self.job_id, self.attempt_id, self.keep_last = store, job_id, attempt_id, keep_last

    def recover(self) -> int | None:
        """Put in order what the worker before left, wherever it was killed; returns the newest intact step."""
        ckpt.tidy(self.job_id)
        steps = ckpt.committed_steps(self.job_id)
        for row in self.store.checkpoints(self.job_id):
            if row["step"] not in steps:
                self.store.record_removed(self.job_id, self.attempt_id, row["step"])
        return next((step for step in steps if self.admit(step)), None)

    def admit(self, step: int) -> bool:
        """Verify a checkpoint. One that was published but not recorded is recorded now; a damaged one is
        announced, before anything falls back to an older one, and put into quarantine."""
        row = self.store.checkpoint(self.job_id, step)
        try:
            manifest, digest = ckpt.verify(self.job_id, step)
            if row is None:
                self.store.record_commit(self.job_id, self.attempt_id, step, digest, writer=manifest["attempt_id"])
                return True
            if (row["status"], row["attempt_id"], row["manifest_sha256"]) == ("valid", manifest["attempt_id"], digest):
                return True
        except ckpt.Corrupt:
            pass
        if row is None or row["status"] == "valid":
            self.store.record_corrupt(self.job_id, self.attempt_id, step, str(ckpt.directory(self.job_id, step)))
        ckpt.quarantine(self.job_id, step)
        self.store.record_removed(self.job_id, self.attempt_id, step)
        return False

    def commit(self, step: int, manifest_sha256: str) -> None:
        """Record a publication of this attempt, then drop what is no longer among the newest."""
        self.store.record_commit(self.job_id, self.attempt_id, step, manifest_sha256)
        self.retain()

    def retain(self) -> None:
        """Remove all but the newest checkpoints. The newest of all has just been written or verified."""
        for step in ckpt.committed_steps(self.job_id)[self.keep_last:]:
            self.drop(step)

    def rewind(self, step: int) -> None:
        """Give up the checkpoints after a step to which the job goes back on request: it writes them again."""
        for later in ckpt.committed_steps(self.job_id):
            if later > step:
                self.drop(later)

    def drop(self, step: int) -> None:
        ckpt.discard(self.job_id, step)
        self.store.record_removed(self.job_id, self.attempt_id, step)
