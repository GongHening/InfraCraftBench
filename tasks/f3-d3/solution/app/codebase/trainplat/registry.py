# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The committed checkpoints of a job: directories on the shared volume and rows in the store, kept in step.

Rank zero writes and publishes a checkpoint. Everything after that is done here, by the controller. The
directory goes first: a checkpoint is recorded once its publication is durable, and forgotten once its name
is gone. A kill can leave either half undone; recover() completes it.
"""
from __future__ import annotations

import functools
import json
import threading

from . import ckpt
from .store import Store


# HTTP readers have separate SQLite connections. Keep a generation's row
# and name together across verification, quarantine, publication and removal.
_registry_lock = threading.RLock()


def serialized(action):
    @functools.wraps(action)
    def call(*args, **kwargs):
        with _registry_lock:
            return action(*args, **kwargs)
    return call


class Registry:
    """The checkpoints of a job in the hands of its current attempt, the only one for which they change."""

    def __init__(self, store: Store, job_id: str, attempt_id: str, spec: dict):
        self.store, self.job_id, self.attempt_id = store, job_id, attempt_id
        self.world_size, self.keep_last = spec["world_size"], spec["checkpoint"]["keep_last"]

    @serialized
    def source(self, step: int | None = None) -> int | None:
        """The checkpoint from which the attempt goes on: the newest intact one, or the given one if it is intact.
        The checkpoints after the given one are given up then, since the job computes them again."""
        newest = self.recover()
        if step is not None:
            if step not in ckpt.committed_steps(self.job_id) or not self.admit(step):
                return None
            for later in ckpt.committed_steps(self.job_id):
                if later > step:
                    self.drop(later)
            newest = step
        self.retain()                                    # a kill may have interrupted the last cleanup
        return newest

    @serialized
    def recover(self) -> int | None:
        """Put in order what the cohort before left, wherever it was killed; returns the newest intact step."""
        # A rank might have died just before the rename. Remove only a publication that was explicitly
        # marked and never confirmed. A completed directory flush always follows durable confirmation.
        pending = self.store.unconfirmed_step(self.job_id)
        if (pending is not None and self.store.checkpoint(self.job_id, pending) is None
                and ckpt.directory(self.job_id, pending).is_dir()):
            ckpt.discard(self.job_id, pending)
        ckpt.tidy(self.job_id)                           # also flushes a removal interrupted by a second crash
        if pending is not None:
            self.store.publication(self.job_id, self.attempt_id, pending, False)
        steps = ckpt.committed_steps(self.job_id)
        for row in self.store.checkpoints(self.job_id):
            if row["step"] not in steps:
                self.store.record_removed(self.job_id, self.attempt_id, row["step"])
        return next((step for step in steps if self.admit(step)), None)

    def admit(self, step: int) -> bool:
        """Verify a checkpoint. One that was published but not recorded is recorded now; a damaged one is
        announced, before anything falls back to an older one, and put into quarantine."""
        row, files = self.store.checkpoint(self.job_id, step), ckpt.fingerprint(self.job_id, step)
        try:
            manifest, digest = ckpt.verify(self.job_id, step, self.world_size)
            if row is None:
                self.store.record_commit(self.job_id, self.attempt_id, step, digest, files,
                                         writer=manifest["attempt_id"])
                return True
            if (row["status"], row["attempt_id"], row["manifest_sha256"]) == ("valid", manifest["attempt_id"], digest):
                if row["files"] != files:
                    self.store.record_intact(self.job_id, self.attempt_id, step, files)
                return True
        except ckpt.Corrupt:
            pass
        if row is None or row["status"] == "valid":
            self.store.record_corrupt(self.job_id, self.attempt_id, step, str(ckpt.directory(self.job_id, step)))
        ckpt.quarantine(self.job_id, step)
        self.store.record_removed(self.job_id, self.attempt_id, step)
        return False

    @serialized
    def commit(self, step: int, manifest_sha256: str) -> None:
        """Record what rank zero has just published, then drop what is no longer among the newest."""
        self.store.record_commit(self.job_id, self.attempt_id, step, manifest_sha256,
                                 ckpt.fingerprint(self.job_id, step))
        self.retain()

    @serialized
    def retain(self) -> None:
        """Keep the newest intact checkpoints and remove the others."""
        kept = 0
        for step in ckpt.committed_steps(self.job_id):
            if kept == self.keep_last:
                self.drop(step)
            elif self.unchanged(step) or self.admit(step):
                kept += 1

    def unchanged(self, step: int) -> bool:
        """Whether the files of a checkpoint are as they were when it was recorded."""
        row = self.store.checkpoint(self.job_id, step)
        return row is not None and row["status"] == "valid" and row["files"] == ckpt.fingerprint(self.job_id, step)

    def drop(self, step: int) -> None:
        if self.unchanged(step) or self.admit(step):
            ckpt.discard(self.job_id, step)
            self.store.record_removed(self.job_id, self.attempt_id, step)


@functools.lru_cache(maxsize=256)
def _intact(job_id: str, step: int, world_size: int, attempt_id: str, manifest_sha256: str, files: str) -> bool:
    """Whether the bytes of a recorded checkpoint verify. They are read once for each state of its files."""
    try:
        manifest, digest = ckpt.verify(job_id, step, world_size)
    except ckpt.Corrupt:
        return False
    return (manifest["attempt_id"], digest) == (attempt_id, manifest_sha256)


@serialized
def listing(store: Store, job) -> list[dict]:
    """The recorded checkpoints of a job that are intact, in the order of their steps."""
    items, job_id, world_size = [], job["job_id"], json.loads(job["spec"])["world_size"]
    for row in store.checkpoints(job_id):
        step, files = row["step"], ckpt.fingerprint(job_id, row["step"])
        if row["status"] == "valid" and files is not None and (files == row["files"] or _intact(
                job_id, step, world_size, row["attempt_id"], row["manifest_sha256"], files)):
            items.append({"step": step, "attempt_id": row["attempt_id"], "path": str(ckpt.directory(job_id, step)),
                          "manifest_sha256": row["manifest_sha256"], "committed_at_ms": row["committed_at_ms"]})
            continue
        # A reader can be the first to discover damage, even on a finished job.
        # Make the event durable first, so a crash can only leave the move to finish.
        path = ckpt.directory(job_id, step)
        store.report_damage(row, str(path))
        if path.is_dir():
            ckpt.quarantine(job_id, step)
        store.forget_damage(row)
    return items
