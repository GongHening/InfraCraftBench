# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What the controller knows about its jobs. Nothing in this module does I/O."""
from collections import Counter
from contextlib import contextmanager
import secrets
import threading
import time

from osprey_format import shards
from .storage import JobDirectory

TOKENS_PER_STEP = 6144
TERMINAL = ("COMPLETED", "FAILED", "CANCELLED")


def now_ms():
    return time.time_ns() // 1_000_000


class Platform:
    """The workers, every job, and the lock that guards both."""

    def __init__(self, workers, root):
        self.workers, self.root = workers, root
        self.jobs = {}
        self.changed = threading.Condition()

    @contextmanager
    def update(self):
        """Hold the lock for a change that another thread may be waiting for."""
        with self.changed:
            yield
            self.changed.notify_all()


class Job:
    """The view, checkpoint list and events of a job, the numbers behind its metrics, and what was asked of it.

    Every method needs Platform.changed.
    """

    def __init__(self, spec, root):
        self.id, self.spec = "j-" + secrets.token_hex(6), spec
        self.directory = JobDirectory(root, self.id)
        self.state, self.created = "QUEUED", now_ms()
        self.cancelled, self.resize = False, None      # requests, the second one as a world size

        self.world = spec["world_size"]                # of the current attempt
        self.attempt, self.attempts = None, 0          # the current one as in the job view, and how many there were
        self.exits = {}                                # rank -> how it failed, None if it did not
        self.failure = None                            # why the current attempt failed
        self.failures = 0                              # failed attempts since the last commit
        self.restarts = self.reshards = 0

        self.step, self.loss, self.tokens = -1, 0.0, 0
        self.catalog = {}                              # step -> entry of the checkpoint list
        self.superseded = []                           # steps that retention still has to delete
        self.settled = set()                           # transactions that were listed or rejected
        self.save_seconds, self.saved_bytes, self.rejections = [], 0, Counter()
        self.events = []
        self.event("submitted", dict(world_size=self.world))

    def event(self, kind, detail, attempt_id=None):
        entry = dict(seq=len(self.events) + 1, type=kind, at_unix_ms=now_ms(), detail=detail)
        if attempt_id or self.attempt:
            entry["attempt_id"] = attempt_id or self.attempt["id"]
        self.events.append(entry)

    def view(self):
        return dict(id=self.id, state=self.state, spec=self.spec, world_size=self.resize or self.world,
                    attempt=self.attempt, last_completed_step=self.step,
                    last_committed_step=max(self.catalog, default=-1), restarts=self.restarts,
                    created_unix_ms=self.created)

    def checkpoints(self):
        return [self.catalog[step] for step in sorted(self.catalog)]

    @property
    def stop_requested(self):
        return self.cancelled or self.resize is not None

    def begin(self, resume_step, workers):
        """Make another attempt the current one, at the size that was asked for. Reports of the old one are void."""
        previous, resized = self.world, self.resize is not None
        if resized:
            self.world, self.resize = self.resize, None
        if self.failure:
            self.restarts, self.failure = self.restarts + 1, None
        self.attempts += 1
        self.state, self.exits = "RUNNING", {}
        self.step = -1 if resume_step is None else resume_step
        start = dict(world_size=self.world, resume_step=resume_step,
                     nodes=[worker["id"] for worker in workers[:self.world]])
        self.attempt = dict(id=f"a{self.attempts}-{secrets.token_hex(4)}", **start, started_unix_ms=now_ms())
        self.event("attempt_started", start)
        if resized:
            self.reshards += 1
            self.event("resize_completed", {"from": previous, "to": self.world, "resumed_step": resume_step})

    def progress(self, step, loss):
        """Every rank completed this step. A report that got lost is made up for by the next one."""
        if step > self.step:
            self.tokens += TOKENS_PER_STEP * (step - self.step)
            self.step, self.loss = step, loss

    def exited(self, rank, failure):
        self.exits.setdefault(rank, failure)

    def first_failure(self):
        return next(((failure, rank) for rank, failure in self.exits.items() if failure), None)

    def fail(self, reason, rank=None):
        """The current attempt failed. The job goes on with another one."""
        self.failure, self.failures = reason, self.failures + 1
        self.event("attempt_failed", dict(reason=reason, rank=rank))

    def commit(self, details, attempt_id, seconds):
        """List and announce a checkpoint whose commit is durable. The same transaction can be reported again."""
        if details["transaction_id"] in self.settled:
            return
        self.settled.add(details["transaction_id"])
        step = details["step"]
        self.catalog[step] = dict(step=step, world_size=details["world_size"],
                                  format=shards.save_format(self.spec["checkpoint"]),
                                  path=str(self.directory.step(step)), transaction_id=details["transaction_id"],
                                  committed_unix_ms=now_ms())
        self.event("checkpoint_committed", details, attempt_id)
        self.save_seconds.append(seconds)
        self.saved_bytes += details["bytes"]
        self.failures = 0
        for old in sorted(self.catalog)[:-self.spec["checkpoint"]["keep_last"]]:
            del self.catalog[old]
            self.superseded.append(old)

    def reject(self, step, reason, transaction_id):
        self.settled.add(transaction_id)
        self.catalog.pop(step, None)
        self.rejections[reason] += 1
        self.event("checkpoint_rejected", dict(step=step, reason=reason, transaction_id=transaction_id))

    def finish(self, state, **detail):
        self.state, self.resize = state, None
        self.event(state.lower(), detail)
