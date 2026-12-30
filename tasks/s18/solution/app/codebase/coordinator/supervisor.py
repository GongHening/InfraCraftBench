# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Runs the jobs one after another, each of them attempt by attempt until it is over.

Between two attempts no rank exists. In that time the supervisor finishes the commits of the old attempt, deletes what
it left behind and validates the checkpoint that the next one restores.
"""
from concurrent.futures import ThreadPoolExecutor
from itertools import cycle
import logging
import time

from osprey_format import shards
from osprey_format.common import Invalid
from . import agents
from .job import TERMINAL, now_ms
from .storage import validate_import

LOG = logging.getLogger("osprey.supervisor")
PORTS = range(29400, 29600)     # for the rendezvous of the ranks
MAX_FAILURES = 3                # failed attempts in a row without a new checkpoint
CANCEL_GRACE = 30               # seconds until the ranks of a cancelled job are killed
DRAIN_LIMIT = 60
PROBE_INTERVAL = 2
LOST_AFTER = 20                 # seconds without a sign of a rank


class Supervisor:
    def __init__(self, platform):
        self.platform = platform
        self.ports = cycle(PORTS)
        self.pool = ThreadPoolExecutor(len(platform.workers), thread_name_prefix="agents")

    def run(self):
        while True:
            with self.platform.changed:
                job = self.platform.changed.wait_for(self.next_job)
            try:
                self.train(job)
            except Exception as error:
                LOG.exception("%s cannot go on", job.id)
                self.give_up(job, error)

    def next_job(self):
        return next((job for job in self.platform.jobs.values() if job.state not in TERMINAL), None)

    def train(self, job):
        job.directory.create()
        while not self.over(job):
            try:
                step, source = self.starting_point(job)
            except Invalid as error:
                self.refuse_import(job, error)
                continue
            if self.begin(job, step):
                self.attempt(job, source)
                self.settle(job)

    def over(self, job):
        """Between two attempts, decide whether the job needs another one."""
        last = job.spec["max_steps"] - 1
        with self.platform.update():
            complete = last in job.catalog and job.resize is None
            if job.state in TERMINAL:
                return True
            if job.attempt and not (complete or job.failure or job.stop_requested):
                job.fail("the ranks ended before the last step")
            if job.cancelled:
                job.finish("CANCELLED", reason="cancelled by request")
            elif complete:
                job.finish("COMPLETED", final_step=last)
            elif job.failures >= MAX_FAILURES:
                job.finish("FAILED", reason=job.failure)
            return job.state in TERMINAL

    def starting_point(self, job):
        """(step, directory) of the newest valid checkpoint, else of the import, else (None, None).

        Damaged checkpoints are rejected on the way. Raises Invalid for a damaged import.
        """
        while job.catalog:
            step = max(job.catalog)
            try:
                job.directory.validate(step)
            except Invalid as error:
                self.reject(job, step, error, job.catalog[step]["transaction_id"])
            else:
                return step, str(job.directory.step(step))
        if job.spec.get("init_from"):
            return validate_import(job.spec), job.spec["init_from"]["path"]
        return None, None

    def reject(self, job, step, error, transaction_id):
        LOG.warning("%s rejects step %d: %s (%s)", job.id, step, error.code, error)
        with self.platform.update():
            job.reject(step, error.code, transaction_id)
        job.directory.quarantine(step)

    def refuse_import(self, job, error):
        LOG.warning("%s cannot use its import: %s (%s)", job.id, error.code, error)
        with self.platform.update():
            if job.state not in TERMINAL:       # it can have been cancelled in the meantime
                job.event("import_rejected", dict(reason=error.code))
                job.finish("FAILED", reason=f"import rejected: {error}")

    def begin(self, job, step):
        with self.platform.update():
            if job.cancelled:
                return False
            job.begin(step, self.platform.workers)
            return True

    def attempt(self, job, source):
        """Start the ranks of the current attempt and return when all of them are gone."""
        workers = self.platform.workers[:job.world]
        failure = self.launch(job, workers, source) or self.watch(job, workers)
        if failure:
            with self.platform.update():
                job.fail(*failure)
        self.drain(job, workers)

    def launch(self, job, workers, source):
        attempt_id = job.attempt["id"]
        spec = {**job.spec, "job_id": job.id, "attempt_id": attempt_id, "world_size": job.world}
        common = dict(job_id=job.id, attempt_id=attempt_id, world_size=job.world, job=spec, resume_path=source,
                      master_addr=workers[0]["address"], master_port=next(self.ports))
        orders = [dict(common, rank=rank) for rank in range(job.world)]
        # Wait for all of them, because no launch may be under way when the attempt is drained.
        failures = list(self.pool.map(agents.launch, workers, orders))
        return next(((failure, rank) for rank, failure in enumerate(failures) if failure), None)

    def watch(self, job, workers):
        """Wait for the ranks. Returns (reason, rank) of the first failure, or None if there was none."""
        stopped = None
        probed = time.monotonic()
        seen = dict.fromkeys(range(job.world), probed)

        def news():
            return (job.first_failure() or len(job.exits) == job.world or job.superseded
                    or job.stop_requested and stopped is None)

        while True:
            with self.platform.changed:
                self.platform.changed.wait_for(news, timeout=PROBE_INTERVAL)
                if job.first_failure() or len(job.exits) == job.world:
                    return job.first_failure()
            self.discard_superseded(job)
            now = time.monotonic()
            if job.stop_requested and stopped is None:
                order = dict(job_id=job.id, attempt_id=job.attempt["id"])
                # The ranks agree on a stop, so it is enough that one of them learns about it.
                if any(agents.stop(worker, order) for worker in workers):
                    stopped = now
                else:
                    time.sleep(0.2)
            if job.cancelled and stopped is not None and now - stopped > CANCEL_GRACE:
                return None
            if now - probed >= PROBE_INTERVAL:
                probed = now
                listed = self.pool.map(lambda worker: agents.running(worker, job.attempt["id"]), workers)
                seen.update({rank: now for ranks in listed for rank in ranks})
                # An agent can die between the end of its rank and the report about it.
                lost = [rank for rank in seen if rank not in job.exits and now - seen[rank] > LOST_AFTER]
                if lost:
                    return "no agent knows what became of the rank", lost[0]

    def drain(self, job, workers):
        """Kill what is left of the attempt. Returns when every agent has confirmed that nothing is."""
        order = dict(job_id=job.id, attempt_id=job.attempt["id"])
        deadline = time.monotonic() + DRAIN_LIMIT
        while workers:
            gone = self.pool.map(lambda worker: agents.kill(worker, order), workers)
            workers = [worker for worker, confirmed in zip(workers, gone) if not confirmed]
            if workers:
                if time.monotonic() > deadline:
                    raise RuntimeError("ranks may still run on " + ", ".join(worker["id"] for worker in workers))
                time.sleep(0.2)

    def discard_superseded(self, job):
        with self.platform.changed:
            steps, job.superseded = job.superseded, []
        for step in steps:
            try:
                job.directory.remove(job.directory.step(step))
            except OSError as error:
                LOG.warning("step %d of %s stays until the attempt is over: %s", step, job.id, error)

    def settle(self, job):
        """Finish the commits of the attempt that is over and delete everything it left behind.

        The rename of the manifest decided them. Whoever did it can have died before it told anybody.
        """
        for step in job.directory.published():
            if step in job.catalog or step in job.superseded:
                continue
            try:
                manifest = job.directory.finish_commit(step)
            except Invalid as error:
                self.reject(job, step, error, job.directory.transaction(step))
                continue
            seconds = max(0, now_ms() - manifest["created_unix_ms"]) / 1000
            with self.platform.update():
                job.commit(shards.commit_details(manifest), manifest["attempt_id"], seconds)
        job.directory.sweep(job.catalog)
        job.superseded.clear()

    def give_up(self, job, error):
        if job.attempt:
            order = dict(job_id=job.id, attempt_id=job.attempt["id"])
            list(self.pool.map(lambda worker: agents.kill(worker, order), self.platform.workers))
        with self.platform.update():
            if job.state not in TERMINAL:
                job.finish("FAILED", reason=str(error))
