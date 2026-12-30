# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The controller: the job queue, the cohorts, everything that is on record, and the API.

One job runs at a time. Its ranks train by themselves; they ask the controller where to go on, tell it what
they have completed, and wait for each other through it. The main thread starts a cohort, looks after it and
ends it. Calls of ranks and of clients are answered in threads of their own.

Everything the controller has to remember is in the job store. It can therefore be killed at any point, and it
ends itself on an error it does not expect: the supervisor starts another one, which ends the cohort that it
finds and begins a new attempt.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import secrets
import signal
import threading
import time
from urllib.parse import urlsplit

from . import api, files, gang, nodes, rundir, spec, web
from .api import ApiError
from .registry import Registry
from .store import STATES, Fenced, Store

ROUND_SECONDS = 0.25         # between two looks at the ranks
CANCEL_SECONDS = 27.0        # for the ranks of a cancelled job to end
MAX_IDLE_RESTARTS = 8        # restarts in a row without a new step before the job is failed
GLOBAL_BATCH = 32
PACE_STEPS = 30              # for the samples per second
FAMILIES = {"train_steps_total": "counter", "train_step_duration_seconds": "gauge",
            "train_samples_per_second": "gauge", "train_checkpoints_total": "counter",
            "train_restarts_total": "counter", "train_jobs": "gauge"}


class Controller:
    def __init__(self):
        self.local = threading.local()
        self.slots = nodes.slots()
        self.pool = ThreadPoolExecutor(max_workers=max(1, len(self.slots)))         # for requests to the agents
        self.wake = threading.Event()                    # there is something to do for the main thread
        self.stopping = False
        self.cohort: gang.Cohort | None = None           # of the running job

    @property
    def store(self) -> Store:
        if not hasattr(self.local, "store"):
            self.local.store = Store()
        return self.local.store

    # ------------------------------------------------------------- main thread
    def run(self) -> None:
        """Bring one job after another to its end, first the one that an earlier controller has left."""
        self.cohort = self.left_behind()
        while not self.stopping:
            if self.cohort is None:
                self.cohort = self.next_job()
            if self.cohort is None:
                self.pause(0.5)
            else:
                self.follow(self.cohort)
                self.cohort = self.settle(self.cohort)

    def pause(self, seconds: float) -> None:
        self.wake.wait(seconds)
        self.wake.clear()

    def request_stop(self, *_) -> None:
        self.stopping = True                             # all a signal handler may do; every loop looks at it

    def left_behind(self) -> gang.Cohort | None:
        for job in self.store.jobs("RUNNING"):           # never more than one
            return gang.Cohort(job, self.slots, self.store.printed(job["job_id"], job["attempt_id"]))
        return None

    def next_job(self) -> gang.Cohort | None:
        """Begin the job that has waited longest."""
        for waiting in self.store.jobs("PENDING"):
            job = self.store.begin_attempt(waiting["job_id"])
            if job is not None:                          # else it has just been cancelled
                return gang.Cohort(job, self.slots)
        return None

    def follow(self, cohort: gang.Cohort) -> None:
        """Look after a cohort until it is over: it is done, a rank is lost, its time to form has run out, or
        something else has decided the end of the job."""
        while not self.stopping and not cohort.inherited:
            answered = self.hear(cohort, cohort.look)
            if (self.store.job(cohort.job_id)["ending"] or cohort.done()
                    or any(member.lost() for member in cohort.members)):
                return
            if not cohort.formed() and time.monotonic() > cohort.deadline:
                self.store.decide(cohort.job_id, "FAILED", {
                    "code": "RENDEZVOUS_TIMEOUT",
                    "message": f"{cohort.world_size} ranks did not come together within {gang.GANG_SECONDS:.0f} s"})
                return
            if answered and all(member.state == "running" for member in cohort.members):
                cohort.confirm()
            self.pause(ROUND_SECONDS)

    def hear(self, cohort: gang.Cohort, request) -> bool:
        """Put a request to the agents of all ranks and take in what they answer; False if an answer is missing.
        Output is stored before anything can be concluded from the state that comes with it."""
        elapsed = min(time.monotonic() - cohort.heard_at, 5.0)       # no more after this process has stood still
        cohort.heard_at = time.monotonic()
        answers = cohort.ask_agents(self.pool, request)
        answered = [(member, answer) for member, answer in zip(cohort.members, answers) if answer is not None]
        pieces = [(member.rank, piece["stream"], piece["stop"], piece["text"])
                  for member, answer in answered for piece in answer["output"]]
        if pieces:
            self.store.append_log(cohort.job_id, cohort.attempt_id, pieces)
        for member, answer in zip(cohort.members, answers):
            member.update(answer, elapsed)
        return None not in answers

    def settle(self, cohort: gang.Cohort) -> gang.Cohort | None:
        """End what is left of a cohort, then decide what follows: the cohort of the next attempt, or none.

        Nothing follows before every agent has confirmed that its rank has ended, however long that takes."""
        cohort.close()
        while not all(member.complete for member in cohort.members):
            if self.stopping:
                return cohort
            if not self.hear(cohort, cohort.fence):
                self.pause(0.2)
        if self.stopping:
            return cohort
        # No rank can publish or read here. Finish interrupted publications and retention now,
        # before a slow rendezvous or model initialization can delay cleanup.
        registry = self.registry(cohort)
        registry.recover()
        registry.retain()
        job = self.store.job(cohort.job_id)
        state, message = "FAILED", None
        if cohort.done():
            if job["final_ready"] and job["current_step"] == cohort.spec["max_steps"] - 1:
                state = "SUCCEEDED"
            else:
                message = "the ranks ended before the training was complete"
        elif not cohort.inherited and job["idle_restarts"] >= MAX_IDLE_RESTARTS:
            message = f"{MAX_IDLE_RESTARTS + 1} attempts in a row have ended without a new step"
        else:
            successor = self.store.begin_attempt(cohort.job_id, lost=cohort.reason())
            if successor is not None:
                return gang.Cohort(successor, self.slots)
        self.store.conclude(cohort.job_id, cohort.attempt_id, state,
                            {"code": "INTERNAL", "message": message} if message else None)
        return None

    def registry(self, cohort: gang.Cohort) -> Registry:
        return Registry(self.store, cohort.job_id, cohort.attempt_id, cohort.spec)

    # ------------------------------------------------------------- ranks
    def rank_call(self, request: dict) -> dict:
        """Answer a call of a rank (participant.py). Raises Fenced if its attempt is not the current one."""
        cohort, rank, action = self.cohort, request["rank"], request["action"]
        if cohort is None or cohort.attempt_id != request["attempt_id"]:
            raise Fenced("the attempt is over")
        if action == "meet":
            return {"ready": cohort.meet(rank, request["place"])}
        if action == "permit":
            return {"ready": cohort.permit(self.wake)}
        return cohort.book(rank, request["serial"], lambda: self.BOOKED[action](self, cohort, rank, request))

    def _source(self, cohort: gang.Cohort, rank: int, request: dict) -> dict:
        """Where the attempt goes on. The first rank that asks has it decided for all of them."""
        if cohort.source is None:
            step = self.registry(cohort).source(request["step"])
            if step is None and request["step"] is not None:
                return {"step": None}                    # the script gets an error for it
            self.store.record_recovery(cohort.job_id, cohort.attempt_id, step)
            cohort.source = {"step": step}
        return cohort.source

    def _report(self, cohort: gang.Cohort, rank: int, request: dict) -> dict:
        """A rank has completed a step. It counts once all of them have."""
        reports = cohort.reports.setdefault(request["step"], {})
        reports[rank] = request
        if len(reports) == cohort.world_size:
            del cohort.reports[request["step"]]
            self.store.record_step(cohort.job_id, cohort.attempt_id, request["step"], reports[0]["metrics"],
                                   [reports[other]["seconds"] for other in range(cohort.world_size)], time.time_ns())
        return {}

    def _publication(self, cohort: gang.Cohort, rank: int, request: dict) -> dict:
        self.store.publication(cohort.job_id, cohort.attempt_id, request["step"], request["pending"])
        return {}

    def _commit(self, cohort: gang.Cohort, rank: int, request: dict) -> dict:
        self.registry(cohort).commit(request["step"], request["manifest_sha256"])
        return {}

    def _no_space(self, cohort: gang.Cohort, rank: int, request: dict) -> dict:
        self.store.record_failed_write(cohort.job_id, cohort.attempt_id, request["step"],
                                       cohort.spec["on_checkpoint_error"])
        self.wake.set()
        return {}

    def _final(self, cohort: gang.Cohort, rank: int, request: dict) -> dict:
        self.store.record_final(cohort.job_id, cohort.attempt_id)
        return {}

    def _fail(self, cohort: gang.Cohort, rank: int, request: dict) -> dict:
        """The training itself has gone wrong, and would do so again in another attempt."""
        self.store.decide(cohort.job_id, "FAILED", {"code": "INTERNAL", "message": request["message"]})
        self.wake.set()
        return {}

    BOOKED = {"source": _source, "report": _report, "publication": _publication, "commit": _commit,
              "no_space": _no_space, "final": _final, "fail": _fail}

    # ------------------------------------------------------------- clients
    def submit(self, text: str) -> dict:
        try:
            job = spec.parse(text)
        except spec.InvalidSpec as error:
            raise ApiError("INVALID_SPEC", str(error)) from error
        job_id = "job-" + secrets.token_hex(8)
        self.store.submit(job_id, job)
        self.wake.set()
        return {"job_id": job_id, "state": "PENDING"}

    def cancel(self, job_id: str) -> dict:
        self.existing(job_id)
        if not self.store.cancel_pending(job_id):
            self.store.decide(job_id, "CANCELLED")       # of no effect unless the job is RUNNING
            self.wake.set()
        job = self.leaving(job_id, "RUNNING", CANCEL_SECONDS)
        if job["state"] == "RUNNING":
            raise ApiError("UNAVAILABLE", "the ranks are still being ended")
        if job["state"] != "CANCELLED":
            raise ApiError("INVALID_STATE", f"job is {job['state']}")
        return self.store.job_view(job)

    def resume(self, job_id: str) -> dict:
        job = self.existing(job_id)
        if not self.store.resume(job_id):
            raise ApiError("INVALID_STATE", f"job is {job['state']}")
        self.wake.set()
        return self.store.job_view(self.leaving(job_id, "PENDING", 5))     # usually RUNNING at once

    def leaving(self, job_id: str, state: str, seconds: float):
        """The job once it is no longer in a state, or as it is when the time is up."""
        deadline = time.monotonic() + seconds
        while (job := self.store.job(job_id))["state"] == state and time.monotonic() < deadline:
            time.sleep(0.05)
        return job

    def existing(self, job_id: str):
        job = self.store.job(job_id)
        if job is None:
            raise ApiError("NOT_FOUND", "unknown job")
        return job

    def prometheus(self) -> str:
        samples = {family: [] for family in FAMILIES}

        def sample(family: str, value, **labels) -> None:
            text = ",".join(f'{name}="{label}"' for name, label in labels.items())
            samples[family].append(f"{family}{{{text}}} {value!r}\n")

        jobs = self.store.jobs()
        for job in jobs:
            job_id = job["job_id"]
            sample("train_steps_total", self.store.step_count(job_id), job=job_id)
            steps = self.store.step_times(job_id, job["current_step"], PACE_STEPS)
            for rank, seconds in enumerate(steps[0][1] if steps else ()):
                sample("train_step_duration_seconds", seconds, job=job_id, rank=rank)
            sample("train_samples_per_second", pace([ended_ns for ended_ns, _ in steps]), job=job_id)
            for result in ("committed", "failed"):
                sample("train_checkpoints_total", self.store.counter(job_id, "checkpoints_" + result),
                       job=job_id, result=result)
            for reason in ("worker_killed", "runner_killed", "worker_unavailable"):
                sample("train_restarts_total", self.store.counter(job_id, "restarts_" + reason),
                       job=job_id, reason=reason)
        for state in STATES:
            sample("train_jobs", sum(job["state"] == state for job in jobs), state=state)
        return "".join(f"# TYPE {family} {kind}\n" + "".join(samples[family]) for family, kind in FAMILIES.items())


def pace(ended_ns: list[int]) -> float:
    """Samples per second over steps of which these are the end times, newest first; zero if they tell nothing."""
    if len(ended_ns) < 2 or ended_ns[0] <= ended_ns[-1]:
        return 0.0
    return GLOBAL_BATCH * (len(ended_ns) - 1) * 1e9 / (ended_ns[0] - ended_ns[-1])


def main() -> int:
    rundir.take("runner", wait=True)
    rundir.announce("runner")                            # without an address: at work, but not ready
    files.make_dirs(files.ckpt_root())
    Store.create()
    controller, token = Controller(), secrets.token_hex(24)
    signal.signal(signal.SIGTERM, controller.request_stop)
    address, api_url = nodes.here()["address"], nodes.topology()["controller_api"]
    web.serve(address, nodes.CONTROL_PORT, api.rank_handler(controller))
    web.serve(address, urlsplit(api_url).port, api.public_handler(controller))
    control = web.serve("127.0.0.1", 0, api.control_handler(controller, token))
    rundir.announce("runner", api_url=api_url, control_url=f"http://127.0.0.1:{control.server_port}", token=token)
    controller.run()
    return 0
