"""Shared evaluation context handed to every check function: evidence, plan, caches, replay."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager
import json
from pathlib import Path

from lineage import job_view
from model import Incomplete, InfraError, Stopped, require, strict_json
import plan as plan_module
import replay as replay_module


# Only these live families need an independent training replay.
REPLAY_FAMILIES = {"clean", *plan_module.ADAPTIVE}


class Context:
    def __init__(self, submission: Path, out: Path, options, sdk_stage):
        self.submission, self.out, self.options, self.sdk = submission, out, options, sdk_stage
        self.plan = plan_module
        self.evidence = None
        self.evidence_error = Incomplete("trusted driver evidence not collected")
        self.views, self.replays, self.replay_errors = {}, {}, {}
        self.build_failed = False
        self.limited_driver = False
        # Set by grader.TimeLimit: start nothing long any more / write the result now.
        self.stopped = self.expired = self.raising = False

    @contextmanager
    def interruptible(self):
        """Allow grader.TimeLimit to raise Stopped inside this block."""
        self.raising = True
        try:
            if self.expired:
                raise Stopped
            yield
        finally:
            self.raising = False

    # ---------------------------------------------------------------- evidence access
    def case(self, family, seed, completed=True):
        if self.evidence is None or self.build_failed or self.limited_driver:
            raise self.evidence_error
        return self.evidence.case(family, seed, completed=completed)

    def inventory(self, case=None):
        if self.evidence is None:
            raise self.evidence_error
        source = self.evidence.data if case is None else case.data
        ref = source.get("inventory")
        if ref is None:
            scope = "build preflight" if case is None else case.key
            raise Incomplete("%s: evaluator inventory not captured" % scope)
        return self.evidence.json(ref)

    def tenant_bucket(self, tenant, case):
        for item in self.inventory(case)["tenants"]:
            if item["name"] == tenant:
                return item["bucket"]
        raise InfraError("tenant %s missing from the inventory" % tenant)

    def prompt_count(self):
        if self.options.dataset is None:
            raise Incomplete("dataset facility not provided")
        manifest = json.loads((self.options.dataset / "manifest.json").read_text())
        return manifest["prompt_count"]

    def jobs(self, case):
        jobs = case.jobs()
        if not jobs:
            raise Incomplete("%s: no submitted jobs recorded" % case.key)
        return jobs

    def view(self, case, job):
        return job_view(case, job, self.views)

    def main_view(self, case):
        return self.view(case, self.jobs(case)[0])

    # ---------------------------------------------------------------- final API listings
    def final_job(self, case, job):
        exchange = case.http("final.job.%s" % job["job_id"])
        require(exchange.status == 200, "final GET of job %s returned %s" % (job["job_id"], exchange.status))
        return exchange.json(), exchange.body

    def final_list(self, case, job, kind):
        from telemetry import collect_pages
        field = {"events": "next_after_seq", "versions": "next_after", "checkpoints": "next_after"}[kind]
        cursor = {"events": "after_seq", "versions": "after", "checkpoints": "after"}[kind]
        return collect_pages(case, "final.%s.%s" % (kind, job["job_id"]), field, cursor)

    def polls(self, case, job):
        """[(at_ns, body)] of the evaluator's 1 s status polls of a job."""
        result = []
        for exchange in case.http_prefix("poll.%s." % job["job_id"]):
            if exchange.status == 200:
                body = exchange.json()
                if isinstance(body, dict):
                    result.append((exchange.end_ns, body))
        if not result:
            raise Incomplete("%s: no status polls of %s" % (case.key, job["job_id"]))
        return sorted(result, key=lambda item: item[0])

    def state_times(self, case, job):
        """First poll time at which each state was observed."""
        first = {}
        for at, body in self.polls(case, job):
            first.setdefault(body.get("state"), at)
        return first

    # ---------------------------------------------------------------- replay
    def replay_request(self, view):
        for name in ("python", "dataset", "runtime_lock"):
            if getattr(self.options, name) is None:
                raise Incomplete("replay needs the %s facility" % name.replace("_", "-"))
        probes = [{"prompt_id": p["prompt_id"], "version": p["version"], "sample_index": p["sample_index"]} for p in view.probes
                  if view.initial <= p["version"] <= view.initial + view.total]
        return {"format": "x3-replay-request-v1", "job_id": view.job_id, "seed": view.spec["seed"],
                "initial_version": view.initial, "total_updates": view.total, "schedule": view.schedule(),
                "extra_groups": view.extra_groups(), "probes": [dict(t) for t in {tuple(sorted(p.items())) for p in probes}]}

    def prefetch_replays(self, planned):
        workers = replay_module.prefetch_workers(self.options.driver, self.options.python)
        stats = {"workers": workers, "submitted": 0, "completed": 0, "deferred": {}, "errors": {}}
        if workers <= 1:
            return stats

        # Read and verify artifacts and build lineage caches on this thread only.
        tasks = {}
        for item in planned:
            family, seed = item["family"], item["seed"]
            if family not in REPLAY_FAMILIES:
                continue
            key = None
            try:
                case = self.case(family, seed)
                jobs = self.jobs(case)
                job = jobs[0]
                view = self.view(case, job)
                key = case.key, view.job_id
                if key in tasks or key in self.replays or key in self.replay_errors:
                    continue
                request = self.replay_request(view)
                samples = 32 * len(request["schedule"]) + 8 * len(request["extra_groups"]) + len(request["probes"])
                # The launcher mounts only this case's directory writable. Never
                # derive a path from a participant's job identifier.
                directory = self.out / "replay" / f"{family}-{seed}"
                tasks[key] = samples, request, directory
            except Exception as error:
                # Missing cases still fail at their usual access points. If the
                # request itself failed, surface that error at replay() as well.
                if key is not None:
                    self.replay_errors[key] = error
                stats["deferred"][f"{family}:{seed}"] = f"{type(error).__name__}: {error}"[:500]

        # Each worker runs a separate frozen single-CPU container. Start the
        # longest requests first to minimize the remaining replay time.
        futures = {}
        pool = None
        try:
            pool = ThreadPoolExecutor(max_workers=workers)
            for key, (_, request, directory) in sorted(tasks.items(), key=lambda item: -item[1][0]):
                future = pool.submit(replay_module.run, self.options.python, request, directory,
                                     self.options.dataset, self.options.runtime_lock)
                futures[future] = key
        except (RuntimeError, OSError) as error:
            # An exhausted host must not abort grading after live collection.
            for key in tasks.keys() - set(futures.values()):
                self.replay_errors[key] = InfraError(f"could not schedule replay: {error}")
                stats["errors"][key[0]] = str(self.replay_errors[key])[:500]

        stats["submitted"] = len(futures)
        try:
            with self.interruptible():
                if not self.stopped:
                    wait(futures)
        except Stopped:
            pass
        if pool:
            pool.shutdown(wait=False, cancel_futures=True)
        for future, key in futures.items():
            if not future.done() or future.cancelled():
                self.replay_errors[key] = Incomplete("the time limit of the run expired during the replay")
                stats["errors"][key[0]] = str(self.replay_errors[key])
                continue
            try:
                self.replays[key] = future.result()
                stats["completed"] += 1
            except Exception as error:
                # Retain the original error for every consuming check. A
                # partial file from a failed process must never become a hit.
                self.replay_errors[key] = error
                stats["errors"][key[0]] = f"{type(error).__name__}: {error}"[:500]
        return stats

    def replay(self, case, view):
        key = case.key, view.job_id
        if key in self.replay_errors:
            raise self.replay_errors[key]
        if key in self.replays:
            return self.replays[key]
        if self.stopped:
            raise Incomplete("the time limit of the run expired before the replay")
        request = self.replay_request(view)
        result = replay_module.run(self.options.python, request, self.out / "replay", self.options.dataset,
                                   self.options.runtime_lock)
        self.replays[key] = result
        return result

    def require_terminal(self, case, job, state="SUCCEEDED"):
        body, _ = self.final_job(case, job)
        shown = body.get("state") if isinstance(body, dict) else None
        require(shown == state, "job %s ended %s, expected %s" % (job["job_id"], shown, state))
        return body


    def require_ended(self, case, symbols=None):
        """The planned jobs ran to their end, so records about the whole case are not cut short."""
        if case.family != "tenancy":
            self.require_terminal(case, self.jobs(case)[0])
            return
        jobs = {job.get("symbol"): job for job in self.jobs(case)}
        for symbol in symbols or self.plan.TENANCY_JOBS:
            if symbol not in jobs:
                raise Incomplete("%s: planned job %s was not created" % (case.key, symbol))
            body, _ = self.final_job(case, jobs[symbol])
            require(isinstance(body, dict) and body.get("state") == "SUCCEEDED", "job %s did not succeed" % jobs[symbol]["job_id"])


def load_json(path: Path):
    return strict_json(Path(path).read_bytes())
