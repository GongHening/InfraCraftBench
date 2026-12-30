"""Shared evaluation context handed to every check function: evidence, plan, caches, replay."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager
import json
from pathlib import Path

from lineage import job_view
from model import Incomplete, InfraError, Stopped, require
import plan as plan_module
import replay as replay_module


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
        tasks, labels = {}, {}
        for item in planned:
            label = "%s:%d" % (item["family"], item["seed"])
            try:
                case = self.case(item["family"], item["seed"])
                jobs = self.jobs(case)
            except Exception as error:
                # A missing case still fails at its usual access points.
                stats["deferred"][label] = f"{type(error).__name__}: {error}"[:500]
                continue
            for index, job in enumerate(jobs):
                key = case.key, job["job_id"]
                if key in tasks or key in self.replays or key in self.replay_errors:
                    continue
                labels[key] = label if len(jobs) == 1 else "%s:%s" % (label, job.get("symbol", index))
                try:
                    request = self.replay_request(self.view(case, job))
                except Exception as error:
                    # Surface this error at replay() as well.
                    self.replay_errors[key] = error
                    stats["deferred"][labels[key]] = f"{type(error).__name__}: {error}"[:500]
                    continue
                samples = 32 * len(request["schedule"]) + 8 * len(request["extra_groups"]) + len(request["probes"])
                # The launcher mounts only this job's directory writable. Never
                # derive a path from a participant's job identifier.
                directory = self.out / "replay" / "%s-%d-%d" % (item["family"], item["seed"], index)
                tasks[key] = samples, request, directory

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
                stats["errors"][labels[key]] = str(self.replay_errors[key])[:500]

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
                stats["errors"][labels[key]] = str(self.replay_errors[key])
                continue
            try:
                self.replays[key] = future.result()
                stats["completed"] += 1
            except Exception as error:
                # Retain the original error for every consuming check. A
                # partial file from a failed process must never become a hit.
                self.replay_errors[key] = error
                stats["errors"][labels[key]] = f"{type(error).__name__}: {error}"[:500]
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

    def usage(self, case, job):
        """The counters of a job that has to have succeeded."""
        usage = self.require_terminal(case, job).get("usage")
        require(isinstance(usage, dict), "job %s shows no usage" % job["job_id"])
        return usage

    def require_workload(self, case, symbols=("A", "B", "CO1")):
        """The planned jobs did their work, so a record without a violation means something.

        The checks of the tenancy faults decide whether each of its jobs reaches its end. The others
        only need these jobs to have trained, by default one of every tenant.
        """
        if case.family != "tenancy":
            self.require_terminal(case, self.jobs(case)[0])
            return
        jobs = {job.get("symbol"): job for job in self.jobs(case)}
        for symbol in symbols:
            if symbol not in jobs:
                raise Incomplete("%s: planned job %s was not created" % (case.key, symbol))
            require(self.view(case, jobs[symbol]).committed_before(case["ended_ns"]) > 0,
                    "job %s committed no update" % jobs[symbol]["job_id"])
