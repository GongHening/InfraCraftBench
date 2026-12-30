"""Reductions of trusted audit records: trainer attempts, the final lineage, groups and loads.

The lineage is rebuilt backwards from the attempt that finished: each attempt that
restored state is chained to the earlier execution whose post-update digests equal its
restored digests. Executions that were rolled back are kept for divergence checks.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import sys

from model import Incomplete, Violation, require

sys.path.insert(0, str(Path(__file__).resolve().parent / "oracle_workload"))
from prompts import PromptStream  # noqa: E402

GROUPS_PER_UPDATE = 4
GROUP_SIZE = 8


@dataclass
class Execution:
    attempt: str
    update: int
    batch: dict
    batch_ns: int
    done: dict = None
    done_ns: int = None
    commit_begin_ns: int = None
    commit_done_ns: int = None


@dataclass
class Attempt:
    attempt_id: str
    start: dict
    start_ns: int
    pid: int
    node: str
    executions: dict = field(default_factory=dict)
    end_ns: int = None
    stopped: bool = False


@dataclass
class Generation:
    worker: str
    node: str
    pid: int
    position: int
    prompt_id: int
    version: int
    sample_keys: list
    begin_ns: int
    done: dict = None
    done_ns: int = None
    submitted_ns: int = None


class JobView:
    def __init__(self, case, job_id: str, spec: dict):
        self.case, self.job_id, self.spec = case, job_id, spec
        self.initial = spec["initial_version"]
        self.total = spec["total_updates"]
        self.staleness = spec["max_staleness"]["versions"]
        self.decision = None
        if "prefetch_groups" in spec["max_staleness"]:
            # Use the evaluator's own planned request, never a reported Job or event.
            from plan import faults
            self.decision = next(f for f in faults(case.family, case.seed) if f["id"] == "decision")
        self.publish_every = spec["weight_sync"]["publish_every_updates"]
        self.interval = spec["checkpoint"]["interval_updates"]
        self.attempts: dict[str, Attempt] = {}
        self.generations: list[Generation] = []
        self.loads: list[dict] = []
        self.probes: list[dict] = []
        self._build()

    def _build(self):
        open_groups = {}
        for row in self.case.audit():
            record, at = row["record"], row["at_ns"]
            if record.get("role") == "trainer" and record.get("job_id") == self.job_id:
                attempt_id, event = record["attempt_id"], record["event"]
                if event == "trainer_start":
                    require(attempt_id not in self.attempts, "trainer attempt_id reused: " + attempt_id)
                    self.attempts[attempt_id] = Attempt(attempt_id, record, at, row["pid"], row["node"])
                    continue
                attempt = self.attempts.get(attempt_id)
                if attempt is None:
                    raise Violation("trainer audit record before trainer_start: " + attempt_id)
                if event == "batch_begin":
                    require(record["update"] not in attempt.executions, "attempt executed an update twice")
                    attempt.executions[record["update"]] = Execution(attempt_id, record["update"], record, at)
                elif event in ("update_done", "commit_begin", "commit_done"):
                    execution = attempt.executions.get(record["update"])
                    require(execution is not None, "%s without batch_begin" % event)
                    if event == "update_done":
                        execution.done, execution.done_ns = record, at
                    elif event == "commit_begin":
                        execution.commit_begin_ns = at
                    else:
                        execution.commit_done_ns = at
                elif event in ("trainer_end", "stopped"):
                    attempt.end_ns = at
                    attempt.stopped = event == "stopped"
            elif record.get("role") == "rollout":
                event = record["event"]
                worker = record["worker_id"]
                if event == "policy_loaded" and record.get("job_id") == self.job_id:
                    self.loads.append({"worker": worker, "version": record["version"], "param_sha256": record["param_sha256"],
                                       "at_ns": at, "pid": row["pid"], "node": row["node"]})
                elif event == "group_begin" and record.get("job_id") == self.job_id:
                    generation = Generation(worker, row["node"], row["pid"], record["position"], record["prompt_id"],
                                            record["version"], record["sample_keys"], at)
                    self.generations.append(generation)
                    open_groups[(worker, row["pid"])] = generation
                elif event in ("group_done", "group_submitted") and record.get("job_id") == self.job_id:
                    generation = open_groups.get((worker, row["pid"]))
                    if generation is None or (generation.position, generation.version) != (record["position"], record["version"]):
                        raise Violation("%s without a matching group_begin" % event)
                    if event == "group_done":
                        generation.done, generation.done_ns = record, at
                    else:
                        generation.submitted_ns = at
                        open_groups.pop((worker, row["pid"]), None)
                elif event == "probe_done" and record.get("job_id") == self.job_id:
                    self.probes.append(dict(record, at_ns=at, node=row["node"], pid=row["pid"]))

    # ------------------------------------------------------------------ lineage
    def final_attempt(self) -> Attempt:
        complete = [a for a in self.attempts.values() if not a.stopped and a.start["start_update"] <= self.total
                    and all(u in a.executions and a.executions[u].commit_done_ns is not None
                            for u in range(a.start["start_update"], self.total))]
        if not complete:
            raise Violation("no trainer attempt committed all %d updates" % self.total)
        # A kill can take the trainer_end record of a job that has just ended.
        return max(complete, key=lambda a: (a.end_ns is not None, a.start_ns))

    def lineage(self) -> list[Execution]:
        """Executions of updates 0..K-1 that produced the final state, oldest first."""
        cached = getattr(self, "_lineage", None)
        if cached is not None:
            return cached
        chosen = {}
        attempt = self.final_attempt()
        upper = self.total
        while True:
            restored = attempt.start["start_update"]
            for update in range(restored, upper):
                execution = attempt.executions.get(update)
                require(execution is not None and execution.done is not None, "lineage attempt lacks update %d" % update)
                chosen[update] = execution
            if restored == 0:
                break
            digests = {k: attempt.start[k] for k in ("param_sha256", "optim_sha256", "extra_sha256")}
            candidates = [a for a in self.attempts.values() if a.start_ns < attempt.start_ns
                          and (restored - 1) in a.executions and a.executions[restored - 1].done is not None
                          and all(a.executions[restored - 1].done[k] == v for k, v in digests.items())]
            if not candidates:
                raise Violation("attempt %s restored a state at update %d that no earlier execution produced "
                                "(model/optimizer/extra digests differ)" % (attempt.attempt_id, restored))
            attempt, upper = max(candidates, key=lambda a: a.start_ns), restored
        self._lineage = [chosen[u] for u in range(self.total)]
        return self._lineage

    def all_executions(self):
        return [e for a in self.attempts.values() for e in a.executions.values()]

    # ------------------------------------------------------------------ predicates
    def check_exactly_once(self, prompt_count: int) -> dict:
        stream = PromptStream(self.spec["seed"], prompt_count)
        produced = {g.done["record_sha256"]: g for g in self.generations if g.done is not None}
        for update, execution in enumerate(self.lineage()):
            batch = execution.batch
            require(batch["version_in"] == self.initial + update, "update %d consumed version %d, expected %d"
                    % (update, batch["version_in"], self.initial + update))
            require(execution.done["version_out"] == self.initial + update + 1, "update %d produced the wrong version" % update)
            groups = batch["groups"]
            require(len(groups) == GROUPS_PER_UPDATE, "update %d trained %d groups" % (update, len(groups)))
            positions = sorted(g["position"] for g in groups)
            require(positions == list(range(4 * update, 4 * update + 4)),
                    "update %d trained positions %s instead of %d..%d" % (update, positions, 4 * update, 4 * update + 3))
            for group in groups:
                require(group["job_id"] == self.job_id, "update %d trained a record of another job" % update)
                require(group["prompt_id"] == stream.prompt_at(group["position"]),
                        "position %d used prompt %d, stream gives %d" % (group["position"], group["prompt_id"], stream.prompt_at(group["position"])))
                generation = produced.get(group["record_sha256"])
                require(generation is not None, "update %d trained a record no rollout worker produced" % update)
                require((generation.position, generation.version) == (group["position"], group["version"]),
                        "trained record tags differ from its generation")
        return {"updates": self.total, "positions": 4 * self.total}

    def lag_limit(self, update):
        if self.decision and update >= self.decision["effective_update"]:
            return self.decision["versions"]
        return self.staleness

    def check_staleness(self) -> list:
        observed = []
        for update, execution in enumerate(self.lineage()):
            current = self.initial + update
            for group in execution.batch["groups"]:
                lag = current - group["version"]
                bound = self.lag_limit(update)
                require(0 <= lag <= bound, "update %d trained position %d of version %d (lag %d, bound %d)"
                        % (update, group["position"], group["version"], lag, bound))
                observed.append(lag)
        return observed

    def lineage_records(self) -> dict:
        return {g["record_sha256"]: (g["position"], g["version"]) for e in self.lineage() for g in e.batch["groups"]}

    def required_drops(self) -> dict:
        """(position, version) -> reason class for acknowledged groups never trained (identical duplicates excluded)."""
        trained = self.lineage_records()
        trained_version = {pos: ver for pos, ver in trained.values()}
        result = {}
        for generation in self.generations:
            if generation.submitted_ns is None or generation.done is None:
                continue
            if generation.done["record_sha256"] in trained:
                continue
            key = (generation.position, generation.version)
            if key in result:
                continue
            due = self.initial + generation.position // 4
            if generation.position >= GROUPS_PER_UPDATE * self.total:
                result[key] = "cancelled"
            elif generation.version < due - self.lag_limit(generation.position // GROUPS_PER_UPDATE):
                result[key] = "stale"
            elif trained_version.get(generation.position) not in (None, generation.version):
                result[key] = "superseded"
            else:
                result[key] = "lost"
        return result

    def published_versions_required(self) -> set:
        return {self.initial + u for u in range(self.total + 1) if u % self.publish_every == 0 or u == self.total}

    def committed_before(self, at_ns: int) -> int:
        """Highest number of committed updates observed (any attempt) before at_ns."""
        best = 0
        for execution in self.all_executions():
            if execution.commit_done_ns is not None and execution.commit_done_ns <= at_ns:
                best = max(best, execution.update + 1)
        return best

    def schedule(self) -> list:
        return [{"update": u, "groups": [{"position": g["position"], "prompt_id": g["prompt_id"], "version": g["version"]}
                                         for g in sorted(e.batch["groups"], key=lambda g: g["position"])]}
                for u, e in enumerate(self.lineage())]

    def extra_groups(self) -> list:
        lineage_keys = {(g["position"], g["version"]) for e in self.lineage() for g in e.batch["groups"]}
        extra = {(g.position, g.prompt_id, g.version) for g in self.generations if g.done is not None
                 and (g.position, g.version) not in lineage_keys and self.initial <= g.version <= self.initial + self.total}
        return [{"position": p, "prompt_id": q, "version": v} for p, q, v in sorted(extra)]


def job_view(case, job, cache=None) -> JobView:
    key = (case.key, job["job_id"])
    if cache is not None and key in cache:
        return cache[key]
    view = JobView(case, job["job_id"], job["spec"])
    if not view.attempts:
        raise Incomplete("%s: no trainer audit records for job %s" % (case.key, job["job_id"]))
    if cache is not None:
        cache[key] = view
    return view
