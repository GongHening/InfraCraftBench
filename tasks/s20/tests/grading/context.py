"""Evaluation context shared by all predicates (evaluator-only, never imports submission code)."""
from __future__ import annotations

import hashlib
import math
from pathlib import Path

from common import InfraError, Missing, canonical

# Below these costs the scheduling of the host, the start of processes and the phase of heartbeats, polls and scrapes
# decide, not the design. Both sides of a comparison count as at least this slow (measurements.md).
FLOORS = {
    **dict.fromkeys(("worker_loss_max_wait_s", "slow_worker_max_wait_s", "freeze_max_wait_s", "coordinator_max_wait_s",
                     "transport_max_wait_s", "revision_max_wait_s"), .25),
    **dict.fromkeys(("clean_overhead", "worker_loss_overhead", "slow_worker_overhead"), .02),
    "clean_p99_wait_over_median_step": .05,
    "revision_publish_s": 2,
    **dict.fromkeys(("tokenizer_rejection_s", "thaw_fetch_s"), 5),
    **dict.fromkeys(("worker_loss_detection_s", "worker_loss_reassignment_s", "slow_worker_reassignment_s"), 10),
    "deploy_up_s": 20,
    "revision_cold_recovery_s": 30,
    "build_s": 120,
}


class Context:
    def __init__(self, submission: Path, out: Path):
        self.submission, self.out = submission, out
        self.plan = None
        self.plan_problem: Exception = Missing("reference plan not loaded")
        self.bundle = None
        self.bundle_problem: Exception = Missing("evidence not collected")
        self.request: dict | None = None
        self.lock: dict | None = None
        self.replays: dict[tuple[int, str], dict] = {}
        self.replay_problems: dict[tuple[int, str], Exception] = {}
        self._references: dict = {}
        self._streams: dict = {}
        self._revisions = {}
        self._history = {}
        self._digests: dict = {}
        self._table = None
        self._vocab = None
        self._performance: dict[str, dict[int, float]] = {}
        self.performance_diagnostics = {}

    def record_metric(self, name: str, seed: int, value: float | None):
        """Record observed costs separately from functional verdicts."""
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            return
        values = self._performance.setdefault(name, {})
        values[seed] = max(value, values.get(seed, value))

    @property
    def observed_costs(self) -> dict[str, float]:
        """Worst observed cost over all seeds and repetitions. Never fill gaps."""
        from plan import SEEDS
        return {name: max(values.values()) for name, values in self._performance.items()
                if set(values) == ({0} if name == "build_s" else set(SEEDS))}

    @property
    def performance_metrics(self) -> dict[str, float]:
        """The costs that the supervisor compares with those of the reference."""
        return {name: max(cost, FLOORS[name]) for name, cost in self.observed_costs.items()}

    # --- facilities ---------------------------------------------------------------
    def need_plan(self):
        if self.plan is None:
            raise self.plan_problem
        return self.plan

    def need_bundle(self):
        if self.bundle is None:
            raise self.bundle_problem
        return self.bundle

    def case(self, kind: str, seed: int):
        return self.need_bundle().case(kind, seed)

    def spec(self, case) -> dict:
        for entry in self.request["cases"]:
            if entry["id"] == case.id:
                return entry
        raise InfraError("request lost case " + case.id)

    # --- oracle helpers -------------------------------------------------------------
    def reference(self, seed: int, mixture):
        from oracle.order import Reference
        key = (seed, canonical(mixture))
        if key not in self._references:
            self._references[key] = Reference(self.need_plan(), seed, mixture)
        return self._references[key]

    def stream(self, seed: int, mixture, positions: int) -> list[int]:
        key = (seed, canonical(mixture))
        cached = self._streams.get(key)
        if cached is None or len(cached) < positions:
            cached = self.reference(seed, mixture).stream(positions)
            self._streams[key] = cached
        return cached

    def revised_plan(self, seed):
        from oracle.revision import build_revision
        if seed not in self._revisions:
            root = self.out / "revisions" / str(seed)
            self._revisions[seed] = build_revision(self.need_plan(), seed, root)
        return self._revisions[seed]

    def revision_order(self, job):
        from oracle.revision import RevisionOrder
        key = canonical(job)
        if key not in self._history:
            seed, data = job["seed"], job["data"]
            revised = self.revised_plan(seed)
            if data["revision"]["manifest_sha256"] != revised.dataset.manifest_sha256:
                raise InfraError("reconstructed revision does not match the requested dataset")
            self._history[key] = RevisionOrder(self.need_plan(), revised, seed, data["mixture"], data["revision"])
        return self._history[key]

    def tokens_digest(self, sids: list[int]) -> str:
        key = tuple(sids)
        if key not in self._digests:
            plan = self.need_plan()
            self._digests[key] = hashlib.sha256(b"".join(plan.tokens(s) for s in sids)).hexdigest()
        return self._digests[key]

    def table(self):
        if self._table is None:
            from oracle import wnf
            self._table = wnf.Table.load()
        return self._table

    def normalize(self, raw: bytes) -> bytes:
        from oracle import wnf
        return wnf.normalize(raw, self.table())

    def encode(self, normalized: bytes) -> list[int]:
        return self.need_plan().vocab.encode(normalized)

    def replay(self, seed: int, label: str) -> dict:
        key = (seed, label)
        if key in self.replays:
            return self.replays[key]
        raise self.replay_problems.get(key, Missing(f"independent replay {label}/{seed} unavailable"))
