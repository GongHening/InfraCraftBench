"""Reductions over audit records: attempts, final trajectory, data wait, windows."""
from __future__ import annotations

from collections import defaultdict

from common import Failure, Missing, median, nearest_rank, require

NS = 1_000_000_000


class Attempt:
    def __init__(self, attempt_id: str):
        self.id = attempt_id
        self.world_size: int | None = None
        self.starts: dict[int, dict] = {}
        self.batches: dict[tuple[int, int, int], dict] = {}
        self.requests: dict[tuple[int, int, int], dict] = {}
        self.begins: dict[tuple[int, int], dict] = {}
        self.ends: dict[tuple[int, int], dict] = {}
        self.evals: dict[int, dict] = {}
        self.processes: set[tuple[str, int]] = set()

    @property
    def started_ns(self) -> int:
        return min(r["at_ns"] for r in self.starts.values())

    @property
    def resumed_from_step(self):
        values = {r["resumed_from_step"] for r in self.starts.values()}
        require(len(values) == 1, f"attempt {self.id}: ranks disagree on resumed_from_step {values}")
        return values.pop()

    def complete_steps(self) -> list[int]:
        steps = defaultdict(set)
        for step, rank in self.ends:
            steps[step].add(rank)
        return sorted(s for s, ranks in steps.items() if ranks == set(range(self.world_size)))

    def step_end_ns(self, step: int) -> int:
        return max(self.ends[(step, r)]["at_ns"] for r in range(self.world_size))

    def step_begin_ns(self, step: int) -> int:
        return max(self.begins[(step, r)]["at_ns"] for r in range(self.world_size) if (step, r) in self.begins)

    def data_wait_s(self, step: int) -> float:
        waits = []
        for rank in range(self.world_size):
            total = 0
            for accumulation in range(8 // self.world_size):
                key = (step, rank, accumulation)
                if key not in self.batches or key not in self.requests:
                    raise Missing(f"attempt {self.id}: batch timing missing for {key}")
                delta = self.batches[key]["at_ns"] - self.requests[key]["at_ns"]
                require(delta >= 0, f"attempt {self.id}: batch before its request at {key}")
                total += delta
            waits.append(total)
        return max(waits) / NS

    def step_time_s(self, step: int) -> float | None:
        complete = set(self.complete_steps())
        if step not in complete or step - 1 not in complete:
            return None
        return (self.step_end_ns(step) - self.step_end_ns(step - 1)) / NS


def attempts(audit: list[dict], job_name: str) -> dict[str, Attempt]:
    result: dict[str, Attempt] = {}
    for row in audit:
        record = row["record"]
        if record["job"] != job_name:
            continue
        attempt = result.setdefault(record["attempt_id"], Attempt(record["attempt_id"]))
        if attempt.world_size is None:
            attempt.world_size = record["W"]
        require(attempt.world_size == record["W"], f"attempt {attempt.id} mixes world sizes")
        attempt.processes.add((row["node"], row["pid"]))
        event, rank = record["event"], record["rank"]
        stamped = dict(record, at_ns=row["at_ns"], node=row["node"], pid=row["pid"])
        if event == "process_start":
            require(rank not in attempt.starts, f"attempt {attempt.id}: rank {rank} started twice")
            attempt.starts[rank] = stamped
        elif event == "batch":
            key = (record["step"], rank, record["accumulation"])
            require(key not in attempt.batches, f"attempt {attempt.id}: duplicate batch {key}")
            attempt.batches[key] = stamped
        elif event == "batch_request":
            attempt.requests[(record["step"], rank, record["accumulation"])] = stamped
        elif event == "step_begin":
            attempt.begins[(record["step"], rank)] = stamped
        elif event == "step_end":
            key = (record["step"], rank)
            require(key not in attempt.ends, f"attempt {attempt.id}: duplicate step_end {key}")
            attempt.ends[key] = stamped
        elif event == "eval_end":
            attempt.evals[record["step"]] = stamped
    for attempt in result.values():
        require(set(attempt.starts) == set(range(attempt.world_size)),
                f"attempt {attempt.id}: process_start ranks {sorted(attempt.starts)} != 0..{attempt.world_size - 1}")
    return result


def final_trajectory(found: dict[str, Attempt], max_steps: int) -> dict[int, Attempt]:
    """The last attempt (by completion time) that completed each step on every rank."""
    final: dict[int, tuple[int, Attempt]] = {}
    for attempt in found.values():
        for step in attempt.complete_steps():
            finished = attempt.step_end_ns(step)
            if step not in final or finished > final[step][0]:
                final[step] = (finished, attempt)
    missing = [s for s in range(max_steps) if s not in final]
    if missing:
        raise Failure(f"final trajectory lacks {len(missing)} steps (first {missing[:5]})")
    extra = [s for s in final if not 0 <= s < max_steps]
    require(not extra, f"steps beyond max_steps were trained: {extra[:5]}")
    return {step: attempt for step, (_, attempt) in final.items()}


def timed_steps(found: dict[str, Attempt]) -> list[tuple[Attempt, int, float, float | None, int]]:
    """(attempt, step, data wait s, step time s or None, step_begin ns) for every complete step."""
    rows = []
    for attempt in found.values():
        for step in attempt.complete_steps():
            rows.append((attempt, step, attempt.data_wait_s(step), attempt.step_time_s(step),
                         attempt.step_begin_ns(step)))
    return rows


def overhead(rows) -> tuple[float, float, int]:
    """(overhead, max data wait, n) over rows that have a step time."""
    usable = [(wait, time) for _, _, wait, time, _ in rows if time is not None]
    needed_rows = [wait for _, _, wait, _, _ in rows]
    if not usable:
        raise Missing("no measurable steps in the window")
    total_time = sum(time for _, time in usable)
    require(total_time > 0, "non-positive step time sum")
    return sum(wait for wait, _ in usable) / total_time, max(needed_rows), len(usable)


def in_window(rows, start_ns: int, end_ns: int):
    return [row for row in rows if start_ns <= row[4] <= end_ns]


def p99_and_median(rows) -> tuple[float, float]:
    waits = [wait for _, _, wait, time, _ in rows if time is not None]
    times = [time for _, _, _, time, _ in rows if time is not None]
    if not waits:
        raise Missing("no measurable steps")
    return nearest_rank(waits, 99), median(times)
