"""Evaluator reference for WDO-2 sample order and wren-loader-state-v2.

Independent implementation of task/interfaces/order.md: per-source epochs with
two-level PCG64 Fisher-Yates permutations, smooth weighted round robin (SWRR)
per mixture phase, and the W-independent global position -> rank assignment.
"""
from __future__ import annotations

import hashlib
import struct

MASK64 = (1 << 64) - 1
MASK128 = (1 << 128) - 1
MULTIPLIER = 0x2360ED051FC65DA44385DF649FCCF645
INCREMENT = 0x5851F42D4C957F2D14057B7EF767814F
GLOBAL_BATCH = 32
MICRO_BATCH = 4
STATE_FORMAT = "wren-loader-state-v2"
STATE_KEYS = {"format", "dataset_manifest_sha256", "plan_id", "seed", "mixture", "position", "phase",
              "credits", "source_cursors", "rank", "world_size", "microbatch_cursor"}


class PCG64:
    def __init__(self, seed: int):
        self.state = 0
        self._advance()
        self.state = (self.state + seed) & MASK128
        self._advance()

    def _advance(self):
        self.state = (self.state * MULTIPLIER + INCREMENT) & MASK128

    def raw(self) -> int:
        self._advance()
        value = ((self.state >> 64) ^ self.state) & MASK64
        rotation = self.state >> 122
        return ((value >> rotation) | (value << ((-rotation) & 63))) & MASK64

    def bounded(self, size: int) -> int:
        threshold = ((1 << 64) - size) % size
        while True:
            product = self.raw() * size
            if (product & MASK64) >= threshold:
                return product >> 64


def permutation(count: int, seed: int) -> list[int]:
    rng = PCG64(seed)
    result = list(range(count))
    for i in range(count - 1, 0, -1):
        j = rng.bounded(i + 1)
        result[i], result[j] = result[j], result[i]
    return result


def derive(tag: str, *fields: int) -> int:
    payload = tag.encode("ascii") + b"\0" + b"".join(struct.pack("<Q", f & MASK64) for f in fields)
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], "little") & ((1 << 63) - 1)


def validate_mixture(mixture, names: list[str]) -> list[tuple[int, list[int]]]:
    """Return [(start_position, weights aligned to manifest order)] or raise."""
    if not isinstance(mixture, list) or not mixture:
        raise ValueError("mixture must be a nonempty list")
    phases, previous = [], -1
    for phase in mixture:
        if not isinstance(phase, dict) or set(phase) != {"from_step", "weights"}:
            raise ValueError("phase keys must be from_step and weights")
        start, weights = phase["from_step"], phase["weights"]
        if type(start) is not int or start <= previous or (previous == -1 and start != 0):
            raise ValueError("from_step must start at 0 and increase strictly")
        if not isinstance(weights, dict) or set(weights) != set(names):
            raise ValueError("weights must name every manifest source exactly once")
        aligned = [weights[name] for name in names]
        if any(type(w) is not int or not 0 <= w <= 1000 for w in aligned) or not any(aligned):
            raise ValueError("weights must be integers in [0, 1000] with one positive")
        phases.append((GLOBAL_BATCH * start, aligned))
        previous = start
    return phases


class Reference:
    """Reference order for one (plan, seed, mixture)."""

    def __init__(self, plan, seed: int, mixture):
        if type(seed) is not int or not 0 <= seed <= MASK64:
            raise ValueError("seed must be an unsigned 64-bit integer")
        self.plan, self.seed, self.mixture = plan, seed, mixture
        self.names = [s["name"] for s in plan.dataset.sources]
        self.phases = validate_mixture(mixture, self.names)
        for _, weights in self.phases:
            for i, w in enumerate(weights):
                if w and plan.source_sizes[i] == 0:
                    raise ValueError("positive weight on a source without samples")
        self._picks: list[int] = []
        self._phase = 0
        self._credits = [0] * len(self.names)
        self._epochs: dict[tuple[int, int], tuple[list[int], list[int], dict]] = {}

    # --- mixture -----------------------------------------------------------
    def _phase_of(self, position: int) -> int:
        phase = 0
        for k, (start, _) in enumerate(self.phases):
            if start <= position:
                phase = k
        return phase

    def _extend(self, upto: int) -> None:
        while len(self._picks) < upto:
            p = len(self._picks)
            k = self._phase_of(p)
            if k != self._phase:
                self._phase, self._credits = k, [0] * len(self.names)
            weights = self.phases[k][1]
            total = sum(weights)
            best = -1
            for i, w in enumerate(weights):
                if w:
                    self._credits[i] += w
                    if best < 0 or self._credits[i] > self._credits[best]:
                        best = i
            self._credits[best] -= total
            self._picks.append(best)

    def source_at(self, position: int) -> int:
        self._extend(position + 1)
        return self._picks[position]

    # --- per-source epochs ----------------------------------------------------
    def _epoch(self, i: int, e: int):
        key = (i, e)
        cached = self._epochs.get(key)
        if cached is None:
            sizes = [len(s.samples) for s in self.plan.shards[i]]
            order = permutation(len(sizes), derive("wren-shard-order", self.seed, i, e))
            starts, total = [], 0
            for h in order:
                starts.append(total)
                total += sizes[h]
            cached = (order, starts, {})
            if len(self._epochs) > 4096:
                self._epochs.clear()
            self._epochs[key] = cached
        return cached

    def source_sample(self, i: int, q: int) -> int:
        size = self.plan.source_sizes[i]
        e, offset = divmod(q, size)
        order, starts, inner = self._epoch(i, e)
        lo, hi = 0, len(starts) - 1
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if starts[mid] <= offset:
                lo = mid
            else:
                hi = mid - 1
        h = order[lo]
        within = inner.get(h)
        if within is None:
            n = len(self.plan.shards[i][h].samples)
            within = inner[h] = permutation(n, derive("wren-sample-order", self.seed, i, e, h))
        k = within[offset - starts[lo]]
        return (i << 48) | (h << 24) | k

    # --- global order -----------------------------------------------------------
    def window(self, start: int, count: int) -> list[int]:
        """Sample ids of global positions [start, start + count)."""
        self._extend(start + count)
        cursors = [0] * len(self.names)
        for p in range(start):
            cursors[self._picks[p]] += 1
        result = []
        for p in range(start, start + count):
            i = self._picks[p]
            result.append(self.source_sample(i, cursors[i]))
            cursors[i] += 1
        return result

    def stream(self, count: int) -> list[int]:
        return self.window(0, count)

    def microbatch(self, step: int, world_size: int, rank: int, accumulation: int,
                   stream: list[int] | None = None) -> list[int]:
        if world_size not in (1, 2, 4, 8) or not 0 <= rank < world_size or not 0 <= accumulation < 8 // world_size:
            raise ValueError("invalid data-parallel coordinates")
        j = accumulation * world_size + rank
        start = GLOBAL_BATCH * step + MICRO_BATCH * j
        if stream is not None and start + MICRO_BATCH <= len(stream):
            return stream[start:start + MICRO_BATCH]
        return self.window(start, MICRO_BATCH)

    def window_detail(self, start: int, count: int) -> list[dict]:
        """Lineage rows (coordinator-api.md /v1/resolve) for positions [start, start + count)."""
        self._extend(start + count)
        cursors = [0] * len(self.names)
        for p in range(start):
            cursors[self._picks[p]] += 1
        rows = []
        for p in range(start, start + count):
            i = self._picks[p]
            sid = self.source_sample(i, cursors[i])
            rows.append({"position": p, "sid": sid, "source": i, "shard": (sid >> 24) & 0xFFFFFF,
                         "index": sid & 0xFFFFFF, "source_epoch": cursors[i] // self.plan.source_sizes[i]})
            cursors[i] += 1
        return rows

    def boundary_table(self, steps: int) -> list[tuple[int, list[int], list[int]]]:
        """(phase, credits, cursors) at every step boundary 0..steps, computed incrementally."""
        cached = getattr(self, "_table", None)
        if cached is not None and len(cached) > steps:
            return cached
        self._extend(GLOBAL_BATCH * steps)
        table = []
        phase, credits, cursors = 0, [0] * len(self.names), [0] * len(self.names)
        for p in range(GLOBAL_BATCH * steps + 1):
            k = self._phase_of(p)
            if k != phase:
                phase, credits = k, [0] * len(self.names)
            if p % GLOBAL_BATCH == 0:
                table.append((phase, list(credits), list(cursors)))
            if p == GLOBAL_BATCH * steps:
                break
            weights = self.phases[phase][1]
            for i, w in enumerate(weights):
                if w:
                    credits[i] += w
            pick = self._picks[p]
            credits[pick] -= sum(weights)
            cursors[pick] += 1
        self._table = table
        return table

    def fast_state(self, position: int, rank: int, world_size: int, steps_hint: int = 0) -> dict:
        if position % GLOBAL_BATCH:
            raise ValueError("states are defined at global step boundaries")
        step = position // GLOBAL_BATCH
        table = self.boundary_table(max(step, steps_hint))
        phase, credits, cursors = table[step]
        return {"format": STATE_FORMAT, "dataset_manifest_sha256": self.plan.dataset.manifest_sha256,
                "plan_id": self.plan.plan_id, "seed": self.seed, "mixture": self.mixture,
                "position": position, "phase": phase, "credits": list(credits), "source_cursors": list(cursors),
                "rank": rank, "world_size": world_size, "microbatch_cursor": 0}

    def state(self, position: int, rank: int, world_size: int) -> dict:
        """Normative wren-loader-state-v2 at a global step boundary."""
        if position % GLOBAL_BATCH:
            raise ValueError("states are defined at global step boundaries")
        self._extend(position)
        k = self._phase_of(position)
        start, weights = self.phases[k]
        credits = [0] * len(self.names)
        total = sum(weights)
        for p in range(start, position):
            for i, w in enumerate(weights):
                if w:
                    credits[i] += w
            credits[self._picks[p]] -= total
        cursors = [0] * len(self.names)
        for p in range(position):
            cursors[self._picks[p]] += 1
        return {"format": STATE_FORMAT, "dataset_manifest_sha256": self.plan.dataset.manifest_sha256,
                "plan_id": self.plan.plan_id, "seed": self.seed, "mixture": self.mixture,
                "position": position, "phase": k, "credits": credits, "source_cursors": cursors,
                "rank": rank, "world_size": world_size, "microbatch_cursor": 0}


def state_digest(state: dict) -> str:
    from oracle.shards import canonical_json
    return hashlib.sha256(canonical_json(state)).hexdigest()
