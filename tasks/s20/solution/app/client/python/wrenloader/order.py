# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Random-access WDO-2. SWRR cycles repeat, so seeking does not scan earlier epochs."""
import bisect
import copy
import hashlib
import math
import struct
from functools import lru_cache

from .dataplan import canonical, validate_revision

MASK64 = (1 << 64) - 1
MASK128 = (1 << 128) - 1
MUL = 0x2360ED051FC65DA44385DF649FCCF645
INC = 0x5851F42D4C957F2D14057B7EF767814F


class Unpublished(ValueError):
    """The answer depends on the revised plan, which is not attached yet."""


def permutation(size, tag, *fields):
    digest = hashlib.sha256(tag + b"\0" + struct.pack(f"<{len(fields)}Q", *fields)).digest()
    seed = int.from_bytes(digest[:8], "little") & ((1 << 63) - 1)
    state = ((INC + seed) * MUL + INC) & MASK128
    perm = list(range(size))
    for bound in range(size, 1, -1):
        reject = (1 << 64) % bound
        while True:
            state = (state * MUL + INC) & MASK128
            x = ((state >> 64) ^ state) & MASK64
            rot = state >> 122
            raw = ((x >> rot) | (x << ((-rot) & 63))) & MASK64
            product = raw * bound
            if product & MASK64 >= reject:
                target = product >> 64
                break
        perm[target], perm[bound - 1] = perm[bound - 1], perm[target]
    return perm


class Phase:
    def __init__(self, names, spec):
        if (not isinstance(spec, dict) or set(spec) != {"from_step", "weights"}
                or type(spec["from_step"]) is not int or spec["from_step"] < 0
                or not isinstance(spec["weights"], dict) or set(spec["weights"]) != set(names)):
            raise ValueError("invalid mixture phase")
        self.start = spec["from_step"] * 32
        self.weights = [spec["weights"][n] for n in names]
        if any(type(w) is not int or not 0 <= w <= 1000 for w in self.weights) or not any(self.weights):
            raise ValueError("invalid mixture weights")
        total = sum(self.weights)
        credits = [0] * len(names)
        self.cycle, self.offsets = [], [[] for _ in names]
        positive = [i for i, w in enumerate(self.weights) if w]
        for j in range(total // math.gcd(*self.weights)):
            for i in positive:
                credits[i] += self.weights[i]
            chosen = max(positive, key=credits.__getitem__)
            credits[chosen] -= total
            self.cycle.append(chosen)
            self.offsets[chosen].append(j)

    def state(self, offset):
        cycles, rest = divmod(offset, len(self.cycle))
        partial = [bisect.bisect_left(row, rest) for row in self.offsets]
        counts = [cycles * len(row) + n for row, n in zip(self.offsets, partial)]
        return counts, [rest * w - n * sum(self.weights) for w, n in zip(self.weights, partial)]


class Layout:
    """Epoch permutations and sample counts belong to exactly one immutable plan."""
    def __init__(self, plan, seed):
        self.plan_id, self.seed = plan["plan_id"], seed
        sources = plan["plan"]["sources"]
        self.names = [source["name"] for source in sources]
        self.sizes = [[h["samples"] for h in src["shards"]] for src in sources]
        self.totals = [sum(shards) for shards in self.sizes]
        self.shard_epoch = lru_cache(maxsize=32)(self._shard_epoch)
        self.inner_epoch = lru_cache(maxsize=128)(self._inner_epoch)

    def _shard_epoch(self, source, epoch):
        sizes = self.sizes[source]
        perm = permutation(len(sizes), b"wren-shard-order", self.seed, source, epoch)
        ends, cursor = [], 0
        for h in perm:
            cursor += sizes[h]
            ends.append(cursor)
        return perm, ends

    def _inner_epoch(self, source, epoch, shard):
        return permutation(self.sizes[source][shard], b"wren-sample-order", self.seed, source, epoch, shard)


class Order:
    def __init__(self, plan, seed, mixture, revision=None, next_plan=None):
        if type(seed) is not int or not 0 <= seed <= MASK64:
            raise ValueError("invalid seed")
        if not isinstance(mixture, list) or not mixture:
            raise ValueError("invalid mixture")
        self.plan, self.seed, self.mixture = plan, seed, copy.deepcopy(mixture)
        self.original = Layout(plan, seed)
        names = self.original.names
        self.phases = [Phase(names, p) for p in mixture]
        self.starts = [p.start for p in self.phases]
        if not self.starts or self.starts[0] != 0 or self.starts != sorted(set(self.starts)):
            raise ValueError("invalid mixture phase ordering")
        if any(n == 0 and any(p.weights[i] for p in self.phases) for i, n in enumerate(self.original.totals)):
            raise ValueError("positive weight for empty source")
        self.base = [[0] * len(names)]
        for index, phase in enumerate(self.phases[:-1]):
            counts, _ = phase.state(self.starts[index + 1] - phase.start)
            self.base.append([a + b for a, b in zip(self.base[-1], counts)])
        self.revision, self.revised = None, None
        if revision is not None:
            validate_revision(revision)
            self.revision = dict(revision)
            self.boundary = 32 * revision["from_step"]
            _, counts, _ = self.cursor(self.boundary)
            if not all(self.original.totals):
                raise ValueError("empty source in original plan")
            # The last old epoch finishes independently in each source stream.
            self.cuts = [((q + n - 1) // n) * n for q, n in zip(counts, self.original.totals)]
            if next_plan is not None:
                self.attach(next_plan)

    def attach(self, plan):
        layout = Layout(plan, self.seed)
        if (self.revision is None or self.revised is not None or not all(layout.totals)
                or plan["plan"]["dataset_manifest_sha256"] != self.revision["manifest_sha256"]
                or layout.names != self.original.names):
            raise ValueError("invalid revised plan")
        self.revised = layout

    def cursor(self, position):
        if type(position) is not int or position < 0:
            raise ValueError("invalid global position")
        phase = bisect.bisect_right(self.starts, position) - 1
        counts, credits = self.phases[phase].state(position - self.starts[phase])
        return phase, [a + b for a, b in zip(self.base[phase], counts)], credits

    def _source_cursor(self, position, source, q):
        n = self.original.totals[source]
        if self.revision and position >= self.boundary and q >= self.cuts[source]:
            if self.revised is None:
                raise Unpublished("the revision is not published")
            cut = self.cuts[source]
            epoch, offset = divmod(q - cut, self.revised.totals[source])
            return self.revised, cut // n + epoch, offset
        return self.original, q // n, q % n

    def sample(self, position):
        k, counts, _ = self.cursor(position)
        p = self.phases[k]
        source = p.cycle[(position - p.start) % len(p.cycle)]
        layout, epoch, offset = self._source_cursor(position, source, counts[source])
        perm, ends = layout.shard_epoch(source, epoch)
        j = bisect.bisect_right(ends, offset)
        h = perm[j]
        index = layout.inner_epoch(source, epoch, h)[offset - (ends[j-1] if j else 0)]
        sid = (source << 48) | (h << 24) | index
        row = {"position": position, "sid": sid, "source": source, "shard": h, "index": index,
               "source_epoch": epoch}
        if self.revision:
            row["plan_id"] = layout.plan_id
        return row

    def state(self, position, rank, world):
        phase, counts, credits = self.cursor(position)
        result = {"format": "wren-loader-state-v2",
                  "dataset_manifest_sha256": self.plan["plan"]["dataset_manifest_sha256"],
                  "plan_id": self.plan["plan_id"], "seed": self.seed, "mixture": copy.deepcopy(self.mixture),
                  "position": position, "phase": phase, "credits": credits, "source_cursors": counts,
                  "rank": rank, "world_size": world, "microbatch_cursor": 0}
        if self.revision:
            states = []
            for source, q in enumerate(counts):
                layout, epoch, offset = self._source_cursor(position, source, q)
                states.append({"plan_id": layout.plan_id, "epoch": epoch, "offset": offset})
            result.update(format="wren-loader-state-v3", revision=dict(self.revision), source_states=states)
        return result

    def restore_position(self, state):
        try:
            p, rank, world = (state[k] for k in ("position", "rank", "world_size"))
            if (type(rank) is not int or type(world) is not int or world not in (1, 2, 4, 8)
                    or not 0 <= rank < world or type(p) is not int or p < 0 or p % 32
                    or canonical(state) != canonical(self.state(p, rank, world))):
                raise ValueError("loader state disagrees with WDO-2")
        except (KeyError, TypeError) as error:
            raise ValueError("malformed loader state") from error
        return p
