"""Evaluator-owned osprey-flat-v2 layout, written from flat-layout.md.

Independent of the participant code and of the workload module (no torch).
"""
from __future__ import annotations

from dataclasses import dataclass
import math

ALIGN = 64
BLOCK = 65536
BLOCK_BYTES = BLOCK * 4
HEADER_BYTES = 128
DIGEST_BYTES = 32
SECTIONS = ("params", "exp_avg", "exp_avg_sq")
WORLD_SIZES = (1, 2, 3, 4, 6, 12)
SLOTS = 12
GLOBAL_BATCH = 48
TOKENS_PER_STEP = 6144
MIN_ROWS, MAX_ROWS = 12, 20


def parameter_table(k: int) -> list[tuple[str, tuple[int, ...], str]]:
    if type(k) is not int or not MIN_ROWS <= k <= MAX_ROWS:
        raise ValueError("memory_log2_rows out of range")
    rows = [("tokens.weight", (4096, 256)), ("positions.weight", (128, 256)),
            ("memory.table.weight", (1 << k, 64)), ("memory.proj.weight", (256, 64))]
    for index in range(4):
        p = f"blocks.{index}."
        rows += [(p + "norm1.weight", (256,)), (p + "norm1.bias", (256,)),
                 (p + "norm2.weight", (256,)), (p + "norm2.bias", (256,)),
                 (p + "attention.qkv.weight", (768, 256)), (p + "attention.qkv.bias", (768,)),
                 (p + "attention.projection.weight", (256, 256)), (p + "attention.projection.bias", (256,)),
                 (p + "mlp.0.weight", (1024, 256)), (p + "mlp.0.bias", (1024,)),
                 (p + "mlp.2.weight", (256, 1024)), (p + "mlp.2.bias", (256,))]
    rows += [("norm.weight", (256,)), ("norm.bias", (256,)), ("head.weight", (4096, 256))]
    return [(name, shape, "memory" if name.startswith("memory.") else "dense") for name, shape in rows]


def _ceil(value: int, unit: int) -> int:
    return -(-value // unit) * unit


@dataclass(frozen=True)
class Entry:
    name: str
    group: str
    offset: int
    numel: int
    shape: tuple

    @property
    def end(self) -> int:
        return self.offset + self.numel


@dataclass(frozen=True)
class Layout:
    k: int
    entries: tuple
    dense_end: int
    memory_start: int
    n_used: int
    n_params: int
    num_blocks: int

    @property
    def n_pad(self) -> int:
        return self.num_blocks * BLOCK

    @property
    def dense_blocks(self) -> int:
        return self.memory_start // BLOCK

    def group_of_block(self, block: int) -> str:
        return "dense" if block < self.dense_blocks else "memory"

    def describe(self, with_params: bool = False) -> dict:
        value = {"format": "osprey-flat-v2", "memory_log2_rows": self.k, "n_params": self.n_params,
                 "n_used": self.n_used, "n_pad": self.n_pad, "block_elems": BLOCK, "num_blocks": self.num_blocks,
                 "groups": {"dense": {"first_block": 0, "block_count": self.dense_blocks},
                            "memory": {"first_block": self.dense_blocks,
                                       "block_count": self.num_blocks - self.dense_blocks}}}
        if with_params:
            value["params"] = [{"name": e.name, "group": e.group, "offset": e.offset, "numel": e.numel,
                                "shape": list(e.shape)} for e in self.entries]
        return value

    def padding_ranges(self) -> list[tuple[int, int]]:
        """Flat element ranges that belong to no parameter (merged, ascending)."""
        ranges, cursor = [], 0
        for entry in sorted(self.entries, key=lambda e: e.offset):
            if entry.offset > cursor:
                ranges.append((cursor, entry.offset))
            cursor = entry.end
        if cursor < self.n_pad:
            ranges.append((cursor, self.n_pad))
        return ranges


def layout(k: int) -> Layout:
    table = parameter_table(k)
    entries, cursor = [], 0
    for name, shape, group in table:
        if group == "dense":
            offset = _ceil(cursor, ALIGN)
            entries.append(Entry(name, group, offset, math.prod(shape), shape))
            cursor = offset + math.prod(shape)
    dense_end = cursor
    cursor = _ceil(cursor, BLOCK)
    memory_start = cursor
    for name, shape, group in table:
        if group == "memory":
            offset = _ceil(cursor, ALIGN)
            entries.append(Entry(name, group, offset, math.prod(shape), shape))
            cursor = offset + math.prod(shape)
    by_name = {e.name: e for e in entries}
    ordered = tuple(by_name[name] for name, _shape, _group in table)
    return Layout(k, ordered, dense_end, memory_start, cursor, sum(e.numel for e in entries),
                  -(-cursor // BLOCK))


def ownership(num_blocks: int, world: int) -> list[tuple[int, int]]:
    """(first_block, block_count) for each rank."""
    if world not in WORLD_SIZES:
        raise ValueError("world size must divide 12")
    return [(r * num_blocks // world, (r + 1) * num_blocks // world - r * num_blocks // world)
            for r in range(world)]


def max_shard_elements(num_blocks: int, world: int) -> int:
    return max(count for _first, count in ownership(num_blocks, world)) * BLOCK


def shard_file_bytes(block_count: int) -> int:
    return HEADER_BYTES + 3 * DIGEST_BYTES * block_count + 3 * BLOCK_BYTES * block_count


def section_offset(block_count: int, section_index: int) -> int:
    return HEADER_BYTES + 3 * DIGEST_BYTES * block_count + section_index * block_count * BLOCK_BYTES


def plan(source: list[dict], target_world: int, num_blocks: int) -> list[dict]:
    """Minimal ordered read plan (inspector.md). source: manifest shard entries."""
    ranks = []
    shards = sorted(source, key=lambda s: s["rank"])
    for rank, (first, count) in enumerate(ownership(num_blocks, target_world)):
        reads = []
        for index, section in enumerate(SECTIONS):
            for shard in shards:
                lo = max(first, shard["first_block"])
                hi = min(first + count, shard["first_block"] + shard["block_count"])
                if lo >= hi:
                    continue
                reads.append({"section": section, "file": shard["file"],
                              "offset": section_offset(shard["block_count"], index)
                              + (lo - shard["first_block"]) * BLOCK_BYTES,
                              "length": (hi - lo) * BLOCK_BYTES, "first_block": lo, "block_count": hi - lo})
        ranks.append({"rank": rank, "first_block": first, "block_count": count, "reads": reads})
    return ranks
