# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Canonical parameter placement and contiguous block-range intersections."""
from math import prod

BLOCK = 65536
BYTES = BLOCK * 4
WORLDS = (1, 2, 3, 4, 6, 12)
SECTIONS = ("params", "exp_avg", "exp_avg_sq")


def aligned(end, boundary):
    return ((end + boundary - 1) // boundary) * boundary


def table(k):
    if type(k) is not int or not 12 <= k <= 20:
        raise ValueError("invalid memory_log2_rows")
    yield "tokens.weight", [4096, 256]
    yield "positions.weight", [128, 256]
    yield "memory.table.weight", [1 << k, 64]
    yield "memory.proj.weight", [256, 64]
    layers = (("norm1", [256], [256]), ("norm2", [256], [256]),
              ("attention.qkv", [768, 256], [768]), ("attention.projection", [256, 256], [256]),
              ("mlp.0", [1024, 256], [1024]), ("mlp.2", [256, 1024], [256]))
    for block in range(4):
        for layer, weight, bias in layers:
            yield f"blocks.{block}.{layer}.weight", weight
            yield f"blocks.{block}.{layer}.bias", bias
    yield "norm.weight", [256]
    yield "norm.bias", [256]
    yield "head.weight", [4096, 256]


def layout(k):
    params = [dict(name=name, shape=shape, numel=prod(shape),
                   group="memory" if name.startswith("memory.") else "dense")
              for name, shape in table(k)]
    cursor = 0
    groups = {}
    for group in ("dense", "memory"):
        cursor = aligned(cursor, BLOCK)
        start = cursor // BLOCK
        for param in params:
            if param["group"] == group:
                param["offset"] = aligned(cursor, 64)
                cursor = param["offset"] + param["numel"]
        groups[group] = dict(first_block=start, block_count=aligned(cursor, BLOCK) // BLOCK - start)
    n_pad = aligned(cursor, BLOCK)
    return dict(format="osprey-flat-v2", memory_log2_rows=k, n_params=sum(p["numel"] for p in params),
                n_used=cursor, n_pad=n_pad, block_elems=BLOCK, num_blocks=n_pad // BLOCK, groups=groups,
                params=params)


def ownership(blocks, world, rank):
    return rank * blocks // world, (rank + 1) * blocks // world


def read_plan(manifest, world):
    blocks = manifest["layout"]["num_blocks"]
    ranks = []
    for rank in range(world):
        first, end = ownership(blocks, world, rank)
        reads = []
        for index, name in enumerate(SECTIONS):
            for shard in manifest["shards"]:
                begin, count = shard["first_block"], shard["block_count"]
                a, b = max(first, begin), min(end, begin + count)
                if a < b:
                    offset = 128 + 96 * count + (index * count + a - begin) * BYTES
                    reads.append(dict(section=name, file=shard["file"], offset=offset, length=(b - a) * BYTES,
                                      first_block=a, block_count=b - a))
        ranks.append(dict(rank=rank, first_block=first, block_count=end - first, reads=reads))
    return dict(source_world_size=manifest["world_size"], target_world_size=world, num_blocks=blocks, ranks=ranks)
