"""Seeded synthetic checkpoints for the inspector probes (INS-001..003).

Tensor bytes are pseudo-random (not training state); padding is +0.0. Each
corruption variant changes exactly one property and is cross-checked against
ckptfmt.expected_verify before use.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import random
import shutil
import struct

import ckptfmt as C
import layout as L


def _rng(*parts) -> random.Random:
    return random.Random("s18-fixture:" + ":".join(str(p) for p in parts))


def random_sections(rng: random.Random, lay) -> dict:
    sections = {}
    pads = lay.padding_ranges()
    for name in L.SECTIONS:
        data = bytearray(rng.randbytes(lay.n_pad * 4))
        for lo, hi in pads:
            data[lo * 4:hi * 4] = bytes((hi - lo) * 4)
        sections[name] = bytes(data)
    return sections


def _identity(rng: random.Random) -> dict:
    step = rng.randrange(19, 5000)
    return {"job_id": "j-%012x" % rng.getrandbits(48), "step": step, "attempt_id": "a%d-%06x" % (rng.randrange(1, 9), rng.getrandbits(24)),
            "txn": "%032x" % rng.getrandbits(128), "dense_step": step + 1,
            "memory_step": max(0, step + 1 - rng.randrange(0, 40)), "seed": rng.randrange(0, 2 ** 31),
            "max_steps": step + 1 + rng.randrange(0, 1000), "warmup": rng.randrange(0, 40)}


def make_v2(parent, seed: int, world: int, k: int, owned=None, tag: str = "v2") -> Path:
    rng = _rng(tag, seed, world, k)
    ident = _identity(rng)
    lay = L.layout(k)
    directory = Path(parent) / ("step-%08d" % ident["step"])
    C.write_v2(directory, job_id=ident["job_id"], step=ident["step"], attempt_id=ident["attempt_id"],
               txn=ident["txn"], world=world, k=k, warmup=ident["warmup"], seed=ident["seed"],
               max_steps=ident["max_steps"], dense_step=ident["dense_step"], memory_step=ident["memory_step"],
               sections=random_sections(rng, lay), eval_state=rng.randbytes(5056),
               slot_states=["%032x" % rng.getrandbits(128) for _ in range(12)], owned=owned)
    return directory


def make_v1(parent, seed: int, k: int, compact: bool) -> Path:
    rng = _rng("v1", seed, k, compact)
    ident = _identity(rng)
    lay = L.layout(k)
    directory = Path(parent) / ("step-%d" % ident["step"])
    C.write_v1(directory, job_id=ident["job_id"], attempt_id=ident["attempt_id"], step=ident["step"], world=4, k=k,
               warmup=ident["warmup"], seed=ident["seed"], max_steps=ident["max_steps"],
               sections=random_sections(rng, lay), compact=compact, dense_step=ident["dense_step"],
               memory_step=ident["step"] + 1, rank_eval_states=[rng.randbytes(5056) for _ in range(4)],
               slot_states=["%032x" % rng.getrandbits(128) for _ in range(12)])
    return directory


# ---------------------------------------------------------------- corruptions
def _manifest(directory: Path) -> dict:
    return json.loads((directory / "manifest.json").read_bytes())


def _refresh_shard(directory: Path, manifest: dict, rank: int) -> None:
    shard = manifest["shards"][rank]
    blob = (directory / shard["file"]).read_bytes()
    shard["bytes"], shard["sha256"] = len(blob), hashlib.sha256(blob).hexdigest()
    C.rewrite_manifest(directory, manifest)


def _patch(path: Path, offset: int, data: bytes) -> None:
    blob = bytearray(path.read_bytes())
    blob[offset:offset + len(data)] = data
    path.write_bytes(bytes(blob))


def _rewrite_header(directory: Path, manifest: dict, rank: int, **changes) -> None:
    shard = manifest["shards"][rank]
    path = directory / shard["file"]
    header = C.parse_header(path.read_bytes()[:L.HEADER_BYTES])
    fields = {key: header[key] for key in ("n_pad", "num_blocks", "first_block", "block_count", "world_size",
                                          "rank", "step", "dense_step", "memory_step", "transaction_id")}
    fields.update(changes)
    _patch(path, 0, C.build_header(**fields))
    _refresh_shard(directory, manifest, rank)


def _data_offset(manifest: dict, rank: int, rng: random.Random, section: int = 2) -> int:
    shard = manifest["shards"][rank]
    start = L.section_offset(shard["block_count"], section)
    return start + rng.randrange(0, shard["block_count"] * L.BLOCK_BYTES)


def corrupt_uncommitted(d, m, rng):
    (d / "manifest.json").rename(d / (".tmp-manifest.%s.json" % m["transaction_id"]))


def corrupt_path(d, m, rng):
    m["shards"][1 % len(m["shards"])]["file"] = "../" + m["shards"][1 % len(m["shards"])]["file"]
    C.rewrite_manifest(d, m)


def corrupt_duplicate_key(d, m, rng):
    text = json.dumps(m)
    C.rewrite_manifest(d, m, ('{"step": %d, ' % m["step"] + text[1:]).encode())


def corrupt_job_state(d, m, rng):
    path = d / m["job_state"]["file"]
    blob = bytearray(path.read_bytes())
    blob[rng.randrange(0, len(blob))] ^= 0x01
    path.write_bytes(bytes(blob))


def corrupt_missing(d, m, rng):
    (d / m["shards"][-1]["file"]).unlink()


def corrupt_truncate(d, m, rng):
    shard = m["shards"][rng.randrange(len(m["shards"]))]
    path = d / shard["file"]
    blob = path.read_bytes()
    path.write_bytes(blob[:len(blob) - 4096])


def corrupt_flip(d, m, rng):
    rank = rng.randrange(len(m["shards"]))
    path = d / m["shards"][rank]["file"]
    offset = _data_offset(m, rank, rng)
    blob = bytearray(path.read_bytes())
    blob[offset] ^= 0x80
    path.write_bytes(bytes(blob))


def corrupt_header_crc(d, m, rng):
    rank = rng.randrange(len(m["shards"]))
    _patch(d / m["shards"][rank]["file"], 80 + rng.randrange(0, 44), b"\x01")
    _refresh_shard(d, m, rank)


def corrupt_encoding(d, m, rng):
    _rewrite_header_raw(d, m, rng.randrange(len(m["shards"])), byte_order=2)


def _rewrite_header_raw(d, m, rank, byte_order):
    path = d / m["shards"][rank]["file"]
    head = bytearray(path.read_bytes()[:L.HEADER_BYTES])
    head[10] = byte_order
    head[124:128] = struct.pack("<I", C.crc32c(bytes(head[:124])))
    _patch(path, 0, bytes(head))
    _refresh_shard(d, m, rank)


def corrupt_header_counter(d, m, rng):
    rank = rng.randrange(len(m["shards"]))
    _rewrite_header(d, m, rank, dense_step=m["optimizer"]["dense_step"] + 1)


def corrupt_block_index(d, m, rng):
    rank = rng.randrange(len(m["shards"]))
    path = d / m["shards"][rank]["file"]
    offset = _data_offset(m, rank, rng, section=rng.randrange(3))
    blob = bytearray(path.read_bytes())
    blob[offset] ^= 0x01
    path.write_bytes(bytes(blob))
    _refresh_shard(d, m, rank)


CORRUPTIONS = [
    ("uncommitted", "uncommitted", corrupt_uncommitted),
    ("manifest_path_traversal", "invalid_manifest", corrupt_path),
    ("manifest_duplicate_key", "invalid_manifest", corrupt_duplicate_key),
    ("job_state_flip", "job_state_invalid", corrupt_job_state),
    ("shard_missing", "shard_missing", corrupt_missing),
    ("shard_truncated", "shard_size_mismatch", corrupt_truncate),
    ("shard_byte_flip", "shard_checksum_mismatch", corrupt_flip),
    ("header_reserved_crc", "shard_header_invalid", corrupt_header_crc),
    ("header_big_endian", "unsupported_encoding", corrupt_encoding),
    ("header_counter", "layout_mismatch", corrupt_header_counter),
    ("block_index", "block_checksum_mismatch", corrupt_block_index),
]


def corruption_variants(parent, seed: int, world: int, k: int):
    """Yield (name, expected_code, directory) for every variant (12 including the split variant)."""
    parent = Path(parent)
    base = make_v2(parent / "base", seed, world, k)
    for index, (name, code, mutate) in enumerate(CORRUPTIONS):
        target = parent / name / base.name
        shutil.copytree(base, target)
        mutate(target, _manifest(target), _rng("corrupt", seed, index))
        yield name, code, target
    lay = L.layout(k)
    canonical = L.ownership(lay.num_blocks, world)
    shifted = [list(r) for r in canonical]
    shifted[0][1] += 1
    shifted[1][0] += 1
    shifted[1][1] -= 1
    split = make_v2(parent / "noncanonical_split", seed, world, k, owned=[tuple(r) for r in shifted])
    yield "noncanonical_split", "layout_mismatch", split


def base_variant(parent, seed: int, world: int, k: int) -> Path:
    return make_v2(Path(parent) / "valid", seed, world, k)
