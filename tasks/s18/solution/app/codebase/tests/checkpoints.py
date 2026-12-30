# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Writes complete checkpoints for the tests. The first float of every block names the block, the rest is zero."""
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import struct
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from osprey_format import parity, shards
from osprey_format.common import sha_file
from osprey_format.layout import BYTES, SECTIONS, layout, ownership

SEED, MAX_STEPS = 5, 20
MODEL = dict(memory_log2_rows=12, memory_warmup_steps=2)


def entry(path):
    return dict(file=path.name, bytes=path.stat().st_size, sha256=sha_file(path))


def write_shard(path, desc, world, rank, common):
    first, end = ownership(desc["num_blocks"], world, rank)
    blocks = [struct.pack("<f", 1 + section * 1000 + block) + bytes(BYTES - 4)
              for section in range(len(SECTIONS)) for block in range(first, end)]
    prefix = shards.pack_header(desc, first, end - first, world, rank, common["step"], common["optimizer"],
                                common["transaction_id"]) + b"".join(hashlib.sha256(b).digest() for b in blocks)
    with path.open("wb") as stream:
        stream.writelines([prefix, *blocks])
    return dict(entry(path), rank=rank, first_block=first, block_count=end - first), prefix


def write_checkpoint(directory, world=4, protected=False, job_id="j-000000000001", attempt_id="a1",
                     transaction_id="ab" * 16):
    """Commit a checkpoint of the step that the directory is named after. Returns its manifest."""
    directory.mkdir()
    desc, step = layout(MODEL["memory_log2_rows"]), int(directory.name.removeprefix("step-"))
    common = dict(job_id=job_id, transaction_id=transaction_id, world_size=world, step=step,
                  optimizer=dict(dense_step=step + 1, memory_step=max(0, step + 1 - MODEL["memory_warmup_steps"])))
    state = dict(common, format="osprey-jobstate-v2", seed=SEED, max_steps=MAX_STEPS, data_cursor=48 * (step + 1),
                 model=MODEL, eval_rng=dict(format="torch-cpu-generator-v1", state_hex="0123"),
                 slot_noise=[dict(format="osprey-slot-noise-v1", slot=i, state=f"{i:032x}") for i in range(12)])
    path = directory / f"job-state.{transaction_id}.json"
    path.write_text(json.dumps(state))
    manifest = dict(common, format=parity.FORMAT if protected else "osprey-ckpt-v2", attempt_id=attempt_id,
                    created_unix_ms=1, job_state=entry(path), shards=[],
                    layout={k: v for k, v in desc.items() if k != "params"})
    for rank in range(world):
        path = directory / f"shard-{rank:05d}-of-{world:05d}.{transaction_id}.osd"
        shard, prefix = write_shard(path, desc, world, rank, common)
        if protected:
            shard["prefix_sha256"] = hashlib.sha256(prefix).hexdigest()
        manifest["shards"].append(shard)
    if protected:
        path = directory / f"parity.{transaction_id}.xor"
        with path.open("wb") as stream:
            stream.writelines(parity.encode(directory, manifest["shards"]))
        manifest["parity"] = dict(entry(path), scheme=parity.SCHEME)
    (directory / "manifest.json").write_text(json.dumps(manifest))
    return manifest


def section_digests(blocks):
    """The digest of each section from (section, block, data) as shards.blocks yields them."""
    digests = {name: hashlib.sha256() for name in SECTIONS}
    for name, _, data in blocks:
        digests[name].update(data)
    return {name: digest.hexdigest() for name, digest in digests.items()}


def expected_digests():
    """What section_digests() yields for the checkpoints of this module."""
    blocks = range(layout(MODEL["memory_log2_rows"])["num_blocks"])
    return section_digests((name, block, struct.pack("<f", 1 + section * 1000 + block) + bytes(BYTES - 4))
                           for section, name in enumerate(SECTIONS) for block in blocks)


@contextmanager
def flipped(path, offset):
    """One damaged bit while the context lasts."""
    with path.open("r+b") as stream:
        stream.seek(offset)
        original = stream.read(1)
        stream.seek(offset)
        stream.write(bytes([original[0] ^ 1]))
    try:
        yield
    finally:
        with path.open("r+b") as stream:
            stream.seek(offset)
            stream.write(original)
