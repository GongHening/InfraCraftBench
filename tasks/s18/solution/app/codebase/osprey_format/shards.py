# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Shared v2 shard encoding, v2/v3 manifests, job state and ordered integrity checks."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import struct

from . import parity
from .common import check, check_schema, read_block, strict_json
from .layout import BLOCK, BYTES, SECTIONS, layout, ownership

HEADER = struct.Struct("<8sHBBQIIIIHHQQQ16s44sI")


def crc32c(data):
    crc = 0xffffffff
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82f63b78 if crc & 1 else 0)
    return crc ^ 0xffffffff


def pack_header(desc, first, count, world, rank, step, optimizer, txn):
    raw = HEADER.pack(b"OSPSHRD2", 2, 1, 1, desc["n_pad"], BLOCK, desc["num_blocks"], first, count,
                      world, rank, step, optimizer["dense_step"], optimizer["memory_step"],
                      bytes.fromhex(txn), bytes(44), 0)
    return raw[:124] + struct.pack("<I", crc32c(raw[:124]))


def save_format(checkpoint):
    return parity.FORMAT if checkpoint.get("parity") == parity.SCHEME else "osprey-ckpt-v2"


def commit_details(manifest):
    """What the platform announces about a published checkpoint."""
    files = [*manifest["shards"], manifest["job_state"], *([manifest["parity"]] if "parity" in manifest else [])]
    return dict(step=manifest["step"], world_size=manifest["world_size"], transaction_id=manifest["transaction_id"],
                bytes=sum(entry["bytes"] for entry in files))


def metadata(directory, manifest):
    protected = manifest.get("format") == parity.FORMAT
    check_schema("manifest-v3" if protected else "manifest-v2", manifest, "invalid_manifest")
    world, txn, step = manifest["world_size"], manifest["transaction_id"], manifest["step"]
    shards, entry = manifest["shards"], manifest["job_state"]
    check(directory.name == f"step-{step:08d}" and entry["file"] == f"job-state.{txn}.json"
          and len(shards) == world, "invalid_manifest", "step, transaction or shard count differs")
    for rank, shard in enumerate(shards):
        filename = f"shard-{rank:05d}-of-{world:05d}.{txn}.osd"
        check(shard["rank"] == rank and shard["file"] == filename, "invalid_manifest", filename)
    if protected:
        check(manifest["parity"]["file"] == f"parity.{txn}.xor", "invalid_manifest", "parity transaction")
    desc = layout(manifest["layout"]["memory_log2_rows"])
    check(manifest["layout"] == {k: v for k, v in desc.items() if k != "params"},
          "layout_mismatch", "flat layout")
    for rank, shard in enumerate(shards):
        first, end = ownership(desc["num_blocks"], world, rank)
        check((shard["first_block"], shard["block_count"]) == (first, end - first), "layout_mismatch", "ownership")
    path = directory / entry["file"]
    check(path.is_file() and not path.is_symlink() and path.stat().st_size == entry["bytes"],
          "job_state_invalid", entry["file"])
    raw = path.read_bytes()
    check(hashlib.sha256(raw).hexdigest() == entry["sha256"], "job_state_invalid", "job-state checksum")
    state = strict_json(raw, "job_state_invalid")
    check_schema("job-state-v2", state, "job_state_invalid")
    check(all(state[k] == manifest[k] for k in ("job_id", "transaction_id", "step", "world_size", "optimizer"))
          and state["data_cursor"] == 48 * (step + 1)
          and state["model"]["memory_log2_rows"] == desc["memory_log2_rows"]
          and [s["slot"] for s in state["slot_noise"]] == list(range(12)),
          "job_state_invalid", "state inconsistent with manifest or slot order")
    return desc, state


def shard_path(directory, shard):
    name, count = shard["file"], shard["block_count"]
    path = directory / name
    check(path.is_file() and not path.is_symlink(), "shard_missing", name)
    check(path.stat().st_size == shard["bytes"] == 128 + count * (3 * BYTES + 96), "shard_size_mismatch", name)
    return path


def verify_header(manifest, shard, header):
    name, count = shard["file"], shard["block_count"]
    vals = HEADER.unpack(header)
    check(vals[0] == b"OSPSHRD2" and vals[1] == 2 and vals[5] == BLOCK and vals[-2] == bytes(44)
          and vals[-1] == crc32c(header[:124]), "shard_header_invalid", name)
    check(vals[2:4] == (1, 1), "unsupported_encoding", name)
    check(all(value < 2**64 for value in manifest["optimizer"].values()), "layout_mismatch", name)
    expected = pack_header(manifest["layout"], shard["first_block"], count, manifest["world_size"], shard["rank"],
                           manifest["step"], manifest["optimizer"], manifest["transaction_id"])
    check(header == expected, "layout_mismatch", name)


def verify_shard(directory, manifest, shard, digests=None):
    """Scan once; decide whole-file, header and per-block errors in the normative order."""
    name, count = shard["file"], shard["block_count"]
    path = shard_path(directory, shard)
    mismatch = False
    with path.open("rb", buffering=BYTES) as stream:
        header = stream.read(128)
        index = stream.read(96 * count)
        whole = hashlib.sha256(header)
        whole.update(index)
        offset = 0
        for section in SECTIONS:
            for _ in range(count):
                data = stream.read(BYTES)
                whole.update(data)
                mismatch |= hashlib.sha256(data).digest() != index[offset:offset + 32]
                offset += 32
                if digests is not None:
                    digests[section].update(data)
    check(whole.hexdigest() == shard["sha256"], "shard_checksum_mismatch", name)
    verify_header(manifest, shard, header)
    check(not mismatch, "block_checksum_mismatch", name)


def verify_files(directory, manifest, digests=None):
    if manifest["format"] != parity.FORMAT:
        # The digests of a section need its blocks in order. Without them the shards are independent, and map still
        # reports the first failure in rank order.
        with ThreadPoolExecutor(parity.READERS if digests is None else 1) as pool:
            list(pool.map(lambda shard: verify_shard(directory, manifest, shard, digests), manifest["shards"]))
        return []

    parity.verify_file(directory, manifest)
    prefixes = []
    for shard in manifest["shards"]:
        with shard_path(directory, shard).open("rb") as stream:
            prefix = stream.read(128 + 96 * shard["block_count"])
        check(hashlib.sha256(prefix).hexdigest() == shard["prefix_sha256"],
              "shard_checksum_mismatch", shard["file"])
        verify_header(manifest, shard, prefix[:128])
        prefixes.append(prefix)
    repairs = parity.verify_stripes(directory, manifest, prefixes)
    if digests is not None:
        for name, _, data in blocks(directory, manifest, 0, manifest["layout"]["num_blocks"]):
            digests[name].update(data)
    return repairs


def blocks(directory, manifest, first, end):
    """Yield (section, block, data) for the canonical blocks [first, end), each of them checked against its index.

    The blocks of one section come in ascending order. A bad block of a v3 checkpoint is rebuilt from its stripe.
    """
    for shard in manifest["shards"]:
        begin, count = shard["first_block"], shard["block_count"]
        wanted = range(max(first, begin), min(end, begin + count))
        if not wanted:
            continue
        with (directory / shard["file"]).open("rb", buffering=BYTES) as stream:
            stream.seek(HEADER.size)
            index = stream.read(96 * count)
            for position, section in enumerate(SECTIONS):
                for block in wanted:
                    local = block - begin
                    entry = position * count + local
                    expected = index[32 * entry:32 * entry + 32]
                    data = read_block(stream, HEADER.size + 96 * count + entry * BYTES)
                    if hashlib.sha256(data).digest() != expected:
                        check(manifest["format"] == parity.FORMAT, "block_checksum_mismatch", shard["file"])
                        data = parity.rebuild(directory, manifest, position, local, shard["rank"])
                        check(hashlib.sha256(data).digest() == expected, "block_checksum_mismatch", shard["file"])
                    yield section, block, data


def inspect(directory, manifest, detailed=True):
    desc, state = metadata(directory, manifest)
    digests = {key: hashlib.sha256() for key in SECTIONS} if detailed else None
    repairs = verify_files(directory, manifest, digests)
    info = dict(valid=True, format=manifest["format"])
    if manifest["format"] == parity.FORMAT:
        info.update(parity=manifest["parity"], repairs=repairs)
    if not detailed:
        return info
    fields = ("job_id", "step", "attempt_id", "world_size", "transaction_id", "optimizer", "shards")
    return {**info, **{k: manifest[k] for k in fields}, "layout": desc,
            "digests": {k: d.hexdigest() for k, d in digests.items()},
            "job_state": {"data_cursor": state["data_cursor"],
                          "eval_rng_sha256": hashlib.sha256(bytes.fromhex(state["eval_rng"]["state_hex"])).hexdigest(),
                          "slot_noise": [s["state"] for s in state["slot_noise"]]}}
