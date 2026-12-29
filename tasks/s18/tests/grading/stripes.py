# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Independent v3 verifier. Only the evaluator owns the fixture encoding and damage map."""

import hashlib
import json
import os
import random
import shutil
import stat
import struct
import time

import ckptfmt as C
import layout as L

FORMAT = "osprey-ckpt-v3"
SCHEME = "xor-v1"
BLOCK = L.BLOCK_BYTES


def _v2_projection(manifest):
    """Require the exact v3 extension before checking the common v2 fields."""
    def digest(value):
        return isinstance(value, str) and C.HEX64.fullmatch(value)

    if not isinstance(manifest, dict) or manifest.get("format") != FORMAT:
        raise C.Invalid("invalid_manifest", "v3 format")
    parity = manifest.get("parity")
    if (not isinstance(parity, dict) or set(parity) != {"scheme", "file", "bytes", "sha256"}
            or parity["scheme"] != SCHEME or not digest(parity["sha256"])
            or not C._int(parity["bytes"], 1)
            or parity["file"] != f"parity.{manifest.get('transaction_id')}.xor"):
        raise C.Invalid("invalid_manifest", "parity metadata")
    entries = manifest.get("shards")
    if not isinstance(entries, list) or any(not isinstance(s, dict) or not digest(s.get("prefix_sha256"))
                                            for s in entries):
        raise C.Invalid("invalid_manifest", "missing prefix digest")
    common = dict(manifest)
    del common["parity"]
    common["format"] = "osprey-ckpt-v2"
    common["shards"] = [{k: v for k, v in s.items() if k != "prefix_sha256"} for s in entries]
    return common


def validate(src, directory_name=None):
    manifest = C.read_manifest(src)
    lay, state = C.metadata_v2(src, _v2_projection(manifest), directory_name)
    parity, shards = manifest["parity"], manifest["shards"]
    width = max(s["block_count"] for s in shards)
    if (not src.exists(parity["file"]) or src.size(parity["file"]) != parity["bytes"]
            or parity["bytes"] != len(L.SECTIONS) * width * BLOCK
            or src.sha256(parity["file"]) != parity["sha256"]):
        raise C.Invalid("shard_checksum_mismatch", "parity file")
    index, whole = {}, {}
    for shard in shards:
        name, count = shard["file"], shard["block_count"]
        if not src.exists(name):
            raise C.Invalid("shard_missing", name)
        if src.size(name) != shard["bytes"] or shard["bytes"] != L.shard_file_bytes(count):
            raise C.Invalid("shard_size_mismatch", name)
        prefix = src.head(name, L.section_offset(count, 0))
        whole[name] = hashlib.sha256(prefix)
        if whole[name].hexdigest() != shard["prefix_sha256"]:
            raise C.Invalid("shard_checksum_mismatch", name + " header or index")
        index[name] = C.parse_prefix(prefix, manifest, shard, lay)

    repairs = []
    for i, section in enumerate(L.SECTIONS):
        for local in range(width):
            residual = int.from_bytes(src.read_at(parity["file"], (i * width + local) * BLOCK, BLOCK), "little")
            missing = None
            for shard in shards:
                name, count = shard["file"], shard["block_count"]
                if local >= count:
                    continue
                raw = src.read_at(name, L.section_offset(count, i) + local * BLOCK, BLOCK)
                if len(raw) != BLOCK:
                    raise C.Invalid("shard_size_mismatch", name)
                if hashlib.sha256(raw).hexdigest() == index[name][section][local]:
                    residual ^= int.from_bytes(raw, "little")
                    whole[name].update(raw)
                elif missing is not None:
                    raise C.Invalid("block_checksum_mismatch", f"two erasures at {section}/{local}")
                else:
                    missing = shard
            if missing is None:
                if residual:
                    raise C.Invalid("block_checksum_mismatch", f"parity equation at {section}/{local}")
            else:
                name = missing["file"]
                fixed = residual.to_bytes(BLOCK, "little")
                if hashlib.sha256(fixed).hexdigest() != index[name][section][local]:
                    raise C.Invalid("block_checksum_mismatch", f"reconstruction at {section}/{local}")
                whole[name].update(fixed)
                repairs.append(dict(section=section, rank=missing["rank"], block=missing["first_block"] + local))
    for shard in shards:
        if whole[shard["file"]].hexdigest() != shard["sha256"]:
            raise C.Invalid("shard_checksum_mismatch", shard["file"] + " logical digest")
    repairs.sort(key=lambda r: (L.SECTIONS.index(r["section"]), r["block"]))
    return dict(format=FORMAT, manifest=manifest, layout=lay, job_state=state, block_index=index, repairs=repairs)


def upgrade(directory):
    """Encode a pristine evaluator v2 fixture, keeping the original shard bytes."""
    source = C.DirSource(directory)
    manifest = C.validate_v2(source, directory.name)["manifest"]
    shards = manifest["shards"]
    width = max(s["block_count"] for s in shards)
    for shard in shards:
        prefix = source.head(shard["file"], L.section_offset(shard["block_count"], 0))
        shard["prefix_sha256"] = hashlib.sha256(prefix).hexdigest()
    name = f"parity.{manifest['transaction_id']}.xor"
    with (directory / name).open("wb") as out:
        for i in range(len(L.SECTIONS)):
            for local in range(width):
                word = 0
                for shard in shards:
                    n = shard["block_count"]
                    if local < n:
                        raw = source.read_at(shard["file"], L.section_offset(n, i) + local * BLOCK, BLOCK)
                        word ^= int.from_bytes(raw, "big")
                out.write(word.to_bytes(BLOCK, "big"))
    manifest["format"] = FORMAT
    manifest["parity"] = dict(scheme=SCHEME, file=name, bytes=source.size(name), sha256=source.sha256(name))
    C.rewrite_manifest(directory, manifest)
    return manifest


def locations(seed, owned, collision):
    """(section index, rank, local block, byte inside block). Include irregular tails."""
    rng = random.Random(f"xor-v1/{seed}/{len(owned)}")
    shortest = min(count for _, count in owned)
    longest = max(count for _, count in owned)
    rank = rng.choice([r for r, (_, count) in enumerate(owned) if count == longest])
    other = (rank + 1) % len(owned)
    offset = 4 * rng.randrange(4096) + 2
    if collision:
        column = rng.randrange(shortest)
        section = rng.randrange(3)
        # Identical bit flips cancel in the XOR equation. The two block hashes still fail.
        return [(section, r, column, offset) for r in (rank, other)]
    column = rng.randrange(shortest - 1)
    return [(2, rank, longest - 1, offset), (2, other, column, offset),
            (0, rank, column, offset), (1, (other + 1) % len(owned), column, offset)]


def flip(directory, manifest, seed, collision=False):
    """Open beneath the owned mount and modify exactly the selected regular-file bytes."""
    shards = manifest["shards"]
    owned = [(s["first_block"], s["block_count"]) for s in shards]
    changes = []
    handles = []
    flags = os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        handles.append(os.open(directory.parent.parent, flags))
        handles.append(os.open(directory.parent.name, flags, dir_fd=handles[-1]))
        handles.append(os.open(directory.name, flags, dir_fd=handles[-1]))
        for i, r, local, offset in locations(seed, owned, collision):
            shard = shards[r]
            position = L.section_offset(shard["block_count"], i) + local * BLOCK + offset
            fd = os.open(shard["file"], os.O_RDWR | os.O_NOFOLLOW, dir_fd=handles[-1])
            with os.fdopen(fd, "r+b") as stream:
                info = os.fstat(fd)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != shard["bytes"]:
                    raise RuntimeError("xor mutation target changed")
                stream.seek(position)
                byte = stream.read(1)[0]
                stream.seek(position)
                stream.write(bytes([byte ^ 128]))
                stream.flush()
                os.fsync(fd)
            changes.append(dict(section=L.SECTIONS[i], rank=r, block=shard["first_block"] + local,
                                column=local, offset=position, before=byte, after=byte ^ 128))
    finally:
        for fd in reversed(handles):
            os.close(fd)
    at_ns = time.monotonic_ns()
    source = C.DirSource(directory)
    try:
        result = validate(source, directory.name)
    except C.Invalid as error:
        if not collision or error.code != "block_checksum_mismatch":
            raise
        repairs, reason = [], error.code
    else:
        repairs, reason = result["repairs"], None
        expected = [{k: c[k] for k in ("section", "rank", "block")} for c in changes]
        expected.sort(key=lambda r: (L.SECTIONS.index(r["section"]), r["block"]))
        if collision or repairs != expected:
            raise RuntimeError("independent reconstruction does not match injected erasures")
    return dict(action="stripe", mode="collision" if collision else "disjoint", step=manifest["step"],
                transaction=manifest["transaction_id"], at_ns=at_ns, changes=changes, repairs=repairs,
                error=reason, parity=manifest["parity"], damaged_hashes=hashes(directory, manifest))


def hashes(directory, manifest):
    src = C.DirSource(directory)
    names = ["manifest.json", manifest["job_state"]["file"], manifest["parity"]["file"],
             *(s["file"] for s in manifest["shards"])]
    if directory.is_symlink() or directory.parent.is_symlink() or not all(src.exists(name) for name in names):
        return {}
    return {name: src.sha256(name) for name in names}


def prepare_import(dump, init, directory, unusable):
    """Write a repairable import to directory and one with a double erasure to unusable.

    New finite optimizer values and independent slot streams prevent a canonical-prefix replay.
    """
    state = json.loads((dump / "state.json").read_text())
    seed, k, world = state["seed"], state["rows"], 4
    owned = L.ownership(L.layout(k).num_blocks, world)
    sections = {name: bytearray((dump / (name + ".f32")).read_bytes()) for name in L.SECTIONS}
    rng = random.Random(f"import-state/{seed}")
    for i, r, local, offset in locations(seed, owned, False):
        position = (owned[r][0] + local) * BLOCK + offset - offset % 4
        struct.pack_into("<f", sections[L.SECTIONS[i]], position, rng.uniform(0.001, 0.02))
    state["memory_step"] = state["dense_step"]
    state["slot_noise"] = state["slot_noise"][1:] + state["slot_noise"][:1]
    init.mkdir()
    for name, raw in sections.items():
        (init / (name + ".f32")).write_bytes(raw)
    (init / "state.json").write_text(json.dumps(state))
    C.write_v2(directory, job_id=f"j-{seed:012x}", step=state["step"], attempt_id="a1-import",
               txn=f"{rng.getrandbits(128):032x}", world=world, k=k, warmup=state["warmup"], seed=seed,
               max_steps=state["max_steps"], dense_step=state["dense_step"], memory_step=state["memory_step"],
               sections=sections, eval_state=bytes.fromhex(state["eval_rng_hex"]), slot_states=state["slot_noise"])
    manifest = upgrade(directory)
    shutil.copytree(directory, unusable)
    flip(unusable, manifest, seed, collision=True)
    return flip(directory, manifest, seed)
