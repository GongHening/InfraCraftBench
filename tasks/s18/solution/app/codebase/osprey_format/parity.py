# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Streaming XOR stripes for v3. Only coordinates, never repaired payloads, survive validation."""
from contextlib import ExitStack, contextmanager
import hashlib
import os

from .common import check
from .layout import BYTES, SECTIONS

FORMAT = "osprey-ckpt-v3"
SCHEME = "xor-v1"
WINDOW = 8 * 1024 * 1024


def _width(entries):
    return max(entry["block_count"] for entry in entries)


def _block(stream, offset, code="shard_size_mismatch"):
    stream.seek(offset)
    data = stream.read(BYTES)
    check(len(data) == BYTES, code, str(stream.name))
    # Sequential scans must not leave an entire multi-shard checkpoint in the worker's page cache.
    boundary = (offset + BYTES) // WINDOW * WINDOW
    if boundary > offset and hasattr(os, "posix_fadvise"):
        os.posix_fadvise(stream.fileno(), boundary - WINDOW, WINDOW, os.POSIX_FADV_DONTNEED)
    return data


def _payload(stream, entry, index):
    return _block(stream, 128 + 96 * entry["block_count"] + index * BYTES)


@contextmanager
def _streams(directory, entries):
    with ExitStack() as stack:
        yield [stack.enter_context((directory / e["file"]).open("rb")) for e in entries]


def _stripe(streams, entries, section, local, skip=None):
    # Short shards contribute zero at the end of a section, never the next section's first block.
    for stream, entry in zip(streams, entries):
        count = entry["block_count"]
        if local < count and entry["rank"] != skip:
            index = section * count + local
            yield entry, index, _payload(stream, entry, index)


def _xor(stripe, value=0):
    for _, _, data in stripe:
        value ^= int.from_bytes(data, "little")
    return value.to_bytes(BYTES, "little")


def encode(directory, entries):
    """Replayable from the fsynced source shards, including after a short or failed write."""
    with _streams(directory, entries) as streams:
        for section in range(len(SECTIONS)):
            for local in range(_width(entries)):
                yield _xor(_stripe(streams, entries, section, local))


def verify_file(directory, manifest):
    entry = manifest["parity"]
    path = directory / entry["file"]
    size = len(SECTIONS) * _width(manifest["shards"]) * BYTES
    code = "shard_checksum_mismatch"
    check(path.is_file() and not path.is_symlink() and path.stat().st_size == entry["bytes"] == size,
          code, entry["file"])
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for offset in range(0, size, BYTES):
            digest.update(_block(stream, offset, code))
    check(digest.hexdigest() == entry["sha256"], code, entry["file"])


def _parity_value(stream, width, section, local):
    data = _block(stream, (section * width + local) * BYTES, "shard_checksum_mismatch")
    return int.from_bytes(data, "little")


def verify_stripes(directory, manifest, prefixes):
    """The index is trusted only after all ranks have passed prefix and header validation."""
    entries, repairs = manifest["shards"], []
    width = _width(entries)
    complete = [hashlib.sha256(prefix) for prefix in prefixes]
    code = "block_checksum_mismatch"
    with _streams(directory, entries) as streams, (directory / manifest["parity"]["file"]).open("rb") as parity:
        for section, name in enumerate(SECTIONS):
            for local in range(width):
                missing = None
                value = _parity_value(parity, width, section, local)
                for entry, index, data in _stripe(streams, entries, section, local):
                    rank = entry["rank"]
                    start = 128 + 32 * index
                    expected = prefixes[rank][start:start + 32]
                    if hashlib.sha256(data).digest() != expected:
                        check(missing is None, code, f"multiple erasures in {name} stripe {local}")
                        missing = entry, expected
                    else:
                        complete[rank].update(data)
                        value ^= int.from_bytes(data, "little")
                if missing is None:
                    check(value == 0, code, f"parity mismatch in {name} stripe {local}")
                    continue
                entry, expected = missing
                repaired = value.to_bytes(BYTES, "little")
                check(hashlib.sha256(repaired).digest() == expected, code, entry["file"])
                complete[entry["rank"]].update(repaired)
                repairs.append(dict(section=name, rank=entry["rank"], block=entry["first_block"] + local))
    for entry, digest in zip(entries, complete):
        check(digest.hexdigest() == entry["sha256"], "shard_checksum_mismatch", entry["file"])
    return sorted(repairs, key=lambda r: (SECTIONS.index(r["section"]), r["block"]))


def blocks(directory, manifest, repairs, first, end):
    """Read verified logical blocks in canonical order within a *target* ownership interval."""
    entries = manifest["shards"]
    width = _width(entries)
    damaged = {(r["section"], r["block"]) for r in repairs}
    with _streams(directory, entries) as streams, (directory / manifest["parity"]["file"]).open("rb") as parity:
        for section, name in enumerate(SECTIONS):
            for stream, entry in zip(streams, entries):
                begin, count = entry["first_block"], entry["block_count"]
                for block in range(max(first, begin), min(end, begin + count)):
                    local = block - begin
                    index = section * count + local
                    if (name, block) in damaged:
                        value = _parity_value(parity, width, section, local)
                        data = _xor(_stripe(streams, entries, section, local, skip=entry["rank"]), value)
                        stream.seek(128 + index * 32)
                        check(hashlib.sha256(data).digest() == stream.read(32),
                              "block_checksum_mismatch", entry["file"])
                    else:
                        data = _payload(stream, entry, index)
                    yield name, block, data
