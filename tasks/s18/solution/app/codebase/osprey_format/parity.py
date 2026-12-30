# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Streaming XOR stripes for v3. Only coordinates, never repaired payloads, survive validation."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib

from .common import check, read_block
from .layout import BYTES, SECTIONS

FORMAT = "osprey-ckpt-v3"
SCHEME = "xor-v1"
# Reading and hashing release the interpreter lock. Every node has two CPUs.
READERS = 2


def _width(entries):
    return max(entry["block_count"] for entry in entries)


def _payload(stream, entry, index):
    return read_block(stream, 128 + 96 * entry["block_count"] + index * BYTES)


def _parity_value(stream, width, section, local):
    data = read_block(stream, (section * width + local) * BYTES, "shard_checksum_mismatch")
    return int.from_bytes(data, "little")


@contextmanager
def _streams(directory, entries):
    with ExitStack() as stack:
        yield [stack.enter_context((directory / e["file"]).open("rb")) for e in entries]


def _members(streams, entries, section, local, skip=None):
    """(stream, entry, index) of every shard with a block in this stripe.

    A short shard contributes zero at the end of a section, never the next section's first block.
    """
    return [(stream, entry, section * entry["block_count"] + local) for stream, entry in zip(streams, entries)
            if local < entry["block_count"] and entry["rank"] != skip]


def _xor(members, value=0):
    for member in members:
        value ^= int.from_bytes(_payload(*member), "little")
    return value.to_bytes(BYTES, "little")


def encode(directory, entries):
    """Replayable from the fsynced source shards, including after a short or failed write."""
    with _streams(directory, entries) as streams:
        for section in range(len(SECTIONS)):
            for local in range(_width(entries)):
                yield _xor(_members(streams, entries, section, local))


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
            digest.update(read_block(stream, offset, code))
    check(digest.hexdigest() == entry["sha256"], code, entry["file"])


def verify_stripes(directory, manifest, prefixes):
    """The index is trusted only after all ranks have passed prefix and header validation."""
    entries, repairs = manifest["shards"], []
    width = _width(entries)
    complete = [hashlib.sha256(prefix) for prefix in prefixes]
    code = "block_checksum_mismatch"

    def load(member):
        """One block, None if it is damaged. A good one also counts for the checksum of its whole shard."""
        _, entry, index = member
        start = 128 + 32 * index
        expected = prefixes[entry["rank"]][start:start + 32]
        data = _payload(*member)
        if hashlib.sha256(data).digest() != expected:
            return entry, expected, None
        complete[entry["rank"]].update(data)
        return entry, expected, data

    with (_streams(directory, entries) as streams, (directory / manifest["parity"]["file"]).open("rb") as parity,
          ThreadPoolExecutor(READERS) as pool):
        for section, name in enumerate(SECTIONS):
            for local in range(width):
                missing = None
                value = _parity_value(parity, width, section, local)
                # A stripe has one block of each shard, so no two readers share a stream or a checksum.
                for entry, expected, data in pool.map(load, _members(streams, entries, section, local)):
                    if data is None:
                        check(missing is None, code, f"multiple erasures in {name} stripe {local}")
                        missing = entry, expected
                    else:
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


def rebuild(directory, manifest, section, local, rank):
    """One block of a rank from the parity and the other blocks of its stripe. The caller checks the result."""
    entries = manifest["shards"]
    with _streams(directory, entries) as streams, (directory / manifest["parity"]["file"]).open("rb") as parity:
        others = _members(streams, entries, section, local, skip=rank)
        return _xor(others, _parity_value(parity, _width(entries), section, local))
