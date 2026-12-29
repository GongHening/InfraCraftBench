"""Evaluator copies of the deterministic content generators (WL-S5.json, sdk.md section 3)."""
from __future__ import annotations

from collections import OrderedDict
import hashlib
import struct

import codec
from common import CHUNK, stripes_of

BLOCK = 65536


def tw_content(label, size, offset=0, length=None):
    """tw-content-v1: SHAKE-256(label || u64be(block)) blocks of 64 KiB, truncated to size."""
    if length is None:
        length = size - offset
    end = min(size, offset + length)
    if offset >= end:
        return b""
    prefix = label.encode()
    first, last = offset // BLOCK, (end - 1) // BLOCK
    parts = []
    for block in range(first, last + 1):
        data = hashlib.shake_256(prefix + struct.pack(">Q", block)).digest(BLOCK)
        lo = offset - block * BLOCK if block == first else 0
        hi = end - block * BLOCK if block == last else BLOCK
        parts.append(data[lo:hi])
    return b"".join(parts)


def tw_gen(seed, size):
    """tw-gen-v1: SHA-256(seed || u64be(i)) blocks of 32 bytes, truncated to size."""
    prefix = seed.encode()
    blocks = (size + 31) // 32
    return b"".join(hashlib.sha256(prefix + struct.pack(">Q", i)).digest() for i in range(blocks))[:size]


def tw_gen_range(seed, offset, length):
    prefix = seed.encode()
    first = offset // 32
    last = (offset + length - 1) // 32 if length else first
    data = b"".join(hashlib.sha256(prefix + struct.pack(">Q", i)).digest() for i in range(first, last + 1))
    start = offset - first * 32
    return data[start:start + length]


class Expected:
    """Digests of evaluator-generated objects, chunks and parity, with a bounded cache."""

    def __init__(self, max_items=4096):
        self.objects = {}  # object_id -> (label, size)
        self._cache = OrderedDict()
        self._max = max_items
        self._bodies = OrderedDict()
        self._body_bytes = 0

    def add(self, object_id, label, size):
        previous = self.objects.get(object_id)
        if previous is not None and previous != (label, size):
            raise ValueError(f"object {object_id} bound to two different contents")
        self.objects[object_id] = (label, size)

    def _cached(self, key, factory):
        if key in self._cache:
            self._cache.move_to_end(key)
            return self._cache[key]
        value = factory()
        self._cache[key] = value
        if len(self._cache) > self._max:
            self._cache.popitem(last=False)
        return value

    def size(self, object_id):
        return self.objects[object_id][1]

    def range_digest(self, object_id, offset, length):
        label, size = self.objects[object_id]
        return hashlib.sha256(tw_content(label, size, offset, length)).hexdigest()

    def read_digest(self, object_id, offset, length):
        """SHA-256 of bytes [offset, offset+length); objects up to 32 MiB are cached whole (1.5 GiB budget)."""
        label, size = self.objects[object_id]
        if size > 32 * 1024 * 1024:
            return hashlib.sha256(tw_content(label, size, offset, length)).hexdigest()
        data = self._bodies.get(object_id)
        if data is None:
            data = tw_content(label, size)
            self._bodies[object_id] = data
            self._body_bytes += len(data)
            while self._body_bytes > 3 * 512 * 1024 * 1024 and len(self._bodies) > 1:
                _, evicted = self._bodies.popitem(last=False)
                self._body_bytes -= len(evicted)
        else:
            self._bodies.move_to_end(object_id)
        return hashlib.sha256(data[offset:offset + length]).hexdigest()

    def chunk_digest(self, object_id, index):
        label, size = self.objects[object_id]
        return self._cached(("c", object_id, index), lambda: hashlib.sha256(
            tw_content(label, size, index * CHUNK, CHUNK)).hexdigest())

    def parity_digests(self, object_id, stripe):
        label, size = self.objects[object_id]

        def build():
            lengths = dict(stripes_of(size))[stripe]
            data = [tw_content(label, size, (6 * stripe + j) * CHUNK, lengths[j]) for j in range(len(lengths))]
            return [hashlib.sha256(p).hexdigest() for p in codec.parity(data)]
        return self._cached(("p", object_id, stripe), build)

    def expected_payload_digest(self, header):
        object_id = str(header["object_id"])  # registry keys are the decimal strings used throughout the evidence
        if header["kind"] == 1 or header["frag_index"] < 6:
            return self.chunk_digest(object_id, header["chunk_index"])
        return self.parity_digests(object_id, header["stripe_index"])[header["frag_index"] - 6]
