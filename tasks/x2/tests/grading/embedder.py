"""Reference embeddings and exact nearest neighbors (embedding.md sections 5-7).

The pure-Python reference ``oracle/hng.py`` is a byte-identical copy of the participant's immutable
``hng/python/hng.py``. An evaluator-built ``libhng.so`` (facility --hng-lib, pinned by the runtime
lock) is used for bulk work only after it reproduces the reference on golden and random inputs.
"""
from __future__ import annotations

import hashlib
import heapq
import importlib.util
import operator
import random
import struct

from common import HERE, Incomplete, InfraError

_spec = importlib.util.spec_from_file_location("x2_hng_reference", HERE / "oracle" / "hng.py")
hng = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(hng)

MODELS = tuple(hng.MODELS)
PACK = struct.Struct("<128h")


def golden_inputs():
    """The golden-vector inputs of the immutable vectors files (evaluator copy)."""
    for name in ("golden-v1.tsv", "golden-v2.tsv"):
        path = HERE / "oracle" / name
        for line in path.read_text().splitlines():
            if line and not line.startswith("#"):
                model, data, values = line.split("\t")
                yield model, bytes.fromhex(data), [int(v) for v in values.split(",")]


class Embedder:
    def __init__(self, lib_path=None, seed=0):
        self.lib = None
        for model, data, expected in golden_inputs():
            if hng.embed(model, data) != expected:
                raise InfraError("evaluator hng reference does not reproduce its golden vectors")
        if lib_path is not None:
            lib = hng.load_library(lib_path)
            rng = random.Random(seed)
            samples = [(m, d) for m, d, _ in golden_inputs()]
            samples += [(MODELS[i % 2], bytes(rng.randrange(256) for _ in range(rng.randrange(1, 900)))) for i in range(64)]
            for model, data in samples:
                if lib.embed(model, data) != hng.embed(model, data):
                    raise InfraError("hng_lib facility differs from the reference implementation")
            self.lib = lib
        self._cache = {}

    def embed(self, model, data):
        """The embedding as packed little-endian bytes (256 bytes)."""
        if model not in hng.MODELS:
            raise ValueError("unknown model " + repr(model))
        key = (model, hashlib.blake2b(data, digest_size=20).digest())
        packed = self._cache.get(key)
        if packed is None:
            vector = self.lib.embed(model, data) if self.lib else hng.embed(model, data)
            packed = PACK.pack(*vector)
            if len(self._cache) > 4_000_000:
                self._cache.clear()
            self._cache[key] = packed
        return packed

    def vector(self, model, data):
        return PACK.unpack(self.embed(model, data))

    @staticmethod
    def dot(a, b):
        return sum(map(operator.mul, a, b))


class Universe:
    """Every chunk of every version of one tenant (removed ones included), in ranking-key order of
    (collection, chunk_id), with its embedding under one model."""

    def __init__(self, embedder, model, versions, allow_python=True):
        self.embedder, self.model = embedder, model
        entries = []
        for version in versions:
            for ordinal in range(len(version.spans)):
                chunk_id = "%s~%d~%d" % (version.doc_id, version.version, ordinal)
                entries.append(((version.collection.encode(), chunk_id.encode()), version, ordinal))
        entries.sort(key=lambda e: e[0])
        if embedder.lib is None and not allow_python and len(entries) > 200_000:
            raise Incomplete("bulk exact neighbors over %d chunks need the hng_lib facility" % len(entries))
        self.keys = [(e[0][0].decode(), e[0][1].decode()) for e in entries]
        self.owner = [(e[1], e[2]) for e in entries]
        self.index = {key: i for i, key in enumerate(self.keys)}
        self.by_version = {}
        matrix = bytearray(256 * len(entries))
        cache_text = {}
        for i, (_, version, ordinal) in enumerate(entries):
            self.by_version.setdefault(id(version), []).append(i)
            data = cache_text.get(id(version))
            if data is None:
                cache_text.clear()
                data = cache_text[id(version)] = version.text_bytes()
            start, end = version.spans[ordinal]
            matrix[256 * i:256 * (i + 1)] = embedder.embed(model, data[start:end])
        self.matrix = matrix
        self.rows = None if embedder.lib else [PACK.unpack_from(matrix, 256 * i) for i in range(len(entries))]

    def __len__(self):
        return len(self.keys)

    def scores(self, query):
        if self.embedder.lib:
            return self.embedder.lib.scores(query, self.matrix, len(self.keys))
        return [sum(map(operator.mul, query, row)) for row in self.rows]

    def top(self, query, k, eligible=None):
        """Indices of the exact top-k under the ranking key among eligible indices (None = all)."""
        if k <= 0 or not self.keys:
            return []
        if eligible is None and self.embedder.lib:
            return [i for i, _ in self.embedder.lib.topk(query, self.matrix, len(self.keys), k)]
        scores = self.scores(query)
        pool = range(len(scores)) if eligible is None else eligible
        return heapq.nsmallest(k, pool, key=lambda i: (-scores[i], i))

    def score_of(self, query, index):
        return Embedder.dot(query, PACK.unpack_from(self.matrix, 256 * index))
