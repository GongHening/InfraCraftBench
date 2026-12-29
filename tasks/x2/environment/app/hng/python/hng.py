# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""hng: the hashed n-gram embedder of the Quarry task (immutable, reference implementation).

This module is the normative reference for the embedding models ``hng-128-v1`` and
``hng-128-v2`` described in task/interfaces/embedding.md. The C library in ../c computes
bit-identical results; ../vectors holds golden vectors produced by this module.

Everything is integer arithmetic on unsigned 64-bit words (wrap-around), so the result does not
depend on floating point, the CPU or the language. The functions below mirror the C code
statement by statement; keep them that way.

    import hng
    v = hng.embed("hng-128-v1", "Some text".encode("utf-8"))   # list of 128 ints in [-32767, 32767]
    s = hng.dot(v, w)                                            # exact int64 similarity score
    b = hng.vector_b64(v)                                        # wire encoding (little-endian int16, base64)

``load_library(path)`` wraps a compiled libhng.so with the same interface (ctypes).
"""
from __future__ import annotations

import base64
import ctypes
import struct

DIM = 128
MAX_INPUT = 16384
MASK = 0xFFFFFFFFFFFFFFFF
FNV_OFFSET = 0xCBF29CE484222325
FNV_PRIME = 0x00000100000001B3
GOLDEN = 0x9E3779B97F4A7C15
TAG_GRAM = 0x9E3779B97F4A7C15
TAG_WORD = 0xBF58476D1CE4E5B9
TAG_BIGRAM = 0x94D049BB133111EB
QMAX = 32767
WHITESPACE = (9, 10, 11, 12, 13, 32)


class Model:
    """Parameters of one embedding model. ``grams`` maps an n-gram length to its weight."""

    def __init__(self, name, model_id, seed, grams, word_weight, bigram_weight):
        self.name = name
        self.model_id = model_id
        self.seed = seed
        self.grams = dict(grams)
        self.max_gram = max(self.grams)
        self.word_weight = word_weight
        self.bigram_weight = bigram_weight


MODELS = {
    "hng-128-v1": Model("hng-128-v1", 1, 0x5851F42D4C957F2D, {3: 1, 4: 1, 5: 1}, 2, 1),
    "hng-128-v2": Model("hng-128-v2", 2, 0x2545F4914F6CDD1D, {2: 1, 3: 1, 4: 1}, 3, 2),
}


class HngError(ValueError):
    """Unknown model or input longer than MAX_INPUT bytes."""


def splitmix64(x):
    z = (x + GOLDEN) & MASK
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
    return z ^ (z >> 31)


def fnv1a64(data):
    h = FNV_OFFSET
    for c in data:
        h = ((h ^ c) * FNV_PRIME) & MASK
    return h


def normalize(data):
    """ASCII case folding, every run of ASCII white space becomes one space, no leading or
    trailing space. Bytes >= 0x80 are copied unchanged (no Unicode processing)."""
    out = bytearray()
    pending = False
    for c in data:
        if c in WHITESPACE:
            pending = True
            continue
        if 65 <= c <= 90:
            c += 32
        if pending and out:
            out.append(32)
        pending = False
        out.append(c)
    return bytes(out)


def _add(v, h, tag, model, weight):
    z = splitmix64(h ^ tag ^ model.seed)
    for j in range(4):
        s = (z >> (16 * j)) & 0xFFFF
        d = s & (DIM - 1)
        if (s >> 7) & 1:
            v[d] -= weight
        else:
            v[d] += weight


def accumulate(model, data):
    """The integer feature vector before quantization (list of DIM Python ints)."""
    v = [0] * DIM
    u = normalize(data)
    if not u:
        return v
    p = b" " + u + b" "
    n = len(p)
    for i in range(n):
        h = FNV_OFFSET
        for g in range(1, model.max_gram + 1):
            if i + g > n:
                break
            h = ((h ^ p[i + g - 1]) * FNV_PRIME) & MASK
            weight = model.grams.get(g)
            if weight:
                _add(v, h, (TAG_GRAM * g) & MASK, model, weight)
    words = u.split(b" ")
    for w in words:
        _add(v, fnv1a64(w), TAG_WORD, model, model.word_weight)
    for a, b in zip(words, words[1:]):
        _add(v, fnv1a64(a + b" " + b), TAG_BIGRAM, model, model.bigram_weight)
    return v


def isqrt_u64(n):
    """Floor square root, the digit-by-digit method of the C code (exact for 0 <= n < 2**64)."""
    res = 0
    bit = 1 << 62
    while bit > n:
        bit >>= 2
    while bit:
        if n >= res + bit:
            n -= res + bit
            res = (res >> 1) + bit
        else:
            res >>= 1
        bit >>= 2
    return res


def quantize(v):
    n2 = 0
    for x in v:
        n2 += x * x
    if n2 == 0:
        return [0] * DIM
    r = isqrt_u64(n2 << 16)
    out = []
    for x in v:
        a = -x if x < 0 else x
        m = (a * QMAX * 512 + r) // (2 * r)
        if m > QMAX:
            m = QMAX
        out.append(-m if x < 0 else m)
    return out


def model(name):
    try:
        return MODELS[name]
    except KeyError:
        raise HngError("unknown hng model " + repr(name)) from None


def embed(name, data):
    """The int16[128] embedding of ``data`` (bytes, the exact UTF-8 bytes of the text)."""
    if not isinstance(data, (bytes, bytearray)):
        raise TypeError("hng.embed takes bytes; encode text as UTF-8 first")
    if len(data) > MAX_INPUT:
        raise HngError("input is %d bytes, at most %d are allowed" % (len(data), MAX_INPUT))
    return quantize(accumulate(model(name), bytes(data)))


def dot(a, b):
    total = 0
    for x, y in zip(a, b):
        total += x * y
    return total


def encode_vector(v):
    return struct.pack("<%dh" % DIM, *v)


def decode_vector(raw):
    if len(raw) != 2 * DIM:
        raise HngError("an encoded vector has %d bytes" % (2 * DIM))
    return list(struct.unpack("<%dh" % DIM, raw))


def vector_b64(v):
    return base64.b64encode(encode_vector(v)).decode("ascii")


class Library:
    """ctypes binding of a compiled libhng.so with the interface of this module."""

    def __init__(self, path):
        lib = ctypes.CDLL(str(path))
        lib.hng_model_id.argtypes = [ctypes.c_char_p]
        lib.hng_model_id.restype = ctypes.c_int
        lib.hng_embed.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_int16)]
        lib.hng_embed.restype = ctypes.c_int
        lib.hng_dot.argtypes = [ctypes.POINTER(ctypes.c_int16), ctypes.POINTER(ctypes.c_int16)]
        lib.hng_dot.restype = ctypes.c_int64
        lib.hng_topk.argtypes = [ctypes.POINTER(ctypes.c_int16), ctypes.POINTER(ctypes.c_int16), ctypes.c_size_t,
                                 ctypes.c_size_t, ctypes.POINTER(ctypes.c_uint32), ctypes.POINTER(ctypes.c_int64)]
        lib.hng_topk.restype = ctypes.c_size_t
        lib.hng_scores.argtypes = [ctypes.POINTER(ctypes.c_int16), ctypes.POINTER(ctypes.c_int16), ctypes.c_size_t,
                                   ctypes.POINTER(ctypes.c_int64)]
        lib.hng_scores.restype = None
        lib.hng_version.argtypes = []
        lib.hng_version.restype = ctypes.c_char_p
        self.lib = lib
        self.version = lib.hng_version().decode("ascii")

    def embed(self, name, data):
        model_id = self.lib.hng_model_id(name.encode("ascii"))
        if model_id <= 0:
            raise HngError("unknown hng model " + repr(name))
        out = (ctypes.c_int16 * DIM)()
        status = self.lib.hng_embed(model_id, bytes(data), len(data), out)
        if status != 0:
            raise HngError("hng_embed failed with status %d" % status)
        return list(out)

    def dot(self, a, b):
        x = (ctypes.c_int16 * DIM)(*a)
        y = (ctypes.c_int16 * DIM)(*b)
        return int(self.lib.hng_dot(x, y))

    def scores(self, query, matrix, count):
        """Scores of the query against ``count`` vectors packed little-endian in ``matrix`` (a
        writable buffer such as a bytearray; it is not copied). Returns a list of ints."""
        if count == 0:
            return []
        q = (ctypes.c_int16 * DIM)(*query)
        m = (ctypes.c_int16 * (DIM * count)).from_buffer(matrix)
        out = (ctypes.c_int64 * count)()
        self.lib.hng_scores(q, m, count, out)
        return list(out)

    def topk(self, query, matrix_bytes, count, k):
        """Top-k over ``count`` vectors packed little-endian in ``matrix_bytes`` (a bytearray is
        used in place, other buffers are copied). Returns [(index, score)], ties broken by the lower
        index."""
        if count == 0 or k <= 0:
            return []
        q = (ctypes.c_int16 * DIM)(*query)
        array_type = ctypes.c_int16 * (DIM * count)
        if isinstance(matrix_bytes, bytearray):
            m = array_type.from_buffer(matrix_bytes)
        else:
            m = array_type.from_buffer_copy(matrix_bytes)
        k = min(k, count)
        idx = (ctypes.c_uint32 * max(1, k))()
        sc = (ctypes.c_int64 * max(1, k))()
        found = self.lib.hng_topk(q, m, count, k, idx, sc)
        return [(int(idx[i]), int(sc[i])) for i in range(found)]


def load_library(path):
    return Library(path)


def _main(argv):
    import json
    import sys
    if len(argv) != 3:
        print("usage: hng.py MODEL TEXT", file=sys.stderr)
        return 64
    v = embed(argv[1], argv[2].encode("utf-8"))
    print(json.dumps({"model": argv[1], "vector": v, "vector_b64": vector_b64(v)}))
    return 0


if __name__ == "__main__":
    import sys
    raise SystemExit(_main(sys.argv))
