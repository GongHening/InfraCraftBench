"""Independent RS(6,3) / CRC32C / container oracle (rs-codec.md, container-format.md).

Nothing here is derived from submission code. Parity is computed with bytes.translate
multiplication tables and big-integer XOR so whole 4 MiB fragments stay fast in Python.
"""
from __future__ import annotations

import hashlib
import itertools
import struct

POLY = 0x11D
CARD_MATRIX = ((0xF4, 0x47, 0xA7, 0x7A, 0xBA, 0xAD),
               (0x8E, 0xA7, 0x47, 0xBA, 0x7A, 0x9D),
               (0x01, 0x7A, 0xBA, 0x47, 0xA7, 0xDD))
HEADER = 128
BLOCK = 65536


def _tables():
    exp, log = [0] * 512, [0] * 256
    x = 1
    for i in range(255):
        exp[i] = x
        log[x] = i
        x <<= 1
        if x & 0x100:
            x ^= POLY
    for i in range(255, 512):
        exp[i] = exp[i - 255]
    return exp, log


EXP, LOG = _tables()


def gmul(a, b):
    return 0 if a == 0 or b == 0 else EXP[LOG[a] + LOG[b]]


def ginv(a):
    if a == 0:
        raise ZeroDivisionError("GF(2^8) inverse of zero")
    return EXP[255 - LOG[a]]


MATRIX = tuple(tuple(ginv(i ^ (3 + j)) for j in range(6)) for i in range(3))
if MATRIX != CARD_MATRIX:
    raise RuntimeError("evaluator codec does not reproduce the interface card matrix")
MUL_TABLES = {c: bytes(gmul(c, v) for v in range(256)) for c in set(itertools.chain.from_iterable(MATRIX))}


def parity(data_fragments):
    """Parity fragments P0..P2 for stored data fragments (d <= 6), zero padding to L = len(D0)."""
    if not data_fragments or len(data_fragments) > 6:
        raise ValueError("a stripe has 1..6 stored data fragments")
    length = len(data_fragments[0])
    padded = [d + bytes(length - len(d)) for d in data_fragments]
    if any(len(d) != length for d in padded):
        raise ValueError("data fragment longer than fragment 0")
    out = []
    for row in MATRIX:
        acc = 0
        for coefficient, fragment in zip(row, padded):
            acc ^= int.from_bytes(fragment.translate(MUL_TABLES[coefficient]), "big")
        out.append(acc.to_bytes(length, "big"))
    return out


def mds_check():
    """Every 6 of the 9 generator rows must be invertible (self-test of the oracle)."""
    rows = [tuple(1 if r == c else 0 for c in range(6)) for r in range(6)] + [tuple(r) for r in MATRIX]
    for subset in itertools.combinations(range(9), 6):
        matrix = [list(rows[r]) for r in subset]
        for col in range(6):
            pivot = next((r for r in range(col, 6) if matrix[r][col]), None)
            if pivot is None:
                return False
            matrix[col], matrix[pivot] = matrix[pivot], matrix[col]
            inverse = ginv(matrix[col][col])
            matrix[col] = [gmul(inverse, v) for v in matrix[col]]
            for r in range(6):
                if r != col and matrix[r][col]:
                    factor = matrix[r][col]
                    matrix[r] = [v ^ gmul(factor, w) for v, w in zip(matrix[r], matrix[col])]
    return True


def _crc_table():
    table = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
        table.append(c)
    return tuple(table)


CRC_TABLE = _crc_table()


def crc32c(data, crc=0):
    table = CRC_TABLE
    crc ^= 0xFFFFFFFF
    for byte in data:
        crc = table[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


if crc32c(b"123456789") != 0xE3069283:
    raise RuntimeError("evaluator CRC32C self-test failed")


def block_table(payload):
    return b"".join(struct.pack("<I", crc32c(payload[i:i + BLOCK])) for i in range(0, len(payload), BLOCK))


def parse_header(raw):
    """Decode and validate the 128-byte header; returns a dict or raises ValueError."""
    if len(raw) < HEADER:
        raise ValueError("short header")
    raw = bytes(raw[:HEADER])
    if raw[:4] != b"TDWC":
        raise ValueError("bad magic")
    if struct.unpack_from("<I", raw, 124)[0] != crc32c(raw[:124]):
        raise ValueError("header CRC mismatch")
    (version,) = struct.unpack_from("<H", raw, 4)
    header = {
        "version": version, "kind": raw[6], "codec": raw[7],
        "object_id": struct.unpack_from("<Q", raw, 8)[0],
        "chunk_index": struct.unpack_from("<I", raw, 16)[0],
        "stripe_index": struct.unpack_from("<I", raw, 20)[0],
        "generation": struct.unpack_from("<I", raw, 24)[0],
        "frag_index": raw[28], "data_count": raw[29],
        "payload_length": struct.unpack_from("<Q", raw, 32)[0],
        "object_size": struct.unpack_from("<Q", raw, 40)[0],
        "payload_crc": struct.unpack_from("<I", raw, 48)[0],
        "block_size": struct.unpack_from("<I", raw, 52)[0],
        "block_count": struct.unpack_from("<I", raw, 56)[0],
        "meta_epoch": struct.unpack_from("<Q", raw, 60)[0],
        "parity_length": struct.unpack_from("<Q", raw, 68)[0],
        "replica_cycle": struct.unpack_from("<I", raw, 76)[0] if version == 2 else 0,
        "reserved_zero": raw[30:32] == b"\0\0" and raw[80:124] == bytes(44),
    }
    if header["block_size"] != BLOCK or header["block_count"] != (header["payload_length"] + BLOCK - 1) // BLOCK:
        raise ValueError("inconsistent block geometry")
    return header


def header_problem(h, file_size):
    """Return a string describing why a parsed header violates container-format.md section 3, or None."""
    if file_size != HEADER + 4 * h["block_count"] + h["payload_length"]:
        return "file size does not match header"
    if h["kind"] == 1:
        if h["version"] not in (1, 2):
            return "replica version must be 1 or 2"
        if h["version"] == 2 and (h["codec"] != 0 or h["stripe_index"] != 0xFFFFFFFF or h["generation"] != 0
                                  or h["frag_index"] != 0xFF or h["data_count"] != 0 or not h["reserved_zero"]):
            return "v2 replica fields not as specified"
        expected = min(4 * 1024 * 1024, max(0, h["object_size"] - 4 * 1024 * 1024 * h["chunk_index"]))
        if h["payload_length"] != expected or expected == 0:
            return "replica payload length does not match object size and chunk index"
        return None
    if h["kind"] != 2:
        return "unknown container kind"
    if h["replica_cycle"] != 0:
        return "fragments must not carry a replica cycle"
    if h["version"] != 2 or h["codec"] != 1 or h["generation"] < 1 or not h["reserved_zero"]:
        return "fragments must be version 2, codec 1, generation >= 1"
    lengths = []
    offset = h["stripe_index"] * 6 * 4 * 1024 * 1024
    while offset < h["object_size"] and len(lengths) < 6:
        lengths.append(min(4 * 1024 * 1024, h["object_size"] - offset))
        offset += 4 * 1024 * 1024
    if not lengths or h["data_count"] != len(lengths) or h["parity_length"] != lengths[0]:
        return "data_count or stripe_parity_length inconsistent with object size"
    if h["frag_index"] < 6:
        if h["frag_index"] >= h["data_count"] or h["chunk_index"] != 6 * h["stripe_index"] + h["frag_index"]:
            return "data fragment position or chunk index invalid"
        if h["payload_length"] != lengths[h["frag_index"]]:
            return "data fragment payload length is not the chunk length"
        return None
    if h["frag_index"] > 8 or h["chunk_index"] != 0xFFFFFFFF or h["payload_length"] != lengths[0]:
        return "parity fragment fields invalid"
    return None


def identity(h):
    if h["kind"] == 1:
        return ("r", h["object_id"], h["chunk_index"])
    return ("f", h["object_id"], h["stripe_index"], h["generation"], h["frag_index"])


def parse_container(raw):
    """Fully validate raw container bytes; returns (header, payload) or raises ValueError."""
    h = parse_header(raw)
    problem = header_problem(h, len(raw))
    if problem:
        raise ValueError(problem)
    table_end = HEADER + 4 * h["block_count"]
    payload = bytes(raw[table_end:])
    if raw[HEADER:table_end] != block_table(payload):
        raise ValueError("block CRC table mismatch")
    if crc32c(payload) != h["payload_crc"]:
        raise ValueError("payload CRC mismatch")
    return h, payload


def digest(data):
    return hashlib.sha256(data).hexdigest()
