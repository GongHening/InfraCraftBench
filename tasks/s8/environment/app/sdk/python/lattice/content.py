# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic synthetic file content (task/interfaces/testee.md).

Block b of the stream for `token` is SHAKE128(b"LTFS" || be64(token) || be64(b))
truncated to 4096 bytes; the first 32 bytes of every 4 MiB chunk are replaced by
a tag naming (token, chunk index).
"""
import hashlib

BLOCK = 4096
CHUNK = 4194304
TAG_LEN = 32


def _be64(value):
    return int(value).to_bytes(8, "big")


def block(token, index):
    return hashlib.shake_128(b"LTFS" + _be64(token) + _be64(index)).digest(BLOCK)


def tag(token, chunk):
    check = hashlib.shake_128(b"LTAGCHK" + _be64(token) + _be64(chunk)).digest(12)
    return b"LTAG" + _be64(token) + _be64(chunk) + check


def parse_tag(head):
    """Return (token, chunk) for a valid tag, else None."""
    if len(head) < TAG_LEN or head[:4] != b"LTAG":
        return None
    token = int.from_bytes(head[4:12], "big")
    chunk = int.from_bytes(head[12:20], "big")
    return (token, chunk) if head[:TAG_LEN] == tag(token, chunk) else None


def stream(token, offset, length):
    """Bytes [offset, offset+length) of the stream for token."""
    if length <= 0:
        return b""
    first = offset // BLOCK
    last = (offset + length - 1) // BLOCK
    buf = bytearray(b"".join(block(token, b) for b in range(first, last + 1)))
    base = first * BLOCK
    chunk = -(-base // CHUNK)
    while chunk * CHUNK < base + len(buf):
        start = chunk * CHUNK - base
        buf[start:start + TAG_LEN] = tag(token, chunk)
        chunk += 1
    begin = offset - base
    return bytes(buf[begin:begin + length])


def sha256(token, offset, length, step=CHUNK):
    """SHA-256 of stream(token, offset, length) without materializing it at once."""
    digest = hashlib.sha256()
    pos = offset
    end = offset + length
    while pos < end:
        n = min(step, end - pos)
        digest.update(stream(token, pos, n))
        pos += n
    return digest.hexdigest()
