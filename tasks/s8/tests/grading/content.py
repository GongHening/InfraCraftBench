"""Evaluator-owned implementation of the synthetic content stream (testee.md).

Written independently from the participant's sdk/python/lattice/content.py; the
two must agree byte for byte, and only this copy is trusted.
"""
import functools
import hashlib

BLOCK = 4096
CHUNK = 4194304
TAG_LEN = 32


def _be64(value):
    return int(value).to_bytes(8, "big")


@functools.lru_cache(maxsize=4096)
def _block(token, index):
    return hashlib.shake_128(b"LTFS" + _be64(token) + _be64(index)).digest(BLOCK)


def tag(token, chunk):
    check = hashlib.shake_128(b"LTAGCHK" + _be64(token) + _be64(chunk)).digest(12)
    return b"LTAG" + _be64(token) + _be64(chunk) + check


def parse_tag(head):
    """(token, chunk) when `head` starts with a well-formed tag, else None."""
    if head is None or len(head) < TAG_LEN or head[:4] != b"LTAG":
        return None
    token = int.from_bytes(head[4:12], "big")
    chunk = int.from_bytes(head[12:20], "big")
    if head[:TAG_LEN] != tag(token, chunk):
        return None
    return token, chunk


def parse_tag_prefix(head):
    """Like parse_tag, but accepts a head of 20 to 32 bytes (a short final chunk).

    The first 20 bytes name (token, chunk); every byte present must match the tag.
    """
    if head is None or len(head) < 20 or head[:4] != b"LTAG":
        return None
    token = int.from_bytes(head[4:12], "big")
    chunk = int.from_bytes(head[12:20], "big")
    if head[:TAG_LEN] != tag(token, chunk)[:len(head[:TAG_LEN])]:
        return None
    return token, chunk


def stream(token, offset, length):
    if length <= 0:
        return b""
    first, last = offset // BLOCK, (offset + length - 1) // BLOCK
    out = bytearray()
    for index in range(first, last + 1):
        data = _block(token, index)
        if (index * BLOCK) % CHUNK == 0:
            data = tag(token, index * BLOCK // CHUNK) + data[TAG_LEN:]
        out += data
    start = offset - first * BLOCK
    return bytes(out[start:start + length])


def sha256(token, offset, length):
    digest = hashlib.sha256()
    pos, end = offset, offset + length
    while pos < end:
        n = min(CHUNK, end - pos)
        digest.update(stream(token, pos, n))
        pos += n
    return digest.hexdigest()


def chunk_length(size, index):
    """Valid length of chunk `index` of a densely written file of `size` bytes."""
    start = index * CHUNK
    return max(0, min(CHUNK, size - start))


@functools.lru_cache(maxsize=8192)
def chunk_sha256(token, index, size):
    return sha256(token, index * CHUNK, chunk_length(size, index))


def chunks_of(size):
    return range((size + CHUNK - 1) // CHUNK)


class Version:
    """The exact bytes of one file version: the stream of a token, cut at size, with patches in the order written."""

    def __init__(self, token, size, patches=()):
        self.token, self.size, self.patches = token, size, tuple(patches)
        self.digests = {}

    def patched(self, at, data):
        """The version after a write at `at`, which is not beyond the end of the file."""
        end = at + len(data)
        changed = Version(self.token, max(self.size, end), (*self.patches, (at, data)))
        changed.digests = {k: value for k, value in self.digests.items() if not at // CHUNK <= k <= (end - 1) // CHUNK}
        return changed

    def truncated(self, size):
        """The version cut at `size`, which is not beyond the end of the file."""
        cut = Version(self.token, size, [(at, data[:size - at]) for at, data in self.patches if at < size])
        cut.digests = {k: value for k, value in self.digests.items() if (k + 1) * CHUNK <= size}
        return cut

    def read(self, offset, count):
        end = min(self.size, offset + count)
        out = bytearray(stream(self.token, offset, end - offset))
        for at, data in self.patches:
            first, last = max(at, offset), min(at + len(data), end)
            if first < last:
                out[first - offset:last - offset] = data[first - at:last - at]
        return bytes(out)

    def digest(self, index):
        """SHA-256 of chunk `index`, which is also the digest of each of its valid replica files."""
        if index not in self.digests:
            self.digests[index] = hashlib.sha256(self.read(index * CHUNK, CHUNK)).hexdigest()
        return self.digests[index]

    def key(self):
        """Size and digest of every chunk: equal for equal contents."""
        return self.size, tuple(self.digest(index) for index in chunks_of(self.size))
