"""Independent release oracle: synthetic content, v1/v2 manifests and Merkle roots.

This is evaluator code written from the interface cards; it never imports the
submission. Content construction matches base/task/workload/generate.py but the
keys are evaluator secrets.
"""
import hashlib
import json
import os
import re
import struct

from common import CHUNK, canonical

LABEL = b"bramble-s9-content-v1"
HERE = os.path.dirname(os.path.abspath(__file__))
HEX64 = re.compile(r"[0-9a-f]{64}")
MODEL = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")
FILE_NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}")


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None

# Copied from base/task/workload/releases.json (local scope); asserted at import.
LOCAL_LAYOUT = {
    "r0": [("config.json", 611), ("layers-00.bin", 6291579)],
    "r1": [("config.json", 777), ("layers-00.bin", 8388608), ("layers-01.bin", 8388607)],
    "r2": [("config.json", 901), ("layers-00.bin", 10485760), ("layers-01.bin", 10485760),
           ("layers-02.bin", 7340035), ("tok_embeddings.bin", 18874373)],
    "r3": [("config.json", 333), ("layers-00.bin", 5242880)],
}
GRADED_LAYOUT = [("config.json", 1413)] + [("layers-{:02d}.bin".format(i), 134217728) for i in range(14)] + \
    [("tok_embeddings.bin", 2415919104)]
GRADED_TOTAL = 4294968709
assert sum(size for _, size in GRADED_LAYOUT) == GRADED_TOTAL


def derive_key(*parts):
    digest = hashlib.sha256()
    for part in parts:
        digest.update(part if isinstance(part, bytes) else str(part).encode())
        digest.update(b"\x00")
    return digest.digest()


def config_bytes(key, model, release, size):
    salt = hashlib.sha256(LABEL + key + b"config").hexdigest()[:32]
    text = json.dumps({"model": model, "release": release, "salt": salt}, sort_keys=True, separators=(",", ":"))
    return (text + " " * (size - len(text))).encode()


def file_blocks(key, model, release, name, size):
    if name == "config.json":
        yield config_bytes(key, model, release, size)
        return
    index = produced = 0
    while produced < size:
        length = min(CHUNK, size - produced)
        material = LABEL + b"|" + key + b"|" + name.encode() + b"|" + index.to_bytes(8, "big")
        yield hashlib.shake_256(material).digest(length)
        produced += length
        index += 1


def file_bytes(key, model, release, name, size):
    return b"".join(file_blocks(key, model, release, name, size))


def leaf_hash(name, offset, length, digest_hex):
    data = b"bramble-leaf-v2\x00" + name.encode() + b"\x00" + struct.pack(">QQ", offset, length) + bytes.fromhex(digest_hex)
    return hashlib.sha256(b"\x00" + data).digest()


def merkle(leaves):
    if not leaves:
        raise ValueError("a release has at least one chunk")
    if len(leaves) == 1:
        return leaves[0]
    k = 1
    while k * 2 < len(leaves):
        k *= 2
    return hashlib.sha256(b"\x01" + merkle(leaves[:k]) + merkle(leaves[k:])).digest()


def chunk_digests(data):
    return [hashlib.sha256(data[i:i + CHUNK]).hexdigest() for i in range(0, len(data), CHUNK)]


class Release:
    """Oracle view of one release: bytes on demand, manifests and chunk index."""

    def __init__(self, model, version, files):
        # files: list of (name, bytes) in any order.
        self.model, self.version = model, version
        self.files = dict(files)
        names = sorted(self.files, key=lambda n: n.encode())
        entries, leaves, self.chunks = [], [], {}
        for name in names:
            data = self.files[name]
            digests = chunk_digests(data)
            for index, digest in enumerate(digests):
                offset = index * CHUNK
                length = min(CHUNK, len(data) - offset)
                leaves.append(leaf_hash(name, offset, length, digest))
                self.chunks[digest] = (name, offset, length)
            entries.append({"bytes": len(data), "chunks": digests, "name": name,
                            "sha256": hashlib.sha256(data).hexdigest()})
        self.root = merkle(leaves).hex()
        self.total_bytes = sum(len(d) for d in self.files.values())
        self.manifest = {"chunk_bytes": CHUNK, "files": entries, "format": "bramble-manifest-v2",
                         "merkle_root": self.root, "model": model, "total_bytes": self.total_bytes,
                         "version": version}
        self.v2_bytes = canonical(self.manifest)
        self.v1_bytes = canonical({"files": [{k: e[k] for k in ("bytes", "name", "sha256")} for e in entries],
                                   "model": model, "total_bytes": self.total_bytes, "version": version})

    def chunk(self, digest):
        name, offset, length = self.chunks[digest]
        return self.files[name][offset:offset + length]

    def digest_set(self):
        return set(self.chunks)


def local_release(key, version, overrides=None):
    """Builds a local release; `overrides` maps file name -> alternative key."""
    files = []
    for name, size in LOCAL_LAYOUT[version]:
        file_key = (overrides or {}).get(name, key)
        files.append((name, file_bytes(file_key, "sim-local", version, name, size)))
    return Release("sim-local", version, files)


def validate_manifest_bytes(raw, root=None):
    """Independent validation of a v2 manifest; returns (ok, reason)."""
    try:
        value = json.loads(raw)
        normalized = canonical(value)
    except ValueError as exc:
        return False, "not JSON: {}".format(exc)
    if not isinstance(value, dict) or normalized != raw:
        return False, "not canonical"
    expected_keys = {"chunk_bytes", "files", "format", "merkle_root", "model", "total_bytes", "version"}
    if (set(value) != expected_keys or value["format"] != "bramble-manifest-v2"
            or type(value["chunk_bytes"]) is not int or value["chunk_bytes"] != CHUNK):
        return False, "wrong keys, format or chunk size"
    if (not matches(MODEL, value["model"]) or not matches(VERSION, value["version"])
            or not matches(HEX64, value["merkle_root"]) or type(value["total_bytes"]) is not int
            or not isinstance(value["files"], list)):
        return False, "bad manifest field"
    leaves, total, previous = [], 0, None
    for entry in value["files"]:
        if (not isinstance(entry, dict) or set(entry) != {"bytes", "chunks", "name", "sha256"}
                or not matches(HEX64, entry["sha256"]) or not matches(FILE_NAME, entry["name"])
                or entry["name"] == "MANIFEST.json" or type(entry["bytes"]) is not int
                or entry["bytes"] < 0 or not isinstance(entry["chunks"], list)):
            return False, "bad file entry"
        name = entry["name"]
        if previous is not None and name.encode() <= previous.encode():
            return False, "files not in bytewise order"
        previous = name
        expected = (entry["bytes"] + CHUNK - 1) // CHUNK
        if len(entry["chunks"]) != expected:
            return False, "chunk count differs for " + name
        for index, digest in enumerate(entry["chunks"]):
            if not matches(HEX64, digest):
                return False, "bad digest"
            offset = index * CHUNK
            leaves.append(leaf_hash(name, offset, min(CHUNK, entry["bytes"] - offset), digest))
        total += entry["bytes"]
    if total != value["total_bytes"] or not leaves:
        return False, "total_bytes mismatch or empty release"
    computed = merkle(leaves).hex()
    if computed != value["merkle_root"] or (root is not None and computed != root):
        return False, "merkle root mismatch"
    return True, computed


def _self_test():
    probe = Release("m", "v", [("a.bin", b"hello")])
    assert probe.root == "fdecee248088dfb3d14987cb7571950e1cdb605c396a65c4d140f10fb5875421", probe.root
    assert validate_manifest_bytes(probe.v2_bytes, probe.root) == (True, probe.root)


_self_test()
