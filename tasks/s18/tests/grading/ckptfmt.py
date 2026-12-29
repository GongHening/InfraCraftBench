"""Evaluator-owned parser, validator and fixture writer for osprey-ckpt-v2/v1.

Written from checkpoint-v2.md, checkpoint-v1.md and flat-layout.md. Pure
standard library; never imports participant code. The validation order and the
reason codes are normative (checkpoint-v2.md).
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import struct
import zlib

import layout as L

CODES = ("uncommitted", "invalid_manifest", "layout_mismatch", "job_state_invalid", "shard_missing",
         "shard_size_mismatch", "shard_checksum_mismatch", "shard_header_invalid", "unsupported_encoding",
         "block_checksum_mismatch")
MAGIC = b"OSPSHRD2"
HEADER = struct.Struct("<8sHBBQIIIIHHQQQ16s44sI")
V1_HEADER = struct.Struct("<8sHBxIQQI4xQI4x")
HEX32 = re.compile(r"[0-9a-f]{32}")
HEX64 = re.compile(r"[0-9a-f]{64}")
JOB_ID = re.compile(r"j-[0-9a-f]{12}")
SHARD_NAME = re.compile(r"shard-([0-9]{5})-of-([0-9]{5})\.([0-9a-f]{32})\.osd")
JOB_STATE_NAME = re.compile(r"job-state\.([0-9a-f]{32})\.json")
MANIFEST_KEYS = {"format", "job_id", "step", "attempt_id", "transaction_id", "world_size", "layout", "optimizer",
                 "shards", "job_state", "created_unix_ms"}
JOB_STATE_KEYS = {"format", "job_id", "step", "transaction_id", "seed", "max_steps", "model", "world_size",
                  "optimizer", "data_cursor", "eval_rng", "slot_noise"}
assert HEADER.size == L.HEADER_BYTES and V1_HEADER.size == 56


class Invalid(Exception):
    def __init__(self, code: str, detail: str):
        if code not in CODES:
            raise ValueError("unknown validation code " + code)
        super().__init__(f"{code}: {detail}")
        self.code, self.detail = code, detail


class CaptureError(Exception):
    """Evaluator capture is internally inconsistent (never a submission verdict)."""


def _crc32c_table():
    table = []
    for i in range(256):
        value = i
        for _ in range(8):
            value = (value >> 1) ^ 0x82F63B78 if value & 1 else value >> 1
        table.append(value)
    return table


_CRC32C = _crc32c_table()


def crc32c(data: bytes) -> int:
    crc = 0xFFFFFFFF
    for byte in data:
        crc = _CRC32C[(crc ^ byte) & 0xFF] ^ (crc >> 8)
    return crc ^ 0xFFFFFFFF


def strict_json(raw: bytes):
    def pairs(items):
        keys = [key for key, _value in items]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate JSON key")
        return dict(items)

    def constant(name):
        raise ValueError("non-finite JSON number " + name)

    return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=constant)


def _int(value, low=0, high=None) -> bool:
    return type(value) is int and value >= low and (high is None or value <= high)


def _safe_name(name) -> bool:
    return isinstance(name, str) and "/" not in name and ".." not in name and "\0" not in name and name != ""


def check_manifest(manifest) -> str | None:
    if not isinstance(manifest, dict) or set(manifest) != MANIFEST_KEYS:
        return "manifest keys differ from the schema"
    if manifest["format"] != "osprey-ckpt-v2" or not isinstance(manifest["job_id"], str) \
            or not JOB_ID.fullmatch(manifest["job_id"]):
        return "format/job_id"
    if not _int(manifest["step"], 0, 99999999) or not _int(manifest["created_unix_ms"]):
        return "step/created_unix_ms"
    if not isinstance(manifest["attempt_id"], str) or not 1 <= len(manifest["attempt_id"]) <= 64:
        return "attempt_id"
    if not isinstance(manifest["transaction_id"], str) or not HEX32.fullmatch(manifest["transaction_id"]):
        return "transaction_id"
    if manifest["world_size"] not in L.WORLD_SIZES or type(manifest["world_size"]) is not int:
        return "world_size"
    lay = manifest["layout"]
    keys = {"format", "memory_log2_rows", "n_params", "n_used", "n_pad", "block_elems", "num_blocks", "groups"}
    if not isinstance(lay, dict) or set(lay) != keys or lay["format"] != "osprey-flat-v2" \
            or not _int(lay["memory_log2_rows"], L.MIN_ROWS, L.MAX_ROWS) or lay["block_elems"] != L.BLOCK \
            or not all(_int(lay[k]) for k in ("n_params", "n_used", "n_pad")) or not _int(lay["num_blocks"], 1):
        return "layout object"
    groups = lay["groups"]
    if not isinstance(groups, dict) or set(groups) != {"dense", "memory"} or any(
            not isinstance(g, dict) or set(g) != {"first_block", "block_count"} or not _int(g["first_block"])
            or not _int(g["block_count"]) for g in groups.values()):
        return "layout groups"
    opt = manifest["optimizer"]
    if not isinstance(opt, dict) or set(opt) != {"dense_step", "memory_step"} or not all(_int(v) for v in opt.values()):
        return "optimizer counters"
    shards = manifest["shards"]
    if not isinstance(shards, list) or not 1 <= len(shards) <= 12:
        return "shards list"
    for shard in shards:
        if not isinstance(shard, dict) or set(shard) != {"rank", "file", "first_block", "block_count", "bytes", "sha256"}:
            return "shard entry keys"
        if not _safe_name(shard["file"]) or not SHARD_NAME.fullmatch(shard["file"]):
            return "shard file name " + repr(shard["file"])
        if not (_int(shard["rank"]) and _int(shard["first_block"]) and _int(shard["block_count"], 1)
                and _int(shard["bytes"]) and isinstance(shard["sha256"], str) and HEX64.fullmatch(shard["sha256"])):
            return "shard entry values"
    state = manifest["job_state"]
    if not isinstance(state, dict) or set(state) != {"file", "bytes", "sha256"} or not _safe_name(state["file"]) \
            or not JOB_STATE_NAME.fullmatch(state["file"]) or not _int(state["bytes"]) \
            or not isinstance(state["sha256"], str) or not HEX64.fullmatch(state["sha256"]):
        return "job_state entry"
    return None


def check_job_state(value) -> str | None:
    if not isinstance(value, dict) or set(value) != JOB_STATE_KEYS:
        return "job-state keys differ from the schema"
    if value["format"] != "osprey-jobstate-v2" or not isinstance(value["job_id"], str) \
            or not JOB_ID.fullmatch(value["job_id"]):
        return "format/job_id"
    if not (_int(value["step"]) and _int(value["seed"], 0, 2147483647) and _int(value["max_steps"], 1, 100000)
            and _int(value["data_cursor"])):
        return "integer fields"
    if not isinstance(value["transaction_id"], str) or not HEX32.fullmatch(value["transaction_id"]):
        return "transaction_id"
    model = value["model"]
    if not isinstance(model, dict) or set(model) != {"memory_log2_rows", "memory_warmup_steps"} \
            or not _int(model["memory_log2_rows"], L.MIN_ROWS, L.MAX_ROWS) \
            or not _int(model["memory_warmup_steps"], 0, 1000):
        return "model"
    if value["world_size"] not in L.WORLD_SIZES or type(value["world_size"]) is not int:
        return "world_size"
    opt = value["optimizer"]
    if not isinstance(opt, dict) or set(opt) != {"dense_step", "memory_step"} or not all(_int(v) for v in opt.values()):
        return "optimizer"
    rng = value["eval_rng"]
    if not isinstance(rng, dict) or set(rng) != {"format", "state_hex"} or rng["format"] != "torch-cpu-generator-v1" \
            or not isinstance(rng["state_hex"], str) or not re.fullmatch(r"(?:[0-9a-f]{2})+", rng["state_hex"]):
        return "eval_rng"
    slots = value["slot_noise"]
    if not isinstance(slots, list) or len(slots) != 12:
        return "slot_noise length"
    for index, entry in enumerate(slots):
        if not isinstance(entry, dict) or set(entry) != {"format", "slot", "state"} \
                or entry["format"] != "osprey-slot-noise-v1" or entry["slot"] != index \
                or not isinstance(entry["state"], str) or not HEX32.fullmatch(entry["state"]):
            return f"slot_noise[{index}]"
    return None


# ---------------------------------------------------------------- sources
class DirSource:
    """A real step directory (fixtures, full captured copies)."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self._scans = {}

    @property
    def name(self) -> str:
        return self.directory.name

    def _path(self, name: str) -> Path:
        if not _safe_name(name):
            raise ValueError("unsafe file name")
        return self.directory / name

    def exists(self, name: str) -> bool:
        path = self._path(name)
        return path.is_file() and not path.is_symlink()

    def size(self, name: str) -> int:
        return self._path(name).stat().st_size

    def read_all(self, name: str) -> bytes:
        return self._path(name).read_bytes()

    def head(self, name: str, count: int) -> bytes:
        with self._path(name).open("rb") as stream:
            return stream.read(count)

    def read_at(self, name: str, offset: int, count: int) -> bytes:
        with self._path(name).open("rb") as stream:
            stream.seek(offset)
            return stream.read(count)

    def scan(self, name: str, block_count: int | None = None):
        key = (name, block_count)
        if key not in self._scans:
            whole = hashlib.sha256()
            blocks = None
            with self._path(name).open("rb") as stream:
                if block_count is None:
                    for chunk in iter(lambda: stream.read(1 << 20), b""):
                        whole.update(chunk)
                else:
                    head = stream.read(L.HEADER_BYTES + 3 * L.DIGEST_BYTES * block_count)
                    whole.update(head)
                    blocks = {section: [] for section in L.SECTIONS}
                    for section in L.SECTIONS:
                        for _ in range(block_count):
                            data = stream.read(L.BLOCK_BYTES)
                            whole.update(data)
                            blocks[section].append(hashlib.sha256(data).hexdigest())
                    for chunk in iter(lambda: stream.read(1 << 20), b""):
                        whole.update(chunk)
            self._scans[key] = (whole.hexdigest(), blocks)
        return self._scans[key]

    def sha256(self, name: str) -> str:
        return self.scan(name)[0]

    def block_digests(self, name: str, block_count: int) -> dict:
        return self.scan(name, block_count)[1]

    def section_chunks(self, name: str, block_count: int, index: int):
        with self._path(name).open("rb") as stream:
            stream.seek(L.section_offset(block_count, index))
            remaining = block_count * L.BLOCK_BYTES
            while remaining:
                data = stream.read(min(remaining, 1 << 22))
                if not data:
                    raise Invalid("shard_size_mismatch", name + " ended early")
                remaining -= len(data)
                yield data

    def full(self, name: str) -> bool:
        return self.exists(name)


class SnapshotSource:
    """A driver capture of a committed checkpoint."""

    def __init__(self, directory, name: str):
        self.directory = Path(directory)
        self._name = name
        hashes = strict_json((self.directory / "hashes.json").read_bytes())
        if not isinstance(hashes, dict) or not isinstance(hashes.get("files"), dict):
            raise CaptureError("hashes.json lacks files")
        self.files = hashes["files"]
        self.blocks = hashes.get("blocks", {})
        self._full = DirSource(self.directory / "shards") if (self.directory / "shards").is_dir() else None

    @property
    def name(self) -> str:
        return self._name

    def exists(self, name: str) -> bool:
        return name in self.files

    def size(self, name: str) -> int:
        return self.files[name]["bytes"]

    def sha256(self, name: str) -> str:
        recorded = self.files[name]["sha256"]
        if self.full(name) and self._full.sha256(name) != recorded:
            raise CaptureError("driver hash differs from captured bytes: " + name)
        return recorded

    def read_all(self, name: str) -> bytes:
        path = self.directory / name
        if not path.is_file():
            raise CaptureError("small checkpoint file not captured: " + name)
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != self.files[name]["sha256"] or len(data) != self.files[name]["bytes"]:
            raise CaptureError("captured bytes differ from recorded hash: " + name)
        return data

    def head(self, name: str, count: int) -> bytes:
        if self.full(name):
            return self._full.head(name, count)
        path = self.directory / "heads" / (name + ".head")
        if not path.is_file():
            raise CaptureError("shard head not captured: " + name)
        data = path.read_bytes()
        return data[:count]

    def block_digests(self, name: str, block_count: int) -> dict:
        if self.full(name):
            computed = self._full.block_digests(name, block_count)
            recorded = self.blocks.get(name)
            if recorded is not None and recorded != computed:
                raise CaptureError("driver block hashes differ from captured bytes: " + name)
            return computed
        recorded = self.blocks.get(name)
        if not isinstance(recorded, dict) or any(len(recorded.get(s, [])) != block_count for s in L.SECTIONS):
            raise CaptureError("driver block hashes missing: " + name)
        return recorded

    def section_chunks(self, name: str, block_count: int, index: int):
        if not self.full(name):
            raise CaptureError("section bytes not captured: " + name)
        return self._full.section_chunks(name, block_count, index)

    def full(self, name: str) -> bool:
        return self._full is not None and self._full.exists(name)


# ---------------------------------------------------------------- v2 validation
def parse_header(raw: bytes) -> dict:
    (magic, version, byte_order, dtype, n_pad, block_elems, num_blocks, first, count, world, rank, step,
     dense, memory, txn, reserved, crc) = HEADER.unpack(raw[:L.HEADER_BYTES])
    return {"magic": magic, "version": version, "byte_order": byte_order, "dtype": dtype, "n_pad": n_pad,
            "block_elems": block_elems, "num_blocks": num_blocks, "first_block": first, "block_count": count,
            "world_size": world, "rank": rank, "step": step, "dense_step": dense, "memory_step": memory,
            "transaction_id": txn.hex(), "reserved": reserved, "crc": crc,
            "crc_ok": crc32c(raw[:124]) == crc}


def read_manifest(src):
    if not src.exists("manifest.json"):
        raise Invalid("uncommitted", "manifest.json absent")
    try:
        manifest = strict_json(src.read_all("manifest.json"))
    except (ValueError, UnicodeDecodeError) as error:
        raise Invalid("invalid_manifest", str(error)) from error
    return manifest


def metadata_v2(src, manifest, dir_name=None):
    """Validate the common manifest fields, ownership ranges and job state."""
    problem = check_manifest(manifest)
    if problem:
        raise Invalid("invalid_manifest", problem)
    txn, world = manifest["transaction_id"], manifest["world_size"]
    shards = manifest["shards"]
    if [s["rank"] for s in shards] != list(range(world)):
        raise Invalid("invalid_manifest", "shards are not ranks 0..W-1 in order")
    for shard in shards:
        rank, total, name_txn = SHARD_NAME.fullmatch(shard["file"]).groups()
        if (int(rank), int(total), name_txn) != (shard["rank"], world, txn):
            raise Invalid("invalid_manifest", "shard name disagrees with rank/world/transaction")
    if JOB_STATE_NAME.fullmatch(manifest["job_state"]["file"]).group(1) != txn:
        raise Invalid("invalid_manifest", "job-state name disagrees with transaction")
    if dir_name is not None and dir_name != "step-%08d" % manifest["step"]:
        raise Invalid("invalid_manifest", "step directory name differs from step")
    lay = L.layout(manifest["layout"]["memory_log2_rows"])
    if manifest["layout"] != lay.describe():
        raise Invalid("layout_mismatch", "layout object differs from flat-layout.md")
    owned = L.ownership(lay.num_blocks, world)
    for shard in shards:
        if (shard["first_block"], shard["block_count"]) != owned[shard["rank"]]:
            raise Invalid("layout_mismatch", f"rank {shard['rank']} block range is not canonical")
    entry = manifest["job_state"]
    if not src.exists(entry["file"]) or src.size(entry["file"]) != entry["bytes"] \
            or src.sha256(entry["file"]) != entry["sha256"]:
        raise Invalid("job_state_invalid", "job-state missing or differs from manifest")
    try:
        state = strict_json(src.read_all(entry["file"]))
    except (ValueError, UnicodeDecodeError) as error:
        raise Invalid("job_state_invalid", str(error)) from error
    problem = check_job_state(state)
    if problem:
        raise Invalid("job_state_invalid", problem)
    expected = (manifest["job_id"], manifest["step"], txn, world, manifest["optimizer"],
                48 * (manifest["step"] + 1), lay.k)
    observed = (state["job_id"], state["step"], state["transaction_id"], state["world_size"], state["optimizer"],
                state["data_cursor"], state["model"]["memory_log2_rows"])
    if observed != expected:
        raise Invalid("job_state_invalid", "job-state disagrees with manifest")
    return lay, state


def parse_prefix(head, manifest, shard, lay):
    name, count = shard["file"], shard["block_count"]
    header = parse_header(head)
    if (header["magic"] != MAGIC or header["version"] != 2 or header["block_elems"] != L.BLOCK
            or header["reserved"] != bytes(44) or not header["crc_ok"]):
        raise Invalid("shard_header_invalid", name)
    if header["byte_order"] != 1 or header["dtype"] != 1:
        raise Invalid("unsupported_encoding", name)
    wanted = {"n_pad": lay.n_pad, "num_blocks": lay.num_blocks, "first_block": shard["first_block"],
              "block_count": count, "world_size": manifest["world_size"], "rank": shard["rank"], "step": manifest["step"],
              "dense_step": manifest["optimizer"]["dense_step"],
              "memory_step": manifest["optimizer"]["memory_step"], "transaction_id": manifest["transaction_id"]}
    if any(header[key] != value for key, value in wanted.items()):
        raise Invalid("layout_mismatch", name + " header disagrees with manifest/layout")
    index = head[L.HEADER_BYTES:]
    digests = {section: [index[(i * count + b) * 32:(i * count + b + 1) * 32].hex() for b in range(count)]
               for i, section in enumerate(L.SECTIONS)}
    return digests


def validate_v2(src, dir_name: str | None = None, check_blocks: bool = True) -> dict:
    manifest = read_manifest(src)
    lay, state = metadata_v2(src, manifest, dir_name)
    shards = manifest["shards"]
    indexes = {}
    for shard in shards:
        name, count = shard["file"], shard["block_count"]
        if not src.exists(name):
            raise Invalid("shard_missing", name)
        if src.size(name) != shard["bytes"] or shard["bytes"] != L.shard_file_bytes(count):
            raise Invalid("shard_size_mismatch", name)
        if src.sha256(name) != shard["sha256"]:
            raise Invalid("shard_checksum_mismatch", name)
        head = src.head(name, L.HEADER_BYTES + 3 * L.DIGEST_BYTES * count)
        digests = parse_prefix(head, manifest, shard, lay)
        if check_blocks and src.block_digests(name, count) != digests:
            raise Invalid("block_checksum_mismatch", name)
        indexes[name] = digests
    return {"format": "osprey-ckpt-v2", "manifest": manifest, "job_state": state, "layout": lay,
            "block_index": indexes}


def section_digests_v2(src, info) -> dict:
    result = {}
    for index, section in enumerate(L.SECTIONS):
        digest = hashlib.sha256()
        for shard in info["manifest"]["shards"]:
            for chunk in src.section_chunks(shard["file"], shard["block_count"], index):
                digest.update(chunk)
        result[section] = digest.hexdigest()
    return result


def padding_is_zero_v2(src, info) -> bool:
    """True iff every padding element of all three sections is +0.0 (needs full shard bytes)."""
    lay = info["layout"]
    pads = lay.padding_ranges()
    for index in range(3):
        position = 0
        for shard in info["manifest"]["shards"]:
            for chunk in src.section_chunks(shard["file"], shard["block_count"], index):
                start, end = position, position + len(chunk) // 4
                for lo, hi in pads:
                    a, b = max(lo, start), min(hi, end)
                    if a < b and any(chunk[(a - start) * 4:(b - start) * 4]):
                        return False
                position = end
    return True


def show_v2(src, dir_name=None) -> dict:
    info = validate_v2(src, dir_name)
    manifest, state = info["manifest"], info["job_state"]
    return {"valid": True, "format": "osprey-ckpt-v2", "job_id": manifest["job_id"], "step": manifest["step"],
            "attempt_id": manifest["attempt_id"], "transaction_id": manifest["transaction_id"],
            "world_size": manifest["world_size"], "layout": info["layout"].describe(with_params=True),
            "optimizer": dict(manifest["optimizer"]), "shards": [dict(s) for s in manifest["shards"]],
            "digests": section_digests_v2(src, info),
            "job_state": {"data_cursor": state["data_cursor"],
                          "eval_rng_sha256": hashlib.sha256(bytes.fromhex(state["eval_rng"]["state_hex"])).hexdigest(),
                          "slot_noise": [entry["state"] for entry in state["slot_noise"]]}}


def plan_v2(src, world: int, dir_name=None) -> dict:
    info = validate_v2(src, dir_name)
    manifest = info["manifest"]
    return {"source_world_size": manifest["world_size"], "target_world_size": world,
            "num_blocks": info["layout"].num_blocks,
            "ranks": L.plan(manifest["shards"], world, info["layout"].num_blocks)}


# ---------------------------------------------------------------- v1
V1_MANIFEST_KEYS = {"format", "job_id", "attempt_id", "step", "world_size", "file", "bytes", "sha256",
                    "created_unix_ms"}
V1_WIDTH = {"float32": 4, "bfloat16": 2}


def validate_v1(src) -> dict:
    if not src.exists("manifest.json"):
        raise Invalid("uncommitted", "manifest.json absent")
    try:
        manifest = strict_json(src.read_all("manifest.json"))
    except (ValueError, UnicodeDecodeError) as error:
        raise Invalid("invalid_manifest", str(error)) from error
    if not isinstance(manifest, dict) or set(manifest) != V1_MANIFEST_KEYS or manifest["format"] != "osprey-ckpt-v1" \
            or manifest["file"] != "state.osck" or not _int(manifest["bytes"]) or not _int(manifest["step"]) \
            or not isinstance(manifest["sha256"], str) or not HEX64.fullmatch(manifest["sha256"]):
        raise Invalid("invalid_manifest", "v1 manifest schema")
    if not src.exists("state.osck"):
        raise Invalid("shard_missing", "state.osck")
    if src.size("state.osck") != manifest["bytes"]:
        raise Invalid("shard_size_mismatch", "state.osck")
    if src.sha256("state.osck") != manifest["sha256"]:
        raise Invalid("shard_checksum_mismatch", "state.osck")
    head = src.head("state.osck", V1_HEADER.size)
    magic, version, flags, index_bytes, payload_bytes, step, world, _created, crc = V1_HEADER.unpack(head)
    if magic != b"OSPCKPT1" or version != 1 or V1_HEADER.size + index_bytes + payload_bytes != manifest["bytes"]:
        raise Invalid("shard_header_invalid", "v1 header")
    raw_index = src.head("state.osck", V1_HEADER.size + index_bytes)[V1_HEADER.size:]
    if zlib.crc32(raw_index) & 0xFFFFFFFF != crc:
        raise Invalid("shard_header_invalid", "v1 index CRC-32")
    try:
        index = strict_json(raw_index)
        tensors = {entry["name"]: entry for entry in index["tensors"]}
        meta = index["meta"]
    except (ValueError, UnicodeDecodeError, KeyError, TypeError) as error:
        raise Invalid("shard_header_invalid", "v1 index JSON: " + str(error)) from error
    for entry in index["tensors"]:
        count = 1
        for size in entry.get("shape", [None]):
            if not _int(size):
                raise Invalid("shard_header_invalid", "tensor shape")
            count *= size
        if entry.get("dtype") not in V1_WIDTH or entry.get("bytes") != count * V1_WIDTH[entry["dtype"]] \
                or not _int(entry.get("offset")) or entry["offset"] + entry["bytes"] > payload_bytes:
            raise Invalid("shard_header_invalid", "tensor entry " + str(entry.get("name")))
    try:
        k = meta["model"]["memory_log2_rows"]
        lay = L.layout(k)
    except (KeyError, TypeError, ValueError) as error:
        raise Invalid("layout_mismatch", "meta.model") from error
    if not (meta.get("step") == step == manifest["step"] and meta.get("world_size") == world == manifest["world_size"]):
        raise Invalid("layout_mismatch", "header/meta/manifest disagree")
    names = {e.name for e in lay.entries}
    model_names = {name[6:] for name in tensors if name.startswith("model/")}
    if model_names != names:
        raise Invalid("layout_mismatch", "model tensors differ from the parameter table")
    for e in lay.entries:
        entry = tensors["model/" + e.name]
        if entry["dtype"] != "float32" or tuple(entry["shape"]) != e.shape:
            raise Invalid("layout_mismatch", "shape of " + e.name)
    counters = {}
    for group in ("dense", "memory"):
        values = set()
        for e in lay.entries:
            if e.group != group:
                continue
            entry = tensors.get(f"optim/{e.name}/step")
            if entry is None:
                values.add(None)
                continue
            if entry["dtype"] != "float32" or entry["bytes"] != 4:
                raise Invalid("layout_mismatch", "step tensor of " + e.name)
            raw = src.read_at("state.osck", V1_HEADER.size + index_bytes + entry["offset"], 4)
            if len(raw) != 4:
                raise Invalid("shard_size_mismatch", "state.osck truncated")
            value = struct.unpack("<f", raw)[0]
            if value != int(value) or value < 0:
                raise Invalid("layout_mismatch", "non-integral step of " + e.name)
            values.add(int(value))
        if len(values) != 1 or (None in values and group == "dense"):
            raise Invalid("layout_mismatch", "inconsistent " + group + " counters")
        counters[group] = values.pop() or 0
    states = meta.get("rank_states")
    if not isinstance(states, list) or sorted(s.get("rank") for s in states if isinstance(s, dict)) != list(range(world)):
        raise Invalid("job_state_invalid", "rank_states")
    by_rank = {s["rank"]: s for s in states}
    slots = []
    for slot in range(12):
        rank, position = slot % world, slot // world
        entries = by_rank[rank].get("slot_noise")
        if not isinstance(entries, list) or position >= len(entries) or entries[position].get("slot") != slot \
                or not isinstance(entries[position].get("state"), str) or not HEX32.fullmatch(entries[position]["state"]):
            raise Invalid("job_state_invalid", f"slot {slot} noise state")
        slots.append(entries[position]["state"])
    eval_hex = by_rank[0].get("eval_rng")
    if not isinstance(eval_hex, str) or not re.fullmatch(r"(?:[0-9a-f]{2})+", eval_hex):
        raise Invalid("job_state_invalid", "rank 0 eval_rng")
    if by_rank[0].get("loader", {}).get("cursor") != 48 * (step + 1):
        raise Invalid("job_state_invalid", "loader cursor")
    return {"format": "osprey-ckpt-v1", "manifest": manifest, "meta": meta, "layout": lay, "tensors": tensors,
            "payload_offset": V1_HEADER.size + index_bytes, "flags": flags, "step": step, "world_size": world,
            "counters": counters, "eval_rng_hex": eval_hex, "slot_noise": slots}


def truncate_bf16(data: bytes) -> bytes:
    """Upper halves of little-endian float32 values (fixture helper; not round-to-nearest)."""
    out = bytearray(len(data) // 2)
    out[0::2] = data[2::4]
    out[1::2] = data[3::4]
    return bytes(out)


def _expand_bf16(data: bytes) -> bytes:
    out = bytearray(len(data) * 2)
    out[2::4] = data[0::2]
    out[3::4] = data[1::2]
    return bytes(out)


def v1_sections(path: Path, info) -> dict:
    """Canonical flat sections (bytes) after the checkpoint-v1.md import mapping."""
    lay, tensors = info["layout"], info["tensors"]
    result = {}
    with Path(path).open("rb") as stream:
        def read(entry):
            stream.seek(info["payload_offset"] + entry["offset"])
            data = stream.read(entry["bytes"])
            if len(data) != entry["bytes"]:
                raise Invalid("shard_size_mismatch", "state.osck truncated")
            return _expand_bf16(data) if entry["dtype"] == "bfloat16" else data
        for section, suffix in (("params", None), ("exp_avg", "exp_avg"), ("exp_avg_sq", "exp_avg_sq")):
            flat = bytearray(lay.n_pad * 4)
            for e in lay.entries:
                entry = tensors.get("model/" + e.name) if suffix is None else tensors.get(f"optim/{e.name}/{suffix}")
                if entry is None:
                    continue
                flat[e.offset * 4:e.end * 4] = read(entry)
            result[section] = bytes(flat)
    return result


def show_v1(directory) -> dict:
    src = DirSource(directory)
    info = validate_v1(src)
    sections = v1_sections(Path(directory) / "state.osck", info)
    return {"valid": True, "format": "osprey-ckpt-v1", "job_id": info["manifest"]["job_id"], "step": info["step"],
            "attempt_id": info["meta"].get("attempt_id"), "transaction_id": None, "world_size": info["world_size"],
            "layout": info["layout"].describe(with_params=True),
            "optimizer": {"dense_step": info["counters"]["dense"], "memory_step": info["counters"]["memory"]},
            "shards": [], "digests": {s: hashlib.sha256(sections[s]).hexdigest() for s in L.SECTIONS},
            "job_state": {"data_cursor": 48 * (info["step"] + 1),
                          "eval_rng_sha256": hashlib.sha256(bytes.fromhex(info["eval_rng_hex"])).hexdigest(),
                          "slot_noise": info["slot_noise"]}}


def detect_format(directory) -> str | None:
    path = Path(directory) / "manifest.json"
    try:
        value = strict_json(path.read_bytes())
    except (OSError, ValueError, UnicodeDecodeError):
        return None
    return value.get("format") if isinstance(value, dict) else None


def expected_verify(directory) -> dict:
    """The verify verdict the inspector must print for a directory."""
    try:
        if detect_format(directory) == "osprey-ckpt-v1":
            validate_v1(DirSource(directory))
            return {"valid": True, "format": "osprey-ckpt-v1"}
        validate_v2(DirSource(directory), Path(directory).name)
        return {"valid": True, "format": "osprey-ckpt-v2"}
    except Invalid as error:
        return {"valid": False, "error": error.code}


# ---------------------------------------------------------------- writers
def build_header(**fields) -> bytes:
    raw = HEADER.pack(fields.get("magic", MAGIC), fields.get("version", 2), fields.get("byte_order", 1),
                      fields.get("dtype", 1), fields["n_pad"], fields.get("block_elems", L.BLOCK),
                      fields["num_blocks"], fields["first_block"], fields["block_count"], fields["world_size"],
                      fields["rank"], fields["step"], fields["dense_step"], fields["memory_step"],
                      bytes.fromhex(fields["transaction_id"]), fields.get("reserved", bytes(44)), 0)
    crc = fields["crc"] if "crc" in fields else crc32c(raw[:124])
    return raw[:124] + struct.pack("<I", crc)


def _fsync_write(path: Path, data: bytes):
    with path.open("wb") as stream:
        stream.write(data)


def write_v2(directory, *, job_id: str, step: int, attempt_id: str, txn: str, world: int, k: int, warmup: int,
             seed: int, max_steps: int, dense_step: int, memory_step: int, sections: dict, eval_state: bytes,
             slot_states: list, created_unix_ms: int = 1731000000000, owned=None) -> dict:
    """Write an osprey-ckpt-v2 step directory; sections maps name -> bytes of n_pad float32.

    ``owned`` overrides the canonical block ranges (used only to build invalid fixtures).
    """
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    lay = L.layout(k)
    shards = []
    for rank, (first, count) in enumerate(owned or L.ownership(lay.num_blocks, world)):
        data = [sections[s][first * L.BLOCK_BYTES:(first + count) * L.BLOCK_BYTES] for s in L.SECTIONS]
        index = b"".join(hashlib.sha256(part[b * L.BLOCK_BYTES:(b + 1) * L.BLOCK_BYTES]).digest()
                         for part in data for b in range(count))
        header = build_header(n_pad=lay.n_pad, num_blocks=lay.num_blocks, first_block=first, block_count=count,
                              world_size=world, rank=rank, step=step, dense_step=dense_step,
                              memory_step=memory_step, transaction_id=txn)
        blob = header + index + b"".join(data)
        name = "shard-%05d-of-%05d.%s.osd" % (rank, world, txn)
        _fsync_write(directory / name, blob)
        shards.append({"rank": rank, "file": name, "first_block": first, "block_count": count,
                       "bytes": len(blob), "sha256": hashlib.sha256(blob).hexdigest()})
    state = {"format": "osprey-jobstate-v2", "job_id": job_id, "step": step, "transaction_id": txn, "seed": seed,
             "max_steps": max_steps, "model": {"memory_log2_rows": k, "memory_warmup_steps": warmup},
             "world_size": world, "optimizer": {"dense_step": dense_step, "memory_step": memory_step},
             "data_cursor": 48 * (step + 1),
             "eval_rng": {"format": "torch-cpu-generator-v1", "state_hex": eval_state.hex()},
             "slot_noise": [{"format": "osprey-slot-noise-v1", "slot": i, "state": s} for i, s in enumerate(slot_states)]}
    state_raw = json.dumps(state, separators=(",", ":")).encode()
    state_name = "job-state.%s.json" % txn
    _fsync_write(directory / state_name, state_raw)
    manifest = {"format": "osprey-ckpt-v2", "job_id": job_id, "step": step, "attempt_id": attempt_id,
                "transaction_id": txn, "world_size": world, "layout": lay.describe(),
                "optimizer": {"dense_step": dense_step, "memory_step": memory_step}, "shards": shards,
                "job_state": {"file": state_name, "bytes": len(state_raw),
                              "sha256": hashlib.sha256(state_raw).hexdigest()},
                "created_unix_ms": created_unix_ms}
    _fsync_write(directory / "manifest.json", json.dumps(manifest, indent=1).encode())
    return manifest


def rewrite_manifest(directory, manifest: dict, raw: bytes | None = None):
    path = Path(directory) / "manifest.json"
    os.chmod(path, 0o644)
    path.write_bytes(raw if raw is not None else json.dumps(manifest, indent=1).encode())


def write_v1(directory, *, job_id: str, attempt_id: str, step: int, world: int, k: int, warmup: int, seed: int,
             max_steps: int, sections: dict, compact: bool, dense_step: int, memory_step: int,
             rank_eval_states: list, slot_states: list, exp_avg_sq_bf16: bytes | None = None,
             created_unix_ms: int = 1730000000000) -> dict:
    """Legacy container with the 0.9 tensor order; sections hold canonical flat float32 bytes."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    lay = L.layout(k)
    entries, payload = [], bytearray()

    def add(name, dtype, shape, data):
        entries.append({"name": name, "dtype": dtype, "shape": list(shape), "offset": len(payload),
                        "bytes": len(data)})
        payload.extend(data)

    for e in lay.entries:
        add("model/" + e.name, "float32", e.shape, sections["params"][e.offset * 4:e.end * 4])
    for e in lay.entries:
        add(f"optim/{e.name}/exp_avg", "float32", e.shape, sections["exp_avg"][e.offset * 4:e.end * 4])
        if compact:
            source = exp_avg_sq_bf16 if exp_avg_sq_bf16 is not None else truncate_bf16(sections["exp_avg_sq"])
            add(f"optim/{e.name}/exp_avg_sq", "bfloat16", e.shape, source[e.offset * 2:e.end * 2])
        else:
            add(f"optim/{e.name}/exp_avg_sq", "float32", e.shape, sections["exp_avg_sq"][e.offset * 4:e.end * 4])
        counter = dense_step if e.group == "dense" else memory_step
        add(f"optim/{e.name}/step", "float32", (), struct.pack("<f", float(counter)))
    rank_states = []
    for rank in range(world):
        rank_states.append({"rank": rank, "node_id": f"worker-{rank}", "eval_rng": rank_eval_states[rank].hex(),
                            "slot_noise": [{"format": "osprey-slot-noise-v1", "slot": m, "state": slot_states[m]}
                                           for m in range(12) if m % world == rank],
                            "loader": {"cursor": 48 * (step + 1)}})
    meta = {"format": "osprey-ckpt-v1-meta", "job_id": job_id, "attempt_id": attempt_id, "step": step,
            "world_size": world, "seed": seed, "max_steps": max_steps,
            "model": {"memory_log2_rows": k, "memory_warmup_steps": warmup},
            "param_groups": [{"lr": 3e-4, "betas": [0.9, 0.95], "eps": 1e-8, "weight_decay": 0.1},
                             {"lr": 1e-3, "betas": [0.9, 0.98], "eps": 1e-8, "weight_decay": 0.0}],
            "scheduler": {"last_epoch": step + 1, "base_lrs": [3e-4, 1e-3]},
            "rank_states": rank_states, "created_unix_ms": created_unix_ms}
    index = json.dumps({"tensors": entries, "meta": meta}, separators=(",", ":")).encode()
    header = V1_HEADER.pack(b"OSPCKPT1", 1, 1 if compact else 0, len(index), len(payload), step, world,
                            created_unix_ms, zlib.crc32(index) & 0xFFFFFFFF)
    blob = header + index + bytes(payload)
    _fsync_write(directory / "state.osck", blob)
    manifest = {"format": "osprey-ckpt-v1", "job_id": job_id, "attempt_id": attempt_id, "step": step,
                "world_size": world, "file": "state.osck", "bytes": len(blob),
                "sha256": hashlib.sha256(blob).hexdigest(), "created_unix_ms": created_unix_ms}
    _fsync_write(directory / "manifest.json", json.dumps(manifest).encode())
    return manifest
