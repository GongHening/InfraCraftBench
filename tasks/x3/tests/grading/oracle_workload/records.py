# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Immutable canonical experience records (pure Python).

A group record is canonical JSON (sorted keys, no whitespace, ASCII). The
platform stores and forwards the exact bytes; it never re-encodes them. The
trainer re-derives the canonical form and refuses anything else.
"""
from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import struct

GROUP_FORMAT = "rlpost-group-v1"
PROBE_FORMAT = "rlpost-probe-v1"
GROUP_SIZE = 8
VOCAB = 4096
EOS = 0
MAX_NEW_TOKENS = 32
INT64_MAX = (1 << 63) - 1
UINT32_MAX = (1 << 32) - 1
JOB_ID = re.compile(r"^[a-z][a-z0-9-]{2,62}$")
REQUEST_ID = re.compile(r"^[A-Za-z0-9_-]{1,96}$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HEX8 = re.compile(r"^[0-9a-f]{8}$")
SAMPLE_KEYS = {"sample_index", "sample_key", "completion_tokens_b64", "logprobs_f32_b64",
               "finish_reason", "reward_f32_hex", "reward_key"}
GROUP_KEYS = {"format", "job_id", "position", "prompt_id", "version", "param_sha256", "samples"}


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key: " + key)
        result[key] = value
    return result


def _int(value, low, high, name):
    if type(value) is not int or not low <= value <= high:
        raise ValueError("invalid " + name)
    return value


def encode_tokens(tokens) -> str:
    values = [_int(t, 0, VOCAB - 1, "token") for t in tokens]
    return base64.b64encode(struct.pack("<%dH" % len(values), *values)).decode("ascii")


def decode_tokens(text: str) -> list[int]:
    raw = base64.b64decode(text.encode("ascii"), validate=True)
    if len(raw) % 2 or base64.b64encode(raw).decode("ascii") != text:
        raise ValueError("noncanonical token encoding")
    values = list(struct.unpack("<%dH" % (len(raw) // 2), raw))
    if any(v >= VOCAB for v in values):
        raise ValueError("token outside vocabulary")
    return values


def encode_f32(values) -> str:
    return base64.b64encode(struct.pack("<%df" % len(values), *values)).decode("ascii")


def decode_f32(text: str) -> list[float]:
    raw = base64.b64decode(text.encode("ascii"), validate=True)
    if len(raw) % 4 or base64.b64encode(raw).decode("ascii") != text:
        raise ValueError("noncanonical float32 encoding")
    values = list(struct.unpack("<%df" % (len(raw) // 4), raw))
    if any(not math.isfinite(v) for v in values):
        raise ValueError("non-finite float32")
    return values


def f32_hex(value: float) -> str:
    return struct.pack("<f", value).hex()


def f32_from_hex(text: str) -> float:
    if not isinstance(text, str) or not HEX8.match(text):
        raise ValueError("float32 must be 8 lowercase hex digits (little-endian bytes)")
    value = struct.unpack("<f", bytes.fromhex(text))[0]
    if not math.isfinite(value):
        raise ValueError("non-finite float32")
    return value


def reward_key(job_id: str, position: int, version: int, sample_index: int) -> str:
    return "%s:%d:%d:%d" % (job_id, position, version, sample_index)


def sample_entry(sample_index: int, sample_key: int, completion, reward_hex: str, key: str) -> dict:
    return {"sample_index": sample_index, "sample_key": sample_key,
            "completion_tokens_b64": encode_tokens(completion.tokens),
            "logprobs_f32_b64": encode_f32(completion.logprobs),
            "finish_reason": completion.finish_reason, "reward_f32_hex": reward_hex, "reward_key": key}


def validate_group(record: dict) -> None:
    if not isinstance(record, dict) or set(record) != GROUP_KEYS or record["format"] != GROUP_FORMAT:
        raise ValueError("group record fields differ from rlpost-group-v1")
    if not isinstance(record["job_id"], str) or not JOB_ID.match(record["job_id"]):
        raise ValueError("invalid job_id")
    _int(record["position"], 0, INT64_MAX, "position")
    _int(record["prompt_id"], 0, UINT32_MAX, "prompt_id")
    _int(record["version"], 0, INT64_MAX, "version")
    if not isinstance(record["param_sha256"], str) or not HEX64.match(record["param_sha256"]):
        raise ValueError("invalid param_sha256")
    samples = record["samples"]
    if not isinstance(samples, list) or len(samples) != GROUP_SIZE:
        raise ValueError("a group has exactly 8 samples")
    for index, sample in enumerate(samples):
        if not isinstance(sample, dict) or set(sample) != SAMPLE_KEYS or sample["sample_index"] != index:
            raise ValueError("sample fields or order differ")
        _int(sample["sample_key"], 0, INT64_MAX, "sample_key")
        tokens = decode_tokens(sample["completion_tokens_b64"])
        logprobs = decode_f32(sample["logprobs_f32_b64"])
        if not 1 <= len(tokens) <= MAX_NEW_TOKENS or len(logprobs) != len(tokens):
            raise ValueError("completion length mismatch")
        if any(v > 0.0 for v in logprobs) or EOS in tokens[:-1]:
            raise ValueError("invalid completion")
        expected = "eos" if tokens[-1] == EOS else "length"
        if sample["finish_reason"] != expected or (expected == "length" and len(tokens) != MAX_NEW_TOKENS):
            raise ValueError("finish_reason inconsistent with tokens")
        if abs(f32_from_hex(sample["reward_f32_hex"])) > 1.0:
            raise ValueError("reward outside [-1, 1]")
        if sample["reward_key"] != reward_key(record["job_id"], record["position"], record["version"], index):
            raise ValueError("reward_key differs from <job_id>:<position>:<version>:<sample_index>")


def group_record(job_id: str, position: int, prompt_id: int, version: int, param_sha256: str, samples: list) -> bytes:
    record = {"format": GROUP_FORMAT, "job_id": job_id, "position": position, "prompt_id": prompt_id,
              "version": version, "param_sha256": param_sha256, "samples": samples}
    validate_group(record)
    return canonical(record)


def parse_group(data: bytes) -> dict:
    if not isinstance(data, (bytes, bytearray)) or len(data) > 1 << 20:
        raise ValueError("group record must be bytes of at most 1 MiB")
    record = json.loads(bytes(data).decode("ascii"), object_pairs_hook=_unique)
    validate_group(record)
    if canonical(record) != bytes(data):
        raise ValueError("group record bytes are not canonical")
    return record


def record_sha256(data: bytes) -> str:
    return hashlib.sha256(bytes(data)).hexdigest()


def probe_response(job_id, request_id, prompt_id, version, sample_index, sample_key, param_sha256, completion) -> bytes:
    if not JOB_ID.match(job_id) or not REQUEST_ID.match(request_id):
        raise ValueError("invalid probe identity")
    body = {"format": PROBE_FORMAT, "job_id": job_id, "request_id": request_id,
            "prompt_id": _int(prompt_id, 0, UINT32_MAX, "prompt_id"),
            "version": _int(version, 0, INT64_MAX, "version"),
            "sample_index": _int(sample_index, 0, UINT32_MAX, "sample_index"),
            "sample_key": _int(sample_key, 0, INT64_MAX, "sample_key"), "param_sha256": param_sha256,
            "completion_tokens": list(completion.tokens),
            "logprobs_f32_hex": "".join(f32_hex(v) for v in completion.logprobs),
            "finish_reason": completion.finish_reason}
    return canonical(body)
