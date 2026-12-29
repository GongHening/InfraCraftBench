"""Evaluator decoding of WSB2 sample frames and probe outputs."""
from __future__ import annotations

import json
import struct
import zlib
from urllib.parse import parse_qs

from common import Failure, Missing, require, strict_json

RECORD = 8 + 2 + 129 * 2 + 4


class TrailerCRCError(Failure):
    """All records and WEND validated, but the final checksum did not."""


def parse_wsb2(body: bytes, sids: list[int]) -> list[bytes]:
    """Validate a complete 200 body for the requested sids; return the 258-byte token rows."""
    require(len(body) >= 16 and body[:4] == b"WSB2", "response is not a WSB2 frame")
    (count,) = struct.unpack_from("<I", body, 4)
    require(count == len(sids), f"frame holds {count} records for {len(sids)} requested sids")
    require(len(body) == 8 + count * RECORD + 8, f"frame length {len(body)} inconsistent with {count} records")
    rows, offset = [], 8
    for index, expected in enumerate(sids):
        sid, n = struct.unpack_from("<QH", body, offset)
        require(n == 129, f"record {index} declares {n} tokens")
        require(sid == expected, f"record {index} carries sid {sid}, requested {expected}")
        (crc,) = struct.unpack_from("<I", body, offset + 10 + 258)
        require(zlib.crc32(body[offset:offset + 10 + 258]) & 0xFFFFFFFF == crc, f"record {index} CRC mismatch")
        rows.append(body[offset + 10:offset + 10 + 258])
        offset += RECORD
    require(body[offset:offset + 4] == b"WEND", "missing WEND trailer")
    (trailer,) = struct.unpack_from("<I", body, offset + 4)
    if zlib.crc32(body[:offset + 4]) & 0xFFFFFFFF != trailer:
        raise TrailerCRCError("trailer CRC mismatch")
    return rows


def query_sids(path: str) -> list[int]:
    # Standard URL encoders escape the comma as %2C. Read the same decoded
    # ordered list as the worker, including repeated IDs.
    values = parse_qs(path.partition("?")[2], keep_blank_values=True).get("sids", [])
    if len(values) != 1:
        raise Missing("probe path must have one sids parameter")
    parts = values[0].split(",")
    if not 1 <= len(parts) <= 64 or any(not (v.isascii() and v.isdecimal()) for v in parts):
        raise Missing("probe path has invalid sids")
    return [int(v) for v in parts]


def body_bytes(ctx, record: dict) -> bytes:
    path = record.get("body_file")
    return b"" if path is None else ctx.need_bundle().bytes(path)


def body_json(ctx, record: dict):
    try:
        return strict_json(body_bytes(ctx, record).decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as error:
        raise Failure(f"probe {record['id']}: response body is not JSON: {error}") from error


def output_lines(ctx, record: dict, stream: str = "stdout_file") -> list[dict]:
    text = ctx.need_bundle().text(record[stream]) if record.get(stream) else ""
    rows = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except ValueError:
            continue  # probes print JSON; other output (warnings) is ignored
    return rows
