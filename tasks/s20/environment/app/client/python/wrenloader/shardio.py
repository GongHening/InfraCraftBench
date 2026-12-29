# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""wren-shard-v1 reader used by the Python fallback path."""
from __future__ import annotations

from pathlib import Path
import struct
import zlib


class ShardError(ValueError):
    pass


def read_records(path: str | Path) -> list[bytes]:
    data = Path(path).read_bytes()
    if len(data) < 16 or data[:4] != b"WRS1":
        raise ShardError(f"{path}: not a wren-shard-v1 file")
    version, count = struct.unpack_from("<IQ", data, 4)
    if version != 1:
        raise ShardError(f"{path}: unsupported version {version}")
    offset, records = 16, []
    for index in range(count):
        if offset + 8 > len(data):
            raise ShardError(f"{path}: record {index} header truncated")
        length, crc = struct.unpack_from("<II", data, offset)
        offset += 8
        payload = data[offset:offset + length]
        if len(payload) != length:
            raise ShardError(f"{path}: record {index} truncated")
        if zlib.crc32(payload) & 0xFFFFFFFF != crc:
            raise ShardError(f"{path}: record {index} CRC mismatch")
        records.append(payload)
        offset += length
    if offset != len(data):
        raise ShardError(f"{path}: trailing bytes")
    return records


def write_records(path: str | Path, records: list[bytes]) -> None:
    """Test and tooling helper; production shards are produced by the exporter."""
    parts = [b"WRS1", struct.pack("<IQ", 1, len(records))]
    for record in records:
        parts.append(struct.pack("<II", len(record), zlib.crc32(record) & 0xFFFFFFFF))
        parts.append(record)
    Path(path).write_bytes(b"".join(parts))
