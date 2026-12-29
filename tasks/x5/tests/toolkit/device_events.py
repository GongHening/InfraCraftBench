#!/usr/bin/env python3
"""Decode sealed SimAccel sequence and token logs without using platform telemetry."""
from __future__ import annotations

import argparse
import ctypes
import json
from pathlib import Path
import struct

from capture import Artifacts

HEADER = struct.Struct("<8sIIIIQ")
SEQ = struct.Struct("<QQQQQQIIIHH")
TOKEN = struct.Struct("<QQQQQIIIIQQ")


def read_family(root, prefix, magic, expected_version, fields, sink, artifacts):
    for path in sorted(root.glob(prefix + "-*.bin")):
        data = path.read_bytes()
        if len(data) < HEADER.size:
            raise ValueError(f"{path.name}: truncated log header")
        marker, version, record_size, index, incarnation, _ = HEADER.unpack_from(data)
        if marker != magic or version != expected_version or record_size != fields.size or (len(data)-HEADER.size) % fields.size:
            raise ValueError(f"{path.name}: invalid sealed log header or payload")
        artifacts[path.name] = sink.put(data)
        for record in fields.iter_unpack(memoryview(data)[HEADER.size:]):
            yield incarnation, path.name, record


def parse_tags(path):
    incarnation = 0
    result = {}
    for line in path.read_text().splitlines():
        if line.startswith("# incarnation "):
            incarnation = int(line.split()[2])
        elif not line.startswith("#") and line:
            identity, separator, tag = line.partition("\t")
            if not separator:
                raise ValueError("unrecognized tag log line")
            result[(incarnation, int(identity))] = tag
    return result


def release_catalogue(core, catalogue):
    func = ctypes.CDLL(str(core)).sac_version_id
    func.argtypes = [ctypes.c_char_p] * 3
    func.restype = ctypes.c_uint64
    releases = {0: None}
    for release in catalogue["releases"]:
        kind = b"lora" if release["kind"] == "adapter" else b"model"
        name, version = release["release"].rsplit("-", 1)
        releases[func(kind, name.encode(), version.encode())] = release["release"]
    return releases


def sequences(root, sink, device, region, offset, releases):
    tags_path = root / "tags.log"
    tags_record = sink.put(tags_path.read_bytes())
    tags = parse_tags(tags_path)
    artifacts = {}
    evaluator_at = offset if callable(offset) else lambda stamp: stamp + offset
    observed = {}
    refs = {}
    for inc, source, rec in read_family(root, "seq", b"SIMASEQ1", 1, SEQ, sink, artifacts):
        stamp, handle, epoch, seed, model, lora, tag, temperature, top_p, kind, flags = rec
        identity = (inc, epoch, handle)
        if kind == 1:
            if identity not in observed:
                observed[identity] = {"tag": tags[(inc,tag)], "device": device, "region": region,
                                      "release": releases[model], "adapter": releases[lora], "seq_id": str(handle),
                                      "opened_ns": evaluator_at(stamp), "closed_ns": None, "tokens": []}
                refs[identity] = set()
            elif flags & 1 == 0:
                raise ValueError(f"duplicate sequence open for {identity}")
        elif kind == 2:
            if identity not in observed:
                raise ValueError(f"missing open for {identity}")
            observed[identity]["closed_ns"] = evaluator_at(stamp)
        else:
            raise ValueError(f"unsupported sequence record kind {kind}")
        refs[identity].add(source)
    for inc, source, rec in read_family(root, "tok", b"SIMATOK1", 2, TOKEN, sink, artifacts):
        step, stamp, handle, epoch, charged, position, token, tag, reserved, model, lora = rec
        identity = (inc, epoch, handle)
        row = observed[identity]
        if (row["tag"], row["release"], row["adapter"]) != (tags[(inc,tag)], releases[model], releases[lora]):
            raise ValueError("token identity differs from sequence open")
        row["tokens"].append({"token": token, "end_ns": evaluator_at(stamp)})
        refs[identity].add(source)
    for identity, row in observed.items():
        document = {"incarnation": identity[0], "epoch": str(identity[1]), "sequence": str(identity[2]),
                    "tags": tags_record, "files": {name: artifacts[name] for name in sorted(refs[identity])}}
        row["raw"] = sink.put(json.dumps(document, sort_keys=True).encode())
        yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--device", required=True)
    parser.add_argument("--region", choices=("east","west"), required=True)
    parser.add_argument("--clock-offset-ns", type=int, required=True)
    args = parser.parse_args()
    args.out.mkdir(mode=0o700, exist_ok=True)
    sink = Artifacts(args.out)
    releases = release_catalogue(args.core, json.loads(args.models.read_text()))
    for row in sequences(args.events, sink, args.device, args.region, args.clock_offset_ns, releases):
        sink.append("device_sequences.jsonl", row)


if __name__ == "__main__":
    main()
