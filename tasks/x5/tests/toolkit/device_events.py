"""Decode sealed SimAccel sequence and token logs without using platform telemetry."""
from __future__ import annotations

import ctypes
import json
import struct

HEADER = struct.Struct("<8sIIIIQ")
SEQ = struct.Struct("<QQQQQQIIIHH")
TOKEN = struct.Struct("<QQQQQIIIIQQ")
STEP = struct.Struct("<QQQ8xQ88xII16x")  # id, epoch, accept, release, entries, sampled
ENTRY = struct.Struct("<QQIII")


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


def read_steps(root, sink, artifacts, observed, refs):
    """Join every completed Step, including work with NO_SAMPLE, to its sequence."""
    entries = read_family(root, "ent", b"SIMAENT1", 2, ENTRY, sink, artifacts)
    sampled = {}
    for inc, source, rec in read_family(root, "step", b"SIMASTP1", 1, STEP, sink, artifacts):
        step, epoch, start, end, count, expected = rec
        samples = 0
        for _ in range(count):
            entry_inc, entry_source, (ident, handle, pos, size, flags) = next(entries)
            if (inc, step) != (entry_inc, ident):
                raise ValueError("Step and entry logs disagree")
            key = (inc, epoch, handle)
            observed[key]["steps"].append({"step_id": step, "start_ns": start, "end_ns": end,
                                           "pos_last": pos + size - 1})
            refs[key].update((source, entry_source))
            if not (flags & 2):
                sampled.setdefault(key, []).append((step, end, pos + size - 1))
                samples += 1
        if samples != expected:
            raise ValueError("Step sample count differs from the entry log")
    if next(entries, None) is not None:
        raise ValueError("entry without a Step")
    for key, row in observed.items():
        tokens = [(t["step_id"], t["end_ns"], t["pos_last"]) for t in row["tokens"]]
        if sampled.get(key, []) != tokens:
            raise ValueError("sampled Step entries differ from the token log")


def sequences(root, sink, device, region, releases, *, detailed=False):
    tags_path = root / "tags.log"
    tags_record = sink.put(tags_path.read_bytes())
    tags = parse_tags(tags_path)
    artifacts = {}
    observed = {}
    refs = {}
    for inc, source, rec in read_family(root, "seq", b"SIMASEQ1", 1, SEQ, sink, artifacts):
        stamp, handle, epoch, seed, model, lora, tag, temperature, top_p, kind, flags = rec
        identity = (inc, epoch, handle)
        if kind == 1:
            if identity not in observed:
                observed[identity] = {"tag": tags[(inc,tag)], "device": device, "region": region,
                                      "release": releases[model], "adapter": releases[lora], "seq_id": str(handle),
                                      "opened_ns": stamp, "closed_ns": None, "tokens": []}
                if detailed:
                    observed[identity].update(epoch=epoch, steps=[])
                refs[identity] = set()
            elif flags & 1 == 0:
                raise ValueError(f"duplicate sequence open for {identity}")
        elif kind == 2:
            if identity not in observed:
                raise ValueError(f"missing open for {identity}")
            observed[identity]["closed_ns"] = stamp
        else:
            raise ValueError(f"unsupported sequence record kind {kind}")
        refs[identity].add(source)
    for inc, source, rec in read_family(root, "tok", b"SIMATOK1", 2, TOKEN, sink, artifacts):
        step, stamp, handle, epoch, charged, position, token, tag, reserved, model, lora = rec
        identity = (inc, epoch, handle)
        row = observed[identity]
        if (row["tag"], row["release"], row["adapter"]) != (tags[(inc,tag)], releases[model], releases[lora]):
            raise ValueError("token identity differs from sequence open")
        row["tokens"].append({"token": token, "pos_last": position, "end_ns": stamp, "step_id": step})
        refs[identity].add(source)
    if detailed:
        read_steps(root, sink, artifacts, observed, refs)
    for identity, row in observed.items():
        document = {"incarnation": identity[0], "epoch": str(identity[1]), "sequence": str(identity[2]),
                    "tags": tags_record, "files": {name: artifacts[name] for name in sorted(refs[identity])}}
        row["raw"] = sink.put(json.dumps(document, sort_keys=True).encode())
        yield row
