"""Decode evaluator-owned SimAccel 0.3 device logs without using service telemetry."""
from __future__ import annotations

import contextlib
import json
from pathlib import Path
import struct
import shutil

from cbtools.runtime import InfraError


LAYOUTS = {
    "LOG_TOKENS": (b"SIMATOK1", 2, struct.Struct("<QQQQQIIIIQQ")),
    "LOG_STEPS": (b"SIMASTP1", 1, struct.Struct("<QQQQQQQqqQQQQQQQIIIIQ")),
    "LOG_ENTRIES": (b"SIMAENT1", 2, struct.Struct("<QQIII")),
    "LOG_SEQUENCES": (b"SIMASEQ1", 1, struct.Struct("<QQQQQQIIIHH")),
}
HEADER = struct.Struct("<8sIIIIQ")
STATES = {"DEVICE_STATE_READY": 1, "DEVICE_STATE_FAULTED": 2}
SEQUENCE_END = {"DEVICE_ERROR": "fault", "ENGINE_KILL": "wipe"}


def elapsed(clock, value):
    return (int(value) - clock.origin) / 1e6


def optional_time(clock, value):
    return elapsed(clock, value) if int(value or 0) else None


def stats(clock, device):
    observed = device.stats()
    return {"at_ms": clock.now(), "state": STATES[observed["state"]],
            "link_up": observed["link_up"], **{key: int(observed[key]) for key in
            ("epoch", "kv_blocks_total", "kv_blocks_allocated", "seqs_open", "exports_open", "imports_in_flight")}}


def wait_for_sequence(clock, devices, tag, primary):
    """Trigger a duplicate on admission, even when generation ends with the first token."""
    while not primary.done():
        for device in devices.values():
            with contextlib.suppress(InfraError):
                if int(device.tag_stats(tag)["seqs_open"]) > 0:
                    return not primary.done()
        clock.wait(clock.now() + 5)
    return False


def drawn_seeds(devices):
    """{tag: seed of its first sequence on any device}, signed as in a request body."""
    first = {}
    for device in devices:
        for sequence in device["sequences"]:
            tag = device["tags"][str(sequence["tag_id"])]
            if tag not in first or sequence["opened_ms"] < first[tag][0]:
                first[tag] = (sequence["opened_ms"], int(sequence["seed"]))
    return {tag: (seed + 2**63) % 2**64 - 2**63 for tag, (_, seed) in first.items()}


def read_binary(path, kind, expected_records):
    magic, version, record = LAYOUTS[kind]
    with path.open("rb") as stream:
        m, v, size, _, incarnation, _ = HEADER.unpack(stream.read(HEADER.size))
        if (m, v, size, incarnation) != (magic, version, record.size, 1):
            raise RuntimeError(f"unexpected SimAccel binary format or daemon restart: {path}")
        for _ in range(expected_records):
            yield record.unpack(stream.read(size))
        if stream.read(1):
            raise RuntimeError(f"SimAccel log record count disagrees with file: {path}")


def read_xfers(path, clock, expected_records):
    count = 0
    with path.open() as stream:
        for line in stream:
            if line.startswith("#"):
                continue
            at, event, export_id, epoch, detail = line.rstrip("\n").split("\t")
            fields = dict(pair.split("=", 1) for pair in detail.split())
            count += 1
            yield {"at_ms": elapsed(clock, at), "event": event, "export_id": export_id,
                   "epoch": int(epoch), "seq": int(fields["seq"]) if "seq" in fields else None,
                   "tag_id": int(fields["tag_id"]) if "tag_id" in fields else None,
                   "blocks": int(fields["blocks"]), "bytes": int(fields.get("bytes", 0)),
                   "from": fields.get("from"), "from_epoch": int(fields["from_epoch"]) if "from_epoch" in fields else None,
                   "t_start_ms": optional_time(clock, fields.get("t_start_ns")),
                   "t_end_ms": optional_time(clock, fields.get("t_end_ns")),
                   "outcome": fields.get("outcome"), "released": fields.get("released") == "1" if "released" in fields else None,
                   "cause": fields.get("cause")}
    if count != expected_records:
        raise RuntimeError(f"SimAccel transfer count disagrees with file: {path}")


def collect(clock, device, uid, archive, samples, fault_ends=()):
    device.rpc("RotateLogs")
    health = device.rpc("GetLogStatus")
    loaded = device.rpc("ListLoaded", {"include_unloaded": True})
    if not health["healthy"] or int(health["records_dropped_total"]) or loaded["truncated"]:
        raise RuntimeError(f"unhealthy or truncated evidence on {device.node}")
    archive.mkdir(parents=True, exist_ok=True)
    (archive / "log-status.json").write_text(json.dumps(health, indent=2))
    (archive / "list-loaded.json").write_text(json.dumps(loaded, indent=2))
    releases = {item["release_id"]: item["release"] for item in loaded["item"]}
    load_history = [
        {"release": item["release"], "state": item["state"],
         "load_start_ms": elapsed(clock, item["t_load_start_ns"]),
         "load_end_ms": optional_time(clock, item["t_load_end_ns"]) if item["state"] != "LOADED_FAILED" else None,
         "unload_ms": optional_time(clock, item["t_unload_ns"])}
        for item in loaded["item"]
    ]
    tags = {}
    tag_file = archive / "tags.log"
    shutil.copyfile(device.logs / "tags.log", tag_file)
    # A tag is a request id chosen by the service and may hold any other line separator.
    with tag_file.open(encoding="utf-8", errors="replace", newline="\n") as stream:
        for line in stream:
            if line.startswith("#"):
                if line.startswith("# incarnation ") and line.strip() != "# incarnation 1":
                    raise RuntimeError(f"unexpected device restart on {device.node}")
                continue
            tag_id, tag = line.rstrip("\n").split("\t", 1)
            tags[tag_id] = tag

    seqs, steps, entries, tokens, xfers = {}, [], [], [], []
    raw_counts = {kind: 0 for kind in LAYOUTS}
    for item in sorted(health["file"], key=lambda f: int(f["file_seq"])):
        if not item["sealed"]:
            continue
        name, kind, count = item["name"], item["kind"], int(item["records"])
        if Path(name).name != name:
            raise RuntimeError(f"invalid SimAccel log name: {name}")
        path = archive / name
        shutil.copyfile(device.logs / name, path)
        if path.stat().st_size != int(item["bytes"]):
            raise RuntimeError(f"SimAccel log size disagrees with file: {path}")
        if kind == "LOG_XFERS":
            xfers.extend(read_xfers(path, clock, count))
        if kind not in LAYOUTS:
            continue
        for row in read_binary(path, kind, count):
            if kind == "LOG_SEQUENCES":
                at, seq, epoch, seed, model, lora, tag, temperature, top_p, op, flags = row
                if flags & 1:
                    if seq not in seqs:
                        raise RuntimeError(f"missing original sequence {seq} on {device.node}")
                    continue
                if op == 1 and seq not in seqs:
                    seqs[seq] = {"seq": seq, "epoch": epoch, "tag_id": tag, "opened_ms": elapsed(clock, at),
                                 "closed_ms": None, "end": "open", "seed": str(seed), "temperature_bits": temperature,
                                 "top_p_bits": top_p, "model_release_id": str(model), "lora_release_id": str(lora)}
                elif op == 2 and seqs[seq]["closed_ms"] is None:
                    seqs[seq].update(closed_ms=elapsed(clock, at), end="close")
                else:
                    raise RuntimeError(f"unexpected sequence event {row} on {device.node}")
            elif kind == "LOG_STEPS":
                steps.append(dict(step_id=row[0], epoch=row[1], start_ms=elapsed(clock, row[2]), end_ms=elapsed(clock, row[4]),
                                  model_ns=row[5], charged_ns=row[6], flags=row[19]))
            elif kind == "LOG_ENTRIES":
                entries.append(dict(zip(("step_id", "seq", "pos", "n_in", "flags"), row)))
            elif kind == "LOG_TOKENS":
                tokens.append(dict(step_id=row[0], seq=row[2], epoch=row[3], pos_last=row[5], token=row[6],
                                   produced_ms=elapsed(clock, row[1])))
            raw_counts[kind] += 1
    for kind, field in (("LOG_SEQUENCES", "seqs"), ("LOG_STEPS", "steps"), ("LOG_ENTRIES", "entries"), ("LOG_TOKENS", "tokens")):
        if raw_counts[kind] != int(health[field+"_written_total"]):
            raise RuntimeError(f"incomplete {kind} logs on {device.node}")

    for seq in seqs.values():
        for fault in fault_ends:
            if seq["closed_ms"] is None and fault["old_epoch"] == seq["epoch"] and fault["at_ms"] >= seq["opened_ms"]:
                seq.update(closed_ms=fault["at_ms"], end=SEQUENCE_END[fault["kind"]])
                break
    return {"node": device.node, "uid": uid, "tags": tags, "releases": releases, "sequences": list(seqs.values()),
            "steps": steps, "entries": entries, "tokens": tokens, "xfers": xfers, "stats": samples, "loaded": load_history,
            "counters": {"dropped": int(health["records_dropped_total"]), "sequences": len(seqs),
                         "entries": len(entries), "tokens": len(tokens), "xfers": len(xfers)}}
