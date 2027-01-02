"""Read the device logs as one record per sequence."""
from collections import Counter
import ctypes
import json
import struct

from common import InfraError


SEQ_LAYOUT = struct.Struct("<QQQQQQIIIHH")
TOKEN_LAYOUT = struct.Struct("<QQQQQIIIIQQ")
STEP_LAYOUT = struct.Struct("<QQQ116xI8x")  # step, epoch, acceptance, flags


def records(directory, prefix, magic, version, layout):
    for path in sorted(directory.glob(prefix + "-*.bin")):
        data = path.read_bytes()
        if len(data) < 32 or (len(data) - 32) % layout.size:
            raise InfraError(f"short device log at {path}")
        actual, v, size, _, incarnation, _ = struct.unpack_from("<8sIIIIQ", data)
        if (actual, v, size) != (magic, version, layout.size):
            raise InfraError(f"unrecognized device record layout in {path}")
        for row in layout.iter_unpack(data[32:]):
            yield incarnation, row


def sequences(directory, role, releases):
    tags = {}
    incarnation = None
    tags_path = directory / "tags.log"
    if tags_path.exists():
        for line in tags_path.read_text().splitlines():
            if line.startswith("# incarnation "):
                incarnation = int(line.split()[2])
            elif line and not line.startswith("#"):
                tag_id, value = line.split("\t", 1)
                tags[incarnation, int(tag_id)] = value
    # Bit 1 records an applied slowdown. Join by incarnation, epoch and step,
    # so a fault affecting unrelated traffic cannot count as a slowed answer.
    slow = {(inc, epoch, step): accepted for inc, (step, epoch, accepted, flags)
            in records(directory, "step", b"SIMASTP1", 1, STEP_LAYOUT) if flags & 2}
    tokens, first_token, last_token, slowed = Counter(), {}, {}, {}
    for inc, row in records(directory, "tok", b"SIMATOK1", 2, TOKEN_LAYOUT):
        step, produced, sequence, epoch = row[:4]
        key = inc, epoch, sequence
        tokens[key] += 1
        first_token.setdefault(key, produced)
        if (inc, epoch, step) in slow:
            slowed.setdefault(key, slow[inc, epoch, step])
        last_token[key] = max(produced, last_token.get(key, 0))
    opened, closed = {}, {}
    for inc, row in records(directory, "seq", b"SIMASEQ1", 1, SEQ_LAYOUT):
        timestamp, sequence, epoch, seed, release, _, tag_id, temp, top, kind, flags = row
        key = inc, epoch, sequence
        if kind == 1:
            opened[key] = dict(device=role, epoch=epoch, seq=sequence, tag=tags[inc, tag_id], opened_ns=timestamp,
                               seed=seed, model_release=release, temp_bits=temp, top_p_bits=top)
        else:
            closed[key] = timestamp
    for key, row in sorted(opened.items()):
        row.update(closed_ns=closed.get(key), tokens=tokens[key], first_token_ns=first_token.get(key),
                   last_token_ns=last_token.get(key), first_slow_step_ns=slowed.get(key), completed=key in closed,
                   model=releases.get(row["model_release"]))
        yield row


def capture_devices(cluster):
    rows = []
    model = cluster.config["generation"]["model"]
    family, version = model.rsplit("-", 1)
    core = ctypes.CDLL(str(cluster.sim / "core/build/libsimaccel_core.so"))
    identify = core.sac_version_id
    identify.argtypes = [ctypes.c_char_p] * 3
    identify.restype = ctypes.c_uint64
    releases = {identify(b"model", family.encode(), version.encode()): model}
    for worker in ("w5", "w6"):
        name = f"{cluster.network}-device-{worker}"
        cluster.dc("exec", name, "/sim/daemon/bin/simaccel-control", "--socket",
                   "/device/admin.sock", "--method", "RotateLogs")
        health = json.loads(cluster.dc("exec", name, "/sim/daemon/bin/simaccel-control", "--socket",
                                       "/device/admin.sock", "--method", "GetLogStatus"))
        if not health["healthy"] or int(health["records_dropped_total"]):
            raise InfraError(f"{worker} device log is unhealthy")
        rows.extend(sequences(cluster.path / f"device-{worker}", worker, releases))
    return rows
