"""Translate independent device and Docker observations into the frozen X2 input formats."""
from collections import Counter
import ctypes
import json
import struct
import time

from common import InfraError


SEQ_LAYOUT = struct.Struct("<QQQQQQIIIHH")
TOKEN_LAYOUT = struct.Struct("<QQQQQIIIIQQ")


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
    tokens = Counter((inc, row[3], row[2]) for inc, row in records(directory, "tok", b"SIMATOK1", 2, TOKEN_LAYOUT))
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
        row.update(closed_ns=closed.get(key), tokens=tokens[key], completed=key in closed,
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


def capture_containers(cluster):
    data = cluster.snapshot()
    result = []
    for role, info in data.items():
        labels = info["Config"]["Labels"]
        _, kind, _, shard, _, _ = cluster.plan[role]
        settings = info["HostConfig"]
        resources = dict(requests={"cpu": "50m", "memory": "32Mi"},
                         limits={"cpu": f"{settings['NanoCpus'] // 1000000}m",
                                 "memory": str(settings["Memory"])})
        security = dict(runAsNonRoot=info["Config"]["User"] == "1000:1000",
                        allowPrivilegeEscalation="no-new-privileges" not in settings["SecurityOpt"],
                        capabilities={"drop": settings["CapDrop"]})
        result.append(dict(name=role, uid=info["Id"], node=labels["org.infracraftbench.x2.worker"],
                           phase="Running" if info["State"]["Running"] else "Stopped",
                           labels={"app.kubernetes.io/part-of":"quarry","quarry.io/role":kind,
                                   **({"quarry.io/shard":str(shard)} if shard is not None else {})},
                           host_network=settings["NetworkMode"] == "host", host_pid=settings["PidMode"] == "host",
                           host_ipc=settings["IpcMode"] == "host", volumes=[],
                           containers=[dict(name="service", image=info["Config"]["Image"],
                                            image_digest=info["Image"], restart_count=info["RestartCount"],
                                            ready=info["State"]["Running"], resources=resources,
                                            security_context=security)]))
    return dict(t_ns=time.monotonic_ns(), pods=result)
