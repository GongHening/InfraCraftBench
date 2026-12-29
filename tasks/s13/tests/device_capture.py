"""Decode the daemon's sealed protocol events and reconcile admin counters."""
from pathlib import Path
import json
import subprocess
import struct
import time

from cbtools.runtime.simaccel import Device

SIM = Path("/opt/s13/simaccel")
LAYOUTS = {
    "seq": (b"SIMASEQ1", 1, "<QQQQQQIIIHH"),
    "ent": (b"SIMAENT1", 2, "<QQIII"),
    "step": (b"SIMASTP1", 1, "<QQQQQQQqqQQQQQQQIIIIQ"),
    "tok": (b"SIMATOK1", 2, "<QQQQQIIIIQQ"),
}


def records(directory, files, kind):
    magic, version, fmt = LAYOUTS[kind]
    data = struct.Struct(fmt)
    for info in sorted(files, key=lambda row: (row["incarnation"], row["file_seq"])):
        name = info["name"]
        if not (info["sealed"] and name.startswith(kind + "-") and name.endswith(".bin")):
            continue
        if Path(name).name != name:
            raise ValueError(f"invalid audit filename {name}")
        raw = (directory / name).read_bytes()
        header = struct.unpack_from("<8sIIIIQ", raw)
        if header[:3] != (magic, version, data.size) or len(raw) != int(info["bytes"]):
            raise ValueError(f"invalid audit header or length in {name}")
        yield from ((header[4], row) for row in data.iter_unpack(raw[32:]))


class Audit(Device):
    def __init__(self, name, clock):
        root = Path("/private/devices") / name
        super().__init__(name, 0, root / "public-unused", root / "admin.sock", root / "events",
                         control=SIM / "daemon/bin/simaccel-control")
        self.clock = clock
        self.last_epoch = None

    def public_info(self):
        socket = Path("/private") / f"{self.node}-public" / "device.sock"
        reply = subprocess.run([str(self.control), "--socket", str(socket), "--service", "simaccel.v0.SimAccel",
                                "--method", "GetDeviceInfo", "--timeout", "3s"], input="{}",
                               text=True, capture_output=True, check=True, timeout=5)
        info = json.loads(reply.stdout)
        if info["status"]["code"] != "OK":
            raise RuntimeError(f"public device configuration unavailable on {self.node}")
        return info

    def observe(self, run, info=None):
        stats = self.rpc("GetAdminStats", timeout=3 if info is None else 30)
        at = self.clock.now()
        detail = stats["device"]
        fields = ("kv_blocks_total", "kv_blocks_allocated", "seqs_open", "epoch")
        run["device_stats"].append(dict(device=self.node, at_ms=at, **{k: int(detail[k]) for k in fields}))
        epoch = int(detail["epoch"])
        if self.last_epoch != epoch:
            if info is not None:
                run["device_epochs"].append(dict(device=self.node, at_ms=self.clock.device(info["started_ns"]),
                                                 epoch=int(info["epoch0"]), cause="daemon_start"))
            reset = epoch != int(info["epoch0"]) if info else True
            if reset:
                run["device_epochs"].append(dict(device=self.node, at_ms=at, epoch=epoch, cause="reset_rpc"))
            self.last_epoch = epoch
        return stats["slow_factor"]

    def counter(self):
        health = self.rpc("GetLogStatus")
        if not health["healthy"]:
            raise RuntimeError(f"unhealthy daemon audit on {self.node}")
        return (int(health["seqs_queued_total"]), int(health["tokens_queued_total"]),
                int(health["records_dropped_total"]))

    def capture(self, run, start, release_ids):
        # An engine may still queue records of its own. The files are complete when none arrived during the rotation.
        for _ in range(10):
            queued = self.counter()
            self.rpc("RotateLogs")
            end = self.counter()
            if end == queued:
                break
            time.sleep(1)
        files = self.rpc("GetLogStatus")["file"]
        tags, incarnation = {}, None
        for line in (self.logs / "tags.log").read_text().splitlines():
            if line.startswith("# incarnation "):
                incarnation = int(line.split()[2])
            elif line and not line.startswith("#"):
                index, name = line.split("\t", 1)
                tags[incarnation, int(index)] = name
        seqs = {}
        closes = 0
        for inc, (when, seq, epoch, _, release, adapter, tag, _, _, kind, flags) in records(self.logs, files, "seq"):
            key = inc, epoch, seq
            if kind == 1 and not (flags & 1):
                if key in seqs:
                    raise ValueError(f"duplicate daemon open sequence on {self.node}")
                seqs[key] = dict(device=self.node, incarnation=inc, epoch=epoch, seq=seq, tag=tags[inc, tag],
                                 model_release=release_ids[release], lora_release=release_ids[adapter],
                                 opened_ms=self.clock.device(when), closed_ms=None, prefill=[], decode_entries=0,
                                 tokens=[])
            elif kind == 2:
                closes += 1
                seqs[key]["closed_ms"] = self.clock.device(when)
        steps = {(inc, row[0]): (row[1], row[4]) for inc, row in records(self.logs, files, "step")}
        for inc, (step, seq, pos, n_in, flags) in records(self.logs, files, "ent"):
            epoch, when = steps[inc, step]
            row = seqs[inc, epoch, seq]
            if flags & 1:
                row["prefill"].append([pos, n_in, self.clock.device(when)])
            else:
                row["decode_entries"] += 1
        for inc, (_, when, seq, epoch, _, position, token, tag, _, model, adapter) in records(self.logs, files, "tok"):
            row = seqs[inc, epoch, seq]
            if (row["tag"], row["model_release"], row["lora_release"]) != (tags[inc, tag], release_ids[model],
                                                                          release_ids[adapter]):
                raise ValueError("device token and sequence identity diverge")
            row["tokens"].append([position, token, self.clock.device(when)])
        run["sequences"].extend(seqs.values())
        run["device_counters"].append(dict(device=self.node, opened_start=start[0], opened_end=end[0] - closes,
                                           sampled_start=start[1], sampled_end=end[1], log_dropped=end[2]))
        load_paths = [self.logs / row["name"] for row in files
                      if row["sealed"] and row["name"].startswith("loads-")]
        load_paths.append(self.logs / "loads.log")
        for path in load_paths:
            for line in path.read_text().splitlines():
                if not line or line.startswith("#"):
                    continue
                when, event, kind, release, _, epoch, _ = line.split("\t", 6)
                if event == "load_late":
                    continue
                if event == "wipe":
                    run["device_epochs"].append(dict(device=self.node, at_ms=self.clock.device(when), epoch=int(epoch), cause="wipe"))
                    continue
                kind = "adapter" if kind == "lora" else kind
                run["device_loads"].append(dict(device=self.node, at_ms=self.clock.device(when), event=event,
                                                kind=kind, release=release, epoch=int(epoch)))
