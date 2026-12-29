# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Validate the v1 container, then stream arbitrary slices in canonical v2 order."""
import hashlib
import math
import re
import struct
import zlib

from .common import Invalid, check, integer, sha_file, strict_json
from .layout import SECTIONS, WORLDS, layout

HEADER = struct.Struct("<8sHBxIQQI4xQI4x")
WIDTH = {"float32": 4, "bfloat16": 2}
CHUNK = 262144
MANIFEST_KEYS = set("format job_id attempt_id step world_size file bytes sha256 created_unix_ms".split())


def expand(data):
    raw = bytearray(len(data) * 2)
    raw[2::4], raw[3::4] = data[0::2], data[1::2]
    return raw


class Legacy:
    def __init__(self, directory, m):
        self.manifest = m
        check(set(m) == MANIFEST_KEYS and m["format"] == "osprey-ckpt-v1" and m["file"] == "state.osck"
              and isinstance(m["job_id"], str) and re.fullmatch(r"j-[0-9a-f]{12}", m["job_id"])
              and isinstance(m["attempt_id"], str) and 1 <= len(m["attempt_id"]) <= 64
              and integer(m["step"]) and type(m["world_size"]) is int and m["world_size"] in WORLDS
              and integer(m["bytes"]) and integer(m["created_unix_ms"])
              and isinstance(m["sha256"], str) and re.fullmatch("[0-9a-f]{64}", m["sha256"]),
              "invalid_manifest", "v1 manifest schema")
        self.path = directory / "state.osck"
        check(self.path.is_file() and not self.path.is_symlink(), "shard_missing", "state.osck")
        check(self.path.stat().st_size == m["bytes"], "shard_size_mismatch", "state.osck")
        check(sha_file(self.path) == m["sha256"], "shard_checksum_mismatch", "state.osck")
        with self.path.open("rb") as stream:
            raw = stream.read(HEADER.size)
            check(len(raw) == HEADER.size, "shard_header_invalid", "short header")
            magic, version, flags, size, payload, step, world, _, crc = HEADER.unpack(raw)
            check(magic == b"OSPCKPT1" and version == 1 and not (flags & ~1)
                  and HEADER.size + size + payload == m["bytes"], "shard_header_invalid", "v1 header")
            raw = stream.read(size)
        check(zlib.crc32(raw) == crc, "shard_header_invalid", "v1 index CRC")
        self.start = HEADER.size + size
        index = strict_json(raw, "shard_header_invalid")
        check(isinstance(index, dict) and isinstance(index.get("tensors"), list)
              and isinstance(index.get("meta"), dict), "shard_header_invalid", "index")
        self.entries = {}
        for e in index["tensors"]:
            check(isinstance(e, dict) and isinstance(e.get("name"), str)
                  and isinstance(e.get("dtype"), str) and e["dtype"] in WIDTH
                  and isinstance(e.get("shape"), list) and all(integer(n) for n in e["shape"])
                  and integer(e.get("offset")) and integer(e.get("bytes"))
                  and e["bytes"] == math.prod(e["shape"]) * WIDTH[e["dtype"]]
                  and e["offset"] + e["bytes"] <= payload and e["name"] not in self.entries,
                  "shard_header_invalid", "invalid tensor entry")
            self.entries[e["name"]] = e
        self.meta = index["meta"]
        try:
            self.desc = layout(self.meta["model"]["memory_log2_rows"])
        except (ValueError, KeyError, TypeError) as error:
            raise Invalid("layout_mismatch", "model configuration") from error
        check(step == self.meta.get("step") == m["step"] and world == self.meta.get("world_size") == m["world_size"],
              "layout_mismatch", "header/meta/manifest disagree")
        models = {n[6:] for n in self.entries if n.startswith("model/")}
        check(models == {p["name"] for p in self.desc["params"]}, "layout_mismatch", "parameter names")
        counters = {"dense": set(), "memory": set()}
        with self.path.open("rb") as stream:
            for p in self.desc["params"]:
                name = p["name"]
                param = self.entries["model/" + name]
                check(param["shape"] == p["shape"] and param["dtype"] == "float32", "layout_mismatch", name)
                prefix = "optim/" + name + "/"
                opt = [self.entries.get(prefix + key) for key in ("step", "exp_avg", "exp_avg_sq")]
                if all(e is None for e in opt):
                    counters[p["group"]].add(None)
                    continue
                counter, moment, square = opt
                check(all(e is not None for e in opt) and counter["shape"] == [] and counter["dtype"] == "float32"
                      and moment["shape"] == square["shape"] == p["shape"] and moment["dtype"] == "float32",
                      "layout_mismatch", prefix)
                stream.seek(self.start + counter["offset"])
                value, = struct.unpack("<f", stream.read(4))
                check(math.isfinite(value) and value >= 0 and value.is_integer(), "layout_mismatch", prefix + "step")
                counters[p["group"]].add(int(value))
        check(all(len(vals) == 1 for vals in counters.values()) and None not in counters["dense"],
              "layout_mismatch", "inconsistent optimizer counters")
        self.optimizer = {group + "_step": next(iter(vals)) or 0 for group, vals in counters.items()}
        try:
            states = self.meta["rank_states"]
            by_rank = {s["rank"]: s for s in states}
            check(len(states) == world and set(by_rank) == set(range(world)), "job_state_invalid", "rank states")
            self.rng = by_rank[0]["eval_rng"]
            check(isinstance(self.rng, str) and re.fullmatch("(?:[0-9a-f]{2})+", self.rng)
                  and by_rank[0]["loader"]["cursor"] == 48 * (step + 1), "job_state_invalid", "eval RNG or cursor")
            self.noise = []
            for slot in range(12):
                values = by_rank[slot % world]["slot_noise"]
                s = values[slot // world]
                check(len(values) == 12 // world and s["slot"] == slot and s["format"] == "osprey-slot-noise-v1"
                      and re.fullmatch("[0-9a-f]{32}", s["state"]), "job_state_invalid", f"slot {slot}")
                self.noise.append(s)
        except (KeyError, TypeError, IndexError) as error:
            raise Invalid("job_state_invalid", "legacy rank state") from error

    def chunks(self, section, first=0, end=None):
        """Yield little-endian float32 bytes of [first,end), including canonical positive-zero padding."""
        end = self.desc["n_pad"] if end is None else end
        cursor = first
        zero = bytes(CHUNK * 4)
        with self.path.open("rb") as stream:
            for p in sorted(self.desc["params"], key=lambda p: p["offset"]):
                begin, stop = max(first, p["offset"]), min(end, p["offset"] + p["numel"])
                if begin >= stop:
                    continue
                while cursor < begin:
                    take = min(CHUNK, begin - cursor)
                    yield zero[:take * 4]
                    cursor += take
                key = "model/" + p["name"] if section == "params" else "optim/" + p["name"] + "/" + section
                entry = self.entries.get(key)
                if entry is not None:
                    width = WIDTH[entry["dtype"]]
                    stream.seek(self.start + entry["offset"] + (begin - p["offset"]) * width)
                while cursor < stop:
                    take = min(CHUNK, stop - cursor)
                    if entry is None:
                        yield zero[:take * 4]
                    else:
                        data = stream.read(take * width)
                        check(len(data) == take * width, "shard_size_mismatch", "state.osck truncated")
                        yield expand(data) if width == 2 else data
                    cursor += take
            while cursor < end:
                take = min(CHUNK, end - cursor)
                yield zero[:take * 4]
                cursor += take

    def inspect(self):
        digests = {}
        for name in SECTIONS:
            digest = hashlib.sha256()
            for raw in self.chunks(name):
                digest.update(raw)
            digests[name] = digest.hexdigest()
        m = self.manifest
        return dict(valid=True, format=m["format"], job_id=m["job_id"], step=m["step"],
                    attempt_id=self.meta["attempt_id"], transaction_id=None, world_size=m["world_size"],
                    layout=self.desc, optimizer=self.optimizer, shards=[], digests=digests,
                    job_state=dict(data_cursor=48 * (m["step"] + 1),
                                   eval_rng_sha256=hashlib.sha256(bytes.fromhex(self.rng)).hexdigest(),
                                   slot_noise=[s["state"] for s in self.noise]))
