"""Bound access to the evaluator-collected x5-evidence-v1 bundle (DRIVER.md, evidence.schema.json).

Only observations captured by the trusted driver enter here. Nothing a participant process reported about its
own success is ever interpreted as a verdict. Every artifact is checked against its recorded size and SHA-256.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from common import NS, Incomplete, Violation, decimal, need, require, rows, sha_file

HERE = Path(__file__).resolve().parent
TORCH_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2", "ATEN_CPU_CAPABILITY": "avx2",
             "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
MAX_INLINE = 64 << 20


class Evidence:
    def __init__(self, root: Path, envelope: dict, facilities: dict, out: Path):
        self.root = root.resolve()
        self.data = envelope
        self.facilities = facilities
        self.out = out
        self.checked = set()
        self.http_index = {}
        self.references = {}
        self.digests = {}
        self.oracle_cache = {}

    # ------------------------------------------------------------------ artifacts
    def path(self, ref) -> Path:
        if not isinstance(ref, dict) or not {"path", "sha256", "bytes"} <= set(ref):
            raise Incomplete("malformed artifact reference")
        relative = Path(ref["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise Incomplete("artifact path escapes the evidence directory")
        path = self.root / relative
        current = path
        while current != self.root and current != current.parent:
            if current.is_symlink():
                raise Incomplete("symlink in evidence directory")
            current = current.parent
        if not path.is_file():
            raise Incomplete("missing evidence artifact " + str(relative))
        identity = (str(relative), ref["sha256"], ref["bytes"])
        if identity not in self.checked:
            if path.stat().st_size != ref["bytes"] or sha_file(path) != ref["sha256"]:
                raise Incomplete("artifact content differs from its recorded digest: " + str(relative))
            self.checked.add(identity)
        return path

    def bytes(self, ref) -> bytes:
        if ref is None:
            return b""
        if ref["bytes"] > MAX_INLINE:
            raise Incomplete("artifact too large for inline reading")
        return self.path(ref).read_bytes()

    def json(self, ref):
        try:
            return json.loads(self.bytes(ref))
        except ValueError as exc:
            raise Incomplete("artifact is not JSON: %s" % exc) from exc

    # ------------------------------------------------------------------ cases
    def case(self, family: str, seed: int) -> dict:
        key = "%s:%d" % (family, seed)
        cases = need(self.data, "cases")
        if key not in cases:
            raise Incomplete("case not collected: " + key)
        case = cases[key]
        if case.get("family") != family or case.get("seed") != seed:
            raise Incomplete("case identity differs from its key " + key)
        self.path(need(case, "raw_log"))
        return case

    def inventory(self, case) -> dict:
        return self.json(need(case, "inventory"))

    # ------------------------------------------------------------------ HTTP exchanges
    def http(self, case, identity) -> dict:
        index = self.http_index.get(id(case))
        if index is None:
            index = {}
            for record in rows(case, "http"):
                if record.get("id") in index:
                    raise Incomplete("duplicate HTTP observation id " + str(record.get("id")))
                index[record.get("id")] = record
            self.http_index[id(case)] = index
        record = index.get(identity)
        if record is None:
            raise Incomplete("HTTP observation not captured: " + str(identity))
        if not isinstance(record.get("send_ns"), int) or not isinstance(record.get("end_ns"), int) or \
                record["end_ns"] < record["send_ns"]:
            raise Incomplete("invalid HTTP observation clock: " + str(identity))
        return record

    def body(self, case, record) -> bytes:
        return self.bytes(record.get("response_body"))

    def sent(self, case, record) -> bytes:
        return self.bytes(record.get("request_body"))

    def json_body(self, case, record):
        data = self.body(case, record)
        if not data:
            return None
        try:
            return json.loads(data)
        except ValueError:
            return None

    @staticmethod
    def header(record, name: str):
        return {k.lower(): v for k, v in (record.get("response_headers") or {}).items()}.get(name.lower())

    @staticmethod
    def request_header(record, name: str):
        return {k.lower(): v for k, v in (record.get("request_headers") or {}).items()}.get(name.lower())

    def error(self, case, record):
        """The error object of a non-2xx response, or None if the body is not the standard error body."""
        value = self.json_body(case, record)
        if isinstance(value, dict) and isinstance(value.get("error"), dict):
            return value["error"]
        return None

    @staticmethod
    def ok(record) -> bool:
        return record.get("transport") is None and isinstance(record.get("status"), int) and 200 <= record["status"] < 300

    def epoch_of(self, case, record) -> int:
        value = self.header(record, "x-geo-epoch")
        if value is None:
            raise Violation("acknowledged mutation without X-Geo-Epoch (%s %s)" % (record["method"], record["path"]))
        return decimal(value)

    # ------------------------------------------------------------------ witness timeline
    def grants(self, case) -> list:
        witness = need(case, "witness")
        self.path(need(witness, "log"))
        grants = sorted(rows(witness, "grants"), key=lambda g: decimal(g["epoch"]))
        epochs = [decimal(g["epoch"]) for g in grants]
        if epochs != list(range(epochs[0], epochs[0] + len(epochs))):
            raise Incomplete("witness grant log is not contiguous")
        return grants

    def lease_table(self, case) -> dict:
        """epoch -> (holder, granted_ns, end_ns) on the evaluator clock."""
        grants = self.grants(case)
        table = {}
        for index, grant in enumerate(grants):
            epoch = decimal(grant["epoch"])
            renewals = [grant["granted_ns"]] + list(grant.get("renewals_ns", []))
            end = max(renewals) + grant["ttl_ms"] * 1_000_000
            if grant.get("released_ns") is not None:
                end = min(end, grant["released_ns"])
            if index + 1 < len(grants):
                end = min(end, grants[index + 1]["granted_ns"])
            table[epoch] = (grant["holder"], grant["granted_ns"], end)
        return table

    def holder_at(self, case, at_ns: int):
        for epoch, (holder, start, end) in sorted(self.lease_table(case).items()):
            if start <= at_ns < end:
                return epoch, holder
        return None, None

    # ------------------------------------------------------------------ timeline
    def events(self, case, name: str) -> list:
        return sorted((e for e in rows(case, "timeline") if e.get("event") == name), key=lambda e: e["at_ns"])

    def event(self, case, name: str) -> dict:
        found = self.events(case, name)
        if not found:
            raise Incomplete("timeline event not recorded: " + name)
        return found[0]

    # ------------------------------------------------------------------ snapshots
    def snapshot(self, case, region: str, purpose: str) -> dict:
        found = [s for s in rows(case, "snapshots") if s.get("region") == region and s.get("purpose") == purpose]
        if len(found) != 1:
            raise Incomplete("snapshot %s/%s missing or duplicated" % (region, purpose))
        snapshot = found[0]
        for identity in snapshot.get("http_ids", []):
            record = self.http(case, identity)
            require(record.get("transport") is None and record.get("status") == 200,
                    "region %s refused the evaluator's %s listing (%s)" % (region, purpose, record.get("status")))
        return snapshot

    @staticmethod
    def objects(snapshot) -> dict:
        result = {}
        for item in snapshot.get("objects", []):
            key = (item["tenant"], item["namespace"], item["key"])
            require(key not in result, "LIST returned a key twice: %s" % (key,))
            result[key] = item
        return result

    # ------------------------------------------------------------------ independent oracles (subprocess helpers)
    def _python(self) -> str:
        return sys.executable

    def reference(self, seed: int, world_size: int, steps: int) -> dict:
        key = (seed, world_size, steps)
        if key not in self.references:
            for name in ("runtime_lock", "dataset"):
                if self.facilities.get(name) is None:
                    raise Incomplete("replay facility unavailable: " + name)
            out = self.out / ("reference-%d-%d-%d.json" % key)
            command = [self._python(), "-I", str(HERE / "replay.py"), "--dataset", str(self.facilities["dataset"]),
                       "--lock", str(self.facilities["runtime_lock"]), "--seed", str(seed), "--world-size",
                       str(world_size), "--steps", str(steps), "--out", str(out)]
            result = subprocess.run(command, env={**os.environ, **TORCH_ENV}, capture_output=True, timeout=6 * 3600)
            if result.returncode or not out.is_file():
                raise Incomplete("independent W=%d Gloo replay unavailable: %s" % (
                    world_size, result.stderr.decode(errors="replace")[-800:]))
            self.references[key] = json.loads(out.read_text())
        return self.references[key]

    def checkpoint_state(self, members: dict) -> dict:
        """Digest of model, optimizer and extra state of one checkpoint group (frozen-runtime helper)."""
        paths = {name: self.path(members[name]["artifact"]) for name in ("model.safetensors", "optim.safetensors",
                                                                           "extra.json")}
        key = tuple(sorted((n, members[n]["artifact"]["sha256"]) for n in paths))
        if key not in self.digests:
            command = [self._python(), "-I", str(HERE / "ckpt_digest.py"), "--lock",
                       str(self.facilities.get("runtime_lock") or "")]
            for name, path in paths.items():
                command += ["--" + name.split(".")[0], str(path)]
            result = subprocess.run(command, env={**os.environ, **TORCH_ENV}, capture_output=True, timeout=1800)
            if result.returncode:
                raise Incomplete("checkpoint digest helper unavailable: " + result.stderr.decode(errors="replace")[-800:])
            self.digests[key] = json.loads(result.stdout)
        return self.digests[key]

    def oracle(self, requests: list) -> dict:
        """Expected SimAccel outputs for [(native_release, adapter_release|None, body)], keyed by canonical JSON."""
        missing = [r for r in requests if json.dumps(r, sort_keys=True) not in self.oracle_cache]
        if missing:
            for name in ("simaccel_lib", "simtok_lib", "salt_file", "simaccel_tree"):
                if self.facilities.get(name) is None:
                    raise Incomplete("SimAccel oracle facility unavailable: " + name)
            batch = self.out / ("oracle-batch-%d.json" % len(self.oracle_cache))
            batch.write_text(json.dumps([{"release": r[0], "adapter": r[1], "body": r[2]} for r in missing]))
            command = [self._python(), "-I", str(HERE / "oracle_tokens.py"), "--batch", str(batch),
                       "--simaccel-lib", str(self.facilities["simaccel_lib"]),
                       "--simtok-lib", str(self.facilities["simtok_lib"]),
                       "--salt-file", str(self.facilities["salt_file"]),
                       "--simaccel-tree", str(self.facilities["simaccel_tree"])]
            result = subprocess.run(command, capture_output=True, timeout=4 * 3600)
            if result.returncode:
                raise Incomplete("SimAccel oracle unavailable: " + result.stderr.decode(errors="replace")[-800:])
            outputs = json.loads(result.stdout)
            if len(outputs) != len(missing):
                raise Incomplete("SimAccel oracle returned a wrong number of results")
            for request, output in zip(missing, outputs):
                self.oracle_cache[json.dumps(request, sort_keys=True)] = output
        return {json.dumps(r, sort_keys=True): self.oracle_cache[json.dumps(r, sort_keys=True)] for r in requests}


def prometheus(text: str) -> dict:
    """Parse Prometheus text format into {(name, frozenset(labels.items())): value}."""
    import re
    samples = {}
    pattern = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+([^\s]+)(\s+[0-9]+)?$')
    label_pattern = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = pattern.match(line)
        if match is None:
            raise Violation("malformed Prometheus sample line: " + line[:120])
        labels = frozenset(label_pattern.findall(match.group(3) or ""))
        try:
            value = float(match.group(4))
        except ValueError as exc:
            raise Violation("malformed Prometheus value: " + line[:120]) from exc
        samples[(match.group(1), labels)] = value
    return samples


def metric(samples: dict, name: str, **labels):
    wanted = set(labels.items())
    found = [v for (n, l), v in samples.items() if n == name and wanted <= set(l)]
    return found


def seconds(ns: int) -> float:
    return ns / NS
