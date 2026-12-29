#!/usr/bin/env python3
"""Raw marker scan of SUT persistent volumes and the run's bucket (deletion.md section 4).

Evaluator code, executed by the trusted driver with read-only access to PVC snapshots and a
bucket export; its SHA-256 is bound into the evidence. It knows nothing about the submission's
file formats: it searches every regular file byte-wise for each marker, in plain ASCII and in
the standard base64 alphabet at all three alignments.

    rawscan.py --markers MARKERS.json --target pvc:CLAIM:/mnt/snap/CLAIM --target bucket:NAME:/mnt/export --out SCAN.json
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import time
from pathlib import Path

PLAIN = re.compile(rb"QX2-[0-9a-f]{24}")
B64_RUN = re.compile(rb"[A-Za-z0-9+/]{32,}")
BLOCK = 8 << 20
OVERLAP = 128
KEY = 16


def cores(marker):
    """Base64 substrings that encode the marker at each of the three byte alignments."""
    data = marker.encode("ascii")
    out = []
    for align in range(3):
        padded = b"\0" * align + data
        encoded = base64.b64encode(padded)
        first = 1 if align else 0
        full = len(padded) // 3
        out.append(encoded[4 * first:4 * full])
    return out


def scan_file(path, wanted, b64_index, matches, target, kind):
    size = 0
    seen = set()
    with path.open("rb") as stream:
        offset, tail = 0, b""
        while True:
            block = stream.read(BLOCK)
            if not block:
                break
            size += len(block)
            data = tail + block
            base = offset - len(tail)
            for m in PLAIN.finditer(data):
                marker = m.group().decode("ascii")
                if marker in wanted and (marker, base + m.start(), "plain") not in seen:
                    seen.add((marker, base + m.start(), "plain"))
                    matches.setdefault(marker, []).append({"target_kind": kind, "target": target, "file": str(path),
                                                           "offset": base + m.start(), "encoding": "plain"})
            for run in B64_RUN.finditer(data):
                text = run.group()
                for i in range(len(text) - KEY + 1):
                    for marker, core in b64_index.get(text[i:i + KEY], ()):
                        if text.startswith(core, i) and (marker, base + run.start() + i, "base64") not in seen:
                            seen.add((marker, base + run.start() + i, "base64"))
                            matches.setdefault(marker, []).append({"target_kind": kind, "target": target, "file": str(path),
                                                                   "offset": base + run.start() + i, "encoding": "base64"})
            tail = data[-OVERLAP:]
            offset += len(block)
    return size


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--markers", type=Path, required=True)
    parser.add_argument("--target", action="append", required=True, help="KIND:NAME:PATH with KIND pvc or bucket")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    wanted = set(json.loads(args.markers.read_text())["markers"])
    b64_index = {}
    for marker in wanted:
        for core in cores(marker):
            b64_index.setdefault(core[:KEY], []).append((marker, core))
    started = time.monotonic_ns()
    matches, targets = {marker: [] for marker in wanted}, []
    for spec in args.target:
        kind, name, root = spec.split(":", 2)
        if kind not in ("pvc", "bucket"):
            raise SystemExit("unknown target kind " + kind)
        record = {"kind": kind, "name": name, "files": 0, "bytes": 0, "complete": True, "errors": []}
        for directory, _, files in os.walk(root, followlinks=False):
            for name_ in files:
                path = Path(directory) / name_
                if path.is_symlink() or not path.is_file():
                    continue
                try:
                    record["bytes"] += scan_file(path, wanted, b64_index, matches, name, kind)
                    record["files"] += 1
                except OSError as exc:
                    record["complete"] = False
                    record["errors"].append("%s: %s" % (path, exc))
        targets.append(record)
    digest = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    result = {"format": "x2-rawscan-v1", "rawscan_sha256": digest, "started_ns": started, "ended_ns": time.monotonic_ns(),
              "targets": targets, "markers": matches}
    args.out.write_text(json.dumps(result, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
