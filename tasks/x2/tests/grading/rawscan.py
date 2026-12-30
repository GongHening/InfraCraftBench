"""Raw marker scan of an exported bucket (deletion.md section 4).

It knows nothing about the submission's file formats: it searches every file byte-wise for each
marker, in plain ASCII and in the standard base64 alphabet at all three alignments.
"""
from __future__ import annotations

import base64
from pathlib import Path
import re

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


def scan_file(path, b64_index, found):
    """Add the encodings of every marker in the file to `found`."""
    tail = b""
    with path.open("rb") as stream:
        while block := stream.read(BLOCK):
            data = tail + block
            for match in PLAIN.finditer(data):
                marker = match.group().decode("ascii")
                if marker in found:
                    found[marker].add("plain")
            for run in B64_RUN.finditer(data):
                text = run.group()
                for i in range(len(text) - KEY + 1):
                    for marker, core in b64_index.get(text[i:i + KEY], ()):
                        if text.startswith(core, i):
                            found[marker].add("base64")
            tail = data[-OVERLAP:]


def scan(directory, markers):
    """The encodings, plain or base64, in which each marker occurs in the files of a directory."""
    found, b64_index = {marker: set() for marker in markers}, {}
    for marker in found:
        for core in cores(marker):
            b64_index.setdefault(core[:KEY], []).append((marker, core))
    for path in Path(directory).iterdir():
        scan_file(path, b64_index, found)
    return found
