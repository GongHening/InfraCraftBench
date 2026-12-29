"""Minimal Prometheus text-format (0.0.4) parser for metric checks (no external libraries)."""
from __future__ import annotations

import math
import re

SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)(\s+-?\d+)?$')
LABEL = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*(,|$)')


class ParseError(ValueError):
    pass


def _labels(text: str) -> tuple:
    labels, position = {}, 0
    text = text.strip()
    while position < len(text):
        match = LABEL.match(text, position)
        if not match:
            raise ParseError("bad label set: " + text)
        name, value = match.group(1), bytes(match.group(2), "utf-8").decode("unicode_escape")
        if name in labels:
            raise ParseError("duplicate label " + name)
        labels[name] = value
        position = match.end()
    return tuple(sorted(labels.items()))


def parse_value(raw: str) -> float:
    lowered = raw.lower()
    if lowered in ("+inf", "inf"):
        return math.inf
    if lowered == "-inf":
        return -math.inf
    if lowered == "nan":
        return math.nan
    return float(raw)


def parse(text: str) -> dict:
    """Returns {"types": {family: type}, "samples": {(name, labels): (value, raw_text)}}."""
    types, samples = {}, {}
    for number, line in enumerate(text.splitlines()):
        line = line.strip()
        if not line:
            continue
        if line.startswith("#"):
            parts = line.split()
            if len(parts) >= 4 and parts[1] == "TYPE":
                if parts[2] in types:
                    raise ParseError(f"line {number + 1}: repeated TYPE for {parts[2]}")
                types[parts[2]] = parts[3]
            continue
        match = SAMPLE.match(line)
        if not match:
            raise ParseError(f"line {number + 1}: unparsable sample")
        key = (match.group(1), _labels(match.group(3) or ""))
        if key in samples:
            raise ParseError(f"line {number + 1}: duplicate series {key}")
        raw = match.group(4)
        try:
            samples[key] = (parse_value(raw), raw)
        except ValueError as error:
            raise ParseError(f"line {number + 1}: invalid sample value") from error
    return {"types": types, "samples": samples}


def series(parsed: dict, name: str, **labels) -> list:
    """All (labels-dict, value, raw) of a metric name whose labels include the given ones."""
    out = []
    for (metric, label_items), (value, raw) in parsed["samples"].items():
        if metric != name:
            continue
        label_map = dict(label_items)
        if all(label_map.get(k) == v for k, v in labels.items()):
            out.append((label_map, value, raw))
    return out


def single(parsed: dict, name: str, **labels):
    found = series(parsed, name, **labels)
    if len(found) != 1:
        return None
    return found[0]
