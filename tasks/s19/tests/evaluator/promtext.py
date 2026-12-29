"""Minimal Prometheus text-exposition (0.0.4) parser for evaluator comparisons."""
from __future__ import annotations

import math
import re

NAME = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")


class ExpositionError(ValueError):
    pass


def _labels(text: str, start: int):
    labels, i = {}, start
    while True:
        while i < len(text) and text[i] in " \t,":
            i += 1
        if i < len(text) and text[i] == "}":
            return labels, i + 1
        match = NAME.match(text, i)
        if not match:
            raise ExpositionError("bad label name")
        key = match.group(0)
        i = match.end()
        if text[i:i + 2] != "=\"":
            raise ExpositionError("bad label syntax")
        i += 2
        value = []
        while i < len(text) and text[i] != "\"":
            if text[i] == "\\" and i + 1 < len(text):
                value.append({"n": "\n", "\\": "\\", "\"": "\""}.get(text[i + 1], text[i + 1]))
                i += 2
            else:
                value.append(text[i])
                i += 1
        if i >= len(text):
            raise ExpositionError("unterminated label value")
        if key in labels:
            raise ExpositionError("duplicate label " + key)
        labels[key] = "".join(value)
        i += 1


def parse(text: str) -> dict:
    """{family: {"type": str|None, "samples": [(name, labels, value)]}}."""
    families = {}
    types = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#"):
            parts = line.split(None, 3)
            if len(parts) >= 4 and parts[1] == "TYPE":
                if parts[2] in types:
                    raise ExpositionError("duplicate TYPE for " + parts[2])
                types[parts[2]] = parts[3].strip()
            continue
        match = NAME.match(line)
        if not match:
            raise ExpositionError("bad sample line: " + line[:80])
        name, i = match.group(0), match.end()
        labels = {}
        if i < len(line) and line[i] == "{":
            labels, i = _labels(line, i + 1)
        fields = line[i:].split()
        if not fields or len(fields) > 2:
            raise ExpositionError("bad sample value: " + line[:80])
        try:
            value = float(fields[0])
        except ValueError as error:
            raise ExpositionError("non-numeric sample: " + line[:80]) from error
        family = name
        for suffix in ("_total", "_bucket", "_sum", "_count"):
            if name.endswith(suffix) and name[:-len(suffix)] in types and name not in types:
                family = name[:-len(suffix)]
        families.setdefault(family, {"type": None, "samples": []})["samples"].append((name, labels, value))
    for name, kind in types.items():
        families.setdefault(name, {"type": None, "samples": []})["type"] = kind
    return families


def value(families: dict, name: str, **labels):
    """The unique finite sample of `name` whose labels include `labels`, or None."""
    family = families.get(name)
    if family is None:
        return None
    matches = [v for sample, have, v in family["samples"]
               if sample == name and all(have.get(k) == str(w) for k, w in labels.items())]
    if len(matches) != 1 or not math.isfinite(matches[0]):
        return None
    return matches[0]
