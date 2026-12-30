"""Minimal parser for the Prometheus text exposition format 0.0.4."""

from __future__ import annotations

import re
from dataclasses import dataclass, field

_SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)(\s+\d+)?$')
_LABEL = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*,?')


@dataclass
class Exposition:
    types: dict[str, str] = field(default_factory=dict)
    samples: list[tuple[str, dict[str, str], float]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def get(self, name: str, **labels: str) -> float | None:
        for n, ls, v in self.samples:
            if n == name and all(ls.get(k) == val for k, val in labels.items()):
                return v
        return None

    def series(self, name: str) -> list[tuple[dict[str, str], float]]:
        return [(ls, v) for n, ls, v in self.samples if n == name]

    def label_names(self, name: str) -> set[str]:
        out: set[str] = set()
        for n, ls, _ in self.samples:
            if n == name:
                out |= set(ls)
        return out


def parse(text: str) -> Exposition:
    e = Exposition()
    for i, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        if line.startswith("#"):
            parts = line.split(None, 3)
            if len(parts) >= 4 and parts[1] == "TYPE":
                e.types[parts[2]] = parts[3].strip()
            continue
        m = _SAMPLE.match(line)
        if not m:
            e.errors.append(f"line {i}: cannot parse {line[:80]!r}")
            continue
        name, _, lbl, val = m.group(1), m.group(2), m.group(3), m.group(4)
        labels: dict[str, str] = {}
        if lbl:
            pos = 0
            while pos < len(lbl):
                lm = _LABEL.match(lbl, pos)
                if not lm:
                    e.errors.append(f"line {i}: bad labels {lbl[:80]!r}")
                    break
                labels[lm.group(1)] = lm.group(2).encode().decode("unicode_escape")
                pos = lm.end()
        try:
            v = float(val)
        except ValueError:
            e.errors.append(f"line {i}: bad value {val!r}")
            continue
        e.samples.append((name, labels, v))
    return e
