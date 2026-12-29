"""Strict-enough parser for Prometheus text exposition 0.0.4 (evaluator side)."""
from __future__ import annotations

import math
import re

SAMPLE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)(\s+-?\d+)?$')
LABEL = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"\s*(,|$)')


class Exposition:
    def __init__(self, text: str):
        self.types: dict[str, str] = {}
        self.samples: list[tuple[str, dict[str, str], float]] = []
        series_keys = set()
        for number, line in enumerate(text.splitlines(), 1):
            if not line.strip():
                continue
            if line.startswith("# TYPE "):
                parts = line.split()
                if len(parts) != 4:
                    raise ValueError(f"line {number}: malformed TYPE")
                if parts[2] in self.types:
                    raise ValueError(f"line {number}: duplicate TYPE for {parts[2]}")
                self.types[parts[2]] = parts[3]
                continue
            if line.startswith("#"):
                continue
            match = SAMPLE.match(line)
            if not match:
                raise ValueError(f"line {number}: malformed sample")
            name, _, body, value, _ = match.groups()
            labels: dict[str, str] = {}
            if body:
                position = 0
                while position < len(body):
                    label = LABEL.match(body, position)
                    if not label:
                        raise ValueError(f"line {number}: malformed labels")
                    raw = label.group(2)
                    key = label.group(1)
                    if key in labels:
                        raise ValueError(f"line {number}: duplicate label {key}")
                    labels[key] = raw.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")
                    position = label.end()
            number_value = float(value)
            if math.isnan(number_value):
                raise ValueError(f"line {number}: NaN sample")
            series_key = name, frozenset(labels.items())
            if series_key in series_keys:
                raise ValueError(f"line {number}: duplicate series {name}")
            series_keys.add(series_key)
            self.samples.append((name, labels, number_value))

    def family_of(self, sample_name: str) -> str:
        for suffix in ("_bucket", "_sum", "_count"):
            if sample_name.endswith(suffix) and self.types.get(sample_name[: -len(suffix)]) == "histogram":
                return sample_name[: -len(suffix)]
        return sample_name

    def series(self, name: str) -> list[tuple[dict[str, str], float]]:
        return [(labels, value) for sample, labels, value in self.samples if sample == name]

    def value(self, name: str, **labels) -> float | None:
        for sample, sample_labels, value in self.samples:
            if sample == name and sample_labels == labels:
                return value
        return None

    def label_names(self, family: str) -> set[frozenset]:
        return {frozenset(k for k in labels if k != "le") for sample, labels, _ in self.samples
                if self.family_of(sample) == family}
