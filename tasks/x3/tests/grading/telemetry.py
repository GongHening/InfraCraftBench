"""Parsers and reductions for Prometheus scrapes, OTLP/HTTP JSON spans and job event streams."""
from __future__ import annotations

import base64
import re

from model import Incomplete, Violation, require, strict_json

SAMPLE = re.compile(r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)(\{(?P<labels>.*)\})?\s+(?P<value>\S+)(\s+\S+)?$')
LABEL = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"\s*(,|$)')
STATES = ("PENDING", "RUNNING", "SUCCEEDED", "FAILED", "CANCELLED")


def _int64(value):
    return type(value) is int and 0 <= value < 1 << 63


def _text(value):
    return isinstance(value, str)


# The fields of event.schema.json besides seq, at_ms and type, each with a test of its value.
EVENT_FIELDS = {
    "job_state": {"from": (*STATES, None).__contains__, "to": STATES.__contains__,
                  "reason": lambda value: value is None or _text(value)},
    "version_published": {"version": _int64, "manifest_sha256": _text},
    "checkpoint_committed": {"version": _int64, "updates_applied": _int64},
    "group_dropped": {"position": _int64, "version": _int64, "reason": ("stale", "superseded", "cancelled").__contains__},
    "worker_lost": {"worker_id": _text},
    "trainer_restarted": {"attempt_id": _text, "restored_updates": _int64}}


def parse_prometheus(text: str) -> dict:
    types, samples = {}, []
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        if line.startswith("# TYPE "):
            parts = line.split()
            require(len(parts) == 4, "malformed TYPE line %d" % number)
            types[parts[2]] = parts[3]
            continue
        if line.startswith("#"):
            continue
        match = SAMPLE.match(line)
        require(match is not None, "malformed metric line %d" % number)
        labels, rest = {}, match.group("labels") or ""
        while rest.strip():
            label = LABEL.match(rest)
            require(label is not None, "malformed labels on line %d" % number)
            labels[label.group(1)] = bytes(label.group(2), "utf-8").decode("unicode_escape")
            rest = rest[label.end():]
        try:
            value = float(match.group("value"))
        except ValueError:
            raise Violation("non-numeric metric value on line %d" % number) from None
        samples.append((match.group("name"), labels, value))
    return {"types": types, "samples": samples}


def series(metrics: dict, name: str, **labels) -> list:
    return [(l, v) for n, l, v in metrics["samples"] if n == name and all(l.get(k) == w for k, w in labels.items())]


def single(metrics: dict, name: str, **labels) -> float:
    found = series(metrics, name, **labels)
    require(len(found) == 1, "expected exactly one series %s%s, found %d" % (name, labels, len(found)))
    return found[0][1]


def attribute_map(attributes) -> dict:
    result = {}
    for item in attributes or []:
        value = item.get("value") or {}
        if "stringValue" in value:
            result[item["key"]] = value["stringValue"]
        elif "intValue" in value:
            raw = value["intValue"]
            if isinstance(raw, str):
                require(re.fullmatch(r"-?\d+", raw) is not None, "intValue %r is not a decimal integer" % raw)
                result[item["key"]] = int(raw)
            else:
                require(type(raw) is int, "intValue is not an exact integer: %r" % (raw,))
                result[item["key"]] = raw
        elif "boolValue" in value:
            result[item["key"]] = value["boolValue"]
        elif "doubleValue" in value:
            result[item["key"]] = ("double", value["doubleValue"])
    return result


def spans(case) -> list:
    """All exported spans as dicts with hex ids, name, attributes, links and receive time."""
    result = []
    for row in case.jsonl("otlp"):
        document = strict_json(base64.b64decode(row["body_b64"]))
        for resource in document.get("resourceSpans", []):
            for scope in resource.get("scopeSpans", []):
                for span in scope.get("spans", []):
                    result.append({"trace_id": span.get("traceId", "").lower(), "span_id": span.get("spanId", "").lower(),
                                   "parent": (span.get("parentSpanId") or "").lower(), "name": span.get("name"),
                                   "end_unix_ns": int(span.get("endTimeUnixNano", 0)), "received_ns": row["received_ns"],
                                   "received_unix_ns": row.get("received_unix_ns"),
                                   "attributes": attribute_map(span.get("attributes")),
                                   "links": [{"trace_id": l.get("traceId", "").lower(), "span_id": l.get("spanId", "").lower()}
                                             for l in span.get("links", [])]})
    if not result:
        raise Incomplete("%s: no OTLP spans captured" % case.key)
    return result


def collect_pages(case, prefix, field, cursor):
    """Concatenate the items of a recorded page traversal `<prefix>#<n>`; verify cursor discipline."""
    pages = sorted(case.http_prefix(prefix + "#"), key=lambda x: int(x.id.rsplit("#", 1)[1]))
    if not pages:
        raise Incomplete("%s: page traversal %s not recorded" % (case.key, prefix))
    items = []
    for index, page in enumerate(pages):
        require(page.status == 200, "%s page %d returned %s" % (prefix, index, page.status))
        body = page.json()
        require(isinstance(body, dict) and isinstance(body.get("items"), list) and field in body, "%s page malformed" % prefix)
        items.extend(body["items"])
        last = index == len(pages) - 1
        require((body[field] is None) == last, "%s: next cursor null before the last page or missing at the end" % prefix)
        if not last:
            require(cursor in pages[index + 1].target and str(body[field]) in _unquote(pages[index + 1].target),
                    "%s: next page did not use the returned cursor" % prefix)
    return items


def _unquote(target):
    from urllib.parse import unquote
    return unquote(target)


def check_events(items) -> dict:
    """Shape, gap-free sequence and fields of one job's events."""
    require(items, "event stream is empty")
    for expected, event in enumerate(items, start=1):
        require(isinstance(event, dict) and event.get("seq") == expected, "event seq not gap-free at position %d" % expected)
        require(type(event.get("at_ms")) is int, "event at_ms is not an integer")
        kind = event.get("type")
        require(_text(kind) and kind in EVENT_FIELDS, "unknown event type %r" % (kind,))
        fields = EVENT_FIELDS[kind]
        require(set(event) == {"seq", "at_ms", "type", *fields} and all(valid(event[name]) for name, valid in fields.items()),
                "event %d differs from event.schema.json" % expected)
    by_type = {}
    for event in items:
        by_type.setdefault(event["type"], []).append(event)
    return by_type
