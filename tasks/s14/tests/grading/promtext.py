"""Strict parser for the Prometheus text exposition format 0.0.4 and the S14 label contract."""
import re

NAME = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
LABEL = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
PREFIXES = ("lf_", "process_", "go_")
OUTCOMES = {"hit", "miss", "partial", "ok", "error", "rejected", "queued", "admitted", "evicted", "revoked"}
ROUTES = {"/v1/chat/completions", "/v1/whoami", "/v1/usage", "/v1/audit/shared-hits", "/v1/generate", "/admin",
          "/internal", "/healthz", "/readyz", "/metrics", "other"}
REASONS = {"quota", "capacity", "republish", "unpublish", "flush", "reset", "pressure"}
ERROR_CODES = {"invalid_request", "invalid_api_key", "key_revoked", "permission_denied", "model_not_found",
               "prompt_not_found", "not_found", "rate_limited", "overloaded", "auth_unavailable", "internal"}
NUMBER = re.compile(r"[-+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][-+]?[0-9]+)?")


class ParseError(ValueError):
    pass


def _labels(text, line):
    labels = {}
    i = 0
    while i < len(text):
        match = LABEL.match(text, i)
        if not match:
            raise ParseError("bad label name: " + line)
        name = match.group(0)
        i = match.end()
        if text[i:i + 2] != '="':
            raise ParseError("bad label syntax: " + line)
        i += 2
        value = []
        while True:
            if i >= len(text):
                raise ParseError("unterminated label value: " + line)
            ch = text[i]
            if ch == "\\":
                nxt = text[i + 1:i + 2]
                value.append({"n": "\n", "\\": "\\", '"': '"'}.get(nxt, "\\" + nxt))
                i += 2
                continue
            if ch == '"':
                i += 1
                break
            value.append(ch)
            i += 1
        if name in labels:
            raise ParseError("duplicate label: " + line)
        labels[name] = "".join(value)
        if i < len(text):
            if text[i] != ",":
                raise ParseError("expected ',' between labels: " + line)
            i += 1
    return labels


def parse(body):
    """Returns [(name, labels, value)]; raises ParseError on malformed input."""
    samples = []
    for raw in body.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = NAME.match(line)
        if not match:
            raise ParseError("bad metric name: " + line)
        name = match.group(0)
        rest = line[match.end():]
        labels = {}
        if rest.startswith("{"):
            end = rest.rfind("}")
            if end < 0:
                raise ParseError("unterminated labels: " + line)
            labels = _labels(rest[1:end], line)
            rest = rest[end + 1:]
        fields = rest.split()
        if not fields or len(fields) > 2:
            raise ParseError("bad sample: " + line)
        value = fields[0]
        if value not in ("NaN", "+Inf", "-Inf") and not NUMBER.fullmatch(value):
            raise ParseError("bad value: " + line)
        samples.append((name, labels, value))
    return samples


def violations(samples, tenants, front_nodes, device_nodes, models):
    """Label contract of interfaces/metrics.md; returns a list of human-readable violations."""
    problems = []
    for name, labels, _ in samples:
        if not name.startswith(PREFIXES):
            problems.append("metric prefix: " + name)
        for label, value in labels.items():
            ok = True
            if label == "tenant":
                ok = value in tenants or value == "none"
            elif label == "namespace":
                ok = value in ("tenant", "shared")
            elif label == "model":
                ok = value in models
            elif label == "outcome":
                ok = value in OUTCOMES
            elif label == "code":
                ok = bool(re.fullmatch(r"[1-5][0-9][0-9]", value)) or value in ERROR_CODES
            elif label == "replica":
                ok = value in front_nodes
            elif label == "device":
                ok = value in device_nodes
            elif label == "route":
                ok = value in ROUTES
            elif label == "reason":
                ok = value in REASONS
            elif label == "le":
                ok = value == "+Inf" or bool(NUMBER.fullmatch(value))
            elif label == "quantile":
                ok = bool(NUMBER.fullmatch(value)) and 0.0 <= float(value) <= 1.0
            else:
                problems.append("label name %s on %s" % (label, name))
                continue
            if not ok:
                problems.append("label %s=%r on %s" % (label, value, name))
    return problems
