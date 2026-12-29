"""Loading and authenticating the trusted driver's raw evidence (x2-evidence-v1).

Only raw observations enter here: HTTP exchanges captured at the evaluator's ingress proxy,
device and BlobStore logs, Kubernetes snapshots, OTLP spans, scans. Nothing produced by the
submission about itself is interpreted as a verdict.
"""
from __future__ import annotations

import base64
import json
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

from common import Incomplete, InfraError, field, sha_file, strict_json

MAX_INLINE = 256 << 20


class Evidence:
    def __init__(self, root, envelope, nonce, submission_sha, plan_sha, materials_sha):
        self.root = Path(root).resolve()
        self.data = envelope
        if envelope.get("format") != "x2-evidence-v1":
            raise InfraError("unsupported evidence format")
        if envelope.get("nonce") != nonce:
            raise InfraError("evidence nonce differs from this grader run")
        if envelope.get("submission_sha256") != submission_sha:
            raise InfraError("evidence was collected for another submission")
        if envelope.get("plan_sha256") != plan_sha:
            raise InfraError("evidence was collected with another plan")
        environment = field(envelope, "environment")
        if environment.get("evaluator_materials_sha256") != materials_sha:
            raise InfraError("collection used different evaluator materials")
        self.environment = environment
        self._checked = set()
        self._cases = {}

    def artifact(self, ref):
        if not isinstance(ref, dict) or not {"path", "sha256", "bytes"} <= set(ref):
            raise Incomplete("malformed artifact reference")
        relative = Path(ref["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise InfraError("artifact path escapes the evidence directory")
        path = self.root / relative
        for parent in [path, *path.parents]:
            if parent == self.root:
                break
            if parent.is_symlink():
                raise InfraError("symlink inside evidence: " + str(relative))
        if not path.is_file() or not path.resolve().is_relative_to(self.root):
            raise Incomplete("missing evidence artifact " + str(relative))
        identity = (str(relative), ref["sha256"], ref["bytes"])
        if identity not in self._checked:
            if path.stat().st_size != ref["bytes"] or sha_file(path) != ref["sha256"]:
                raise InfraError("evidence artifact digest mismatch: " + str(relative))
            self._checked.add(identity)
        return path

    def read(self, ref):
        path = self.artifact(ref)
        if ref["bytes"] > MAX_INLINE:
            raise Incomplete("artifact too large for inline reading: " + ref["path"])
        return path.read_bytes()

    def json(self, ref):
        return strict_json(self.read(ref))

    def jsonl(self, ref):
        path = self.artifact(ref)
        with path.open("rb") as stream:
            for number, line in enumerate(stream, 1):
                line = line.strip()
                if line:
                    try:
                        yield strict_json(line)
                    except ValueError as exc:
                        raise InfraError("malformed JSONL %s line %d: %s" % (ref["path"], number, exc)) from None

    def case(self, family, seed):
        key = "%s:%d" % (family, seed)
        if key not in self._cases:
            cases = field(self.data, "cases")
            if key not in cases:
                raise Incomplete("case not collected: " + key)
            raw = cases[key]
            if raw.get("family") != family or raw.get("seed") != seed:
                raise InfraError("case identity mismatch for " + key)
            self.artifact(field(raw, "raw_log"))
            self._cases[key] = Case(self, key, raw)
        return self._cases[key]


class Exchange:
    """One HTTP exchange observed by the evaluator's ingress proxy or client."""
    __slots__ = ("id", "op", "attempt", "endpoint", "credential", "method", "target", "path", "query",
                 "req_headers", "req_bytes", "req_sha256", "status", "resp_headers", "resp_bytes", "sse_times",
                 "start", "head", "end", "outcome", "sut_status", "sut_complete", "_req_json", "_resp_json", "_events")

    def __init__(self, record):
        self.id = field(record, "id")
        self.op = record.get("op")
        self.attempt = record.get("attempt", 1)
        self.endpoint = record.get("endpoint") or record.get("gateway")
        self.credential = field(record, "credential")
        self.method = field(record, "method")
        self.target = field(record, "target")
        parts = urlsplit(self.target)
        self.path = [unquote(p) for p in parts.path.split("/")[1:]]
        self.query = parse_qs(parts.query, keep_blank_values=True)
        self.req_headers = {k.lower(): v for k, v in (record.get("req_headers") or {}).items()}
        self.req_bytes = base64.b64decode(record["req_b64"], validate=True) if record.get("req_b64") is not None else None
        self.req_sha256 = record.get("req_sha256")
        self.status = record.get("status")
        self.resp_headers = {k.lower(): v for k, v in (record.get("resp_headers") or {}).items()}
        self.resp_bytes = base64.b64decode(record["resp_b64"], validate=True) if record.get("resp_b64") is not None else None
        self.sse_times = record.get("sse")
        self.start = field(record, "start_ns")
        self.head = record.get("head_ns")
        self.end = field(record, "end_ns")
        self.outcome = field(record, "outcome")
        self.sut_status = record.get("sut_status", self.status)
        self.sut_complete = bool(record.get("sut_complete", self.status is not None and self.outcome == "complete"))
        self._req_json = self._resp_json = self._events = None
        if not isinstance(self.start, int) or not isinstance(self.end, int) or self.end < self.start:
            raise InfraError("invalid exchange clock " + str(self.id))

    @property
    def tenant(self):
        return self.credential[7:] if self.credential.startswith("tenant:") else None

    @property
    def ok(self):
        return self.status is not None and 200 <= self.status < 300

    @property
    def complete(self):
        return self.outcome == "complete" and self.status is not None

    def header(self, name, default=None):
        return self.resp_headers.get(name.lower(), default)

    def req_header(self, name, default=None):
        return self.req_headers.get(name.lower(), default)

    @property
    def route(self):
        p, m = self.path, self.method
        if len(p) == 5 and p[:2] == ["v1", "collections"] and p[3] == "documents":
            return {"PUT": "ingest", "DELETE": "delete", "GET": "get_document"}.get(m, "other")
        if len(p) == 5 and p[:2] == ["v1", "collections"] and p[3] == "chunks" and m == "GET":
            return "get_chunk"
        if p == ["v1", "retrieve"] and m == "POST":
            return "retrieve"
        if p == ["v1", "answer"] and m == "POST":
            return "answer"
        if p == ["v1", "usage"] and m == "GET":
            return "usage"
        if p and p[0] == "admin":
            return "admin"
        if p in (["readyz"], ["livez"]):
            return "health"
        if p == ["metrics"]:
            return "metrics"
        return "other"

    @property
    def collection(self):
        return self.path[2] if len(self.path) == 5 else None

    @property
    def resource(self):
        return self.path[4] if len(self.path) == 5 else None

    def request_json(self):
        if self._req_json is None:
            if self.req_bytes is None:
                raise Incomplete("request body not retained for " + self.id)
            self._req_json = strict_json(self.req_bytes)
        return self._req_json

    def response_json(self):
        if self._resp_json is None:
            if self.resp_bytes is None:
                raise Incomplete("response body not retained for " + self.id)
            self._resp_json = strict_json(self.resp_bytes) if self.resp_bytes else None
        return self._resp_json

    def obj(self):
        """The response body as a JSON object; a SUT body of another shape is a violation."""
        body = self.response_json()
        if not isinstance(body, dict):
            from common import Violation
            raise Violation("%s: response body is not a JSON object" % self.id)
        return body

    def error(self):
        """The error object of a complete error response, None for success, raises if malformed."""
        if self.ok:
            return None
        body = self.response_json()
        if not isinstance(body, dict) or not isinstance(body.get("error"), dict):
            return {}
        return body["error"]

    @property
    def is_stream(self):
        return self.ok and self.header("content-type", "").startswith("text/event-stream")

    def events(self):
        """Parsed SSE events [(name, data, t_ns)] from the raw body; times from the proxy log."""
        if self._events is None:
            if self.resp_bytes is None:
                raise Incomplete("stream body not retained for " + self.id)
            text = self.resp_bytes.decode("utf-8")
            parsed, name, data = [], "message", []
            for line in text.replace("\r\n", "\n").split("\n"):
                if line == "":
                    if data:
                        parsed.append((name, "\n".join(data)))
                    name, data = "message", []
                elif line.startswith("event:"):
                    name = line[6:].strip()
                elif line.startswith("data:"):
                    data.append(line[5:][1:] if line[5:].startswith(" ") else line[5:])
            times = self.sse_times or []
            if len(times) != len(parsed):
                raise InfraError("SSE timing log does not match the raw stream of " + self.id)
            events = []
            for (name, data), stamp in zip(parsed, times):
                if stamp.get("event") != name:
                    raise InfraError("SSE timing log event names differ for " + self.id)
                events.append((name, strict_json(data), stamp["t_ns"]))
            self._events = events
        return self._events


class Op:
    __slots__ = ("id", "kind", "tenant", "purpose", "doc", "special", "query", "session", "scheduled", "key",
                 "request_id", "attempts", "extra")

    def __init__(self, record):
        self.id = field(record, "op")
        self.kind = field(record, "kind")
        self.tenant = record.get("tenant")
        self.purpose = record.get("purpose", "load")
        self.doc = record.get("doc")
        self.special = record.get("special")
        self.query = record.get("query")
        self.session = record.get("session")
        self.scheduled = record.get("scheduled_ns")
        self.key = record.get("idempotency_key")
        self.request_id = record.get("request_id")
        self.attempts = list(field(record, "attempts"))
        self.extra = record.get("extra") or {}


class Case:
    def __init__(self, evidence, key, raw):
        self.evidence, self.key, self.raw = evidence, key, raw
        self.family, self.seed = raw["family"], raw["seed"]
        self._exchanges = self._ops = None
        self._cache = {}

    def get(self, name, default=None):
        return self.raw.get(name, default)

    def need(self, name):
        return field(self.raw, name)

    @property
    def exchanges(self):
        if self._exchanges is None:
            records = [Exchange(r) for r in self.evidence.jsonl(self.need("exchanges"))]
            records.sort(key=lambda x: (x.start, x.id))
            by_id = {x.id: x for x in records}
            if len(by_id) != len(records):
                raise InfraError("duplicate exchange identifiers in " + self.key)
            self.by_id, self._exchanges = by_id, records
        return self._exchanges

    @property
    def ops(self):
        if self._ops is None:
            self.exchanges
            ops = {}
            for record in self.evidence.jsonl(self.need("ops")):
                op = Op(record)
                if op.id in ops:
                    raise InfraError("duplicate operation " + op.id)
                if len(set(op.attempts)) != len(op.attempts):
                    raise InfraError("operation %s lists one captured attempt more than once" % op.id)
                for attempt in op.attempts:
                    if attempt not in self.by_id or self.by_id[attempt].op != op.id:
                        raise InfraError("operation %s lists an unknown or foreign attempt %s" % (op.id, attempt))
                ops[op.id] = op
            self._ops = ops
        return self._ops

    def attempts(self, op):
        return [self.by_id[a] for a in op.attempts]

    def purpose(self, prefix):
        return [op for op in self.ops.values() if op.purpose == prefix or op.purpose.startswith(prefix + ":")]

    def jsonl(self, name):
        return list(self.evidence.jsonl(self.need(name)))

    def cached(self, name, build):
        if name not in self._cache:
            self._cache[name] = build()
        return self._cache[name]

    def fault(self, kind):
        faults = [f for f in self.need("faults") if f.get("kind") == kind]
        if not faults:
            raise Incomplete("fault %s not recorded in %s" % (kind, self.key))
        for fault in faults:
            if not isinstance(fault.get("start_ns"), int) or not isinstance(fault.get("end_ns"), int):
                raise InfraError("fault without clock in " + self.key)
        return faults

    def wall_ms(self, mono_ns):
        return (mono_ns + self.need("wall_offset_ns")) // 1_000_000

    def mono_from_wall_ms(self, wall_ms):
        return wall_ms * 1_000_000 - self.need("wall_offset_ns")


def json_line(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))
