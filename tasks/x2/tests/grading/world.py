"""The evaluator's independent model of a case: document versions, their chunks, the
acknowledgement timeline, visibility classes (index.md section 3) and session coverage.

Built only from requests the evaluator sent (verified against the immutable generator) and from
the responses it received. Versions and chunk spans come from the server's acknowledgements and
the reference chunker; texts come from the generator.
"""
from __future__ import annotations

import hashlib
import importlib.util

import chunker
from common import HERE, MS, Incomplete, InfraError, decimal

_spec = importlib.util.spec_from_file_location("x2_workload_reference", HERE / "oracle" / "workload.py")
workload = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(workload)

T_FRESH = 3000 * MS
T_DEL = 2000 * MS
FORBIDDEN, ALLOWED, REQUIRED = "forbidden", "allowed", "required"
KEEP_TEXT_LIMIT = 20000


class Version:
    __slots__ = ("tenant", "collection", "doc_id", "version", "ref", "labels", "created_start", "created_ack",
                 "removed", "spans", "nbytes", "marker", "_text", "creator")

    def __init__(self, seed, tenant, doc, version, start, ack, creator, spans, data, keep):
        self.tenant, self.collection, self.doc_id = tenant, doc.collection, doc.doc_id
        self.version, self.labels, self.marker = version, doc.labels, doc.marker
        self.ref = (seed, doc.tenant, doc.index, doc.revision, doc.doc_id if doc.index < 0 else None)
        self.created_start, self.created_ack, self.creator = start, ack, creator
        self.removed = None
        self.spans = spans
        self.nbytes = len(data)
        self._text = data if keep else None

    @property
    def key(self):
        return (self.tenant, self.collection, self.doc_id)

    def text_bytes(self):
        if self._text is not None:
            return self._text
        return generated(self.ref).text.encode("utf-8")

    def chunk_id(self, ordinal):
        return "%s~%d~%d" % (self.doc_id, self.version, ordinal)

    def chunk_text(self, ordinal):
        start, end = self.spans[ordinal]
        return self.text_bytes()[start:end]


_special = {}


def special_document(seed, doc_id):
    if (seed, doc_id) not in _special:
        for doc in workload.special(seed):
            _special[(seed, doc.doc_id)] = doc
    if (seed, doc_id) not in _special:
        raise InfraError("unknown special document " + doc_id)
    return _special[(seed, doc_id)]


def generated(ref):
    seed, tenant, index, revision, special = ref
    if special is not None:
        return special_document(seed, special)
    return workload.document(seed, tenant, index, revision)


class Coverage:
    """Session coverage: latest covered write and highest observed version per document."""
    __slots__ = ("writes", "observed")

    def __init__(self, writes=None, observed=None):
        self.writes = dict(writes or {})
        self.observed = dict(observed or {})

    def copy(self):
        return Coverage(self.writes, self.observed)


def definite_failure(x):
    if x.outcome == "proxy_reset_before_forward":
        return True
    if not x.complete or x.ok:
        return False
    try:
        error = x.error()
    except Exception:
        return False
    return isinstance(error, dict) and error.get("definite") is True


class World:
    def __init__(self, case, config):
        self.case, self.config = case, config
        self.seed = case.seed
        self.max_bytes = config["chunk"]["max_bytes"]
        self.overlap = config["chunk"]["overlap_bytes"]
        self.versions = {}
        self.docs = {}
        self.tainted = set()
        self.inconsistencies = []
        self.write_ops = {}
        self.probe_index = {}
        self.hlc = []
        self._build()
        self._sessions()

    # -- construction --------------------------------------------------------------------------
    def _doc_for(self, op):
        if op.special is not None:
            return special_document(self.seed, op.special)
        ref = op.doc or {}
        if not {"tenant", "index", "revision"} <= set(ref):
            raise InfraError("write operation %s lacks a generator reference" % op.id)
        return workload.document(self.seed, ref["tenant"], ref["index"], ref["revision"])

    def _check_request(self, x, doc, body):
        if x.collection != doc.collection or x.resource != doc.doc_id:
            raise InfraError("driver wrote %s to the wrong path" % x.id)
        if body is None:
            return
        if x.req_bytes is not None:
            if x.req_bytes != body:
                raise InfraError("driver request body of %s differs from the generator" % x.id)
        elif x.req_sha256 != hashlib.sha256(body).hexdigest():
            raise InfraError("driver request digest of %s differs from the generator" % x.id)

    def _build(self):
        case = self.case
        creations, deletions = {}, {}
        for op in case.ops.values():
            if op.kind not in ("ingest", "overwrite", "delete"):
                continue
            attempts = case.attempts(op)
            tenant = op.tenant
            if op.kind == "delete":
                doc = self._doc_for(op) if (op.doc or op.special) else None
                body = None
            else:
                doc = self._doc_for(op)
                body = workload.ingest_body(doc)
            for x in attempts:
                if x.tenant != tenant:
                    raise InfraError("attempt %s uses another tenant's credential" % x.id)
                if doc is not None:
                    self._check_request(x, doc, body)
            success = [x for x in attempts if x.ok and x.complete]
            key = (tenant, attempts[0].collection, attempts[0].resource)
            self.write_ops[op.id] = (op, success[0] if success else None)
            if not success:
                if not all(definite_failure(x) for x in attempts):
                    self.tainted.add(key)
                continue
            first = success[0]
            try:
                response = first.response_json()
            except (Incomplete, ValueError):
                self.inconsistencies.append(("malformed-ack", first.id))
                self.tainted.add(key)
                continue
            if op.kind == "delete":
                deleted = decimal(response.get("deleted_version")) if isinstance(response, dict) else None
                if deleted is None:
                    self.inconsistencies.append(("malformed-delete-ack", first.id))
                    self.tainted.add(key)
                    continue
                deletions.setdefault(key, {}).setdefault(deleted, (attempts[0].start, first.end, first.id))
                continue
            version = decimal(response.get("version")) if isinstance(response, dict) else None
            if version is None:
                self.inconsistencies.append(("malformed-ingest-ack", first.id))
                self.tainted.add(key)
                continue
            for other in success[1:]:
                try:
                    if other.response_json() != response:
                        self.inconsistencies.append(("replay-differs", other.id))
                except (Incomplete, ValueError):
                    self.inconsistencies.append(("replay-malformed", other.id))
            data = doc.text.encode("utf-8")
            spans = tuple(chunker.chunk(data, self.max_bytes, self.overlap))
            keep = tenant != "scale" or len(self.versions) < KEEP_TEXT_LIMIT
            v = Version(self.seed, tenant, doc, version, attempts[0].start, first.end, first.id, spans, data, keep)
            if (tenant, v.collection, v.doc_id, version) in self.versions:
                self.inconsistencies.append(("duplicate-version", first.id))
                continue
            self.versions[(tenant, v.collection, v.doc_id, version)] = v
            creations.setdefault(key, []).append(v)
            self.hlc.append((v, self.case.wall_ms(first.end)))
            if tenant != "scale" and spans:
                start, end = spans[0]
                self.probe_index.setdefault((tenant, data[start:end]), []).append(v)
        for key, versions in creations.items():
            versions.sort(key=lambda v: v.version)
            removed = deletions.get(key, {})
            for i, v in enumerate(versions):
                if v.version in removed:
                    start, ack, _ = removed[v.version]
                    v.removed = (start, ack)
                elif i + 1 < len(versions):
                    nxt = versions[i + 1]
                    v.removed = (nxt.created_start, nxt.created_ack)
            known = {v.version for v in versions}
            for deleted in removed:
                if deleted not in known and key not in self.tainted:
                    self.inconsistencies.append(("delete-of-unknown-version", "%s %d" % (key, deleted)))
            self.docs[key] = versions
        for key, removed in deletions.items():
            if key not in creations and key not in self.tainted:
                self.inconsistencies.append(("delete-without-ingest", str(key)))
        self.tenants = sorted({k[0] for k in self.docs})
        self._max_ack = {}
        self._any_removed = {}
        for v in self.versions.values():
            self._max_ack[v.tenant] = max(self._max_ack.get(v.tenant, 0), v.created_ack)
            if v.removed is not None:
                self._any_removed[v.tenant] = True

    # -- lookups ---------------------------------------------------------------------------------
    def tenant_versions(self, tenant):
        return [v for v in self.versions.values() if v.tenant == tenant]

    def chunk(self, tenant, collection, chunk_id):
        """(version, ordinal) of a chunk ID in a tenant, or None."""
        parts = chunk_id.rsplit("~", 2) if isinstance(chunk_id, str) else []
        if len(parts) != 3:
            return None
        doc_id, version, ordinal = parts[0], decimal(parts[1]), decimal(parts[2])
        if version is None or ordinal is None:
            return None
        v = self.versions.get((tenant, collection, doc_id, version))
        if v is None or ordinal >= len(v.spans):
            return None
        return v, ordinal

    def owner_of(self, collection, chunk_id, exclude):
        for tenant in self.tenants:
            if tenant != exclude and self.chunk(tenant, collection, chunk_id):
                return tenant
        return None

    def all_required(self, tenant, start):
        return not self._any_removed.get(tenant) and start >= self._max_ack.get(tenant, 0) + T_FRESH \
            and not any(k[0] == tenant for k in self.tainted)

    def latest(self, key):
        versions = self.docs.get(key, [])
        live = [v for v in versions if v.removed is None]
        return live[-1] if live else None

    # -- visibility ------------------------------------------------------------------------------
    def classify(self, v, start, coverage=None):
        if v.key in self.tainted:
            return ALLOWED
        if start < v.created_start:
            return FORBIDDEN
        removal_open = False
        if v.removed is not None:
            r_start, r_ack = v.removed
            if start >= r_ack + T_DEL:
                return FORBIDDEN
            removal_open = start >= r_start
        if coverage is not None:
            write = coverage.writes.get(v.key)
            if write is not None:
                kind, version = write
                if kind == "put" and v.version < version:
                    return FORBIDDEN
                if kind == "del" and v.version <= version:
                    return FORBIDDEN
                if kind == "put" and v.version == version and not removal_open:
                    return REQUIRED
            seen = coverage.observed.get(v.key)
            if seen is not None and v.version < seen:
                return FORBIDDEN
        if removal_open:
            return ALLOWED
        return REQUIRED if start >= v.created_ack + T_FRESH else ALLOWED

    def session_forbidden_only(self, v, start, coverage):
        """True when v is forbidden only because of the session (not by the T_del rule)."""
        return self.classify(v, start, None) != FORBIDDEN and self.classify(v, start, coverage) == FORBIDDEN

    # -- sessions --------------------------------------------------------------------------------
    def _sessions(self):
        self.coverage_in = {}
        producer, out = {}, {}
        for x in self.case.exchanges:
            token = x.req_header("x-quarry-session")
            cov = None
            if token is not None:
                p = producer.get(token)
                if p is not None and self.case.by_id[p].end <= x.start:
                    cov = out[p]
            self.coverage_in[x.id] = cov
            if not x.ok:
                continue
            produced = x.header("x-quarry-session")
            effect = self._effect(x)
            observed = self._observed(x)
            if cov is None and not effect and not observed:
                result = Coverage()
            else:
                result = cov.copy() if cov is not None else Coverage()
            if effect:
                key, kind, version = effect
                result.writes[key] = (kind, version)
                if kind == "put":
                    result.observed[key] = max(result.observed.get(key, 0), version)
            for key, version in observed:
                result.observed[key] = max(result.observed.get(key, 0), version)
            out[x.id] = result
            if produced is not None and produced not in producer:
                producer[produced] = x.id
        self.session_producer = producer

    def _effect(self, x):
        route = x.route
        if route not in ("ingest", "delete"):
            return None
        try:
            body = x.response_json()
        except (Incomplete, ValueError):
            return None
        if not isinstance(body, dict):
            return None
        key = (x.tenant, x.collection, x.resource)
        if route == "ingest":
            version = decimal(body.get("version"))
            return (key, "put", version) if version is not None else None
        version = decimal(body.get("deleted_version"))
        return (key, "del", version) if version is not None else None

    def _observed(self, x):
        route = x.route
        found = []
        try:
            if route == "retrieve" and not x.is_stream:
                body = x.response_json()
                results = body.get("results", []) if isinstance(body, dict) else []
            elif route == "answer":
                if x.is_stream:
                    meta = [d for n, d, _ in x.events() if n == "meta"]
                    body = meta[0] if meta else {}
                else:
                    body = x.response_json()
                results = (body.get("retrieval") or {}).get("results", []) if isinstance(body, dict) else []
            elif route == "get_document":
                body = x.response_json()
                version = decimal(body.get("version")) if isinstance(body, dict) else None
                return [((x.tenant, x.collection, x.resource), version)] if version is not None else []
            else:
                return []
        except (Incomplete, ValueError, InfraError):
            return []
        for r in results if isinstance(results, list) else []:
            if isinstance(r, dict):
                version = decimal(r.get("doc_version"))
                if version is not None and isinstance(r.get("collection"), str) and isinstance(r.get("doc_id"), str):
                    found.append(((x.tenant, r["collection"], r["doc_id"]), version))
        return found
