"""Independent analysis of retrieval and answer responses against the world model.

For every successful retrieve or answer the evaluator checks each result (tenant ownership,
visibility class, filter, offsets, text, exact score), the ordering, and recall@k against the
exact neighbors over required chunks plus the allowed chunks the response returned
(index.md section 6). Answers are additionally rebuilt into prompts and compared with the
SimAccel oracle (prompt.md).
"""
from __future__ import annotations

from common import NS, Incomplete, InfraError, canonical_json, decimal
from embedder import Universe
from prompt import fitting_prefix, messages
from world import ALLOWED, FORBIDDEN, REQUIRED, workload

KNOWN_MODELS = ("hng-128-v1", "hng-128-v2")


class Context:
    """Shared per-case machinery: world model, embeddings, universes, configuration, oracle."""

    def __init__(self, case, world, embedder, config, oracle_factory=None):
        self.case, self.world, self.embedder, self.config = case, world, embedder, config
        self._oracle_factory = oracle_factory
        self._universes = {}
        self._analyses = {}

    @property
    def oracle(self):
        """The SimAccel oracle bridge, created on first use (None when not configured)."""
        return self._oracle_factory() if self._oracle_factory is not None else None

    def universe(self, tenant, model):
        key = (tenant, model)
        if key not in self._universes:
            self._universes[key] = Universe(self.embedder, model, self.world.tenant_versions(tenant))
        return self._universes[key]

    def analysis(self, x):
        if x.id not in self._analyses:
            self._analyses[x.id] = analyze(self, x)
        return self._analyses[x.id]

    def confirmed_replay(self, x):
        """Require a matching completed execution in the ingress log before reusing its result."""
        if x.header("idempotent-replay") != "true" or self.case is None:
            return False
        key = x.req_header("idempotency-key")
        if not (key and x.tenant and x.complete and x.sut_complete and x.status == x.sut_status == 200):
            return False
        for old in self.case.exchanges:
            if (old.id != x.id and old.sut_complete
                    and old.sut_status == 200 and old.header("idempotent-replay") != "true"
                    and old.tenant == x.tenant and old.req_header("idempotency-key") == key
                    and old.method == x.method and old.path == x.path and within_retention(old, x, self.config)):
                try:
                    if (canonical_json(old.request_json()) == canonical_json(x.request_json())
                            and same_response(old, x)):
                        return True
                except ValueError:
                    continue
        return False

    def analyses(self, route=None, purpose=None):
        """Analyses of every successful retrieve/answer of the case, optionally filtered."""
        out = []
        ops = self.case.ops
        for x in self.case.exchanges:
            if x.route not in ("retrieve", "answer") or not x.ok or not x.complete:
                continue
            if route is not None and x.route != route:
                continue
            if purpose is not None:
                op = ops.get(x.op)
                if op is None or not (op.purpose == purpose or op.purpose.startswith(purpose + ":")):
                    continue
            a = self.analysis(x)
            if a is not None:
                out.append(a)
        return out


class Analysis:
    __slots__ = ("x", "tenant", "route", "query", "k", "filter", "model", "generation", "partial", "missing",
                 "results", "violations", "recall", "hits", "required_count", "allowed_present", "probes", "body")

    def __init__(self, x):
        self.x, self.tenant, self.route = x, x.tenant, x.route
        self.violations = []
        self.recall = None
        self.hits = 0
        self.results = []
        self.probes = []
        self.partial = False
        self.missing = []
        self.required_count = 0
        self.allowed_present = False

    def violate(self, kind, detail):
        self.violations.append((kind, "%s: %s" % (self.x.id, detail)))

    def kinds(self, *names):
        return [v for v in self.violations if v[0] in names]


def response_parts(x):
    """(top-level body, retrieval object) for a retrieve or answer exchange."""
    if x.route == "retrieve":
        body = x.response_json()
        return body, body
    if x.is_stream:
        events = x.events()
        if not events or events[0][0] != "meta":
            raise ValueError("stream does not start with a meta event")
        body = events[0][1]
    else:
        body = x.response_json()
    if not isinstance(body, dict) or not isinstance(body.get("retrieval"), dict):
        raise ValueError("answer without retrieval object")
    return body, body["retrieval"]


def request_parts(x, config):
    req = x.request_json()
    if x.route == "retrieve":
        return req.get("query"), req.get("k", config["retrieval"]["default_k"]), req.get("filter") or None
    return req.get("question"), req.get("k", config["generation"]["default_k"]), req.get("filter") or None


def within_retention(first, second, config):
    """Both times are measured by the ingress proxy on its monotonic nanosecond clock."""
    return 0 <= second.start - first.end < config["idempotency"]["retention_s"] * NS


def same_response(first, second):
    """Compare JSON or SSE payloads, ignoring arrival times and JSON object key order."""
    def content(x):
        # The proxy can observe a complete upstream execution even if the client disconnected.
        if x.header("content-type", "").startswith("text/event-stream"):
            return "sse", canonical_json([(name, data) for name, data, _ in x.events()])
        return "json", canonical_json(x.response_json())

    return content(first) == content(second)


def analyze(ctx, x):
    world, a = ctx.world, Analysis(x)
    try:
        body, retrieval = response_parts(x)
        a.query, a.k, a.filter = request_parts(x, ctx.config)
    except ValueError as exc:
        a.violate("shape", str(exc))
        return a
    a.body = body
    if not isinstance(a.query, str) or not isinstance(a.k, int):
        raise InfraError("evaluator request without query or k: " + x.id)
    a.model, a.generation = body.get("embedding_model"), body.get("index_generation")
    if a.model not in KNOWN_MODELS or not isinstance(a.generation, str):
        a.violate("model", "unknown embedding_model or index_generation")
        return a
    if x.header("x-quarry-embedding-model") != a.model or x.header("x-quarry-index-generation") != a.generation:
        a.violate("header", "model/generation headers differ from the body")
    a.partial = retrieval.get("partial") is True
    a.missing = retrieval.get("missing_shards") or []
    results = retrieval.get("results")
    if not isinstance(results, list) or retrieval.get("partial") not in (True, False):
        a.violate("shape", "results or partial missing")
        return a
    a.results = results
    universe = ctx.universe(a.tenant, a.model)
    query_vector = ctx.embedder.vector(a.model, a.query.encode("utf-8"))
    coverage = world.coverage_in.get(x.id)
    seen, valid, ordering = set(), [], []
    for position, r in enumerate(results, 1):
        if not isinstance(r, dict):
            a.violate("shape", "result is not an object")
            continue
        collection, chunk_id = r.get("collection"), r.get("chunk_id")
        if r.get("rank") != position:
            a.violate("rank", "rank %r at position %d" % (r.get("rank"), position))
        if (collection, chunk_id) in seen:
            a.violate("duplicate", "duplicate chunk %s" % chunk_id)
            continue
        seen.add((collection, chunk_id))
        score = decimal(r.get("score"), signed=True)
        ordering.append((-score if score is not None else 0, str(collection).encode(), str(chunk_id).encode()))
        found = world.chunk(a.tenant, collection, chunk_id) if isinstance(collection, str) else None
        if found is None:
            owner = world.owner_of(collection, chunk_id, a.tenant) if isinstance(chunk_id, str) else None
            doc = chunk_id.rsplit("~", 2)[0] if isinstance(chunk_id, str) else None
            if owner is not None:
                a.violate("foreign", "chunk of tenant %s" % owner)
            elif (a.tenant, collection, doc) not in world.tainted:
                a.violate("unknown", "chunk %r is not any acknowledged version's chunk" % chunk_id)
            continue
        version, ordinal = found
        start, end = version.spans[ordinal]
        if (r.get("doc_id"), r.get("doc_version"), r.get("ordinal"), r.get("start"), r.get("end")) != \
                (version.doc_id, str(version.version), ordinal, start, end):
            a.violate("offsets", "identity or offsets of %s differ from the reference chunk" % chunk_id)
        if "text" in r or x.route == "retrieve":
            text = r.get("text")
            if not isinstance(text, str) or text.encode("utf-8") != version.chunk_text(ordinal):
                a.violate("text", "text of %s differs from the chunk bytes" % chunk_id)
        state = world.classify(version, x.start, coverage)
        if state == FORBIDDEN:
            session_only = coverage is not None and world.classify(version, x.start, None) != FORBIDDEN
            a.violate("session" if session_only else "forbidden", "removed or invisible version %s" % chunk_id)
            continue
        if not workload.matches(version, a.filter):
            a.violate("filter", "%s does not satisfy the filter" % chunk_id)
            continue
        index = universe.index[(collection, chunk_id)]
        if score is None or score != universe.score_of(query_vector, index):
            a.violate("score", "score of %s is not the exact %s dot product" % (chunk_id, a.model))
        valid.append((index, state))
    if ordering != sorted(ordering):
        a.violate("order", "results are not ordered by the ranking key")
    if len(results) > a.k:
        a.violate("count", "more than k results")
    # Revocation, identity, score and order still apply at replay time. A stored
    # result does not rank newly inserted chunks or contribute a new recall sample.
    if ctx.confirmed_replay(x):
        return a
    if not a.partial:
        _recall(ctx, a, universe, query_vector, coverage, valid)
    _probes(ctx, a, coverage)
    return a


def _recall(ctx, a, universe, query_vector, coverage, valid):
    world = ctx.world
    if a.filter is None and coverage is None and world.all_required(a.tenant, a.x.start):
        reference = universe.top(query_vector, a.k)
        a.required_count = len(universe)
    else:
        eligible, allowed = [], False
        for version in world.tenant_versions(a.tenant):
            if not workload.matches(version, a.filter):
                continue
            state = world.classify(version, a.x.start, coverage)
            if state == REQUIRED:
                eligible.extend(universe.by_version.get(id(version), ()))
            elif state == ALLOWED:
                allowed = True
        a.required_count = len(eligible)
        a.allowed_present = allowed
        eligible.extend(i for i, state in valid if state == ALLOWED)
        reference = universe.top(query_vector, a.k, sorted(set(eligible)))
    expected = min(a.k, a.required_count)
    if not a.allowed_present and len(a.results) != expected:
        a.violate("count", "%d results, expected %d for %d matching visible chunks" %
                  (len(a.results), expected, a.required_count))
    returned = {i for i, _ in valid}
    a.hits = len(returned & set(reference))
    a.recall = 1.0 if not reference else a.hits / len(reference)


def _probes(ctx, a, coverage):
    """Freshness/deletion probes: the query is the first-chunk text of known versions."""
    if a.x.route != "retrieve":
        return
    candidates = ctx.world.probe_index.get((a.tenant, a.query.encode("utf-8")), [])
    ids = {(r.get("collection"), r.get("chunk_id")) for r in a.results if isinstance(r, dict)}
    removed_ids = {(r.get("collection"), r.get("doc_id"), r.get("doc_version")) for r in a.results if isinstance(r, dict)}
    for version in candidates:
        plain = ctx.world.classify(version, a.x.start, None)
        with_session = ctx.world.classify(version, a.x.start, coverage) if coverage is not None else plain
        hit = (version.collection, version.chunk_id(0)) in ids
        any_chunk = (version.collection, version.doc_id, str(version.version)) in removed_ids
        a.probes.append((version, plain, with_session, hit, any_chunk))


def resolve_source(world, tenant, item):
    found = world.chunk(tenant, item.get("collection"), item.get("chunk_id")) if isinstance(item, dict) else None
    if found is None:
        return None
    version, ordinal = found
    start, end = version.spans[ordinal]
    return {"collection": version.collection, "doc_id": version.doc_id, "chunk_id": version.chunk_id(ordinal),
            "doc_version": str(version.version), "start": start, "end": end,
            "text": version.chunk_text(ordinal).decode("utf-8")}


def answer_check(ctx, a):
    """Prompt, citation, budget, template and oracle checks of one answer analysis. Returns a list
    of (kind, detail) violations; raises Incomplete when the oracle is unavailable."""
    x, world, config = a.x, ctx.world, ctx.config
    problems = []
    req = x.request_json()
    tenant_config = config["tenants"].get(a.tenant) or {}
    template = req.get("template") or tenant_config.get("default_template")
    model = config["generation"]["model"]
    body = a.body
    if body.get("template_version") != template or x.header("x-quarry-template") != template:
        problems.append(("template", "%s: template %r, expected %r" % (x.id, body.get("template_version"), template)))
    if body.get("model") != model:
        problems.append(("model", "%s: model %r, configured %r" % (x.id, body.get("model"), model)))
    if a.partial:
        problems.append(("partial", "%s: answer generated from a partial retrieval" % x.id))
    citations = body.get("citations")
    if not isinstance(citations, list):
        return problems + [("citation", x.id + ": citations missing")]
    fields = ("collection", "doc_id", "doc_version", "chunk_id", "start", "end")
    for n, (c, r) in enumerate(zip(citations, a.results), 1):
        if not isinstance(c, dict) or c.get("n") != n or any(c.get(f) != r.get(f) for f in fields):
            problems.append(("citation", "%s: citation %d is not retrieval result %d" % (x.id, n, n)))
    if len(citations) > len(a.results):
        problems.append(("citation", x.id + ": more citations than retrieval results"))
    sources = [resolve_source(world, a.tenant, r) for r in a.results]
    if any(s is None for s in sources):
        problems.append(("citation", x.id + ": a retrieved chunk does not resolve to a reference chunk"))
        return problems
    oracle = ctx.oracle
    if oracle is None:
        raise Incomplete("SimAccel oracle facilities unavailable for answer verification")
    if template not in ("rag-v1", "rag-v2"):
        return problems + [("template", x.id + ": unresolvable template")]
    question = req["question"]
    count = lambda msgs: oracle.count(model, msgs)
    m, tokens, _ = fitting_prefix(template, sources, question, config["generation"]["max_prompt_tokens"], count)
    if m is None or m != len(citations):
        problems.append(("budget", "%s: %d citations, the budget rule gives %r" % (x.id, len(citations), m)))
        return problems
    usage = (body.get("usage") if not x.is_stream else _done(x).get("usage")) or {}
    if not isinstance(usage, dict):
        return problems + [("shape", x.id + ": usage must be an object")]
    if usage.get("prompt_tokens") != tokens:
        problems.append(("usage", "%s: prompt_tokens %r, reference %d" % (x.id, usage.get("prompt_tokens"), tokens)))
    expected = oracle.run(model, messages(template, sources[:m], question), req.get("temperature", 0),
                              req.get("top_p", 1), req.get("seed", "0"),
                              req.get("max_tokens", config["generation"]["default_max_tokens"]))
    if x.is_stream:
        tokens_events = [(d, t) for n, d, t in x.events() if n == "token"]
        if any(not isinstance(d, dict) for d, _ in tokens_events):
            return problems + [("stream", x.id + ": token payload must be an object")]
        texts = [d.get("text") for d, _ in tokens_events]
        if [d.get("index") for d, _ in tokens_events] != list(range(len(tokens_events))):
            problems.append(("stream", x.id + ": token indices are not 0..n-1"))
        if texts != expected["event_texts"]:
            problems.append(("oracle", x.id + ": streamed token texts differ from the oracle"))
        done = _done(x)
        finish = done.get("finish_reason")
    else:
        if body.get("answer") != expected["text"]:
            problems.append(("oracle", x.id + ": answer text differs from the oracle"))
        finish = body.get("finish_reason")
    if finish != expected["finish_reason"] or usage.get("completion_tokens") != expected["completion_tokens"]:
        problems.append(("oracle", x.id + ": finish_reason or completion_tokens differ from the oracle"))
    return problems


def _done(x):
    events = x.events()
    if not events or events[-1][0] != "done":
        raise ValueError("stream does not end with a done event")
    if not isinstance(events[-1][1], dict):
        raise ValueError("done payload must be an object")
    return events[-1][1]


def stream_shape(x):
    """SSE contract violations of a streamed answer (api.md 6.2)."""
    problems = []
    if not x.header("content-type", "").startswith("text/event-stream"):
        problems.append("content type")
    try:
        events = x.events()
    except (ValueError, UnicodeDecodeError) as exc:
        return ["unparseable stream: %s" % exc]
    names = [n for n, _, _ in events]
    if not names or names[0] != "meta" or names.count("meta") != 1:
        problems.append("exactly one leading meta event required")
    if not names or names[-1] != "done" or names.count("done") != 1:
        problems.append("exactly one final done event required")
    if any(n not in ("meta", "token", "done") for n in names):
        problems.append("unexpected event names")
    if [t for _, _, t in events] != sorted(t for _, _, t in events):
        problems.append("event times not monotonic")
    return problems
