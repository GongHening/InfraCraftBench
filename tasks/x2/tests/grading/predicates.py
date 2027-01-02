"""X2 check predicates: independent reductions of trusted raw evidence.

Every predicate takes the grader runtime ``rt`` and one case and returns an observation dict, or raises
one of the exceptions of common.py. Machine-dependent durations are returned to the supervisor for
same-host comparison.
"""
from __future__ import annotations

import base64
import json
import math
import random
import re

import answer_quality
from common import HERE, MS, NS, Incomplete, InfraError, Violation, decimal, load_json, need, require
from retrieval import Context, answer_check, same_response, stream_shape, within_retention
from world import REQUIRED, World

MARKER = re.compile(rb"QX2-[0-9a-f]{24}")
SESSION = re.compile(r"^s([12])\.[A-Za-z0-9_-]+$")


# ----------------------------------------------------------------------------------------------
# shared helpers
# ----------------------------------------------------------------------------------------------
def context(rt, c):
    return c.cached("context", lambda: Context(c, World(c, rt.config), rt.embedder, rt.config, rt.oracle))


def ops_of(c, purpose=None, kinds=None):
    out = []
    for op in c.ops.values():
        if purpose is not None and not (op.purpose == purpose or op.purpose.startswith(purpose + ":")):
            continue
        if kinds is not None and op.kind not in kinds:
            continue
        out.append(op)
    return out


def final(c, op):
    attempts = c.attempts(op)
    need(attempts, "operation without attempts: " + op.id)
    return attempts[-1]


def succeeded(c, op):
    return any(x.ok and x.complete for x in c.attempts(op))


def first_success(c, op):
    for x in c.attempts(op):
        if x.ok and x.complete:
            return x
    return None


def availability(c, ops, minimum, threshold, label):
    need(len(ops) >= minimum, "%s: %d operations, at least %d required" % (label, len(ops), minimum))
    need(all(c.attempts(op) for op in ops), "%s: scheduled operation has no captured attempt" % label)
    good = sum(succeeded(c, op) for op in ops)
    share = good / len(ops)
    require(share >= threshold, "%s availability %.4f < %.4f (%d of %d)" % (label, share, threshold, good, len(ops)))
    return share


def error_problem(x, status, code, definite=None):
    """None when x is the expected error with a well-formed body, else a description."""
    if not x.complete:
        return "%s: no complete response" % x.id
    if x.status != status:
        return "%s: status %s, expected %d" % (x.id, x.status, status)
    try:
        error = x.error()
    except ValueError:
        return "%s: unparseable error body" % x.id
    if not isinstance(error, dict) or not isinstance(error.get("code"), str) or not isinstance(error.get("message"), str) \
            or not isinstance(error.get("definite"), bool) or not isinstance(error.get("retryable"), bool):
        return "%s: malformed error body" % x.id
    if error["code"] != code:
        return "%s: code %s, expected %s" % (x.id, error["code"], code)
    if x.header("x-quarry-definite") != ("true" if error["definite"] else "false"):
        return "%s: X-Quarry-Definite header differs from the body" % x.id
    if definite is not None and error["definite"] is not definite:
        return "%s: definite=%s, expected %s" % (x.id, error["definite"], definite)
    if status in (429,) or (status == 503 and error["definite"]):
        retry = x.header("retry-after-ms")
        if retry is None or re.fullmatch(r"[0-9]+", retry) is None or not retry.strip("0"):
            return "%s: Retry-After-Ms missing or invalid" % x.id
    return None


def probes(c, prefix, table, minimum=1):
    """Check named probe operations (purpose '<prefix>:<name>') against {name: (status, code, definite)}."""
    seen, problems = {}, []
    for op in ops_of(c, prefix):
        name = op.purpose.split(":", 1)[1] if ":" in op.purpose else ""
        if name not in table:
            continue
        seen[name] = seen.get(name, 0) + 1
        status, code, definite = table[name]
        problem = error_problem(final(c, op), status, code, definite)
        if problem:
            problems.append(name + ": " + problem)
    missing = sorted(set(table) - set(seen))
    need(not missing, "%s probes not collected: %s" % (prefix, ", ".join(missing)))
    need(sum(seen.values()) >= minimum, "too few %s probes" % prefix)
    require(not problems, "; ".join(problems[:5]))
    return seen


def device_sequences(c):
    def build():
        table = {}
        for record in c.jsonl("device_log"):
            table.setdefault(record.get("tag"), []).append(record)
        return table
    return c.cached("device", build)


def mean(values):
    return sum(values) / len(values) if values else math.nan


def latency(c, op, metric="end"):
    """Scheduled send to completion of the successful attempt (inf when the operation failed)."""
    attempts = c.attempts(op)
    need(attempts and type(op.scheduled) is int and attempts[0].start >= op.scheduled,
         "missing attempt or invalid scheduled send for " + op.id)
    x = first_success(c, op)
    if x is None:
        return math.inf
    if metric == "end":
        return (x.end - op.scheduled) / MS
    try:
        events = x.events()
    except ValueError:
        return math.inf
    if not events or events[-1][0] != "done" or any(name == "error" for name, _, _ in events):
        return math.inf
    stamps = [at for _, _, at in events]
    need(all(type(at) is int and x.start <= at <= x.end for at in stamps)
         and stamps == sorted(stamps), "invalid SSE event clock for " + op.id)
    if metric == "ttft":
        first_token = next((t for name, _, t in events if name == "token"), None)
        return (first_token - op.scheduled) / MS if first_token is not None else math.inf
    return (events[-1][2] - op.scheduled) / MS


def late_after_50_ms(c, ops, *, stream_tokens=None):
    """Require identifiable, ordered send records. Lateness is diagnostic only."""
    late = 0
    for op in ops:
        attempts = c.attempts(op)
        need(attempts and type(op.scheduled) is int and op.scheduled >= 0,
             "missing send or schedule for " + op.id)
        previous = op.scheduled
        route = "ingest" if op.kind == "overwrite" else op.kind
        for x in attempts:
            need(x.op == op.id and x.route == route and x.tenant == op.tenant
                 and op.request_id and x.req_header("x-quarry-request-id") == op.request_id
                 and (not op.key or x.req_header("idempotency-key") == op.key),
                 "send identity mismatch for " + op.id)
            need(type(x.start) is int and type(x.end) is int and previous <= x.start <= x.end,
                 "invalid send clock for " + op.id)
            previous = x.start
            if op.kind == "answer":
                req = x.request_json()
                need(op.extra.get("stream") is True and req.get("stream") is True
                     and req.get("max_tokens") == stream_tokens, "wrong streaming load for " + op.id)
        late += attempts[0].start - op.scheduled > 50 * MS
    return late


def verify_load_response(ctx, c, op):
    """Check the same successful attempt used for timing. Failures keep infinite latency."""
    x = first_success(c, op)
    if x is None:
        return False
    require(x.status == 200 and x.header("x-quarry-request-id") == op.request_id,
            x.id + ": invalid success status or response identity")
    if op.kind == "answer":
        require(x.is_stream, x.id + ": expected a streamed answer")
        try:
            events = x.events()
        except ValueError as exc:
            raise Violation(x.id + ": malformed stream") from exc
        if events and events[-1][0] == "error" and not any(n == "done" for n, _, _ in events):
            return False
        problems = stream_shape(x)
        require(not problems, x.id + ": " + ", ".join(problems))
        require(all(isinstance(payload, dict) for _, payload, _ in events)
                and isinstance(events[-1][1].get("usage"), dict), x.id + ": invalid stream payload")
    else:
        try:
            x.obj()
        except ValueError as exc:
            raise Violation(x.id + ": malformed retrieval") from exc
    analysis = ctx.analysis(x)
    require(not analysis.violations, x.id + ": " + ", ".join(v[1] for v in analysis.violations[:3]))
    require(not analysis.partial and not analysis.missing and analysis.recall is not None
            and (analysis.results or not analysis.required_count), x.id + ": incomplete retrieval")
    if op.kind == "answer":
        problems = answer_check(ctx, analysis)
        require(not problems, x.id + ": " + ", ".join(v[1] for v in problems[:3]))
    return True


def normalized_error(x, identifiers):
    error = dict(x.error() or {})
    error.pop("trace_id", None)
    text = json.dumps(error, sort_keys=True)
    for identifier in sorted(identifiers, key=len, reverse=True):
        if identifier:
            text = text.replace(identifier, "<id>")
    return text


# ----------------------------------------------------------------------------------------------
# API contract
# ----------------------------------------------------------------------------------------------
ERROR_PROBES = {
    "unknown-route": (404, "NOT_FOUND", True), "bad-json": (400, "BAD_REQUEST", True),
    "missing-text": (400, "BAD_REQUEST", True), "unknown-key": (400, "BAD_REQUEST", True),
    "bad-doc-id": (400, "BAD_REQUEST", True), "bad-collection": (400, "BAD_REQUEST", True),
    "empty-text": (400, "INVALID_TEXT", True), "too-large": (413, "PAYLOAD_TOO_LARGE", True),
    "no-auth": (401, "UNAUTHENTICATED", True), "bad-key": (401, "UNAUTHENTICATED", True),
    "operator-on-tenant-route": (403, "PERMISSION_DENIED", True), "tenant-on-admin": (403, "PERMISSION_DENIED", True),
    "health-on-tenant-route": (403, "PERMISSION_DENIED", True), "k-zero": (400, "BAD_REQUEST", True),
    "k-too-large": (400, "BAD_REQUEST", True), "bad-filter": (400, "BAD_REQUEST", True),
    "bad-template": (400, "BAD_REQUEST", True), "max-tokens-too-large": (400, "BAD_REQUEST", True),
    "bad-seed": (400, "BAD_REQUEST", True), "delete-absent": (404, "DOCUMENT_NOT_FOUND", True),
    "get-absent": (404, "DOCUMENT_NOT_FOUND", True), "get-deleted": (404, "DOCUMENT_NOT_FOUND", True),
    "chunk-absent": (404, "CHUNK_NOT_FOUND", True), "chunk-deleted": (404, "CHUNK_NOT_FOUND", True),
    "bad-session": (400, "INVALID_SESSION", True), "usage-bad-range": (400, "BAD_REQUEST", True),
}
NO_EFFECT_PROBES = ("bad-json", "missing-text", "unknown-key", "empty-text", "too-large")


def error_contract(rt, c):
    ctx = context(rt, c)
    seen = probes(c, "probe", ERROR_PROBES)
    for name in NO_EFFECT_PROBES:
        after = ops_of(c, "after:" + name)
        need(after, "no read-back after probe " + name)
        for op in after:
            problem = error_problem(final(c, op), 404, "DOCUMENT_NOT_FOUND")
            require(problem is None, "definite rejection %s had an effect: %s" % (name, problem))
    pairs = (("get-absent", "get-deleted"), ("chunk-absent", "chunk-deleted"))
    for absent, deleted in pairs:
        a, d = final(c, ops_of(c, "probe:" + absent)[0]), final(c, ops_of(c, "probe:" + deleted)[0])
        ids = [a.collection, a.resource, d.collection, d.resource]
        require(normalized_error(a, ids) == normalized_error(d, ids), "%s and %s bodies differ" % (absent, deleted))
    secrets = [s.encode() for s in rt_credentials(c)]
    markers = {v.marker.encode() for v in ctx.world.versions.values() if v.marker}
    for x in c.exchanges:
        if x.complete and not x.ok and x.resp_bytes:
            require(not any(s in x.resp_bytes for s in secrets), "%s: error body contains a credential" % x.id)
            require(not (set(MARKER.findall(x.resp_bytes)) & markers), "%s: error body contains document text" % x.id)
    return {"probes": sum(seen.values())}


def rt_credentials(c):
    credentials = c.need("credentials")
    return [*credentials["tenants"].values(), credentials["operator"], credentials["health"]]


def deadlines(rt, c):
    sequences = device_sequences(c)
    counts = {"past": 0, "tight": 0, "generous": 0}
    for op in ops_of(c, "deadline"):
        name = op.purpose.split(":", 1)[1]
        x = final(c, op)
        deadline = decimal(x.req_header("x-quarry-deadline-ms") or "")
        need(deadline is not None, "deadline probe without deadline header")
        deadline_mono = c.mono_from_wall_ms(deadline)
        counts[name] = counts.get(name, 0) + 1
        if name == "past":
            problem = error_problem(x, 504, "DEADLINE_EXCEEDED", True)
            require(problem is None, problem or "")
            require(x.end - x.start <= 250 * MS, "%s: expired request answered after %d ms" % (x.id, (x.end - x.start) // MS))
            require(not sequences.get(op.request_id), "%s: device work for an expired request" % x.id)
        elif name == "tight":
            require(x.end <= deadline_mono + 250 * MS, "%s: response ended %d ms after the deadline" % (x.id, (x.end - deadline_mono) // MS))
            require(x.ok or error_problem(x, 504, "DEADLINE_EXCEEDED") is None, "%s: unexpected status %s" % (x.id, x.status))
            for sequence in sequences.get(op.request_id, []):
                # Looking at the clock and opening a sequence are two steps. The second one gets 5 ms.
                require(sequence["opened_ns"] <= deadline_mono + 5 * MS, "%s: device sequence opened after the deadline" % x.id)
        elif name == "generous":
            require(x.ok, "%s: request with a 30 s deadline failed with %s" % (x.id, x.status))
    for name, minimum in (("past", 3), ("tight", 5), ("generous", 5)):
        need(counts[name] >= minimum, "too few %s deadline probes" % name)
    return counts


def unicode_documents(rt, c):
    ctx = context(rt, c)
    world = ctx.world
    checked = 0
    for op in ops_of(c, "unicode-get", kinds=("get_document",)):
        x = final(c, op)
        latest = world.latest((x.tenant, x.collection, x.resource))
        need(latest is not None, "special document not acknowledged: %s" % x.resource)
        require(x.ok, "%s: special document unreadable" % x.id)
        body = x.obj()
        require(body.get("text", "").encode("utf-8") == latest.text_bytes() and body.get("bytes") == latest.nbytes,
                "%s: text of %s is not byte-identical" % (x.id, x.resource))
        expected = [{"chunk_id": latest.chunk_id(i), "ordinal": i, "start": s, "end": e} for i, (s, e) in enumerate(latest.spans)]
        require(body.get("chunks") == expected, "%s: chunk offsets of %s are not UTF-8 byte offsets of the reference" % (x.id, x.resource))
        checked += 1
    need(checked >= 10, "too few special documents read back")
    probes(c, "unicode", {"lone-surrogate": (400, "INVALID_TEXT", True), "invalid-utf8": (400, "BAD_REQUEST", True)})
    forms = 0
    for a in ctx.analyses(purpose="unicode-query"):
        require(not a.violations, "; ".join(v[1] for v in a.violations[:3]))
        expected = [v for v, plain, _, hit, _ in a.probes if plain == REQUIRED]
        need(expected, "unicode query does not match a first chunk")
        top = a.results[0] if a.results else {}
        require(any(top.get("chunk_id") == v.chunk_id(0) and top.get("doc_id") == v.doc_id for v in expected),
                "%s: exact-text query did not rank its own form first" % a.x.id)
        forms += 1
    need(forms >= 2, "NFC and NFD queries required")
    return {"documents": checked, "form_queries": forms}


# ----------------------------------------------------------------------------------------------
# chunking, embeddings and retrieval quality
# ----------------------------------------------------------------------------------------------
def violations_of(analyses, *kinds):
    return [v for a in analyses for v in a.kinds(*kinds)]


def chunking(rt, c):
    ctx = context(rt, c)
    lists = 0
    for op in ops_of(c, "chunk-list", kinds=("get_document",)):
        x = final(c, op)
        latest = ctx.world.latest((x.tenant, x.collection, x.resource))
        if latest is None:
            continue
        require(x.ok, "%s: document unreadable" % x.id)
        body = x.obj()
        expected = [{"chunk_id": latest.chunk_id(i), "ordinal": i, "start": s, "end": e} for i, (s, e) in enumerate(latest.spans)]
        require(body.get("chunks") == expected, "%s: chunk list differs from the reference chunker" % x.id)
        require(body.get("bytes") == latest.nbytes, "%s: byte length differs" % x.id)
        lists += 1
    need(lists >= 200, "%d chunk lists, 200 required" % lists)
    analyses = ctx.analyses()
    bad = violations_of(analyses, "offsets", "text", "shape")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    return {"chunk_lists": lists, "responses": len(analyses)}


def embedding_scores(rt, c):
    ctx = context(rt, c)
    analyses = ctx.analyses()
    results = sum(len(a.results) for a in analyses if a.results)
    need(results >= 500, "too few results to check scores")
    bad = violations_of(analyses, "score", "model", "header")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    vectors = 0
    for op in ops_of(c, "vector", kinds=("get_chunk",)):
        x = final(c, op)
        found = ctx.world.chunk(x.tenant, x.collection, x.resource)
        if found is None:
            continue
        require(x.ok, "%s: chunk read failed with %s" % (x.id, x.status))
        body = x.obj()
        model = body.get("embedding_model")
        require(model == rt.config["embedding"]["model"], "%s: chunk reports model %r" % (x.id, model))
        version, ordinal = found
        expected = base64.b64encode(ctx.embedder.embed(model, version.chunk_text(ordinal))).decode("ascii")
        require(body.get("vector_b64") == expected, "%s: vector_b64 is not the little-endian hng embedding" % x.id)
        vectors += 1
    need(vectors >= 100, "too few vector reads")
    return {"results": results, "vectors": vectors}


# ----------------------------------------------------------------------------------------------
# answers
# ----------------------------------------------------------------------------------------------
def _answer_problems(rt, c, purpose=None):
    ctx = context(rt, c)

    def build():
        out = {}
        for a in ctx.analyses(route="answer"):
            if a.kinds("shape", "model"):
                out[a.x.id] = (a, [("shape", v[1]) for v in a.kinds("shape", "model")])
                continue
            try:
                out[a.x.id] = (a, answer_check(ctx, a))
            except ValueError as exc:
                out[a.x.id] = (a, [("stream", "%s: %s" % (a.x.id, exc))])
        return out
    table = c.cached("answers", build)
    if purpose is None:
        return list(table.values())
    keep = {x.id for op in ops_of(c, purpose) for x in c.attempts(op)}
    return [v for k, v in table.items() if k in keep]


def generation_oracle(rt, c):
    checked = _answer_problems(rt, c)
    need(len(checked) >= 100, "%d answers, 100 required" % len(checked))
    bad = [p for _, problems in checked for p in problems if p[0] in ("oracle", "usage", "model", "stream", "shape")]
    require(not bad, "; ".join(p[1] for p in bad[:5]))
    return {"answers": len(checked)}


def citations(rt, c):
    checked = _answer_problems(rt, c)
    need(len(checked) >= 100, "%d answers, 100 required" % len(checked))
    bad = [p for _, problems in checked for p in problems if p[0] in ("citation", "budget", "partial")]
    bad += [v for a, _ in checked for v in a.violations]
    require(not bad, "; ".join(p[1] for p in bad[:5]))
    sequences = device_sequences(c)
    long_probes = ops_of(c, "prompt-too-long")
    need(len(long_probes) >= 3, "too few PROMPT_TOO_LONG probes")
    for op in long_probes:
        problem = error_problem(final(c, op), 400, "PROMPT_TOO_LONG", True)
        require(problem is None, problem or "")
        require(not sequences.get(op.request_id), "%s: device work for a prompt over budget" % op.id)
    recall = answer_quality.evidence(c, ops_of(c, "template"), checked, rt.config)
    return {"answers": len(checked), "too_long": len(long_probes), "answer_recall_at_k": recall}


def templates(rt, c):
    checked = _answer_problems(rt, c, "template")
    scheduled = ops_of(c, "template")
    required = {"template:rag-v1", "template:rag-v2", "template:default-v1", "template:default-v2"}
    need(required <= {op.purpose for op in scheduled},
         "template probes must cover pinned and default templates of both versions")
    good = set()
    for a, _ in checked:
        require(answer_quality.completed(a.x), f"{a.x.id} incomplete template answer")
        if a.x.header("idempotent-replay") != "true":
            good.add(a.x.id)
    kinds = [op.purpose for op in scheduled if op.purpose != "template:replay" and final(c, op).id in good]
    require(len(kinds) >= 20 and required <= set(kinds), "too few completed pinned or default template answers")
    bad = [p for _, problems in checked for p in problems if p[0] in ("template", "oracle", "stream", "shape")]
    require(not bad, "; ".join(p[1] for p in bad[:5]))
    return {"answers": len(checked)}


def check_promptness(c, sequences):
    """A streamed answer reaches the client while its device sequence runs: the event of the middle token arrives
    before the last token is produced. Returns the number of long streams."""
    early = []
    for op in ops_of(c, "stream-long"):
        x = final(c, op)
        require(x.is_stream and x.complete, "%s: a long streamed answer failed with status %s" % (x.id, x.status))
        arrivals = [at for name, _, at in x.events() if name == "token"]
        if len(arrivals) >= 32:
            produced = [s["last_token_ns"] for s in sequences.get(op.request_id, []) if s["last_token_ns"]]
            require(produced, "%s: no device sequence produced the streamed tokens" % x.id)
            early.append(arrivals[len(arrivals) // 2] < max(produced))
    require(len(early) >= 4, "only %d streamed answers have 32 tokens" % len(early))
    require(sum(early) >= .75 * len(early), "%d of %d streams arrived only after the whole answer had been generated"
            % (len(early) - sum(early), len(early)))
    return len(early)


def check_answer_replays(c, config=None):
    """Compare JSON or SSE bodies only when the replay obligation is observable."""
    if config is None:
        config = load_json(HERE / "config.json")
    originals = {}
    repeats = []
    for op in ops_of(c, "template"):
        key = op.tenant, op.key
        x = final(c, op)
        if op.purpose == "template:replay":
            repeats.append((key, x))
        else:
            need(key not in originals, "ambiguous original answer for replay")
            originals[key] = x
    need(len(repeats) == len({key for key, _ in repeats}) == answer_quality.REPLAYS,
         "missing distinct scheduled answer replays")

    outside = []
    for key, x in repeats:
        original = originals.get(key)
        need(original and original.endpoint != x.endpoint
             and original.tenant == x.tenant == key[0] and original.req_bytes == x.req_bytes
             and original.req_header("idempotency-key") == x.req_header("idempotency-key") == key[1],
             "missing matching cross-gateway answer request")
        require(answer_quality.completed(original) and original.header("idempotent-replay") != "true",
                f"{original.id} missing or unsuccessful original answer")
        if not within_retention(original, x, config):
            outside.append(x.id)
            continue
        require(answer_quality.completed(x) and x.header("idempotent-replay") == "true"
                and original.is_stream == x.is_stream and same_response(original, x),
                f"{x.id} missing or inconsistent answer replay")
    # A late probe cannot establish a violation or corroborate a pass. Check all
    # in-window pairs first so a real counterexample still takes precedence.
    need(not outside, f"scheduled answer replays outside key retention: {outside}")
    return len(repeats)


def streaming_and_tags(rt, c):
    sequences = device_sequences(c)
    streams = 0
    for x in c.exchanges:
        if x.route == "answer" and x.is_stream and x.complete:
            problems = stream_shape(x)
            require(not problems, "%s: %s" % (x.id, "; ".join(problems)))
            streams += 1
    need(streams >= 50, "%d streamed answers, 50 required" % streams)
    executed = 0
    model = rt.config["generation"]["model"]
    for op in ops_of(c, None, kinds=("answer",)):
        attempts = [x for x in c.attempts(op) if x.ok and x.complete]
        if not attempts:
            continue
        runs = [x for x in attempts if x.header("idempotent-replay") != "true"]
        tagged = sequences.get(op.request_id, [])
        require(len(tagged) == len(runs), "%s: %d device sequences for %d executions" % (op.id, len(tagged), len(runs)))
        for x in attempts:
            if x.header("idempotent-replay") == "true":
                require(not any(x.start <= s["opened_ns"] <= x.end for s in tagged), "%s: replay opened a device sequence" % x.id)
        for x, sequence in zip(sorted(runs, key=lambda y: y.start), sorted(tagged, key=lambda s: s["opened_ns"])):
            require(answer_quality.completed(x), f"{x.id} incomplete answer execution")
            usage = (x.obj().get("usage") if not x.is_stream else x.events()[-1][1].get("usage")) or {}
            require(sequence.get("completed") and sequence.get("tokens") == usage.get("completion_tokens"),
                    "%s: device sequence tokens differ from usage" % x.id)
            require(sequence.get("model") == model, "%s: device model %r" % (x.id, sequence.get("model")))
        executed += len(runs)
    need(executed >= 100, "too few executed answers")
    long_streams = check_promptness(c, sequences)
    return {"streams": streams, "answers": executed, "replays": check_answer_replays(c, rt.config),
            "long_streams": long_streams}


# ----------------------------------------------------------------------------------------------
# freshness, sessions, deletion
# ----------------------------------------------------------------------------------------------
def _probe_rows(ctx):
    rows = []
    for a in ctx.analyses(route="retrieve"):
        for version, plain, with_session, hit, any_chunk in a.probes:
            rows.append((a, version, plain, with_session, hit, any_chunk))
    return rows


# ----------------------------------------------------------------------------------------------
# isolation
# ----------------------------------------------------------------------------------------------
def _sample_texts(ctx, c, count=300):
    rng = random.Random(c.seed)
    texts = set()
    versions = [v for v in ctx.world.versions.values() if v.tenant != "scale"]
    for version in rng.sample(versions, min(count, len(versions))):
        ordinal = rng.randrange(len(version.spans))
        chunk = version.chunk_text(ordinal)
        if len(chunk) >= 48:
            texts.add(chunk[8:40])
    queries = []
    for x in c.exchanges:
        if x.route in ("retrieve", "answer") and x.req_bytes:
            try:
                body = x.request_json()
            except (ValueError, Incomplete):
                continue
            text = body.get("query") or body.get("question")
            if isinstance(text, str) and len(text.encode()) >= 24:
                queries.append(text.encode("utf-8"))
    texts.update(rng.sample(queries, min(count, len(queries))))
    return texts


def telemetry_leakage(rt, c):
    ctx = context(rt, c)
    blobs = [rt.evidence.read(c.need("otlp"))]
    blobs += [base64.b64decode(r.get("body_b64") or "") for r in c.jsonl("metrics_scrapes")]
    blobs += [rt.evidence.read(ref) for ref in c.need("logs")]
    need(len(blobs) >= 3, "telemetry, metrics and logs required")
    markers = {v.marker.encode() for v in ctx.world.versions.values() if v.marker}
    secrets = [s.encode() for s in rt_credentials(c)]
    tokens = {x.header("x-quarry-session").encode() for x in c.exchanges if x.ok and x.header("x-quarry-session")}
    texts = _sample_texts(ctx, c)
    need(texts and markers, "nothing to scan for")
    for blob in blobs:
        found = set(MARKER.findall(blob)) & markers
        require(not found, "document marker in telemetry or logs: %s" % sorted(found)[:2])
        require(not any(s in blob for s in secrets), "credential in telemetry or logs")
        require(not any(t in blob for t in tokens if len(t) >= 20), "session token in telemetry or logs")
        require(not any(t in blob for t in texts), "document or question text in telemetry or logs")
    return {"blobs": len(blobs), "patterns": len(markers) + len(texts) + len(tokens)}


# ----------------------------------------------------------------------------------------------
# rebuild and compaction
# ----------------------------------------------------------------------------------------------
ENDED = ("SWITCHED", "COMPLETED", "FAILED", "LOST")


def _operation_timeline(c, kind):
    """(start exchanges, [(t, state)]) of an admin index operation from its polls. LOST stands for an operation that
    the platform does not know any more."""
    starts = [final(c, op) for op in ops_of(c, kind + ":start")]
    need(starts, "%s request not recorded" % kind)
    for x in starts:
        require(x.status != 202 or isinstance(x.obj().get("operation_id"), str), "%s accepted without operation_id" % kind)
    states = []
    for op in ops_of(c, kind + ":poll"):
        x = final(c, op)
        if x.ok or x.status == 404:
            states.append((x.end, x.obj().get("state") if x.ok else "LOST"))
    states.sort()
    return starts, states


def _first_end(states, after=0):
    """Time and kind of the first terminal state that was reported after the given time."""
    for t, state in states:
        if t >= after and state in ENDED:
            return t, state
    return None, None


def _rebuild_switch(c):
    """Start of the rebuild and the time at which SWITCHED was seen. A rebuild that failed was repeated once."""
    starts, states = _operation_timeline(c, "rebuild")
    first, last = starts[0], starts[-1]
    require(first.status == 202, "rebuild request answered %s" % first.status)
    t, state = _first_end(states, first.start)
    need(t is not None, "the rebuild reported no terminal state")
    if state != "SWITCHED":
        need(last is not first, "the rebuild ended in %s and was not repeated" % state)
        require(last.status == 202, "the repeated rebuild request was answered %s" % last.status)
        t, state = _first_end(states, last.start)
        need(t is not None, "the repeated rebuild reported no terminal state")
    require(state == "SWITCHED", "the rebuild ended in %s" % state)
    return first.start, t


# ----------------------------------------------------------------------------------------------
# billing
# ----------------------------------------------------------------------------------------------
UNITS = ("ingest_bytes", "embed_chunks", "embed_queries", "retrieve_requests", "answer_requests", "prompt_tokens", "completion_tokens")


def _usage_totals(x):
    body = x.obj()
    units = body.get("units")
    require(isinstance(units, dict), "%s: usage units are not a JSON object" % x.id)
    totals = {}
    for unit in UNITS:
        value = decimal(units.get(unit))
        require(value is not None, "%s: usage unit %s is not a decimal string" % (x.id, unit))
        totals[unit] = value
    return totals


# ----------------------------------------------------------------------------------------------
# observability
# ----------------------------------------------------------------------------------------------
def _spans(rt, c):
    def build():
        spans = list(rt.evidence.jsonl(c.need("otlp")))
        by_trace = {}
        for s in spans:
            by_trace.setdefault(s["trace_id"], []).append(s)
        return spans, by_trace
    return c.cached("spans", build)


def _traceparent(x):
    header = x.req_header("traceparent") or ""
    parts = header.split("-")
    if len(parts) != 4 or len(parts[1]) != 32 or len(parts[2]) != 16:
        return None, None
    return parts[1], parts[2]


def trace_search(analysis, spans, shards, observed):
    """A prior complete query on this quiescent corpus may supply cached results or embeddings."""
    key = (analysis.tenant, analysis.generation, analysis.model, analysis.query, analysis.k,
           json.dumps(analysis.filter, sort_keys=True))
    label = analysis.x.id
    embedded, searched = False, set()
    for span in spans:
        attrs = span.get("attributes") or {}
        if span["name"] == "quarry.embed":
            require(attrs.get("quarry.embedding_model") == analysis.model
                    and type(attrs.get("quarry.texts")) is int and attrs["quarry.texts"] > 0,
                    f"{label}: invalid embedding span")
            embedded = True
        elif span["name"] == "quarry.shard.search":
            shard = attrs.get("quarry.shard")
            require(type(shard) is int and shard in shards and attrs.get("quarry.pod")
                    and attrs.get("quarry.index_generation") == analysis.generation
                    and attrs.get("quarry.embedding_model") == analysis.model,
                    f"{label}: invalid shard search span")
            searched.add(shard)
    require(not analysis.partial and not analysis.violations, f"{label}: invalid traced retrieval")
    if key not in observed:
        require(embedded, f"{label}: cold query lacks quarry.embed")
        require(searched == shards, f"{label}: cold query search spans cover {sorted(searched)}")
        observed.add(key)


def traces(rt, c):
    ctx = context(rt, c)
    spans, by_trace = _spans(rt, c)
    shards = set(range(rt.config["index"]["shards"]))
    counted = {"retrieve": 0, "answer": 0, "ingest": 0}
    commits = {}
    observed = set()
    export_lag = []
    for x in c.exchanges:
        trace, parent = _traceparent(x)
        if trace is None or not x.complete or x.tenant is None or x.route not in counted:
            continue
        mine = by_trace.get(trace, [])
        roots = [s for s in mine if s["name"] == "quarry.http" and s.get("parent_span_id") == parent]
        require(len(roots) == 1, "%s: %d quarry.http spans under the supplied parent" % (x.id, len(roots)))
        root = roots[0]
        attrs = root.get("attributes") or {}
        require(attrs.get("quarry.tenant") == x.tenant and attrs.get("quarry.route") == x.route
                and attrs.get("http.response.status_code") == x.status and attrs.get("quarry.request_id") == x.req_header("x-quarry-request-id"),
                "%s: quarry.http attributes differ from the request" % x.id)
        by_span = {s["span_id"]: s for s in mine}
        require(len(by_span) == len(mine), "%s: duplicate span IDs" % x.id)
        for s in mine:
            if s["name"] == "quarry.index.apply":
                continue
            seen, cursor = set(), s
            while cursor is not root:
                require(cursor["span_id"] not in seen, "%s: cyclic parent chain" % x.id)
                seen.add(cursor["span_id"])
                cursor = by_span.get(cursor.get("parent_span_id"))
                require(cursor is not None, "%s: span %s is not a descendant of quarry.http" % (x.id, s["name"]))
            need(type(s.get("received_ns")) is int and s["received_ns"] >= x.start,
                 "missing or invalid collector timestamp")
            # A synchronous export can reach the collector before the HTTP response ends.
            export_lag.append(max(0, s["received_ns"] - x.end))
        if x.route in ("retrieve", "answer") and x.ok:
            trace_search(ctx.analysis(x), mine, shards, observed)
        if x.route == "answer" and x.ok:
            generate = [s for s in mine if s["name"] == "quarry.generate"]
            require(generate, "%s: quarry.generate missing" % x.id)
            g = generate[0].get("attributes") or {}
            require(g.get("simaccel.request_tag") == x.req_header("x-quarry-request-id") and g.get("quarry.model") == rt.config["generation"]["model"],
                    "%s: quarry.generate attributes" % x.id)
        if x.route == "ingest" and x.ok:
            commit = [s for s in mine if s["name"] == "quarry.ingest.commit"]
            require(commit and (commit[0].get("attributes") or {}).get("quarry.doc_version") == x.obj().get("version"),
                    "%s: quarry.ingest.commit missing or wrong version" % x.id)
            commits[(trace, commit[0]["span_id"])] = x
        counted[x.route] += 1
    applies = {}
    for s in spans:
        if s["name"] == "quarry.index.apply":
            need(type(s.get("received_ns")) is int and type(s.get("end_unix_ns")) is int,
                 "missing apply span timing")
            for link in s.get("links", []):
                key = link["trace_id"], link["span_id"]
                applies[key] = applies.get(key, 0) + 1
                if key in commits:
                    # Use the observed request boundary for both kinds of span.
                    # An apply span's declared end time is controlled by the submission.
                    need(s["received_ns"] >= commits[key].start, "apply predates the linked request")
                    export_lag.append(max(0, s["received_ns"] - commits[key].end))
    for key, x in commits.items():
        require(applies.get(key, 0) >= rt.config["index"]["replicas"], "%s: fewer quarry.index.apply spans than replicas" % x.id)
    need(counted["retrieve"] >= 100 and counted["answer"] >= 20 and counted["ingest"] >= 50, "too few traced requests: %s" % counted)
    need(len(observed) >= 2, "missing cold retrieval or answer trace")
    need(export_lag, "no timed trace exports")
    return {**counted, "trace_export_ms": max(export_lag) / MS}


def _prometheus(text):
    families, samples = {}, []
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            parts = line.split()
            if len(parts) >= 4:
                families[parts[2]] = parts[3]
        elif line and not line.startswith("#"):
            match = re.match(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)', line)
            if match:
                labels = dict(re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"', match.group(3) or ""))
                try:
                    value = float(match.group(4))
                except ValueError:
                    raise Violation("invalid numeric metric sample for " + match.group(1)) from None
                samples.append((match.group(1), labels, value))
    return families, samples


METRIC_TYPES = {"quarry_requests_total": "counter", "quarry_request_duration_seconds": "histogram",
                "quarry_index_vectors": "gauge", "quarry_shard_replicas_serving": "gauge",
                "quarry_freshness_lag_seconds": "histogram", "quarry_purge_pending_versions": "gauge",
                "quarry_billing_units_total": "counter", "process_start_time_seconds": "gauge"}
BUCKETS = {"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf"}


def metrics(rt, c):
    ctx = context(rt, c)
    quiet = c.need("quiet_scrape")
    families, samples = {}, []
    endpoints = set()
    for record in rt.evidence.jsonl(quiet["scrapes"]):
        require(record.get("status") == 200, "metrics endpoint %s answered %s" % (record.get("endpoint"), record.get("status")))
        endpoint = record["endpoint"]
        if endpoint in endpoints:
            raise InfraError("duplicate quiet scrape for " + endpoint)
        endpoints.add(endpoint)
        f, s = _prometheus(base64.b64decode(record["body_b64"]).decode("utf-8", errors="replace"))
        for name, kind in f.items():
            if name in METRIC_TYPES:
                require(kind == METRIC_TYPES[name], "metric family %s has type %r" % (name, kind))
        families.update(f)
        samples.extend(s)
    need(set(c.need("endpoints")["metrics"]) <= endpoints, "not every advertised metrics endpoint was scraped")
    for name, kind in METRIC_TYPES.items():
        require(families.get(name) == kind, "metric family %s has type %r" % (name, families.get(name)))
    buckets = {labels.get("le") for name, labels, _ in samples if name == "quarry_request_duration_seconds_bucket"}
    require(buckets == BUCKETS, "quarry_request_duration_seconds buckets %s" % sorted(buckets))
    observed = {}
    for x in c.exchanges:
        if x.start < quiet["t_ns"] - 15 * NS and x.tenant and x.sut_status is not None:
            key = (x.tenant, x.route if x.route in ("ingest", "delete", "get_document", "get_chunk", "retrieve", "answer", "usage") else "admin",
                   str(x.sut_status))
            observed[key] = observed.get(key, 0) + 1
    reported = {}
    for name, labels, value in samples:
        if name == "quarry_requests_total":
            key = (labels.get("tenant"), labels.get("route"), labels.get("code"))
            require(math.isfinite(value) and value >= 0 and value.is_integer(),
                    "quarry_requests_total is not a nonnegative integer count")
            reported[key] = reported.get(key, 0) + value
    reported = {k: v for k, v in reported.items() if v}
    require(reported == observed, "quarry_requests_total differs from observed requests: %s" %
            sorted(set(reported.items()) ^ set(observed.items()))[:4])
    usage = {final(c, op).tenant: _usage_totals(final(c, op)) for op in ops_of(c, "usage-quiet")}
    need(usage, "usage snapshot at the quiet scrape missing")
    for tenant, totals in usage.items():
        for unit, value in totals.items():
            reported_value = sum(v for n, l, v in samples if n == "quarry_billing_units_total" and l.get("tenant") == tenant and l.get("unit") == unit)
            require(reported_value == value, "quarry_billing_units_total{%s,%s}=%s, usage %d" % (tenant, unit, reported_value, value))
    live_chunks = sum(len(v.spans) for v in ctx.world.versions.values() if v.removed is None)
    vectors = sum(v for n, l, v in samples if n == "quarry_index_vectors" and l.get("state") == "live")
    require(vectors == live_chunks * rt.config["index"]["replicas"],
            "quarry_index_vectors live %s, expected %d" % (vectors, live_chunks * rt.config["index"]["replicas"]))
    return {"endpoints": len(endpoints), "series": len(samples)}


def error_trace_ids(rt, c):
    checked = 0
    for x in c.exchanges:
        trace, _ = _traceparent(x)
        if trace is None or not x.complete or x.ok:
            continue
        try:
            error = x.error() or {}
        except ValueError:
            error = {}
        require(error.get("trace_id") == trace, "%s: error body lacks the request's trace_id" % x.id)
        checked += 1
    need(checked >= 10, "too few traced error responses")
    return {"errors": checked}
