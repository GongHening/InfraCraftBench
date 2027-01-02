# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exact view reductions. Inputs are ingress captures, immutable documents and device logs."""
from collections import Counter
import re

from common import NS, canonical_json, need, require
from predicates import context, device_sequences, error_problem
from retrieval import Analysis, answer_check, response_parts, stream_shape
from world import workload


def eligible(versions, cut, read_at, condition):
    # Fixtures issue reads only between commits. Removal priority also applies
    # immediately to the read carrying the deleting writer's session token.
    return [v for v in versions if v.created_ack <= cut and
            (v.removed is None or v.removed[1] > read_at) and workload.matches(v, condition)]


def exact(embedder, model, query, versions, k, include_text=True):
    q = embedder.vector(model, query.encode())
    scored = []
    for v in versions:
        for ordinal, (start, end) in enumerate(v.spans):
            data = v.chunk_text(ordinal)
            score = embedder.dot(q, embedder.vector(model, data))
            row = dict(doc_id=v.doc_id, doc_version=str(v.version), collection=v.collection,
                       chunk_id=v.chunk_id(ordinal), ordinal=ordinal, start=start, end=end, score=str(score))
            if include_text:
                row["text"] = data.decode()
            scored.append(row)
    scored.sort(key=lambda r: (-int(r["score"]), r["collection"], r["chunk_id"]))
    return [dict(r, rank=i) for i,r in enumerate(scored[:k], 1)]


def check_rows(actual, expected, label):
    require(isinstance(actual, list) and len(actual) == len(expected), label + ": incomplete top-k")
    for row, wanted in zip(actual, expected):
        require(isinstance(row, dict) and canonical_json({k: row.get(k) for k in wanted}) == canonical_json(wanted),
                label + ": wrong member, rank, model score, text or offsets")


def verify(rt, case):
    schedule = case.evidence.json(case.need("view_plan"))
    stage = schedule["stage"]
    probes = {name:(scope,error,replay) for name,scope,error,replay in schedule["probes"]}
    need(stage in (1,2,3) and len(probes) == len(schedule["probes"]), "invalid view probe schedule")
    required = {"control-1","pin-1","pin-retry","volatile","stable","foreign","tampered","malformed",
                "immediate","backfill","revoked","revoked-pin","healed","current"}
    if stage >= 2:
        required.update(["control-2","pin-2","limit","changed","stable-replay","stale-replay"])
    if stage == 3:
        required.update(["replay-new","replay-old","removed","still-full"])
    for phase in ("switched","upgraded")[:stage-1]:
        required.update(phase+"-"+scope+suffix for scope in ("old","new","live2")
                        for suffix in ("","-wide","-labels","-long","-answer"))
    need(required <= probes.keys(), "missing mandatory view probe")
    ctx = context(rt, case)
    devices = device_sequences(case)
    ops = {op.purpose[5:]:op for op in case.purpose("view") if op.kind in ("retrieve", "answer")}
    need(len(ops) == len(probes), "missing view probe recordings")
    observed = {}
    for name in probes:
        attempts = case.attempts(ops[name])
        need(len(attempts) == 1, "missing or duplicate view exchange")
        observed[name] = attempts[0]
    cuts, generations, tokens = {}, {}, {}
    ledger = {}
    device_counts = Counter()
    tags = set()
    for name, (scope, error, replay) in probes.items():
        x, op = observed[name], ops[name]
        tags.add(op.request_id)
        if scope in cuts:
            need(x.start < cuts[scope] + 2700 * NS, name + ": scope exceeded view lifetime")
        require(x.complete, name + ": no complete response")
        if error:
            require(not any(t.encode() in x.resp_bytes for t in tokens.values()), name + ": token in error body")
            status = 400 if error == "INVALID_VIEW" else 409
            issue = error_problem(x, status, error, True)
            require(not issue and x.error()["retryable"] is False, issue or name + ": retryable rejection")
            require(not x.header("x-quarry-view"), name + ": credential exposed by rejection")
            continue
        require(x.status == 200, f"{name}: unexpected {x.status}")
        require((x.header("idempotent-replay") == "true") == bool(replay), name + ": replay flag mismatch")
        if replay:
            first = observed[replay]
            require(first.resp_bytes == x.resp_bytes and first.req_bytes == x.req_bytes and
                    first.header("x-quarry-view") == x.header("x-quarry-view") and
                    first.header("x-quarry-index-generation") == x.header("x-quarry-index-generation") and
                    first.header("x-quarry-embedding-model") == x.header("x-quarry-embedding-model"),
                    name + ": replay differs from original")
            continue
        req = x.request_json()
        require(x.is_stream == bool(req.get("stream")), name + ": wrong transport")
        if x.is_stream:
            require(not stream_shape(x), name + ": malformed stream")
        body, result = response_parts(x)
        require(isinstance(body, dict) and result.get("partial") is False and result.get("missing_shards") == [],
                name + ": incomplete evidence")
        model = "hng-128-v1" if scope in ("old", "live1") else "hng-128-v2"
        gen = body.get("index_generation")
        require(isinstance(gen, str) and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", gen) and
                body.get("embedding_model") == x.header("x-quarry-embedding-model") == model and
                gen == x.header("x-quarry-index-generation") == generations.setdefault(model, gen),
                name + ": generation or embedding model changed")
        if scope in ("old","new"):
            if req.get("view") == "new":
                token = x.header("x-quarry-view", "")
                require(re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token) and token not in tokens.values(),
                        name + ": missing or reused view token")
                cuts[scope], tokens[scope] = x.start, token
            else:
                need(req.get("view") == tokens[scope], name + ": incorrect driver token")
            require(body.get("view") == x.header("x-quarry-view") == tokens[scope], name + ": token mismatch")
        else:
            require("view" not in body and x.header("x-quarry-view") is None, name + ": implicit historical read")
        versions = eligible(ctx.world.tenant_versions(op.tenant), cuts.get(scope, x.start), x.start, req["filter"])
        need(sum(len(v.spans) for v in versions) <= 64, "view probe outside the bounded exact workload")
        question = req.get("query", req.get("question"))
        wanted = exact(rt.embedder, model, question, versions, req["k"], x.route == "retrieve")
        check_rows(result.get("results"), wanted, name)
        units = {"embed_queries":"1", x.route+"_requests":"1"}
        if x.route == "answer":
            a = Analysis(x)
            a.results, a.body = wanted, body
            problems = answer_check(ctx, a)
            require(not problems, name + ": incorrect prompt, citations or answer: " + repr(problems[:2]))
            usage = (x.events()[-1][1] if x.is_stream else body)["usage"]
            units.update({k:str(usage[k]) for k in ("prompt_tokens","completion_tokens")})
            device_counts[op.request_id] += 1
            tagged = devices.get(op.request_id, [])
            require(len(tagged) == 1 and tagged[0]["completed"] and tagged[0]["tokens"] == usage["completion_tokens"]
                    and tagged[0]["model"] == rt.config["generation"]["model"],
                    name + ": missing or incorrect device execution")
        ledger[(op.tenant, op.key)] = (x.route, op.request_id, units)
    require(all(len(devices.get(tag, [])) == device_counts[tag] for tag in tags),
            "device work on replay or rejection")
    require(len(set(generations.values())) == len(generations), "rebuild reused the old generation")
    if stage >= 2:
        need(observed["switched-old"].request_json()["query"] != observed["pin-1"].request_json()["query"],
             "no fresh follow-up after switch")
        need(cuts["old"] < cuts["new"], "unordered view cuts")
    if stage == 3:
        need(observed["upgraded-old"].request_json()["query"] != observed["switched-old"].request_json()["query"],
             "no fresh follow-up after the upgrade")
    details = dict(probes=len(ops), views=len(tokens), device_sequences=sum(device_counts.values()))
    if stage == 3:
        need(set(tokens) == {"old","new"} and len(generations) == 2, "missing historical cohort")
        probe_keys = {op.key for op in ops.values()}
        requests = case.purpose("view-ledger")
        need(len(requests) == 1, "missing ledger capture")
        reply = case.attempts(requests[0])[-1]
        require(reply.status == 200 and reply.complete, "view ledger read failed")
        recorded = {}
        for row in reply.obj()["rows"]:
            key = row["idempotency_key"]
            if key not in probe_keys and row["request_id"] not in tags:
                continue
            pair = row["tenant"], key
            require(pair not in recorded, "duplicate charge for a view operation")
            recorded[pair] = (row["op"], row["request_id"], {k:v for k,v in row["units"].items() if v != "0"})
        require(recorded == ledger, "ledger differs from successful non-replayed view operations")
        details["charges"] = len(ledger)
    return details
