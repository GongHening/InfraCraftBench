"""Corpus, API and generation cases using the authored independent reductions."""
import json
import math
import subprocess
import time

import answer_quality
import predicates as pred
from common import Incomplete, InfraError, need, require
import chunker
from recording import Journal
from world import workload

from observe import capture_devices


CORPUS = {"alpha":60, "beta":36, "gamma":36, "scale":96}


def frozen_devices(work, name):
    """The device log of both workers, or None if two attempts cannot read it."""
    for attempt in range(2):
        try:
            records = capture_devices(work.cluster)
            break
        except (InfraError, OSError, subprocess.SubprocessError, ValueError, KeyError) as error:
            # A device can be appending to the files that are being read.
            work.cluster.lifecycle.write(dict(device_log=name, attempt=attempt, error=f"{type(error).__name__}: {error}"))
            time.sleep(.5)
    else:
        return None
    path = work.cluster.path / f"device-{name}.jsonl"
    log = Journal(path)
    try:
        for record in records:
            log.write(record)
    finally:
        log.close()
    return path


def corpus_sizes(work, tenant, count):
    docs = [work.doc(tenant, i) for i in range(count)]
    chunk = work.config["chunk"]
    sizes = [len(chunker.chunk(doc.text.encode(), chunk["max_bytes"], chunk["overlap_bytes"])) for doc in docs]
    return docs, sizes


def filtered_queries(work, tenant, count):
    """Keep 24 in-band probes and six empty controls."""
    docs, sizes = corpus_sizes(work, tenant, count)
    total = sum(sizes)
    selected = [(work.first(doc)[:180], {"doc_id_prefix": doc.doc_id})
                for doc, size in zip(docs, sizes) if .001 <= size / total <= .5 and size <= 8][:5]
    need(len(selected) == 5, f"{tenant}: insufficient small nonempty filters")
    for number in range(256):
        row = workload.query(work.seed, tenant, "filtered", number, population=count)
        matches = sum(size for doc, size in zip(docs, sizes) if workload.matches(doc, row["filter"]))
        if .001 <= matches / total <= .5:
            selected.append((row["query"], row["filter"]))
        if len(selected) == 24:
            break
    need(len(selected) == 24, f"{tenant}: insufficient in-band filters")
    return selected + [(work.first(docs[i]), {"doc_id_prefix": f"absent-{i}"}) for i in range(6)]


def tenant_recall(analyses, minimum, purpose, visible=None):
    """Selectivity uses the tenant's quiescent, visible chunk population."""
    require(all(a.x.header("idempotent-replay") != "true" for a in analyses),
            f"{purpose}: unexpected replay of a standalone quality request")
    report = {}
    for tenant in CORPUS:
        rows = [a for a in analyses if a.tenant == tenant and a.recall is not None]
        counts = {}
        if visible is not None:
            total = visible[tenant]
            require(total > 0, f"{tenant}: empty quality corpus")
            empty = [a for a in rows if a.required_count == 0]
            require(len(empty) >= 6 and all(not a.results for a in empty),
                    f"{tenant}: missing or nonempty negative controls")
            rows = [a for a in rows if .001 <= a.required_count / total <= .5]
            counts = dict(empty_controls=len(empty), small_match_queries=sum(a.required_count <= a.k for a in rows))
        require(len(rows) >= minimum, f"{tenant}: only {len(rows)} complete {purpose} requests")
        value = math.fsum(a.recall for a in rows) / len(rows)
        report[tenant] = dict(count=len(rows), recall=value, **counts)
        require(value >= .95, f"{tenant} {purpose}: {report[tenant]}")
    if visible is not None:
        sparse = sum(row["small_match_queries"] for row in report.values())
        require(sparse >= 5, "fewer than five nonempty selective filters were observed")
        report["small_match_queries"] = sparse
    return report


def answer_questions(work):
    """Balance k and filter coverage before looking at any search result."""
    questions = []
    for tenant_index, tenant in enumerate(answer_quality.TENANTS):
        count = CORPUS[tenant]
        docs, sizes = corpus_sizes(work, tenant, count)
        total = sum(sizes)
        filters = []
        for condition in workload.FILTERS:
            matches = sum(size for d, size in zip(docs, sizes) if workload.matches(d, condition))
            if matches > 8 and .001 <= matches / total <= .5:
                filters.append(condition)
        need(len(filters) >= 2, f"{tenant} insufficient distinct large filters")
        default = work.config["tenants"][tenant]["default_template"]
        other = "rag-v2" if default == "rag-v1" else "rag-v1"
        seen = set()
        for filtered, kind in enumerate(("semantic", "filtered")):
            # Separate query numbers from retrieve and long-stream probes. Cycle
            # through eligible predicates so a common filter cannot dominate.
            number = 512
            for k in answer_quality.KS:
                for i in range(answer_quality.PER_K):
                    while True:
                        query = workload.query(work.seed, tenant, kind, number, population=count)["query"]
                        number += 1
                        if query not in seen:
                            seen.add(query)
                            break
                    position = (k - 1) * answer_quality.PER_K + i
                    condition = filters[position % len(filters)] if filtered else None
                    template = (None, other, default, other)[(i + k) % 4]
                    stream = (i // 2 + i + tenant_index + filtered + k) % 2 == 0
                    gateway = (i // 2 + k + filtered) % 2
                    questions.append(dict(tenant=tenant, text=query, condition=condition, k=k, template=template,
                                          stream=stream, gateway=gateway, max_tokens=8 if i < 3 else 2,
                                          replay=i == 0 and k in (1, 4, 8)))

        # Ask the same question under both templates. The two nonempty pairs
        # share a document and differ in k, exercising the cache across requests.
        small = next(((d, n) for d, n in zip(docs, sizes) if 0 < n < 8), None)
        need(small, f"{tenant} no small answer control")
        doc, size = small
        prefix = {"doc_id_prefix": doc.doc_id}
        for k, condition, templates in ((8, {"doc_id_prefix": "absent"}, (None, other)),
                                        (8, prefix, ("rag-v1", "rag-v2")), (size, prefix, (other, None))):
            for i, template in enumerate(templates):
                questions.append(dict(tenant=tenant, text=work.first(doc)[:180], condition=condition, k=k,
                                      template=template, stream=bool(i), gateway=i, max_tokens=8, replay=False))
    return questions


def send_answers(work):
    questions = answer_questions(work)

    def generate(number):
        row = questions[number].copy()
        replay = row.pop("replay")
        default = work.config["tenants"][row["tenant"]]["default_template"]
        label = row["template"] or default.replace("rag-", "default-")
        row.update(seed=str(work.seed), key=f"quality-{number}")
        work.answer(**row, purpose="template:" + label)
        if replay:
            # Reuse this worker immediately. Waiting for the whole batch can
            # outlive the key retention period of the first few requests.
            row["gateway"] = 1 - row["gateway"]
            work.answer(**row, purpose="template:replay")

    work.parallel(generate, range(len(questions)), workers=4)


def score_quality(grade, work):
    docs, ingests = work.seed_corpus(CORPUS)
    if not any(reply[0] in (200, 201) for reply in ingests):
        raise AssertionError("all scheduled corpus ingests failed")
    fresh = time.monotonic() + 3
    work.parallel(lambda doc: work.read(doc, "chunk-list"), docs)
    vectors = []
    for doc, outcome in zip(docs, ingests):
        if outcome[0] not in (200, 201):
            continue
        version = work.body(outcome).get("version")
        vectors.append((doc, f"{doc.doc_id}~{version}~0"))
    work.parallel(lambda pair: work.send("GET", work.chunkpath(*pair, "?include=vector"), tenant=pair[0].tenant,
                                         kind="get_chunk", purpose="vector"), vectors)

    probes = []
    for tenant, count in CORPUS.items():
        for number in range(24):
            q = workload.query(work.seed, tenant, "semantic", number, population=count)
            probes.append((tenant, q["query"], "recall", None))
        probes.extend((tenant, text, "recall-filtered", condition)
                      for text, condition in filtered_queries(work, tenant, count))
    time.sleep(max(0, fresh - time.monotonic()))
    work.parallel(lambda row: work.query(row[1], row[0], row[2], k=10, condition=row[3]), probes)

    send_answers(work)
    long = [workload.query(work.seed, "beta", "semantic", 40 + i, population=CORPUS["beta"])["query"] for i in range(8)]
    work.parallel(lambda question: work.answer(question, "beta", "stream-long", stream=True, max_tokens=128), long, workers=4)
    for i in range(3):
        work.answer("x!" * 1900 + str(i), purpose="prompt-too-long")
    baseline = work.case("quality", device_log=frozen_devices(work, "quality"))

    def recall(rt, data, filtered):
        ctx = pred.context(rt, data)
        purpose = "recall-filtered" if filtered else "recall"
        analyses = ctx.analyses(route="retrieve", purpose=purpose)
        bad = [v for a in analyses for v in a.violations]
        require(not bad, "; ".join(v[1] for v in bad[:5]))
        visible = {tenant: sum(len(v.spans) for v in ctx.world.tenant_versions(tenant) if v.removed is None)
                   for tenant in CORPUS}
        return tenant_recall(analyses, 24, purpose, visible if filtered else None)

    grade.run_pred("X2-ING-002", baseline, pred.chunking)
    grade.run_pred("X2-EMB-001", baseline, pred.embedding_scores)
    grade.run_pred("X2-IDX-001", baseline, lambda rt, c: recall(rt, c, False))
    grade.run_pred("X2-IDX-002", baseline, lambda rt, c: recall(rt, c, True))
    def generation_measure(rt, data, name):
        scheduled = pred.ops_of(data,"template")
        exchanges = [pred.final(data,op) for op in scheduled]
        require(len(exchanges) == answer_quality.ORIGINALS + answer_quality.REPLAYS,
                "generation schedule did not produce all attempts")
        successes = [x for x in exchanges if answer_quality.completed(x)]
        minimum = 20 if name == "templates" else 100
        streams = sum(x.is_stream for x in successes)
        replays = sum(x.header("idempotent-replay") == "true" for x in successes)
        # The replay predicate checks each scheduled pair against the retention
        # period before deciding whether the repeat needed a replay header.
        short = len(successes) < minimum or (name == "streaming_and_tags" and streams < 50)
        if short:
            # Judge a shortfall only after observing every scheduled HTTP response and
            # independently validating the subset that actually reached the API client.
            statuses = {}
            for x in exchanges:
                statuses[str(x.status)] = statuses.get(str(x.status),0)+1
            if any(not x.complete for x in exchanges):
                raise Incomplete(f"one or more generation HTTP responses were incomplete: {statuses}")
            checks = pred._answer_problems(rt,data)
            failures = [p for _,problems in checks for p in problems]
            require(not failures,"; ".join(p[1] for p in failures[:3]))
            sequences = pred.device_sequences(data)
            if name == "citations":
                for op in pred.ops_of(data,"prompt-too-long"):
                    problem = pred.error_problem(pred.final(data,op),400,"PROMPT_TOO_LONG",True)
                    require(problem is None and not sequences.get(op.request_id),problem or "over-budget request reached device")
            if name == "streaming_and_tags":
                for x in successes:
                    op = data.ops[x.op]
                    tagged = sequences.get(op.request_id,[])
                    if x.header("idempotent-replay") == "true":
                        require(not tagged,"answer replay opened a device sequence")
                    else:
                        usage = (x.events()[-1][1] if x.is_stream else x.obj())["usage"]
                        require(len(tagged) == 1 and tagged[0]["completed"]
                                and tagged[0]["tokens"] == usage["completion_tokens"],
                                "answer and device tag/token count differ")
            require(False,f"{len(checks)} oracle-checked answers, {minimum} required; {streams} streams, "
                          f"{replays} replays; observed HTTP outcomes {statuses}")
        return getattr(pred,name)(rt,data)

    for entry,name in enumerate(("generation_oracle","citations","templates","streaming_and_tags"),1):
        grade.run_pred(f"X2-GEN-{entry:03}",baseline,lambda rt,case,n=name:generation_measure(rt,case,n))


def deletion_queries(ctx, victims, model):
    """Choose questions whose exact pre-delete top ten loses a strict majority of its members."""
    universe = ctx.universe("alpha", model)
    rows = [v for v in ctx.world.tenant_versions("alpha") if v.removed is None]
    live = [i for v in rows for i in universe.by_version[id(v)]]
    removed = {i for v in rows if (v.collection, v.doc_id) in victims for i in universe.by_version[id(v)]}
    chosen = {}
    for ordinal in range(max((len(v.spans) for v in rows), default=0)):
        for v in rows:
            if (v.collection, v.doc_id) not in victims or ordinal >= len(v.spans):
                continue
            query = v.chunk_text(ordinal)
            top = universe.top(ctx.embedder.vector(model, query), 10, live)
            hits = len(set(top) & removed)
            if hits > 5:
                chosen[query.decode()] = hits
            if len(chosen) == len(victims):
                return chosen
    need(False, "insufficient probes with a majority of the pre-delete top ten removed")


def check_refill(ordinary):
    require(all(a.recall is not None and not a.violations and not a.allowed_present
                and len(a.results) == min(a.k, a.required_count) for a in ordinary),
            "invalid or short nearest-neighbor result after removing top hits")
    recall = math.fsum(a.recall for a in ordinary) / len(ordinary)
    require(recall >= .95, "nearest-neighbor recall degraded after removing top hits")
    return recall


def tombstones(grade, work):
    removed = []
    for doc in [work.doc("alpha", i) for i in range(20)]:
        text = work.first(doc)
        condition = {"doc_id_prefix":doc.doc_id}
        outcome = work.query(text, purpose="tombstone-before", condition=condition, k=10)
        removed.append((doc, text, condition, outcome))
    case = work.case("tombstone-before")
    victims = {(doc.collection, doc.doc_id) for doc, *_ in removed}
    probes = deletion_queries(pred.context(grade.runtime(case), case), victims, work.config["embedding"]["model"])
    deletes = work.parallel(lambda row: work.remove(row[0], "tombstone-remove"), removed)
    work.purge_due = time.monotonic() + 605
    time.sleep(2.02)
    results = work.parallel(lambda row: work.query(row[1], purpose="tombstone-after", condition=row[2], k=10), removed)
    work.parallel(lambda text:work.query(text,purpose="tombstone-recall",k=10),probes)

    def tomb(rt, data):
        ctx = pred.context(rt, data)
        seen = ctx.analyses(route="retrieve", purpose="tombstone-after")
        ordinary = ctx.analyses(route="retrieve", purpose="tombstone-recall")
        require(len(seen) == len(removed) == len(ordinary), "some tombstone queries failed")
        require(all(reply[0] == 200 for reply in deletes), "tombstone removal was not acknowledged")
        revoked = {(v.collection, v.doc_id) for v in ctx.world.tenant_versions("alpha") if v.removed is not None}
        require(victims <= revoked, "not all chosen versions had a recorded removal")
        require({a.query for a in ordinary} == probes.keys(), "missing post-delete query")
        recall = check_refill(ordinary)
        require(all(a.recall is not None and not a.violations for a in seen), "invalid results after deletion")
        require(all(reply[0] == 200 and not json.loads(reply[2])["results"] for reply in results),
                "removed document still present in its exact document filter")
        require(all(before[0] == 200 and json.loads(before[2])["results"] for _, _, _, before in removed),
                "tombstone probes lacked a live positive control")
        return {"queries": len(seen), "mean_recall": recall, "removed_from_top_ten": list(probes.values())}

    grade.run_pred("X2-IDX-003", work.case("tombstone"), tomb)


def score_api(grade, work):
    docs = workload.special(work.seed)
    for doc in docs:
        work.put(doc, "unicode")
        work.read(doc, "unicode-get")
    time.sleep(3.02)
    for doc in [d for d in docs if "nfc" in d.doc_id or "nfd" in d.doc_id]:
        work.query(work.first(doc), doc.tenant, "unicode-query", doc=doc, k=5)
    invalid_doc = work.doc("alpha", 200000)
    put = work.docpath(invalid_doc)
    work.send("PUT", put, purpose="unicode:lone-surrogate", body=b'{"text":"\\ud800"}')
    work.send("PUT", put, purpose="unicode:invalid-utf8", body=b'{"text":"\xff"}')
    deleted = work.doc("alpha", 200001)
    previous = work.put(deleted, "error-fixture")
    work.remove(deleted, "error-fixture")
    deleted_version = work.body(previous).get("version", "none")
    tests = {
        "unknown-route":("GET", "/v1/unknown", None, None),
        "bad-json":("PUT", put, b"{", None),
        "missing-text":("PUT", put, {}, None),
        "unknown-key":("PUT", put, {"text":"short","unknown":1}, None),
        "bad-doc-id":("PUT", put + "%20", {"text":"short"}, None),
        "bad-collection":("PUT", f"/v1/collections/%23%23%23/documents/{invalid_doc.doc_id}", {"text":"short"}, None),
        "empty-text":("PUT", put, {"text":""}, None),
        "too-large":("PUT", put, {"text":"x"*(work.config["ingest"]["max_document_bytes"]+1)}, None),
        "no-auth":("GET", put, None, "none"),
        "bad-key":("GET", put, None, "invalid"),
        "operator-on-tenant-route":("GET", put, None, "operator"),
        "tenant-on-admin":("GET", "/admin/v1/config", None, None),
        "health-on-tenant-route":("GET", put, None, "health"),
        "k-zero":("POST", "/v1/retrieve", {"query":"test", "k":0}, None),
        "k-too-large":("POST", "/v1/retrieve", {"query":"test", "k":1000}, None),
        "bad-filter":("POST", "/v1/retrieve", {"query":"test", "filter":{"unknown":"invalid"}}, None),
        "bad-template":("POST", "/v1/answer", {"question":"test", "template":"unsupported"}, None),
        "max-tokens-too-large":("POST", "/v1/answer", {"question":"test", "max_tokens":4096}, None),
        "bad-seed":("POST", "/v1/answer", {"question":"test", "seed":"x"}, None),
        "delete-absent":("DELETE", put, None, None),
        "get-absent":("GET", put, None, None),
        "get-deleted":("GET", work.docpath(deleted), None, None),
        "chunk-absent":("GET", work.chunkpath(deleted, "absent~123~0"), None, None),
        "chunk-deleted":("GET", work.chunkpath(deleted, f"{deleted.doc_id}~{deleted_version}~0"), None, None),
        "bad-session":("GET", put, None, None),
        "usage-bad-range":("GET", "/v1/usage?from=2&to=1", None, None)
    }
    for name, (method, path, body, credential) in tests.items():
        headers = {"X-Quarry-Session":"broken"} if name == "bad-session" else None
        work.send(method, path, body=body, credential=credential, headers=headers, purpose="probe:" + name)
        if name in pred.NO_EFFECT_PROBES:
            work.send("GET", put, purpose="after:" + name)

    question = workload.query(work.seed, "alpha", "semantic", 5, population=CORPUS["alpha"])["query"]
    # In ms after the sending. The tight deadlines pass at different points of the work that precedes an answer.
    for name, offsets in (("past", [-150]*3), ("tight", range(4, 26, 2)), ("generous", [30_000]*5)):
        for i, offset in enumerate(offsets):
            headers = {"X-Quarry-Deadline-Ms":str(time.time_ns()//1_000_000 + offset)}
            if i % 2:
                work.query(question, purpose="deadline:" + name, headers=headers)
            else:
                work.answer(question, purpose="deadline:" + name, headers=headers)

    data = work.case("api", device_log=frozen_devices(work, "api"))
    grade.run_pred("X2-API-001", data, pred.error_contract)
    grade.run_pred("X2-API-003", data, pred.deadlines)
    grade.run_pred("X2-ING-003", data, pred.unicode_documents)


def idempotency(grade, work):
    question = workload.query(work.seed, "alpha", "semantic", 5, population=CORPUS["alpha"])["query"]

    def measure():
        doc, conflict_doc = work.doc("alpha", 200002), work.doc("alpha", 200002, 1)
        key = "api-wide-key"
        initial = work.put(doc, "idem:replay", gateway=0, key=key)
        replay = work.put(doc, "idem:replay", gateway=1, key=key)
        changed = work.send("PUT", work.docpath(doc), kind="probe", purpose="idem:conflict-body",
                            body=workload.ingest_body(conflict_doc), gateway=1, key=key)
        path = work.doc("alpha", 200003)
        changed_path = work.send("PUT", work.docpath(path), kind="probe", purpose="idem:conflict-path",
                                 body=workload.ingest_body(path), gateway=1, key=key)
        shared = work.put(work.doc("beta", 200002), "idem:cross-tenant", key=key)
        duplicates = work.parallel(lambda gw: work.put(path, "idem:concurrent", gateway=gw, key="api-concurrent"), range(2))
        query = [work.query(question, purpose="idem:retrieve", gateway=i, key="api-retrieve") for i in range(2)]
        answers = [work.answer(question, purpose="idem:answer", gateway=i, key="api-answer") for i in range(2)]
        removed = [work.remove(path, "idem:delete", gateway=i, key="api-delete") for i in range(2)]
        # Reduce the completed exchanges first. A later restart watchdog
        # cannot invalidate an observed conflict or replay violation.
        def verify_repeat(before, after):
            work.ok(before, "original")
            work.ok(after, "idempotent repeat")
            require(before[0] == after[0] and before[2] == after[2]
                    and after[1].get("idempotent-replay") == "true", "repeat status, body or replay header differs")
        for before, after in ((initial, replay), query, answers, removed):
            verify_repeat(before, after)
        for reply in (changed, changed_path):
            require(reply[0] == 409 and json.loads(reply[2])["error"]["code"] == "IDEMPOTENCY_CONFLICT",
                    "changed payload or route reused key")
        require(all(r[0] == 201 for r in duplicates) and duplicates[0][2] == duplicates[1][2]
                and sum(r[1].get("idempotent-replay") == "true" for r in duplicates) == 1, "concurrent duplicate mutated twice")
        work.ok(shared, "cross-tenant key scope", (201,))
        work.cluster.restart(["gateway-0", "gateway-1"])
        verify_repeat(initial, work.put(doc, "idem:after-restart", gateway=1, key=key))
        return {"replay_cases":5, "conflict_cases":2, "concurrent_requests":2}
    grade.trial("X2-API-002", measure)
