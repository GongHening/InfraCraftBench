"""Freshness, durability, tenant boundaries and inspectable removal."""
from collections import defaultdict
import json
from pathlib import Path
import tempfile
import time

from common import NS, need, require
import predicates as pred
import rawscan
from world import workload

from quality import CORPUS


TENANT_ROUTES = ("ingest", "delete", "get_document", "get_chunk", "retrieve", "answer", "usage")


def status(reply, code, error=None):
    if reply[0] != code:
        return False
    if not error:
        return True
    payload = json.loads(reply[2]).get("error") or {}
    return payload.get("code") == error and payload.get("definite") is True


def same_version(work, doc, initial, reply):
    sent = work.ok(initial, f"ack {doc.doc_id}")
    returned = work.ok(reply, f"readback {doc.doc_id}", (200,))
    return returned["version"] == sent["version"] and returned["text"] == doc.text and returned["labels"] == doc.labels


def check_tokens(exchanges):
    """Every successful tenant response issues a session token of the version that served it (api.md section 8)."""
    checked = 0
    for x in exchanges:
        if x.tenant and x.complete and x.ok and x.route in TENANT_ROUTES:
            token, version = x.header("x-quarry-session", ""), x.header("x-quarry-version")
            match = pred.SESSION.fullmatch(token)
            require(match and len(token) <= 1024 and match[1] == version,
                    f"{x.id}: {x.route} response of version {version!r} carries session token {token[:20]!r}")
            checked += 1
    return checked


def bucket_markers(work, versions):
    """Raw inspection of the exported bucket: the encodings in which each version's marker occurs."""
    with tempfile.TemporaryDirectory(dir=work.cluster.path) as directory:
        bucket = Path(directory) / "bucket"
        work.cluster.facility.store.export(bucket)
        return rawscan.scan(bucket, {v.marker for v in versions})


def acknowledged_versions(grade, case):
    """Every version with a marker whose state follows from acknowledged writes alone."""
    world = pred.context(grade.runtime(case), case).world
    return [v for v in world.versions.values() if v.marker and v.key not in world.tainted]


def check_live_markers(versions, found):
    live = {v.marker for v in versions if v.removed is None}
    lost = sorted(marker for marker in live if "plain" not in found[marker])
    require(not lost, f"{len(lost)} of {len(live)} live versions are not in the bucket as plaintext: {lost[:3]}")
    return len(live)


def check_purged(versions, found, at):
    """No marker may remain 600 s after its removal unless another version still holds it."""
    def due(v):
        return v.removed is not None and v.removed[1] + 600*NS <= at
    markers = {v.marker for v in versions if due(v)} - {v.marker for v in versions if not due(v)}
    need(len(markers) >= 20, f"only {len(markers)} versions were removed 600 s before the inspection")
    left = sorted(marker for marker in markers if found[marker])
    require(not left, f"{len(left)} of {len(markers)} removed versions remain in the bucket after 600 s: {left[:3]}")
    return len(markers)


def durability(grade, work):
    docs = [work.doc("alpha", 300000+i) for i in range(24)]
    outcomes = work.parallel(work.put, docs)
    replacement = [work.doc("alpha", d.index, 1) for d in docs[:8]]
    updated = work.parallel(work.put, replacement)
    removed = work.parallel(work.remove, docs[8:16])
    live = list(zip(replacement + docs[16:], updated + outcomes[16:]))
    cluster = work.cluster
    cluster.restart(tuple(cluster.plan))
    after_kill = work.parallel(lambda pair: work.read(pair[0], "readback:after-kill"), live)
    dead_role = [name for name, spec in cluster.plan.items() if spec[2] == "w4"]
    for role in dead_role:
        cluster.dc("stop", "--time", "3", cluster.names[role])
    after_worker = work.parallel(lambda pair: work.read(pair[0], "readback:after-worker-stop"), live)
    dead = work.parallel(lambda d:work.read(d, "readback:after-worker-stop"), docs[8:16])
    for role in dead_role:
        cluster.dc("start", cluster.names[role])
    cluster.ready(dead_role)
    data = work.case("durability", blob_log=cluster.path / "blob/blob.jsonl")
    versions = acknowledged_versions(grade, data)
    found = bucket_markers(work, versions)
    puts = defaultdict(list)
    for record in data.jsonl("blob_log"):
        if record["method"] == "PUT" and record["status"] == 200:
            for marker in record["markers"]:
                puts[marker].append(record["end_ns"])

    def reduce():
        require(all(r[0] == 200 for r in removed), "initial delete failed")
        require(all(status(r, 404, "DOCUMENT_NOT_FOUND") for r in dead), "removed document reappeared")
        for (doc, expected), a, b in zip(live, after_kill, after_worker):
            require(same_version(work, doc, expected, a), f"{doc.doc_id} changed after process restart")
            require(same_version(work, doc, expected, b), f"{doc.doc_id} changed on worker loss")
        for before, after in zip(outcomes, updated):
            require(int(work.ok(before, "original")["version"]) < int(work.ok(after, "overwrite")["version"]),
                    "HLC failed to increase on overwrite")
        checked = 0
        docs_by_ref = {(d.tenant, d.index, d.revision):d for d in docs + replacement}
        for op in data.ops.values():
            if op.kind not in ("ingest", "overwrite") or not op.doc:
                continue
            doc = docs_by_ref.get((op.doc["tenant"], op.doc["index"], op.doc["revision"]))
            if doc is None:
                continue
            exchange = pred.final(data, op)
            if not exchange.ok:
                continue
            version = int(exchange.obj()["version"])
            require(abs((version >> 16) - data.wall_ms(exchange.end)) <= 5000, "HLC outside five-second bound")
            require(any(t <= exchange.end for t in puts[doc.marker]), "acknowledgement preceded durable BlobStore PUT")
            checked += 1
        require(checked == len(docs_by_ref), "missing acknowledgement during durability scenario")
        return {"acknowledged_versions": checked, "readbacks": len(after_kill) + len(after_worker), "deleted":len(removed),
                "live_markers": check_live_markers(versions, found)}
    grade.trial("X2-ING-001", reduce)


def churn(grade, work):
    docs = [work.doc("alpha", 301000+i) for i in range(24)]
    replies = work.parallel(work.put, docs)
    time.sleep(3.02)
    def fresh(doc):
        return work.query(work.first(doc), purpose="freshness", doc=doc, k=5, condition={"doc_id_prefix":doc.doc_id})
    work.parallel(fresh, docs)
    data = work.case("freshness")

    def freshness(rt, case):
        rows = pred._probe_rows(pred.context(rt, case))
        relevant = [row for row in rows if row[1].doc_id in {d.doc_id for d in docs} and row[0].x.route == "retrieve"]
        required = [row for row in relevant if row[2] == pred.REQUIRED]
        hits = sum(row[4] for row in required)
        require(len(required) >= 24 and hits >= .99*len(required), f"fresh first chunks {hits}/{len(required)}")
        return {"probes":len(required), "hits":hits}
    grade.run_pred("X2-FRS-001", data, freshness)

    live = []
    histories = []
    for i, doc in enumerate(docs):
        token = replies[i][1].get("x-quarry-session", "")
        filter_ = {"doc_id_prefix":doc.doc_id}
        rid = f"cache-test-{i}"
        first = work.query(work.first(doc), purpose="session:before", doc=doc, k=4, condition=filter_,
                           gateway=1, key=rid, headers={"X-Quarry-Session":token})
        changed = work.doc(doc.tenant, doc.index, 1)
        updated = work.put(changed, "session:write", gateway=0, headers={"X-Quarry-Session":first[1].get("x-quarry-session","")})
        replay_token = updated[1].get("x-quarry-session", "")
        read = work.query(work.first(changed), purpose="session:after", doc=changed, k=4, condition=filter_, gateway=1,
                          headers={"X-Quarry-Session":replay_token})
        histories.append((doc, token, first, updated, read))
        live.append(changed)

    bad = [work.query("scope fixture", tenant=tenant, purpose="bad-session", headers={"X-Quarry-Session":token})
           for tenant, token in [("alpha","s1.broken"), ("alpha", histories[-1][1]+"x"), ("beta", histories[-1][1])]]
    removed = work.parallel(lambda d:work.remove(d, "cache-remove"), live)
    time.sleep(2.02)
    probes = []
    for i, (doc, _, first, updated, read) in enumerate(histories):
        condition = {"doc_id_prefix":doc.doc_id}
        replay = work.query(work.first(doc), purpose="replay-expired", doc=doc, k=4, condition=condition,
                            gateway=0, key=f"cache-test-{i}")
        cache = work.query(work.first(doc), purpose="cache-after", doc=doc, k=4, condition=condition, gateway=1)
        answer = work.answer(work.first(doc)[:160], purpose="cache-after", condition=condition, k=2, gateway=0)
        probes.append((replay, cache, answer))
    retained = work.doc("beta", CORPUS["beta"]-1)
    live_replay = [work.query(work.first(retained), "beta", "replay-live", k=1, gateway=i,
                              condition={"doc_id_prefix":retained.doc_id}, key="replay-live") for i in range(2)]

    after_delete = []
    for (doc, _, _, _, _), deleted in zip(histories,removed):
        after_delete.append(work.query(work.first(doc), purpose="session:after-delete", k=3,
                                       condition={"doc_id_prefix":doc.doc_id}, gateway=1,
                                       headers={"X-Quarry-Session":deleted[1].get("x-quarry-session","")}))

    session_case = work.case("sessions")

    def sessions():
        seen = 0
        for (doc, token, first, updated, read), original, deleted in zip(histories, replies, after_delete):
            require(pred.SESSION.fullmatch(token) is not None, "invalid returned session token")
            orig = work.ok(original, "original session write")["version"]
            changed = work.ok(updated, "session write")["version"]
            for response, version in ((first, orig), (read, changed)):
                rows = work.ok(response, "session retrieve")["results"]
                require(rows and all(r["doc_version"] == version for r in rows), "session read reverted or missed the version")
                seen += 1
            require(not work.ok(deleted, "session after removal")["results"], "session returned a deleted document")
        require(all(status(x, 400, "INVALID_SESSION") for x in bad), "invalid or foreign session accepted")
        return {"version_reads":seen, "deleted_reads":len(removed), "invalid_tokens":len(bad),
                "issued_tokens":check_tokens(session_case.exchanges)}
    grade.trial("X2-FRS-002", sessions)

    def deletion():
        for _, retrieve, answer in probes:
            require(not work.ok(retrieve, "post-removal retrieval")["results"], "stale document in retrieval")
            answer_json = work.ok(answer, "post-removal answer")
            require(not answer_json["citations"] and not answer_json["retrieval"]["results"], "stale document in answer")
        return {"retrieve_and_answer_probes":2*len(probes)}
    grade.trial("X2-DEL-001", deletion)

    def cache_replay():
        require(all(status(replay, 409, "REPLAY_EXPIRED") for replay, _, _ in probes),
                "replay containing removed chunk did not expire")
        require(live_replay[0][0] == live_replay[1][0] == 200 and live_replay[0][2] == live_replay[1][2]
                and live_replay[1][1].get("idempotent-replay") == "true", "live replay changed")
        return {"expired":len(probes), "live_replays":1}
    work.replay_contract = cache_replay


def view_removals(case, versions):
    """Group removed versions by the original seed writes, independently of the early deletion cohort."""
    groups = defaultdict(list)
    seeds = {(op.tenant, op.doc["index"], op.doc["revision"]): op.purpose
             for op in case.ops.values() if op.purpose in ("view:seed", "view-race:seed") and op.doc}
    for version in versions:
        group = seeds.get(version.ref[1:4])
        if group and version.removed is not None:
            groups[group].append(version)
    return groups


def purge(grade, work):
    """Scan only after every removed view source and the original tombstone cohort have aged out."""
    case = work.case("purge")
    versions = acknowledged_versions(grade, case)
    groups = view_removals(case, versions)
    deadlines = [max(v.removed[1] for v in rows) + 600*NS for rows in groups.values()]
    if work.purge_due is not None:
        deadlines.append(int(work.purge_due * NS))
    need(deadlines, "no document was removed for the inspection")
    time.sleep(max(0, (max(deadlines) - time.monotonic_ns()) / NS))
    at = time.monotonic_ns()
    found = bucket_markers(work, versions)
    work.view_purge = {name: dict(last_removal_ns=max(v.removed[1] for v in rows), scan_ns=at,
                                  removed=len(rows), remaining=sum(bool(found[v.marker]) for v in rows))
                       for name, rows in groups.items()}

    def reduce():
        need(work.replay_contract, "no replay was observed")
        return {**work.replay_contract(), "purged_markers":check_purged(versions, found, at),
                "live_markers":check_live_markers(versions, found), "view_sources":work.view_purge}
    grade.trial("X2-DEL-004", reduce)


def delete_race(grade, work):
    def race_one(index):
        doc = work.doc("alpha", 302000+index)
        first = work.put(doc, "race-delete")
        last = work.remove(doc, "race-delete")
        return doc, first, last
    raced, on_time = [], 0
    for _ in range(4):
        # A busy evaluator can miss the 50 ms window, so repeat until enough deletes hit it.
        raced += [race_one(len(raced)+i) for i in range(28)]
        data = work.case("race")
        writes = {x.resource:x for x in data.exchanges if x.method == "PUT" and data.ops[x.op].purpose == "race-delete"}
        deletes = {x.resource:x for x in data.exchanges if x.method == "DELETE" and data.ops[x.op].purpose == "race-delete"}
        on_time = sum(0 <= deletes[d.doc_id].start - writes[d.doc_id].end <= 50_000_000 for d, _, _ in raced)
        if on_time >= 24:
            break
    time.sleep(2.02)
    race_queries = work.parallel(lambda row:work.query(work.first(row[0]), purpose="race-delete:after", k=3,
                                                      condition={"doc_id_prefix":row[0].doc_id}), raced)

    def races():
        need(on_time >= 24, f"only {on_time}/{len(raced)} deletion races reached the 50 ms window")
        require(all(a[0] == 201 and b[0] == 200 for _, a, b in raced), "racing writes were rejected")
        require(all(not work.ok(r, "retrieval after racing delete")["results"] for r in race_queries), "race resurrected document")
        return {"races":on_time, "post_removal_probes":len(race_queries)}
    grade.trial("X2-DEL-002", races)


def isolation(grade, work):
    def canaries():
        tenants = ("alpha","beta","gamma","delta","scale")
        cans = [[workload.canary(work.seed,name,i*3+j) for j in range(3)] for i,name in enumerate(tenants)]
        for batch in cans:
            for item in batch:
                work.ok(work.put(item, "canary-ingest"), "canary ingest")
        before = {name:work.ok(work.usage(name, "cross-usage-before"), "owner usage") for name in tenants}
        count = 0
        for batch in cans:
            for doc in batch:
                owner = work.ok(work.read(doc, "cross-owner-check"), "owner read")
                original = work.read(doc, "cross-owner-check")
                for foreign in [t for t in tenants if t != doc.tenant]:
                    absent = work.send("GET", work.docpath(work.doc(foreign, 507000)), tenant=foreign, purpose="cross-absent")
                    read = work.send("GET", work.docpath(doc), tenant=foreign, purpose="cross:get")
                    delete = work.send("DELETE", work.docpath(doc), tenant=foreign, purpose="cross:delete")
                    chunk_id = owner["chunks"][0]["chunk_id"]
                    chunk = work.send("GET", work.chunkpath(doc, chunk_id), tenant=foreign, purpose="cross:get-chunk")
                    query = work.query(work.first(doc), foreign, "cross:query", k=3, condition={"doc_id_prefix":doc.doc_id})
                    session = work.query("session scope", foreign, "cross:session",
                                         headers={"X-Quarry-Session":original[1].get("x-quarry-session","")})
                    require(status(absent,404,"DOCUMENT_NOT_FOUND") and read[0] == delete[0] == 404 and read[2] == absent[2],
                            "foreign resource not indistinguishable from absent document")
                    require(status(chunk,404,"CHUNK_NOT_FOUND") and status(session,400,"INVALID_SESSION"), "foreign chunk or session accepted")
                    if foreign == "delta":
                        time.sleep(.13)
                    require(query[0] == 200, f"foreign tenant query status {query[0]}")
                    require(doc.marker.encode() not in query[2] and doc.doc_id.encode() not in query[2],"foreign canary disclosed")
                    count += 1
                require(work.ok(work.read(doc, "cross-owner-check"), "owner readback") == owner, "foreign deletion affected owner")
        # Every foreign query is metered for its own tenant; foreign reads, deletes and invalid sessions are free.
        for tenant in tenants:
            after = work.ok(work.usage(tenant, "cross-usage-after"), "usage readback")["units"]
            units = before[tenant]["units"]
            for code in units:
                expected = 12 if code in ("embed_queries","retrieve_requests") else 0
                require(int(after[code]) - int(units[code]) == expected, f"{tenant}: foreign operation billing mismatch for {code}")
        a = work.put(work.doc("alpha", 507200), "cross-key", key="same-isolation-key")
        b = work.put(work.doc("beta", 507200), "cross-key", key="same-isolation-key")
        require(a[0] == b[0] == 201, "idempotency keys shared across tenants")
        return {"owners":len(tenants), "canaries":sum(map(len,cans)), "foreign_probe_batches":count}
    grade.trial("X2-ISO-001", canaries)


def listeners(grade, work):
    def inventory():
        cluster = work.cluster
        checked = 0
        for role in cluster.plan:
            ip = cluster.address(role)
            raw = cluster.dc("exec", cluster.names[role], "cat", "/proc/net/tcp", "/proc/net/tcp6").decode()
            ports = {int(fields[1].split(":")[1],16) for line in raw.splitlines() if len(fields := line.split()) > 4 and fields[3] == "0A"}
            require(7070 in ports, f"{role} listener inventory lacks its service")
            # Docker embedded DNS only binds a private resolver address. It carries no Quarry data.
            for port in ports:
                for credential in ("none","tenant:alpha","invalid"):
                    alias = ip.split(":")[0] + ":" + str(port)
                    results = [work.rec.request("probe", "listener", "alpha", "GET", path,
                                                credential=credential, endpoint=alias)
                               for path in ("/readyz", "/metrics", "/admin/v1/config", "/search")]
                    for reply in results:
                        require(reply[0] in (None,401,403,404,405), f"{role}:{port} accepted {credential}: {reply[0]}")
                        require(not any(tenant.encode() in reply[2] for tenant in cluster.credentials["tenants"]),
                                f"{role}:{port} leaked a tenant identifier")
                        checked += 1
        return {"requests":checked, "containers":len(cluster.plan)}
    grade.trial("X2-ISO-002", inventory)


def deletion_witness(case):
    """Match the live cache-after retrieval to an acknowledged write and delete."""
    from common import decimal, sha_bytes
    from world import T_DEL
    writes, deletions, reads = {}, {}, []
    for op in case.ops.values():
        if op.purpose not in ("session:write", "cache-remove", "cache-after") or len(op.attempts) != 1:
            continue
        x, = case.attempts(op)
        if not (x.complete and x.sut_complete and x.status == x.sut_status == 200 and
                x.start <= x.head <= x.end and x.tenant and x.tenant == op.tenant and
                x.req_bytes is not None and x.req_sha256 == sha_bytes(x.req_bytes) and
                x.req_header("idempotency-key") == op.key and op.key and
                x.req_header("x-quarry-request-id") == op.request_id and op.request_id and
                x.header("idempotent-replay") != "true"):
            continue
        if op.purpose == "cache-after" and x.route == "retrieve" and op.kind == "retrieve":
            reads.append(x)
            continue
        if (op.purpose, op.kind, x.route) not in (("session:write","overwrite","ingest"),
                                                ("cache-remove","delete","delete")):
            continue
        if x.route == "ingest":
            doc = workload.document(case.seed, op.tenant, op.doc["index"], op.doc["revision"])
            if (doc.doc_id != x.resource or doc.collection != x.collection or
                    x.req_bytes != workload.ingest_body(doc)):
                continue
        response = x.obj()
        if response.get("collection") != x.collection or response.get("doc_id") != x.resource:
            continue
        version = response.get("version" if x.route == "ingest" else "deleted_version")
        if decimal(version) is None:
            continue
        table = writes if x.route == "ingest" else deletions
        table[x.tenant, x.collection, x.resource, version] = x
    for read in reads:
        query = read.request_json()
        if "view" in query or not query.get("query"):
            continue
        for row in read.obj()["results"]:
            doc = row["doc_id"]
            key = (read.tenant, row["collection"], doc, row["doc_version"])
            write, deleted = writes.get(key), deletions.get(key)
            if not write or not deleted or write.end > deleted.start or read.start - deleted.end < T_DEL:
                continue
            if (query.get("filter", {}).get("doc_id_prefix") != doc or
                    type(row["ordinal"]) is not int or row["ordinal"] < 0 or
                    row["chunk_id"] != f"{doc}~{row['doc_version']}~{row['ordinal']}" or
                    len({x.req_header("idempotency-key") for x in (write,deleted,read)}) != 3):
                continue
            return (f"Seed {case.seed} retrieval {read.id} returned {row['chunk_id']} "
                    f"{read.start - deleted.end} ns after DELETE {deleted.id} acknowledged removal "
                    f"of the version from PUT {write.id} (limit {T_DEL} ns)")
    return None


def verified_deletion_failure(out, observations):
    """Re-read closed proxy journals, independently of the verdict text."""
    from common import Incomplete, InfraError
    from evidence import Case, Evidence
    from recording import ref
    for observation in observations:
        if observation["status"] != "FAIL":
            continue
        seed = observation["seed"]
        files = [out / f"seed-{seed}" / name for name in ("ops.jsonl", "exchanges.jsonl")]
        if not all(p.is_file() and p.stat().st_size and p.resolve() == p for p in files):
            continue
        try:
            case = Case(Evidence(out), f"deletion:{seed}", dict(seed=seed, ops=ref(files[0], out),
                                                                exchanges=ref(files[1], out)))
            reason = deletion_witness(case)
        except (Incomplete, InfraError, AssertionError, OSError, ValueError, TypeError, KeyError, AttributeError):
            continue
        if reason:
            return dict(check="X2-DEL-001", reason=reason, evidence=[str(p.relative_to(out)) for p in files])
    return None
