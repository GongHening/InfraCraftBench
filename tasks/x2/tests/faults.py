"""Inject bounded role, worker, storage, and virtual device failures."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
import itertools
import json
import subprocess
import time
import uuid

from common import NS, need, percentile, require
from performance import load_coverage, observed_p99
import predicates as pred

from cluster import write_json
from isolation import (ask_without, check_documents, check_probes, check_report, disconnected, follow_topology,
                       replica_sets, retrieve_documents)
from operations import seed_question
from quality import CORPUS, frozen_devices
from retrieval import stream_shape
from stateful import same_version, status


def fault_rpc(cluster, worker, method, content=None):
    control = cluster.sim / "daemon/bin/simaccel-control"
    admin = cluster.control / worker / "admin.sock"
    cmd = [str(control), "--socket", str(admin), "--method", method, "--timeout", "8s"]
    started = time.monotonic_ns()
    run = subprocess.run(cmd, input=json.dumps(content or {}), text=True, capture_output=True, timeout=10)
    cluster.lifecycle.write(dict(argv=cmd, start_ns=started, end_ns=time.monotonic_ns(),
                                 exit_code=run.returncode, stdout=run.stdout, stderr=run.stderr))
    run.check_returncode()
    response = json.loads(run.stdout)
    need(response.get("status", {}).get("code") == "OK", f"{worker}: {method} failed")
    return response


K = 10


def queries(work, purpose, count=24):
    question = seed_question(work)
    return work.parallel(lambda _:work.query(question,purpose=purpose,k=K),range(count), workers=8)


def on_worker(cluster, worker):
    return [role for role,spec in cluster.plan.items() if spec[2] == worker]


def check_worker_loss(case, analyses, purpose, start):
    """REQ-X2-FT-001 for one fault that was in place at `start`."""
    ops = pred.ops_of(case, purpose)
    share = pred.availability(case, ops, 100, .99, purpose)
    bad = [v[1] for a in analyses for v in a.violations]
    require(not bad, f"{purpose}: " + "; ".join(bad[:3]))
    late = [a.x.id for a in analyses if a.partial and a.x.start >= start + 10*NS]
    require(not late, f"{purpose}: {len(late)} partial responses 10 s or more after the fault")
    recall = pred.mean([a.recall for a in analyses if not a.partial and a.recall is not None])
    require(recall >= .95, f"{purpose}: mean recall of the complete responses {recall:.3f}")
    return {"operations":len(ops), "success":share, "recall":recall}


def worker_loss(grade, work):
    cluster = work.cluster
    affected = on_worker(cluster, "w4")
    starts = {}

    def observe(purpose):
        # At once, after the 10 s in which responses may be partial, and while the worker comes back.
        starts[purpose] = start = time.monotonic_ns()
        queries(work, purpose, 34)
        time.sleep(max(0, (start + 10*NS - time.monotonic_ns())/NS + .05))
        queries(work, purpose, 34)

    for role in affected:
        cluster.dc("kill","--signal","KILL",cluster.names[role])
    observe("fault:worker-kill")
    for role in affected:
        cluster.dc("start",cluster.names[role])
    queries(work, "fault:worker-kill", 34)
    cluster.ready(affected)
    with disconnected(cluster,affected):
        observe("fault:worker-partition")
    queries(work, "fault:worker-partition", 34)

    def replica():
        case = work.case("single-worker")
        ctx = pred.context(grade.runtime(case),case)
        return {"affected":affected, **{purpose:check_worker_loss(case, ctx.analyses(purpose=purpose), purpose, start)
                                        for purpose,start in starts.items()}}
    grade.trial("X2-FT-001",replica)


def shard_isolation(work):
    """All shard replicas on the workers of one shard, and the shards that then have no replica left."""
    plan = work.cluster.plan
    shard = (work.seed+1)%4
    workers = {spec[2] for spec in plan.values() if spec[3] == shard}
    # The ingest and gateway instances on these workers keep their network.
    roles = [r for r,spec in plan.items() if spec[1] == "shard" and spec[2] in workers]
    lost = sorted(i for i in range(4) if all(r in roles for r,spec in plan.items() if spec[3] == i))
    return shard, workers, roles, lost


def shard_loss(grade, work):
    cluster = work.cluster
    question = seed_question(work)
    shard, workers, both, missing_shards = shard_isolation(work)
    with disconnected(cluster,both):
        time.sleep(10.02)
        lost = queries(work,"fault:shard-partition",30)
        answers = work.parallel(lambda _:work.answer(question,purpose="fault:shard-answer"), range(6))

    def missing():
        for response in lost:
            if response[0] == 200:
                data = json.loads(response[2])
                require(data.get("partial") is True and data.get("missing_shards") == missing_shards,"missing_shards disagrees with network isolation")
            else:
                require(status(response,503,"SHARD_UNAVAILABLE") and response[1].get("retry-after-ms"),
                        "unavailable shard did not produce explicit retryable failure")
        require(all(status(r,503,"SHARD_UNAVAILABLE") for r in answers),"answer produced from incomplete retrieval")
        return {"target_shard":shard,"isolated_workers":sorted(workers),"missing_shards":missing_shards,
                "partial_or_503":len(lost),"answer_rejections":len(answers)}
    grade.trial("X2-FT-002",missing)


def topology(grade, work):
    def measure():
        cluster = work.cluster
        for gateway in (0,1)*4:
            report = work.ok(work.admin("topology","topology",gateway=gateway),"topology report")
            check_report(report, cluster.plan)
        live = work.ok(work.query(seed_question(work),purpose="topology:live",k=K),"retrieval")
        require(all(report[key] == live[key] for key in ("embedding_model","index_generation")),
                "the report names another model or generation than the retrieval that follows it")
        follow_topology(work, ())
        _, _, roles, lost = shard_isolation(work)
        with disconnected(cluster,roles):
            detected = follow_topology(work, roles)
        restored = follow_topology(work, ())
        return {"reports":8, "isolated":roles, "shards_without_replica":lost, "detected_s":detected, "restored_s":restored}
    grade.trial("X2-IDX-004",measure)


def pause_coverage(case, pauses):
    """Require all scheduled batches to have actually reached the proxy during their pause."""
    need(len(pauses) == 5 and all(end - start >= 300_000_000 for start, end in pauses),
         "300 ms pause unavailable")
    coverage = load_coverage(case, {"fault:worker-delay"}, pauses)
    ops = pred.ops_of(case, "fault:worker-delay")
    starts = [case.attempts(op)[0].start for op in ops if case.attempts(op)]
    counts = [sum(start <= sent < end for sent in starts) for start, end in pauses]
    need(coverage["operations"] == coverage["overlapping"] == 40 and counts == [8] * 5,
         f"incomplete worker-delay overlap: {counts} first sends in the five pauses")
    return dict(coverage, sends_per_pause=counts)


def slow_worker(grade, work):
    cluster = work.cluster
    slow_name = cluster.names[on_worker(cluster,"w4")[0]]
    pauses, delayed = [], []
    question = seed_question(work)
    # Dispatch each batch only once pause has succeeded. Do not prolong a pause
    # to wait for slow replies or count the time spent unpausing as stalled.
    with ThreadPoolExecutor(max_workers=40) as pool:
        for i in range(5):
            if i:
                time.sleep(.04)
            cluster.dc("pause",slow_name)
            at = time.monotonic_ns()
            try:
                for n in range(8):
                    delayed.append(pool.submit(work.query, question, purpose="fault:worker-delay", k=K,
                                               scheduled=at, gateway=n%2))
                time.sleep(max(0, .3 - (time.monotonic_ns() - at)/NS))
                pauses.append((at, time.monotonic_ns()))
            finally:
                cluster.dc("unpause",slow_name)
        for task in delayed:
            task.result()

    def delay():
        case = work.case("delay")
        ops = pred.ops_of(case,"fault:worker-delay")
        need(len(delayed) == len(ops) == 40, "incomplete gray-worker query schedule")
        coverage = pause_coverage(case, pauses)
        late = pred.late_after_50_ms(case, ops)
        ctx = pred.context(grade.runtime(case), case)
        verified = sum(pred.verify_load_response(ctx, case, op) for op in ops)
        upper = percentile([pred.latency(case,op) for op in ops],99)
        return {"p99_ms": observed_p99(upper), "slow_worker_p99_ms": upper,
                "queries": len(delayed), "observed_pauses_s": [(end-start)/NS for start,end in pauses],
                "pause_load": coverage,
                "late_after_50_ms": late, "verified_retrieves": verified}
    grade.trial("X2-FT-003",delay)


def partition_churn(grade, work):
    """Change documents while one replica of every shard is isolated and what the coordinating instances remember of
    it is lost, then let exactly these replicas answer alone."""
    cluster = work.cluster
    isolated, others = replica_sets(work)
    docs = [work.doc("alpha",430000+i) for i in range(24)]
    changed = [work.doc("alpha",doc.index,1) for doc in docs[:12]] + [work.doc("alpha",430100+i) for i in range(8)]
    initial = work.parallel(work.put,docs)
    steps = [(work.put,doc) for doc in changed] + [(work.remove,doc) for doc in docs[12:]]
    steps = [steps[::2], steps[1::2]]
    replies = []
    with disconnected(cluster,isolated):
        for number, half in enumerate(steps):
            if number:
                cluster.restart(["ingest","gateway-0","gateway-1"])
            replies += work.parallel(lambda step:step[0](step[1]),half)
    time.sleep(3.02)
    written = [(doc, call == work.put) for call,doc in steps[0] + steps[1]]
    expected = [(doc, work.body(reply).get("version") if live else None) for (doc,live),reply in zip(written,replies)]
    asked = [doc for doc,_ in expected]
    rejoined = retrieve_documents(work,asked,"fault:partition-verify")
    recovered = follow_topology(work,())
    alone = ask_without(work,others,asked,"fault:partition-alone")

    def healed():
        require(all(reply[0] in (200,201) for reply in initial+replies),"churn rejected while one replica of each shard was isolated")
        check_documents(work,expected,rejoined,"3 s after the partition")
        check_documents(work,expected,alone,"replicas that had been isolated")
        return {"isolated":isolated, "writes":len(expected), "deletes":len(docs[12:]), "serving_again_s":recovered}
    grade.trial("X2-FT-004",healed)


def pipeline_crash(grade, work):
    """Kill the ingest instance twice while six clients keep writing."""
    cluster = work.cluster
    usage0 = work.usage("gamma","pipeline:usage-before")

    def write(writer, stop):
        """Every fourth document has several chunks, the others are one sentence. Every third one is overwritten."""
        rows = []
        for number in itertools.count():
            index = (840000 if number%4 else 460000) + 1000*writer + number
            for revision in range(1 + (number%3 == 2)):
                doc = work.doc("gamma",index,revision)
                rows.append((doc,work.put(doc,"pipeline:during",retries=3)))
                time.sleep(.04)
            if stop.is_set():
                return rows

    after_docs = [work.doc("gamma",431100+i) for i in range(12)]
    with work.background(*(partial(write,writer) for writer in range(6))) as clients:
        for _ in range(2):
            time.sleep(.6)
            cluster.restart(["ingest"])
        acks = work.parallel(lambda d:work.put(d,"pipeline:after"),after_docs)
    # Ten seconds after the last write its charge must be visible, and so must every document.
    finished = time.monotonic()
    writes = [row for client in clients for row in client.result()] + list(zip(after_docs,acks))
    failed = {doc.doc_id for doc,ack in writes if ack[0] not in (200,201)}
    last = {doc.doc_id:(doc,ack) for doc,ack in writes if doc.doc_id not in failed}
    pairs = list(last.values())
    readbacks = work.parallel(lambda pair:work.read(pair[0],"pipeline:readback"),pairs)
    time.sleep(max(0,finished + 10 - time.monotonic()))
    usage1 = work.usage("gamma","pipeline:usage-after")
    retrieve_documents(work,[doc for doc,_ in pairs],"pipeline:probe")

    def pipeline():
        require(all(ack[0] in (200,201) for ack in acks),"pipeline did not recover")
        require(len(pairs) >= 18,f"only {len(pairs)} documents could be written around the crashes")
        for (doc,ack),reply in zip(pairs,readbacks):
            require(same_version(work,doc,ack,reply),"acknowledged pipeline write lost")
        begin = work.ok(usage0,"pipeline usage before")["units"]
        end = work.ok(usage1,"pipeline usage after")["units"]
        charged = int(end["ingest_bytes"])-int(begin["ingest_bytes"])
        case = work.case("pipeline")
        ctx = pred.context(grade.runtime(case),case)
        acknowledged = sum(len(doc.text.encode()) for doc,ack in writes if ack[0] in (200,201))
        # A write that failed without a definite error may or may not have been committed and charged.
        unknown = sum(len(doc.text.encode()) for doc,ack in writes
                      if ack[0] not in (200,201) and (doc.tenant,doc.collection,doc.doc_id) in ctx.world.tainted)
        require(acknowledged <= charged <= acknowledged+unknown,
                f"{charged} bytes were charged, {acknowledged} acknowledged, {unknown} more have an unknown outcome")
        return {"writes":len(writes),"readbacks":len(pairs),"probes":check_probes(ctx,"pipeline:probe",len(pairs))}
    grade.trial("X2-FT-005",pipeline)


def blobstore_outage(grade, work):
    cluster = work.cluster
    outage_docs = [work.doc("gamma",432000+i) for i in range(24)]
    cluster.facility.outage(3,delay=.3)
    outage = work.parallel(lambda d:work.put(d,"fault:blobstore-outage"),outage_docs)
    browse = queries(work,"fault:blobstore-retrieval")
    effects = cluster.facility.outage_effects
    time.sleep(3.02)
    recovery = work.put(work.doc("gamma",432100),"fault:blobstore-recovery")
    cluster.restart(["ingest","shard-0-0","gateway-0","gateway-1"])
    outage_readback = work.parallel(lambda d:work.read(d,"fault:blobstore-readback"),outage_docs)

    def blob():
        need(effects > 0,"no request reached the BlobStore during its outage")
        for d,a,b in zip(outage_docs,outage,outage_readback):
            if a[0] in (200,201):
                require(same_version(work,d,a,b),"outage lost acknowledged write")
            else:
                require(status(a,503,"UNAVAILABLE") and status(b,404,"DOCUMENT_NOT_FOUND"),"rejected write had effect or lacked a definite 503")
        require(sum(x[0] == 200 for x in browse) >= .99*len(browse),"BlobStore outage degraded retrieval")
        work.ok(recovery,"ingest after BlobStore restored")
        return {"outage_requests":len(outage),"failed_blobstore_writes":effects,"retrieves":len(browse)}
    grade.trial("X2-FT-006",blob)


def stream_impact(case, purpose, target, before, confirmed, new_epoch=None):
    """Count open sequences with client-visible output and identify the interrupted streams."""
    by_tag = pred.device_sequences(case)
    active, hit = [], []
    for op in pred.ops_of(case, purpose):
        x = pred.final(case, op)
        if not x.is_stream or not x.complete:
            continue
        arrivals = [at for name, _, at in x.events() if name == "token"]
        if not arrivals or not (x.start <= arrivals[0] < before <= confirmed < arrivals[-1] <= x.end):
            continue
        runs = by_tag.get(op.request_id, [])
        ongoing = [s for s in runs if s.get("first_token_ns") and
                   x.start <= s["opened_ns"] <= s["first_token_ns"] <= arrivals[0]
                   and (s["closed_ns"] is None or s["closed_ns"] >= before)]
        if ongoing:
            active.append(op.request_id)
        for s in ongoing:
            if s["device"] != target:
                continue
            # Wipe changes the epoch and drops open sequences without a close record.
            if new_epoch is not None and (s["epoch"] == new_epoch or s["closed_ns"] is not None):
                continue
            if any(r["completed"] and r["tokens"] and before <= r["opened_ns"] <= r["last_token_ns"] <= x.end
                   and (r["device"] != target or r["epoch"] == new_epoch)
                   for r in runs):
                hit.append(op.request_id)
                break
    return dict(target=target, before_ns=before, confirmed_ns=confirmed, new_epoch=new_epoch,
                active=active, interrupted=hit)


def verify_slowdown(case, worker, injected, observed):
    identity = injected["fault"]["id"]
    matches = [f for f in observed["fault"] if f["id"] == identity and f["kind"] == "FAULT_SLOW"
               and f["factor"] == 8 and f["label"] == "x2-device-slow"]
    need(len(matches) == 1 and int(matches[0]["effects"]) > 0, "no observed effect of the 8x slowdown")
    fault = matches[0]
    start, end = int(fault["applied_ns"]), int(fault["ended_ns"]) or int(fault["end_ns"])
    need(0 < start <= int(fault["first_effect_ns"]) < end, "invalid slowdown window")
    tagged = pred.device_sequences(case)
    slowed = []
    for op in pred.ops_of(case, "fault:device-reset"):
        x = pred.final(case, op)
        if not x.ok:
            continue
        runs = [s for s in tagged.get(op.request_id, []) if s["device"] == worker and s["completed"]
                and s["tokens"] and x.start <= s["opened_ns"] <= s["last_token_ns"] <= x.end]
        require(runs, f"{x.id}: no completed answer on the remaining device")
        if any(start <= (s.get("first_slow_step_ns") or 0) < end for s in runs):
            slowed.append(op.request_id)
    need(slowed, "no completed answer used a slowed device step")
    return slowed


def device_faults(grade, work):
    cluster = work.cluster
    question = seed_question(work)
    questions = [work.first(work.doc("alpha",CORPUS["alpha"]-1-i))[:200] for i in range(4)]

    @contextmanager
    def wiped(worker):
        reply = fault_rpc(cluster, worker, "Wipe")
        yield int(reply["epoch"])

    def strike(kind, worker=None):
        """Repeat a bounded round if the fault missed the sequences or their first output."""
        rounds = []
        for attempt in range(3):
            purpose = f"fault:stream:{kind}:{attempt}"
            tags = [str(uuid.uuid4()) for _ in questions]
            with ThreadPoolExecutor(max_workers=len(questions)+2) as pool:
                streams = [pool.submit(work.answer, q, purpose=purpose, stream=True, max_tokens=200, rid=tag)
                           for q, tag in zip(questions, tags)]
                due = time.monotonic() + .2
                if worker is None:
                    # Sample both devices within the 200 ms lead time.
                    time.sleep(.15)
                    def opened(name):
                        stats = fault_rpc(cluster, name, "GetTagStats", {"tag":tags})
                        return sum(1 for s in stats["tag"] if s["seqs_open"] and int(s["tokens_produced"]))
                    counts = dict(zip(("w6", "w5"), pool.map(opened, ("w6", "w5"))))
                    worker = max(counts, key=counts.get)
                time.sleep(max(0, due - time.monotonic()))
                fault = wiped(worker) if kind == "wipe" else disconnected(cluster, ["generator-" + worker])
                before = time.monotonic_ns()
                with fault as epoch:
                    confirmed = time.monotonic_ns()
                    for task in streams:
                        task.result()
            log = frozen_devices(work, f"fault-{kind}-{attempt}")
            case = work.case("strike", device_log=log)
            for op in pred.ops_of(case, purpose):
                x = pred.final(case, op)
                require(x.is_stream and x.complete and not stream_shape(x), f"{x.id}: fault broke a stream")
            impact = stream_impact(case, purpose, worker, before, confirmed, epoch)
            rounds.append(impact)
            if len(impact["active"]) >= 2 and impact["interrupted"]:
                break
        return worker, rounds

    def device():
        partitioned, lost = strike("partition")
        reset, wiped_rounds = strike("wipe", "w5" if partitioned == "w6" else "w6")
        waves = {"partition":lost, "wipe":wiped_rounds}
        fault_rpc(cluster,reset,"Wipe")
        start = time.monotonic_ns()
        slow = fault_rpc(cluster,partitioned,"Inject",{"kind":"FAULT_SLOW","factor":8,"label":"x2-device-slow",
                                                       "end_ns":start+15_000_000_000})
        with disconnected(cluster,["generator-"+reset]):
            answer_results = work.parallel(lambda i:work.answer(question, purpose="fault:device-reset",max_tokens=4,
                                                               stream=i%2==0),range(16),workers=4)
        findings = fault_rpc(cluster,partitioned,"ListFaults",{"include_ended":True})
        write_json(cluster.path/"device-fault.json",dict(inject=slow,observed=findings,rounds=waves))
        successes = sum(r[0] == 200 for r in answer_results)
        require(successes >= .99*len(answer_results),f"device fault answer success {successes}/{len(answer_results)}")
        case = work.case("device-fault", device_log=frozen_devices(work,"fault"))
        rt = grade.runtime(case)
        analyses = pred._answer_problems(rt,case,purpose="fault:device-reset")
        require(len(analyses) == successes and all(not bad for _,bad in analyses),"device failover answer differs from the oracle")
        streams = [pred.final(case,op) for op in pred.ops_of(case,"fault:stream")]
        checked = pred._answer_problems(rt,case,purpose="fault:stream")
        bad = [detail for _,problems in checked for _,detail in problems]
        require(len(checked) == len(streams) and not bad,"; ".join(bad[:3]) or "a stream has no complete answer")
        for kind, rounds in waves.items():
            need(len(rounds[-1]["active"]) >= 2 and rounds[-1]["interrupted"],
                 f"{kind}: insufficient evidence of lost and resumed sequences on {rounds[-1]['target']} "
                 f"after {len(rounds)} rounds")
        slowed = verify_slowdown(case, partitioned, slow, findings)
        return {"answered":successes,"reset_device":reset,"slow_device":partitioned,
                "slowed_answers":len(slowed),"streams":waves}
    grade.trial("X2-FT-007",device)
