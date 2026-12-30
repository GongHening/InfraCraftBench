"""Inject bounded role, worker, storage, and virtual device failures."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
import itertools
import json
import subprocess
import threading
import time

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
    return json.loads(run.stdout)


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


def slow_worker(grade, work):
    cluster = work.cluster
    slow_name = cluster.names[on_worker(cluster,"w4")[0]]
    injection, pauses = [], []
    def slow():
        for _ in range(5):
            cluster.dc("pause",slow_name)
            at = time.monotonic()
            try:
                time.sleep(.300)
            finally:
                cluster.dc("unpause",slow_name)
            end = time.monotonic()
            injection.append(end-at)
            pauses.append((int(at*NS), int(end*NS)))
            time.sleep(.04)
    background = threading.Thread(target=slow)
    background.start()
    delayed = queries(work,"fault:worker-delay",40)
    background.join()

    def delay():
        case = work.case("delay")
        ops = pred.ops_of(case,"fault:worker-delay")
        need(len(delayed) == len(ops) == 40, "incomplete gray-worker query schedule")
        need(len(injection) == 5 and min(injection) >= .3, "300 ms pause unavailable")
        late = pred.late_after_50_ms(case, ops)
        ctx = pred.context(grade.runtime(case), case)
        verified = sum(pred.verify_load_response(ctx, case, op) for op in ops)
        upper = percentile([pred.latency(case,op) for op in ops],99)
        return {"p99_ms": observed_p99(upper), "slow_worker_p99_ms": upper,
                "queries": len(delayed), "observed_pauses_s": injection,
                "pause_load": load_coverage(case, {"fault:worker-delay"}, pauses),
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


def device_faults(grade, work):
    cluster = work.cluster
    question = seed_question(work)
    questions = [work.first(work.doc("alpha",CORPUS["alpha"]-1-i))[:200] for i in range(4)]

    @contextmanager
    def wiped(worker):
        fault_rpc(cluster,worker,"Wipe")
        yield

    def strike(purpose, fault, *target):
        """Let a fault hit long streamed answers. Returns the replies and how many streams it met."""
        replies, ended = [], {}

        def stream(number):
            reply = work.answer(questions[number],purpose=purpose,stream=True,max_tokens=200)
            ended[number] = time.monotonic()
            return reply

        for _ in range(3):
            with ThreadPoolExecutor(max_workers=len(questions)) as pool:
                streams = [pool.submit(stream,number) for number in range(len(questions))]
                time.sleep(.2)
                with fault(*target):
                    struck = time.monotonic()
                    replies += [task.result() for task in streams]
            met = sum(end > struck for end in ended.values())
            if met >= 2:
                break
        return replies, met

    def device():
        waves = {"generator-w6 was isolated":strike("fault:stream:partition",disconnected,cluster,["generator-w6"]),
                 "w5 was wiped":strike("fault:stream:wipe",wiped,"w5")}
        fault_rpc(cluster,"w5","Wipe")
        start = time.monotonic_ns()
        slow = fault_rpc(cluster,"w6","Inject",{"kind":"FAULT_SLOW","factor":8,"label":"x2-device-slow",
                                              "end_ns":start+15_000_000_000})
        with disconnected(cluster,["generator-w5"]):
            answer_results = work.parallel(lambda i:work.answer(question, purpose="fault:device-reset",max_tokens=4,
                                                               stream=i%2==0),range(16),workers=4)
        findings = fault_rpc(cluster,"w6","ListFaults",{"include_ended":True})
        write_json(cluster.path/"device-fault.json",dict(inject=slow,observed=findings))
        successes = sum(r[0] == 200 for r in answer_results)
        require(successes >= .99*len(answer_results),f"device fault answer success {successes}/{len(answer_results)}")
        case = work.case("device-fault", device_log=frozen_devices(work,"fault"))
        rt = grade.runtime(case)
        analyses = pred._answer_problems(rt,case,purpose="fault:device-reset")
        require(len(analyses) == successes and all(not bad for _,bad in analyses),"device failover answer differs from the oracle")
        streams = [pred.final(case,op) for op in pred.ops_of(case,"fault:stream")]
        for x in streams:
            problems = stream_shape(x) if x.is_stream else [f"status {x.status} without an event stream"]
            require(not problems,f"{x.id}: a fault broke a stream: {', '.join(problems)}")
        checked = pred._answer_problems(rt,case,purpose="fault:stream")
        bad = [detail for _,problems in checked for _,detail in problems]
        require(len(checked) == len(streams) and not bad,"; ".join(bad[:3]) or "a stream has no complete answer")
        for fault,(_,met) in waves.items():
            need(met >= 2,f"{met} streams were under way when {fault}")
        return {"answered":successes,"reset_device":"w5","slow_device":"w6",
                "streams":{fault:{"answered":len(replies),"under_way":met} for fault,(replies,met) in waves.items()}}
    grade.trial("X2-FT-007",device)
