"""Inject bounded role, worker, storage, and virtual device failures."""
from contextlib import contextmanager, ExitStack
import json
import subprocess
import threading
import time

from common import NS, need, require
from performance import load_coverage, observed_p99
import predicates as pred

from cluster import write_json
from operations import seed_question
from quality import frozen_devices
from stateful import same_version, status


@contextmanager
def disconnected(cluster, roles):
    owned = [(cluster.names[role], role) for role in roles]
    with ExitStack() as restore:
        for name, role in owned:
            cluster.dc("network", "disconnect", cluster.network, name)
            restore.callback(cluster.dc,"network","connect","--alias",role,cluster.network,name)
        # Docker state is the admission receipt that the target really lost this network.
        need(all(cluster.network not in cluster.inspect(name)["NetworkSettings"]["Networks"] for name, _ in owned),
             "partition not confirmed by Docker")
        yield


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
STATES = ("serving", "catching_up", "down")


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


def check_report(report, plan):
    """The topology report names the instances of the plan on their workers. Returns {shard instance: state}."""
    actual = {name:(spec[3], spec[2]) for name,spec in plan.items() if spec[1] == "shard"}
    replicas = [(int(shard["shard"]), replica) for shard in report["shards"] for replica in shard["replicas"]]
    reported = {replica["pod"]:(shard, replica["worker"]) for shard,replica in replicas}
    require(len(replicas) == len(reported) and reported == actual, f"reported replicas {reported} differ from {actual}")
    states = {replica["pod"]:replica["state"] for _,replica in replicas}
    require(set(states.values()) <= set(STATES), f"unknown replica state in {states}")
    appliers = report["appliers"]
    require(appliers and all(row["pod"] in plan and plan[row["pod"]][2] == row["worker"] for row in appliers),
            f"reported appliers {appliers} differ from the running instances")
    return states


def follow_topology(work, isolated):
    """Poll until exactly the isolated replicas are reported as not serving. The limit is 30 s after the change."""
    changed = time.monotonic()
    while True:
        asked = time.monotonic() - changed
        states = check_report(work.ok(work.admin("topology","topology"),"topology report"), work.cluster.plan)
        if {pod for pod,state in states.items() if state != "serving"} == set(isolated):
            return asked
        require(asked < 30, f"30 s after the change the report still says {states}, isolated: {sorted(isolated)}")
        time.sleep(.5)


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
        upper = pred.percentile([pred.latency(case,op) for op in ops],99)
        return {"p99_ms": observed_p99(upper), "slow_worker_p99_ms": upper,
                "queries": len(delayed), "observed_pauses_s": injection,
                "pause_load": load_coverage(case, {"fault:worker-delay"}, pauses),
                "late_after_50_ms": late, "verified_retrieves": verified}
    grade.trial("X2-FT-003",delay)


def partition_churn(grade, work):
    cluster = work.cluster
    affected = on_worker(cluster,"w4")
    docs = [work.doc("alpha",430000+i) for i in range(24)]
    initial = work.parallel(work.put,docs)
    with disconnected(cluster,affected):
        changed = [work.doc("alpha",d.index,1) for d in docs[:12]]
        replacements = work.parallel(work.put,changed)
        deletes = work.parallel(work.remove,docs[12:])
    time.sleep(3.02)
    reports = work.parallel(lambda d:work.query(work.first(d),purpose="fault:partition-verify",k=10,
                                               condition={"doc_id_prefix":d.doc_id}),changed + docs[12:])

    def healed():
        require(all(r[0] in (200,201) for r in initial+replacements+deletes),"churn rejected while one replica was unreachable")
        for d,new,retrieved in zip(changed,replacements,reports):
            version = work.ok(new,"acknowledged overwrite")["version"]
            rows = work.ok(retrieved,"retrieve after heal")["results"]
            require(rows and all(r["doc_version"] == version for r in rows),f"stale results after replica rejoined: {d.doc_id}")
        require(all(not work.ok(r,"deleted document after heal")["results"] for r in reports[len(changed):]),
                "deleted version reappeared after replica rejoined")
        return {"overwrites":len(changed),"deletes":len(deletes)}
    grade.trial("X2-FT-004",healed)


def pipeline_crash(grade, work):
    cluster = work.cluster
    crash_docs = [work.doc("gamma",431000+i) for i in range(24)]
    usage0 = work.usage("gamma","pipeline:usage-before")
    worker_thread = threading.Thread(target=lambda:cluster.restart(["ingest"]))
    worker_thread.start()
    crash_acks = work.parallel(lambda d:work.put(d,"pipeline:during",retries=3),crash_docs)
    worker_thread.join()
    after_docs = [work.doc("gamma",431100+i) for i in range(12)]
    acks = work.parallel(lambda d:work.put(d,"pipeline:after"),after_docs)
    pairs = [(d,ack) for d,ack in zip(crash_docs+after_docs,crash_acks+acks) if ack[0] in (200,201)]
    readbacks = work.parallel(lambda p:work.read(p[0],"pipeline:readback"),pairs)
    usage1 = work.usage("gamma","pipeline:usage-after")

    def pipeline():
        for (d,ack),reply in zip(pairs,readbacks):
            require(same_version(work,d,ack,reply),"acknowledged pipeline write lost")
            chunks = work.ok(reply,"pipeline readback")["chunks"]
            require(len({c["chunk_id"] for c in chunks}) == len(chunks),"duplicate chunks after pipeline crash")
        begin = work.ok(usage0,"pipeline usage before")["units"]
        end = work.ok(usage1,"pipeline usage after")["units"]
        charged = int(end["ingest_bytes"])-int(begin["ingest_bytes"])
        acknowledged = sum(len(d.text.encode()) for d,_ in pairs)
        # A write without any reply may or may not have been committed and charged.
        unknown = sum(len(d.text.encode()) for d,ack in zip(crash_docs+after_docs,crash_acks+acks)
                      if ack[0] not in (200,201) and not status(ack,503,"UNAVAILABLE"))
        require(acknowledged <= charged <= acknowledged+unknown,"pipeline usage differs from acknowledged writes")
        require(len(acks) == sum(r[0] in (200,201) for r in acks),"pipeline did not recover")
        return {"attempts":len(crash_acks)+len(acks),"acknowledged":len(pairs)}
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

    def device():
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
        analyses = pred._answer_problems(grade.runtime(case),case,purpose="fault:device-reset")
        require(len(analyses) == successes and all(not bad for _,bad in analyses),"device failover answer differs from the oracle")
        return {"answered":successes,"reset_device":"w5","slow_device":"w6"}
    grade.trial("X2-FT-007",device)
