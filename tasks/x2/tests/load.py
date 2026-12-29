"""Open-loop mixed load, billing reconciliation, and quota admission."""
from collections import Counter, defaultdict
import copy
from concurrent.futures import ThreadPoolExecutor
import json
import math
import time

from common import MS, NS, Incomplete, need, percentile, require
from performance import observed_p99, reduce_windows
import predicates as pred
import retrieval

from cluster import write_json
from operations import check_unreachable, seed_question
from quality import CORPUS, frozen_devices
from stateful import same_version, status
from world import workload
import chunker


def run_open_loop(jobs, workers=20):
    anchor = time.monotonic_ns() + 200_000_000

    def fire(offset, function):
        scheduled = anchor + int(offset * NS)
        time.sleep(max(0,(scheduled-time.monotonic_ns())/NS))
        return function(scheduled)

    jobs = sorted(jobs,key=lambda p:p[0])
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = []
        for offset, function in jobs:
            wake = anchor + int(offset*NS) - 25_000_000
            time.sleep(max(0,(wake-time.monotonic_ns())/NS))
            futures.append(pool.submit(fire,offset,function))
        return anchor,[f.result() for f in futures]


def service_load(grade, work):
    # Keep the originally planned times even when dispatch slips.
    warmup = [(i/8, lambda due:work.query(seed_question(work),purpose="slo:warmup",scheduled=due)) for i in range(24)]
    warmup_anchor, _ = run_open_loop(warmup)
    plans = []
    for window in range(3):
        qjobs, ajobs, ujobs = [],[],[]
        for n in range(64):
            tenant = "scale" if n%3 else "alpha"
            q = workload.query(work.seed,tenant,"semantic",n+window*64,population=CORPUS[tenant])["query"]
            qjobs.append((n/8, lambda due,q=q,t=tenant:work.query(q,t,f"slo:retrieve-{window}",k=10,scheduled=due)))
        for n in range(16):
            question = seed_question(work,"alpha" if n%2 else "beta")
            ajobs.append((n/2+.033, lambda due,q=question:work.answer(q,purpose=f"slo:answer-{window}",
                                                                    stream=True,max_tokens=8,scheduled=due)))
        for n in range(8):
            doc = work.doc("gamma", 440000 + window*100 + n)
            ujobs.append((n+0.12,lambda due,d=doc:work.put(d,f"slo:ingest-{window}",scheduled=due)))
            changed = work.doc(doc.tenant,doc.index,1)
            ujobs.append((n+0.42,lambda due,d=changed:work.put(d,f"slo:overwrite-{window}",scheduled=due)))
            ujobs.append((n+0.72,lambda due,d=doc:work.remove(d,f"slo:delete-{window}",scheduled=due)))
        anchor, _ = run_open_loop(qjobs+ajobs+ujobs)
        jobs = {"retrieve": qjobs, "answer": ajobs, "ingest": ujobs[::3],
                "overwrite": ujobs[1::3], "delete": ujobs[2::3]}
        plans.append({kind: [anchor + int(offset * NS) for offset, _ in group]
                      for kind, group in jobs.items()})

    data = work.case("slo")
    ctx = pred.context(grade.runtime(data),data)
    def cohort(purpose, kind, schedule):
        ops = pred.ops_of(data, purpose)
        need(all(op.kind == kind and op.purpose == purpose for op in ops)
             and Counter(op.scheduled for op in ops) == Counter(schedule),
             "wrong or incomplete load schedule for " + purpose)
        return ops

    warm = cohort("slo:warmup", "retrieve", [warmup_anchor + int(offset * NS) for offset, _ in warmup])
    pred.late_after_50_ms(data, warm)
    windows, cohorts, baseline = [], [], []
    for window, plan in enumerate(plans):
        groups = {kind: cohort(f"slo:{kind}-{window}", kind, schedule) for kind, schedule in plan.items()}
        cohorts.append(groups)
        qs, answers = groups["retrieve"], groups["answer"]
        need(len(qs) == 64 and len(answers) == 16, "missing scheduled operation")
        late = pred.late_after_50_ms(data, qs + answers, stream_tokens=8)
        pred.late_after_50_ms(data, groups["ingest"] + groups["overwrite"] + groups["delete"])
        windows.append(dict(window=window,late_after_50_ms=late,
                            retrieve_p99=percentile([pred.latency(data,op) for op in qs],99),
                            retrieve_p50=percentile([pred.latency(data,op) for op in qs],50),
                            ttft_p99=percentile([pred.latency(data,op,"ttft") for op in answers],99),
                            done_p99=percentile([pred.latency(data,op,"done") for op in answers],99)))
        # Measure independent exact top k using the same query bytes and a frozen independent corpus model.
        for op in qs:
            first = pred.final(data,op)
            text = first.request_json()["query"].encode()
            model = work.config["embedding"]["model"]
            universe = ctx.universe(op.tenant,model)
            start = time.monotonic_ns()
            vector = ctx.embedder.vector(model,text)
            universe.top(vector,10)
            baseline.append((time.monotonic_ns()-start)/MS)
    stats = {"windows": windows, "oracle_retrieve_p99_ms": percentile(baseline, 99)}

    def check(kind, metrics):
        # Verify off the timed path. A wrong 200 response is a correctness failure in this
        # check, while failed requests remain in their scheduled percentile populations.
        verified, oracle_times = [], []
        for group in cohorts:
            count = 0
            for op in group[kind]:
                start = time.monotonic_ns()
                if pred.verify_load_response(ctx, data, op):
                    count += 1
                    if kind == "answer":
                        oracle_times.append((time.monotonic_ns() - start) / MS)
            verified.append(count)
        if kind == "answer":
            stats["oracle_verified_answers"] = sum(verified)
            stats["oracle_answer_p99_ms"] = percentile(oracle_times, 99) if oracle_times else None
        candidates = [{name: row[field] for name, field in metrics.items()} for row in windows]
        return {**{k: v for k, v in stats.items() if k != "windows"}, **reduce_windows(candidates),
                "verified_responses": verified, "late_after_50_ms": [row["late_after_50_ms"] for row in windows],
                "qualifying_windows": sum(all(map(math.isfinite, row.values())) for row in candidates)}

    def median():
        hits = sum(row["retrieve_p50"] <= 80 for row in windows)
        require(hits >= 2, "diagnostic median exceeded 80 ms in two windows")
        return {"qualifying_windows": hits}

    grade.trial("X2-SLO-001", lambda: check("retrieve", {"retrieve_p99_ms":"retrieve_p99"}))
    grade.trial("X2-SLO-002", lambda: check("answer", {"ttft_p99_ms":"ttft_p99","done_p99_ms":"done_p99"}))
    grade.trial("X2-SLO-003", median)
    clean = lambda item: None if isinstance(item, float) and not math.isfinite(item) else item
    write_json(work.cluster.path / "slo.json",
               {**stats, "windows": [{k: clean(v) for k, v in row.items()} for row in windows]})


def marker_visibility(snapshots, wanted):
    # Only a poll *issued* at or after 10 s can disprove visibility.
    due = [units for elapsed, units in snapshots if elapsed >= 10]
    need(due, "no usage observation at or after the 10 s deadline")
    require(all(int(units["ingest_bytes"]) == wanted for units in due),
            "marker ingest absent past the usage deadline")
    return next(t for t, units in snapshots if int(units["ingest_bytes"]) == wanted), due[-1]


def check_ledger(rows, usage):
    """One row per charged operation, and per-tenant sums equal to GET /v1/usage (metering.md section 2)."""
    charged, sums = set(), defaultdict(Counter)
    for row in rows:
        require(isinstance(row, dict) and {"tenant","op","idempotency_key","request_id","units"} <= row.keys(),
                "ledger row lacks a field")
        operation = row["tenant"], row["idempotency_key"] or row["request_id"]
        require(operation not in charged, f"ledger charges {operation} twice")
        charged.add(operation)
        sums[row["tenant"]].update({unit:int(count) for unit,count in row["units"].items()})
    for tenant, units in usage.items():
        require(all(sums[tenant][unit] == int(count) for unit,count in units.items()),
                f"ledger of {tenant} sums to {dict(sums[tenant])}, usage reports {units}")
    return len(charged)


def billing(grade, work):
    question = seed_question(work)
    quota = work.config["chunk"]
    tenant = "beta"
    original = work.doc(tenant,CORPUS[tenant]-1)
    condition = {"doc_id_prefix":original.doc_id}
    # Allow all earlier operations to enter the usage interval (metering.md §2).
    time.sleep(10)
    before = work.usage(tenant,"billing:usage-before")
    faults = ("proxy_reset_before_forward","proxy_reset_after_forward","proxy_reset_after_response")
    actions = []
    for i in range(36):
        key = f"bill-{i}"
        fault = faults[i//3%3]
        # Six writes/reads/answers still hit the restarting gateway. Route the
        # remaining reset probes through its live peer so the independent
        # transport faults are observable even when the restart rejects a connection.
        gateway = 0 if i in (0, 4, 8, 18, 22, 26) else 1
        # An ingest can commit before the restarting gateway drops its reply.
        # Use the surviving gateway on the final transport retry so later
        # answer checks can resolve the version from a recorded acknowledgement.
        if i%3 == 0:
            d = work.doc(tenant,441000+i)
            actions.append((key,"ingest",d,lambda d=d,key=key,fault=fault,gateway=gateway:
                            work.put(d,"billing:load",key=key,fault=fault,gateway=gateway,retries=3,
                                     final_retry_endpoint=work.cluster.endpoints["gateway"][1] if gateway == 0 else None)))
        elif i%3 == 1:
            actions.append((key,"retrieve",None,lambda key=key,fault=fault,gateway=gateway:
                            work.query(question,tenant,"billing:load",key=key,fault=fault,gateway=gateway,retries=3,k=10,
                                       condition=condition)))
        else:
            actions.append((key,"answer",None,lambda key=key,i=i,fault=fault,gateway=gateway:
                            work.answer(question,tenant,"billing:load",key=key,fault=fault,gateway=gateway,retries=3,
                                        max_tokens=6,stream=i%2==0,condition=condition)))
    def interrupt_gateway():
        time.sleep(.15)
        work.cluster.restart(["gateway-0"])
    with ThreadPoolExecutor(max_workers=7) as pool:
        interrupted = pool.submit(interrupt_gateway)
        running = [pool.submit(action[-1]) for action in actions]
        replies = [task.result() for task in running]
        interrupted.result()
    marker = work.doc(tenant,441100)
    time.sleep(10)
    baseline = work.usage(tenant,"billing:usage-pre-marker")
    marked = work.put(marker,"billing:marker",key="bill-marker")
    observed = []
    marker_clock = time.monotonic()
    for offset in (0,1.8,3.6,5.4,7.2,9,10):
        time.sleep(max(0,marker_clock + offset - time.monotonic()))
        observed.append((time.monotonic()-marker_clock,work.usage(tenant,"billing:usage-fresh")))
    work.cluster.restart(["gateway-0","gateway-1","ingest"])
    recovered = [work.usage(tenant,"billing:usage-restarted") for _ in range(6)]
    ledger = work.admin("ledger","billing:ledger")
    all_usage = {name:work.usage(name,"billing:usage-all") for name in work.config["tenants"]}
    measured = work.case("billing",device_log=frozen_devices(work,"billing"))

    def exactly_once():
        expected = {}
        for key,kind,doc,_ in actions:
            value = Counter()
            op = next(op for op in measured.ops.values() if op.key == key)
            successes = [x for x in measured.attempts(op) if x.sut_complete and
                         x.sut_status is not None and 200 <= x.sut_status < 300]
            if not successes:
                continue
            x = next((r for r in successes if r.ok),successes[0])
            if not x.ok:
                # Decode the complete upstream body without changing the recorded downstream result.
                x = copy.copy(x)
                x.status = x.sut_status
            if kind == "ingest":
                value["ingest_bytes"] = len(doc.text.encode())
                value["embed_chunks"] = len(chunker.chunk(doc.text.encode(),quota["max_bytes"],quota["overlap_bytes"]))
            elif kind == "retrieve":
                value.update(embed_queries=1,retrieve_requests=1)
            else:
                ctx = pred.context(grade.runtime(measured),measured)
                issues = retrieval.answer_check(ctx,ctx.analysis(x))
                require(not issues,"billed answer diverges from device oracle")
                usage = (x.events()[-1][1] if x.is_stream else x.obj())["usage"]
                value.update(embed_queries=1,answer_requests=1,**usage)
                tagged = pred.device_sequences(measured).get(op.request_id,[])
                require(len([s for s in tagged if s["completed"]]) == 1,"ambiguous retry repeated device work")
            expected[key] = (kind,value)
        expected["bill-marker"] = ("ingest",Counter(ingest_bytes=len(marker.text.encode()),
                                       embed_chunks=len(chunker.chunk(marker.text.encode(),quota["max_bytes"],quota["overlap_bytes"]))))
        ledger_rows = work.ok(ledger,"reconciled ledger")["rows"]
        operations = check_ledger(ledger_rows, {name:work.ok(reply,"usage")["units"] for name,reply in all_usage.items()})
        check_unreachable(work.deploy_replies, "ledger-export")
        rows = [r for r in ledger_rows if (r["idempotency_key"] or "").startswith("bill-")]
        request_ids = {op.key:op.request_id for op in measured.ops.values()}
        counts = Counter(row["idempotency_key"] for row in rows)
        require(counts == Counter(expected.keys()),"ledger does not contain one row per successful logical operation")
        totals = Counter()
        for row in rows:
            kind, units = expected[row["idempotency_key"]]
            require(row["tenant"] == tenant and row["op"] == kind and row["request_id"] == request_ids[row["idempotency_key"]],
                    "ledger owner, operation or request ID differs")
            require(Counter({k:int(v) for k,v in row["units"].items()}) == units, "ledger unit values differ")
            totals.update(units)
        initial = work.ok(before,"initial usage")["units"]
        final = work.ok(recovered[-1],"restored usage")["units"]
        require(all(int(final[k])-int(initial[k]) == totals[k] for k in initial),"usage does not reconcile to wire-derived units")
        events = [x for x in measured.exchanges if x.outcome.startswith("proxy_reset") and x.req_header("idempotency-key").startswith("bill-")]
        resets = Counter(x.outcome for x in events)
        if not set(faults) <= resets.keys() or len(events) < len(actions)*.8:
            raise Incomplete(f"too few observed proxy deliveries were reset: {dict(resets)}")
        return {"metered_operations":len(rows),"ledger_operations":operations,"observed_resets":dict(resets),
                "caller_successes":sum(reply[0] in (200,201) for reply in replies),"units":dict(totals)}
    grade.trial("X2-BIL-001",exactly_once)

    def usage():
        work.ok(marked,"marker ingest")
        previous = work.ok(baseline,"pre-marker usage")["units"]
        wanted = int(previous["ingest_bytes"])+len(marker.text.encode())
        snapshots = [(elapsed,work.ok(reply,"usage poll")["units"]) for elapsed,reply in observed]
        elapsed, expected = marker_visibility(snapshots, wanted)
        require(all(work.ok(r,"usage poll after restart")["units"] == expected for r in recovered),
                "usage changed after metering process restart")
        return {"fresh_polls":len(observed),"restart_polls":len(recovered),"first_visible_s":elapsed}
    grade.trial("X2-BIL-002",usage)


def storage_quota(grade,work):
    tenant = "delta"
    q = work.config["tenants"][tenant]["quota"]
    ingest_docs = [work.doc(tenant, 442000+i) for i in range(q["max_documents"] + 4)]
    replies = work.parallel(lambda pair:work.put(pair[1],"quota-storage",gateway=pair[0]%2),enumerate(ingest_docs))
    live = [(doc,response) for doc,response in zip(ingest_docs,replies) if response[0] == 201]
    rejects = [r for r in replies if r[0] != 201]
    observed_before = work.case("quota-size")
    baseline = pred.context(grade.runtime(observed_before),observed_before).world
    created_delta = [v for v in baseline.versions.values() if v.tenant == tenant and v.removed is None]
    for doc,_ in live:
        work.remove(doc,"quota-release")
    tiny = [work.doc(tenant, workload.TINY_BASE+i) for i in range(q["max_documents"]+6)]
    outcomes = work.parallel(lambda pair:work.put(pair[1],"quota:count",gateway=pair[0]%2),enumerate(tiny))
    successes = [(d,r) for d,r in zip(tiny,outcomes) if r[0] == 201]
    count_live = work.case("quota-count")
    count_world = pred.context(grade.runtime(count_live),count_live).world
    committed = [v for v in count_world.versions.values() if v.tenant == tenant and v.removed is None]
    for doc,_ in successes[:3]:
        work.remove(doc,"quota-release")
    release = [work.put(work.doc(tenant,workload.TINY_BASE+q["max_documents"]+10+i),"quota-after-release") for i in range(3)]
    def storage():
        require(len(live) > 0 and rejects and all(status(r,409,"QUOTA_EXCEEDED") for r in rejects),"byte cap not demonstrated")
        require(sum(v.nbytes for v in created_delta) <= q["max_bytes"],"byte cap exceeded")
        require(any(sum(v.nbytes for v in created_delta) + len(d.text.encode()) > q["max_bytes"]
                    for d,r in zip(ingest_docs,replies) if r[0] != 201),"rejections did not reach byte cap")
        require(len(committed) == q["max_documents"] and all(status(r,409,"QUOTA_EXCEEDED") for r in outcomes if r[0] != 201),
                "document count mismatch or rejected without definite quota error")
        require(all(r[0] == 201 for r in release),"deleted quota capacity did not become available")
        for d,r in successes[3:]:
            require(same_version(work,d,r,work.read(d,"quota-readback")),"quota conflicts changed committed document")
        return {"byte_rejections":len(rejects),"document_count":len(committed),"reused_slots":len(release)}
    grade.trial("X2-QTA-001",storage)


def rate_quota(grade,work):
    tenant = "delta"
    q = work.config["tenants"][tenant]["quota"]
    alpha = seed_question(work)
    delta = "measure shared rate across gateways"
    rate = q["queries_per_second"]
    window = 6
    jobs = []
    for i in range(2*rate*window):
        jobs.append((i/(2*rate), lambda scheduled,i=i:work.query(delta,tenant,"rate-overload",k=3,gateway=i%2,scheduled=scheduled)))
    for i in range(8*window):
        jobs.append((i/8+.015,lambda scheduled:work.query(alpha,"alpha","rate-neighbor",k=5,scheduled=scheduled)))
    run_open_loop(jobs)
    case = work.case("rate")
    def shared():
        all_ops = pred.ops_of(case,"rate-overload")
        need(len(all_ops) == 2*rate*window, "incomplete rate-overload schedule")
        admitted, rejected = [],[]
        for op in all_ops:
            x = pred.final(case,op)
            if x.ok:
                admitted.append(x.start)
            else:
                rejected.append(x)
        require(rejected and all(pred.error_problem(x,429,"RATE_LIMITED",True) is None for x in rejected),
                "excess load not rejected with definite retryable rate error")
        require(len(admitted) >= .9*rate*window,"admission throughput below 90%")
        admitted.sort()
        for i,start in enumerate(admitted):
            for j,end in enumerate(admitted[i:],1):
                require(j <= q["burst"] + rate*(end-start)/NS + 1,"shared rate token bucket over-admitted")
        neighbors = pred.ops_of(case,"rate-neighbor")
        need(len(neighbors) == 8*window, "incomplete neighbor query schedule")
        late = pred.late_after_50_ms(case, neighbors)
        ctx = pred.context(grade.runtime(case), case)
        verified = sum(pred.verify_load_response(ctx, case, op) for op in neighbors)
        avail = sum(pred.succeeded(case,op) for op in neighbors)/len(neighbors)
        p99 = percentile([pred.latency(case,op) for op in neighbors],99)
        require(avail >= .99, f"neighbor availability {avail}")
        return {"capacity_per_s":rate,"admitted":len(admitted),"rejected":len(rejected),
                "neighbor_availability":avail,"neighbor_p99_ms":observed_p99(p99),
                "late_after_50_ms": late, "verified_retrieves": verified}
    grade.trial("X2-QTA-002",shared)


def token_quota(grade,work):
    tenant, delta = "delta", "measure shared rate across gateways"
    q = work.config["tenants"][tenant]["quota"]
    rate = q["queries_per_second"]
    time.sleep(q["burst"]/rate+.1)
    per_answer = q["max_inflight_tokens"]//2
    for _ in range(3):
        work.parallel(lambda i:work.answer(delta,tenant,"tokens-over",gateway=i%2,stream=True,max_tokens=per_answer),range(6))
        time.sleep(q["burst"]/rate+.1)
    for _ in range(3):
        work.parallel(lambda i:work.answer(delta,tenant,"tokens-within",gateway=i,stream=True,max_tokens=per_answer),range(2))
    case = work.case("tokens",device_log=frozen_devices(work,"tokens"))
    def pool():
        over = pred.ops_of(case,"tokens-over")
        rejected, accepted, occupancy = 0,0,[]
        seqs = pred.device_sequences(case)
        for op in over:
            x = pred.final(case,op)
            if x.ok:
                device = seqs.get(op.request_id,[])
                require(len(device)==1 and device[0]["completed"],"accepted token request lacked one execution")
                occupancy.extend(((device[0]["opened_ns"],1),(device[0]["closed_ns"],-1)))
                accepted += 1
            else:
                require(pred.error_problem(x,429,"TOKEN_BUDGET_EXHAUSTED",True) is None and not seqs.get(op.request_id),
                        "over-pool request was charged or had wrong status")
                rejected += 1
        require(accepted and rejected,"did not exercise generation token pool rejection")
        used = 0
        for _,delta in sorted(occupancy):
            used += delta*per_answer
            require(used <= q["max_inflight_tokens"],"in-flight token limit exceeded")
        within = pred.ops_of(case,"tokens-within")
        require(len(within)==6 and all(pred.succeeded(case,op) for op in within),"within-cap requests rejected")
        return {"accepted":accepted,"over_cap_rejections":rejected,"within_cap":len(within)}
    grade.trial("X2-QTA-003",pool)
