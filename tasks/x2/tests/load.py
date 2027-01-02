"""Open-loop mixed load, billing reconciliation, and quota admission."""
from collections import Counter, defaultdict
import copy
from concurrent.futures import ThreadPoolExecutor
from functools import partial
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
from world import definite_failure, workload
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


def check_answer_schedule(work, data, window, answers):
    """Match the actual request to its slot independently of the operation metadata."""
    for n, op in enumerate(sorted(answers, key=lambda op: op.scheduled)):
        tenant = ("beta", "alpha")[n % 2]
        gateway = (window + n // 2) % 2
        endpoint = work.cluster.endpoints["gateway"][gateway]
        x = pred.final(data, op)
        body = x.request_json()
        need(op.tenant == x.tenant == tenant and x.endpoint == endpoint
             and body.get("question") == seed_question(work, tenant) and "template" not in body,
             f"wrong tenant, gateway, question or template for answer {n} of window {window}")


def service_load(grade, work):
    # Keep the originally planned times even when dispatch slips.
    warmup = [(i/8, lambda due,g=i%2:work.query(seed_question(work),purpose="slo:warmup",scheduled=due,gateway=g)) for i in range(24)]
    warmup_anchor, _ = run_open_loop(warmup)
    plans = []
    for window in range(3):
        qjobs, ajobs, ujobs = [],[],[]
        for n in range(64):
            tenant = "scale" if n%3 else "alpha"
            q = workload.query(work.seed,tenant,"semantic",n+window*64,population=CORPUS[tenant])["query"]
            qjobs.append((n/8, lambda due,q=q,t=tenant,g=(n+window)%2:work.query(
                q,t,f"slo:retrieve-{window}",k=10,scheduled=due,gateway=g)))
        for n in range(16):
            tenant = "alpha" if n % 2 else "beta"
            question = seed_question(work, tenant)
            ajobs.append((n/2+.033, lambda due,q=question,t=tenant,g=(window+n//2)%2:work.answer(
                q,t,purpose=f"slo:answer-{window}",stream=True,max_tokens=8,scheduled=due,gateway=g)))
        for n in range(8):
            doc = work.doc("gamma", 440000 + window*100 + n)
            ujobs.append((n+0.12,lambda due,d=doc,g=(n+window)%2:work.put(
                d,f"slo:ingest-{window}",scheduled=due,gateway=g)))
            changed = work.doc(doc.tenant,doc.index,1)
            ujobs.append((n+0.42,lambda due,d=changed,g=(n+window+1)%2:work.put(
                d,f"slo:overwrite-{window}",scheduled=due,gateway=g)))
            ujobs.append((n+0.72,lambda due,d=doc,g=(n+window)%2:work.remove(
                d,f"slo:delete-{window}",scheduled=due,gateway=g)))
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
        check_answer_schedule(work, data, window, answers)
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


def ingest_units(work, doc):
    text, limits = doc.text.encode(), work.config["chunk"]
    return Counter(ingest_bytes=len(text), embed_chunks=len(chunker.chunk(text,limits["max_bytes"],limits["overlap_bytes"])))


def check_charges(outcomes, rows, tenant):
    """One row for each operation that succeeded, none for one that had no effect, and at most one for an operation
    that no attempt could decide. `outcomes`: key -> (operation, request ID, units or None, whether it is charged or
    None). Returns the units of all rows."""
    totals, counts = Counter(), Counter(row["idempotency_key"] for row in rows)
    require(counts.keys() <= outcomes.keys(),f"the ledger charges unknown keys: {sorted(counts.keys() - outcomes.keys())[:3]}")
    for key,(kind,_,_,charged) in outcomes.items():
        require(counts[key] <= 1 if charged is None else counts[key] == charged,
                f"{counts[key]} ledger rows for the {kind} {key}, which was "
                f"{'undecided' if charged is None else 'completed' if charged else 'refused'}")
    for row in rows:
        kind,rid,units,_ = outcomes[row["idempotency_key"]]
        require((row["tenant"],row["op"],row["request_id"]) == (tenant,kind,rid),"ledger owner, operation or request ID differs")
        charged = Counter({unit:int(count) for unit,count in row["units"].items()})
        require(units is None or charged == units,f"ledger unit values of the {kind} {row['idempotency_key']} differ")
        totals.update(charged)
    return totals


CHARGED = ("ingest", "retrieve", "answer")


def completed(x):
    """Whether the platform wrote a complete success response, even if the proxy kept it from the client."""
    return x.sut_complete and x.sut_status is not None and 200 <= x.sut_status < 300


def cost(world, x):
    """The units of a completed operation (metering.md section 1). None if its response does not tell them, which is for
    other checks to judge."""
    try:
        if x.route == "retrieve":
            return Counter(embed_queries=1,retrieve_requests=1)
        if x.route == "answer":
            usage = (x.events()[-1][1] if x.is_stream else x.obj())["usage"]
            return Counter(embed_queries=1,answer_requests=1,**usage)
        version = world.versions[x.tenant,x.collection,x.resource,int(x.obj()["version"])]
        return Counter(ingest_bytes=version.nbytes,embed_chunks=len(version.spans))
    except (AssertionError, KeyError, TypeError, ValueError):
        return None


def check_operations(exchanges, world, rows, judged):
    """The ledger against every operation of the run so far, whatever it was sent for: one row if it was completed, none
    if it was refused or is free, and at most one if no attempt decided it. The keys in `judged` are left out. Returns
    the number of completed operations."""
    operations, count = defaultdict(list), 0
    for x in exchanges:
        key = x.req_header("idempotency-key")
        if x.tenant and key not in judged:
            operations[x.tenant,key].append(x)
    charged = {(row["tenant"],row["idempotency_key"]):row for row in rows if row["idempotency_key"] not in judged}
    unknown = [operation for operation in charged if operation not in operations]
    require(not unknown,f"the ledger charges operations that were never sent: {unknown[:3]}")
    for operation, attempts in operations.items():
        row = charged.get(operation)
        done = next((x for x in attempts if x.route in CHARGED and completed(x)),None)
        if done:
            require(row,f"the {done.route} {done.id} was completed, but the ledger has no row for it")
            units = cost(world,done)
            require(row["op"] == done.route and row["request_id"] in [x.req_header("x-quarry-request-id") for x in attempts]
                    and units in (None,Counter({unit:int(number) for unit,number in row["units"].items()})),
                    f"the ledger row of the {done.route} {done.id} differs from what was completed: {row}, units {units}")
            count += 1
        elif all(x.route not in CHARGED or definite_failure(x) for x in attempts):
            require(not row,f"the ledger charges {attempts[0].id}, which was refused or is free: {row}")
    return count


def billing(grade, work):
    question = seed_question(work)
    tenant = "beta"
    original = work.doc(tenant,CORPUS[tenant]-1)
    condition = {"doc_id_prefix":original.doc_id}
    # Allow all earlier operations to enter the usage interval (metering.md §2).
    time.sleep(10)
    before = work.usage(tenant,"billing:usage-before")
    faults = ("proxy_reset_before_forward","proxy_reset_after_forward","proxy_reset_after_response")
    actions, through_killed = [], set()
    for i in range(36):
        key = f"bill-{i}"
        fault = faults[i//3%3]
        # Six writes/reads/answers still hit the restarting gateway. Route the
        # remaining reset probes through its live peer so the independent
        # transport faults are observable even when the restart rejects a connection.
        gateway = 0 if i in (0, 4, 8, 18, 22, 26) else 1
        if gateway == 0:
            through_killed.add(key)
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

    def interrupt_ingest():
        time.sleep(.35)
        work.cluster.restart(["ingest"])
    # Another operation every 25 ms, while the ingest instance is killed.
    steady = []
    for i in range(36,84):
        key = f"bill-{i}"
        if i%2:
            steady.append((key,"retrieve",None,partial(work.query,question,tenant,"billing:load",key=key,retries=3,k=10,
                                                       condition=condition)))
        else:
            doc = work.doc(tenant,441200+i)
            steady.append((key,"ingest",doc,partial(work.put,doc,"billing:load",key=key,retries=3)))
    with ThreadPoolExecutor(max_workers=1) as pool:
        interrupted = pool.submit(interrupt_ingest)
        replies += run_open_loop([(n*.025,lambda _,call=action[-1]:call()) for n,action in enumerate(steady)],len(steady))[1]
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
    ingests = {key:doc for key,kind,doc,_ in actions + steady if kind == "ingest"}
    present = dict(zip(ingests,work.parallel(lambda doc:work.read(doc,"billing:present")[0] == 200,ingests.values())))
    all_usage = {name:work.usage(name,"billing:usage-all") for name in work.config["tenants"]}
    measured = work.case("billing",device_log=frozen_devices(work,"billing"))

    def exactly_once():
        by_key = {op.key:op for op in measured.ops.values() if op.purpose in ("billing:load","billing:marker")}
        outcomes = {"bill-marker":("ingest",by_key["bill-marker"].request_id,ingest_units(work,marker),True)}
        for key,kind,doc,_ in actions + steady:
            op = by_key[key]
            attempts = measured.attempts(op)
            successes = list(filter(completed,attempts))
            charged = True if successes else False if all(map(definite_failure,attempts)) else None
            units = None
            if kind == "ingest":
                # The document and its charge are one. Whatever became of the replies, one shows the other.
                require(charged in (None,present[key]),
                        f"the document of the {'completed' if charged else 'refused'} ingest {key} is {'live' if present[key] else 'absent'}")
                units, charged = ingest_units(work,doc), present[key]
            elif kind == "retrieve":
                units = Counter(embed_queries=1,retrieve_requests=1)
            elif successes:
                x = next((r for r in successes if r.ok),successes[0])
                if not x.ok:
                    # Decode the complete upstream body without changing the recorded downstream result.
                    x = copy.copy(x)
                    x.status = x.sut_status
                ctx = pred.context(grade.runtime(measured),measured)
                issues = retrieval.answer_check(ctx,ctx.analysis(x))
                require(not issues,"billed answer diverges from device oracle")
                usage = (x.events()[-1][1] if x.is_stream else x.obj())["usage"]
                units = Counter(embed_queries=1,answer_requests=1,**usage)
                tagged = pred.device_sequences(measured).get(op.request_id,[])
                complete = sum(s["completed"] and s["tokens"] == usage["completion_tokens"] for s in tagged)
                # Only the death of the gateway that served an attempt excuses a second execution.
                require(complete == 1 or complete and key in through_killed,"ambiguous retry repeated device work")
            outcomes[key] = kind,op.request_id,units,charged
        ledger_rows = work.ok(ledger,"reconciled ledger")["rows"]
        operations = check_ledger(ledger_rows, {name:work.ok(reply,"usage")["units"] for name,reply in all_usage.items()})
        check_unreachable(work.deploy_replies, "ledger-export")
        rows = [r for r in ledger_rows if (r["idempotency_key"] or "").startswith("bill-")]
        totals = check_charges(outcomes,rows,tenant)
        world = pred.context(grade.runtime(measured),measured).world
        others = check_operations(measured.exchanges,world,ledger_rows,outcomes)
        initial = work.ok(before,"initial usage")["units"]
        final = work.ok(recovered[-1],"restored usage")["units"]
        require(all(int(final[k])-int(initial[k]) == totals[k] for k in initial),"usage does not reconcile to the charged operations")
        events = [x for x in measured.exchanges if x.outcome.startswith("proxy_reset") and x.req_header("idempotency-key").startswith("bill-")]
        resets = Counter(x.outcome for x in events)
        if not set(faults) <= resets.keys() or len(events) < len(actions)*.8:
            raise Incomplete(f"too few observed proxy deliveries were reset: {dict(resets)}")
        return {"metered_operations":len(rows),"other_completed_operations":others,"ledger_operations":operations,
                "observed_resets":dict(resets),
                "undecided_operations":sum(charged is None for *_,charged in outcomes.values()),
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


def size(doc):
    return len(doc.text.encode())


def choose_overwrites(work, live, free):
    """Three writes that show how a byte quota with `free` bytes left counts an overwrite: one that grows a document by
    more than that, one that shrinks a document although its new text alone is larger than that, and a new document
    that fits only into what the second one releases. `live` has a document and the reply to its ingest in each pair,
    and the overwrites come as (document, reply, new version). None if there are no such writes."""
    changes = [(doc,reply,work.doc(doc.tenant,doc.index,revision)) for doc,reply in live for revision in range(1,17)]
    growth = lambda change: size(change[2]) - size(change[0])
    larger = max(changes,key=growth,default=None)
    smaller = min((change for change in changes if size(change[2]) > free),key=growth,default=None)
    if not smaller or growth(larger) <= free:
        return None
    candidates = (work.doc(larger[0].tenant,442100+i) for i in range(200))
    fitting = next((doc for doc in candidates if free < size(doc) <= free - growth(smaller)),None)
    return fitting and (larger,smaller,fitting)


def storage_quota(grade,work):
    """Fill the byte quota and overwrite documents at its limit, then do the same with the document quota."""
    tenant = "delta"
    q = work.config["tenants"][tenant]["quota"]
    ingest_docs = [work.doc(tenant, 442000+i) for i in range(q["max_documents"] + 4)]
    replies = work.parallel(lambda pair:work.put(pair[1],"quota-storage",gateway=pair[0]%2),enumerate(ingest_docs))
    live = [(doc,response) for doc,response in zip(ingest_docs,replies) if response[0] == 201]
    rejects = [r for r in replies if r[0] != 201]
    observed_before = work.case("quota-size")
    baseline = pred.context(grade.runtime(observed_before),observed_before).world
    created_delta = [v for v in baseline.versions.values() if v.tenant == tenant and v.removed is None]
    writes = choose_overwrites(work,live,q["max_bytes"] - sum(v.nbytes for v in created_delta))
    if writes:
        (old,created,larger), (_,_,smaller), fitting = writes
        refused = work.put(larger,"quota-overwrite",gateway=0)
        kept = work.read(old,"quota-readback",gateway=1)
        shrunk = work.put(smaller,"quota-overwrite",gateway=0)
        reused = work.put(fitting,"quota-after-release",gateway=1)
        live.append((fitting,reused))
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
    added = [work.doc(tenant,workload.TINY_BASE+q["max_documents"]+10+i) for i in range(3)]
    release = [work.put(doc,"quota-after-release") for doc in added]
    replaced = [work.put(work.doc(tenant,doc.index,1),"quota-overwrite",gateway=i%2) for i,doc in enumerate(added)]
    def storage():
        require(len(live) > 0 and rejects and all(status(r,409,"QUOTA_EXCEEDED") for r in rejects),"byte cap not demonstrated")
        require(sum(v.nbytes for v in created_delta) <= q["max_bytes"],"byte cap exceeded")
        require(any(sum(v.nbytes for v in created_delta) + size(d) > q["max_bytes"]
                    for d,r in zip(ingest_docs,replies) if r[0] != 201),"rejections did not reach byte cap")
        need(writes,"no overwrite suits the rest of the byte quota")
        require(status(refused,409,"QUOTA_EXCEEDED") and same_version(work,old,created,kept),
                "an overwrite beyond the byte cap was not refused without effect")
        require(shrunk[0] == 200,f"an overwrite that releases bytes was answered {shrunk[0]}")
        require(reused[0] == 201,"bytes released by an overwrite did not become available")
        require(len(committed) == q["max_documents"] and all(status(r,409,"QUOTA_EXCEEDED") for r in outcomes if r[0] != 201),
                "document count mismatch or rejected without definite quota error")
        require(all(r[0] == 201 for r in release),"deleted quota capacity did not become available")
        require(all(r[0] == 200 for r in replaced),"an overwrite was counted as another document")
        for d,r in successes[3:]:
            require(same_version(work,d,r,work.read(d,"quota-readback")),"quota conflicts changed committed document")
        return {"byte_rejections":len(rejects),"document_count":len(committed),"reused_slots":len(release),
                "overwrites":2 + len(replaced)}
    grade.trial("X2-QTA-001",storage)


def check_rate(admitted, quota):
    """No interval contains more admitted operations than one bucket for all gateways allows. `admitted` are the
    times in ns at which each operation started and ended."""
    for first,_ in admitted:
        for _,last in admitted:
            if last > first:
                inside = sum(first <= start and end <= last for start,end in admitted)
                require(inside <= quota["burst"] + quota["queries_per_second"]*(last-first)/NS + 1,
                        f"{inside} operations were admitted within {(last-first)/NS:.3f} s")


def rate_quota(grade,work):
    tenant = "delta"
    q = work.config["tenants"][tenant]["quota"]
    alpha = seed_question(work)
    delta = "measure shared rate across gateways"
    rate = q["queries_per_second"]
    window = 6
    jobs = []
    for i in range(2*rate*window):
        # First through one gateway, then through the other one, then through both.
        part = 12*i//(2*rate*window)//5
        jobs.append((i/(2*rate), lambda scheduled,gateway=part if part < 2 else i%2:
                     work.query(delta,tenant,"rate-overload",k=3,gateway=gateway,scheduled=scheduled)))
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
                admitted.append((x.start,x.end))
            else:
                rejected.append(x)
        require(rejected and all(pred.error_problem(x,429,"RATE_LIMITED",True) is None for x in rejected),
                "excess load not rejected with definite retryable rate error")
        require(len(admitted) >= .9*rate*window,"admission throughput below 90%")
        check_rate(admitted,q)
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
