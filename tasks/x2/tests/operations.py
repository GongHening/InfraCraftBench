"""Operational checks over the Docker replacement for six kind workers."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import copy
from functools import partial
import itertools
import json
from pathlib import Path
import subprocess
import threading
import time
import xml.etree.ElementTree as ET

from common import NS, canonical_json, need, require, sha_bytes, strict_json
import predicates as pred
from performance import load_coverage

from cluster import PART, ROLE, WORKER, WORKERS, mount, write_json
from isolation import ask_without, check_documents, check_probes, follow_topology, replica_sets, retrieve_documents
from quality import CORPUS, tenant_recall
from stateful import check_tokens, same_version
from world import workload


BUILDER = "infracraftbench-toolchain:dev"


def seed_question(work, tenant="alpha"):
    return work.first(work.doc(tenant, CORPUS[tenant]-1))[:200]


def run_script(cluster, name, *args, timeout):
    """Run one script of the submission in a container. returncode None: it did not finish in time."""
    try:
        return cluster.command("run","--rm","--name",name,*args,check=False,timeout=timeout)
    except subprocess.TimeoutExpired:
        cluster.closed(name, force=True)
        return subprocess.CompletedProcess(args, None, b"", b"")


def run_selftest(cluster, source):
    public = cluster.control / "selftest"
    public.mkdir(mode=0o755)
    public.chmod(0o755)
    selftest_endpoints = dict(cluster.endpoints, schema="quarry-endpoints-v1", binary_version=1)
    write_json(public / "endpoints.json", selftest_endpoints)
    write_json(public / "credentials.json",
               {key:cluster.credentials[key] for key in ("tenants","operator","health")})
    for name in ("credentials.json", "endpoints.json"):
        (public / name).chmod(0o444)
    output = public / "out"
    output.mkdir()
    output.chmod(0o777)
    selftest_start = time.monotonic_ns()
    name = f"{cluster.network}-selftest"
    code = run_script(cluster, name, "--label",f"{PART}={cluster.run_id}","--label",f"{ROLE}=selftest",
                      "--network",cluster.network,"--cap-drop","ALL","--security-opt","no-new-privileges",
                      "--user","1000:1000","--mount",mount(source,"/candidate"),"--mount",mount(public,"/public"),
                      "--mount",mount(output,"/out",True),"-w","/candidate",BUILDER,"bash","selftest.sh",
                      "--endpoints","/public/endpoints.json","--credentials","/public/credentials.json","--out","/out",
                      timeout=100).returncode
    selftest_s = (time.monotonic_ns() - selftest_start) / 1e9
    xml = output / "junit.xml"
    if not xml.is_symlink() and xml.is_file():
        (cluster.path / "selftest.xml").write_bytes(xml.read_bytes())
    return selftest_s, code, xml


def check_selftest(exit_code, xml):
    need(exit_code not in (125,126,127), f"selftest container launch or command failure ({exit_code})")
    require(exit_code is not None, "selftest did not finish in 100 s")
    require(exit_code == 0, f"selftest exited {exit_code}")
    require(not xml.is_symlink() and xml.is_file(), "selftest did not produce JUnit XML")
    try:
        suite = ET.parse(xml)
    except (ET.ParseError, LookupError, ValueError):
        require(False, "malformed selftest JUnit XML")
    require(suite.getroot().tag in ("testsuite","testsuites"), "invalid JUnit root")
    tests = suite.findall(".//testcase")
    require(len(tests) >= 20, f"selftest executed {len(tests)} cases")
    require(not any(suite.findall(".//"+tag) for tag in ("failure","error","skipped")), "selftest reported errors")
    return len(tests)


def check_config_error(check):
    need(check.returncode not in (125,126,127), f"config container launch or command failure ({check.returncode})")
    require(check.returncode == 3, f"invalid config exited {check.returncode}, expected 3")
    try:
        body = strict_json(check.stdout)
    except ValueError:
        require(False, "invalid config response is not a single JSON object")
    err = body.get("error") if isinstance(body, dict) else None
    require(isinstance(err, dict) and err.get("code") == "CONFIG_INVALID"
            and isinstance(err.get("message"), str), "missing CONFIG_INVALID error response")


def example_inventory():
    return json.loads((Path(__file__).resolve().parents[1] / "environment/app/deploy/inventory.example.json").read_text())


# deploy.md section 8: with a valid inventory and no reachable cluster none of these can succeed.
UNREACHABLE = {"up":("--out","/out/up"), "status":(), "down":(), "upgrade":("--to","2"), "rollback":("--to","1"),
               "ledger-export":("--out","/out/ledger-export")}


def deploy_commands(work, source):
    """Run every deploy.sh command without a cluster: {command: (reply, whether it wrote its output)}."""
    cluster = work.cluster
    public = cluster.control / "deploy-commands"
    public.mkdir()
    write_json(public / "inventory.json", dict(example_inventory(), config=work.config))
    (public / "inventory.json").chmod(0o444)

    def run(command):
        output = public / command
        output.mkdir()
        output.chmod(0o777)
        reply = run_script(cluster, f"{cluster.network}-deploy-{command}", "--label",f"{PART}={cluster.run_id}",
                           "--label",f"{ROLE}=config-probe","--network","none","--cap-drop","ALL",
                           "--security-opt","no-new-privileges","--user","1000:1000","--mount",mount(source,"/candidate"),
                           "--mount",mount(public / "inventory.json","/inventory.json"),"--mount",mount(output,"/out",True),
                           "-w","/candidate",BUILDER,"bash","deploy.sh",command,"--inventory","/inventory.json",
                           *UNREACHABLE[command],timeout=60)
        return reply, (output / command).exists()
    with ThreadPoolExecutor(max_workers=3) as pool:
        work.deploy_replies = dict(zip(UNREACHABLE, pool.map(run, UNREACHABLE)))


def check_unreachable(replies, *commands):
    """A command that cannot reach the cluster reports the failure instead of claiming success."""
    need(replies, "the deploy.sh commands were not run")
    for command in commands:
        reply, wrote = replies[command]
        need(reply.returncode not in (125,126,127), f"container launch failure ({reply.returncode})")
        require(reply.returncode is not None, f"deploy.sh {command} without a cluster did not end in 60 s")
        require(reply.returncode == 1, f"deploy.sh {command} without a cluster exited {reply.returncode}, expected 1")
        try:
            body = strict_json(reply.stdout)
        except ValueError:
            require(False, f"deploy.sh {command} did not print a single JSON object")
        error = body.get("error") if isinstance(body, dict) else None
        failed = isinstance(error, dict) and all(isinstance(error.get(key), str) for key in ("code","message"))
        require(failed or command == "status" and isinstance(body, dict) and body.get("ready") is False,
                f"deploy.sh {command} did not report its failure")
        require(not wrote, f"deploy.sh {command} wrote its output file although it failed")


def probe_invalid_config(cluster, source, config):
    inventory = example_inventory()
    invalid = copy.deepcopy(config)
    invalid["chunk"]["max_byte"] = invalid["chunk"].pop("max_bytes")
    inventory["config"] = invalid
    input_file = cluster.control / "invalid.json"
    write_json(input_file,inventory)
    input_file.chmod(0o444)
    command = ["run","--rm","--label",f"{PART}={cluster.run_id}","--label",f"{ROLE}=config-probe",
               "--network","none","--cap-drop","ALL","--security-opt","no-new-privileges","--user","1000:1000",
               "--mount",mount(source,"/candidate"),"--mount",mount(input_file,"/inventory.json"),"-w","/candidate",
               BUILDER,"bash","deploy.sh","up","--inventory","/inventory.json","--out","/tmp/endpoints.json"]
    started = time.monotonic_ns()
    check = cluster.command(*command, check=False)
    ended = time.monotonic_ns()
    check_config_error(check)
    return check.returncode, (ended-started)/1e9


def configuration(grade, work, source):
    def config():
        code, elapsed = probe_invalid_config(work.cluster, source, work.config)
        expected = sha_bytes(canonical_json(work.config))
        for gw in (0,1):
            response = work.ok(work.admin("config","admin-config",gateway=gw),"config endpoint")
            require(response["config"] == work.config and response["sha256"] == expected, "non-canonical config readback")
            retrieved = work.ok(work.query(seed_question(work), purpose="default-k", gateway=gw), "default retrieval")
            require(len(retrieved["results"]) == work.config["retrieval"]["default_k"], "default retrieve k ignored")
            answered = work.ok(work.answer(seed_question(work), purpose="default-k", gateway=gw, k=None), "default answer")
            require(len(answered["retrieval"]["results"]) == work.config["generation"]["default_k"]
                    and answered["model"] == work.config["generation"]["model"], "default answer configuration ignored")
        return {"config_sha256":expected,"endpoint_count":2,"malformed_exit":code,
                "invalid_config_s":elapsed}
    grade.trial("X2-CFG-001", config)


def lifecycle(grade, work, source):
    cluster = work.cluster
    current = cluster.snapshot()
    original_states = {name:(item["Id"],item["RestartCount"]) for name,item in current.items()}
    captured = []
    started = time.monotonic()
    for i in range(31):
        time.sleep(max(0, started+i-time.monotonic()))
        captured.append([work.send("GET", "/readyz", credential="health", kind="health", purpose="readiness", gateway=gw)[0]
                         for gw in (0,1)])
    stable = {name:(item["Id"],item["RestartCount"]) for name,item in cluster.snapshot().items()}
    selftest_s, selftest_exit, xml = run_selftest(cluster, source)
    docs = [work.doc(("alpha","beta","gamma","scale")[i%4],300530+i) for i in range(12)]
    previous = work.parallel(lambda d:work.put(d,"lifecycle-use"),docs)
    names = tuple(cluster.plan)
    old_names = dict(cluster.names)
    def stop(name):
        cluster.save_logs(name,old_names[name])
        cluster.closed(old_names[name])
    down_start = time.monotonic_ns()
    work.parallel(stop,names)
    down_s = (time.monotonic_ns() - down_start) / 1e9
    down_count = sum(bool(cluster.dc("container","inspect",name,check=False).strip() not in (b"",b"[]"))
                     for name in old_names.values())
    work.parallel(cluster.closed, old_names.values())
    cluster.names.clear()
    cluster.versions.clear()
    cluster.refresh_endpoints()
    redeploy_start = time.monotonic_ns()
    unready = cluster.bring_up(names)
    redeploy_s = (time.monotonic_ns() - redeploy_start) / 1e9
    readbacks = work.parallel(lambda d:work.read(d,"lifecycle-readback"),docs)
    redeployed = cluster.snapshot()

    def deployment():
        require(len(captured) == 31 and all(row == [200,200] for row in captured) and stable == original_states,
                "30 second readiness window unstable")
        require(not cluster.unready_roles, f"not ready after the first start: {cluster.unready_roles}")
        require(down_count == 0, "Quarry gateways remained after down")
        require(not unready, f"not ready after the redeployment: {unready}")
        check_unreachable(work.deploy_replies, "up", "status", "down")
        count = check_selftest(selftest_exit, xml)
        require(all(same_version(work,d,before,after) for d,before,after in zip(docs,previous,readbacks)),
                "acknowledged document not retained after deployment removal")
        return {"readiness_samples":2*len(captured),"selftest_cases":count,"retained_versions":len(readbacks),
                "deploy_s":cluster.deploy_s,"selftest_s":selftest_s,"down_s":down_s,"redeploy_s":redeploy_s}
    grade.trial("X2-DEP-002", deployment)

    def resources():
        total = []
        for batch in (current, redeployed):
            usage, replica_workers = Counter(), {}
            memory = Counter()
            require(set(batch) == set(cluster.plan), "Docker role set differs from planned topology")
            for role, info in batch.items():
                flags = info["HostConfig"]
                worker = info["Config"]["Labels"][WORKER]
                require(worker in WORKERS, "role placement outside six workers")
                count_cpu = flags["NanoCpus"]
                count_memory = flags["Memory"]
                require(count_cpu > 0 and count_memory > 0, "resource limits undefined")
                usage[worker] += count_cpu
                memory[worker] += count_memory
                require(info["Config"]["User"] == "1000:1000" and not flags["Privileged"] and "ALL" in flags["CapDrop"]
                        and flags["ReadonlyRootfs"] and flags["NetworkMode"] == cluster.network
                        and flags["PidMode"] != "host" and flags["IpcMode"] != "host", "unsafe container isolation")
                require("no-new-privileges" in flags["SecurityOpt"], "privilege escalation is enabled")
                for m in info["Mounts"]:
                    require(Path(m["Source"]).is_relative_to(cluster.control), "mount outside the run sandbox")
                if role.startswith("shard-"):
                    replica_workers.setdefault(role.split("-")[1], set()).add(worker)
            require(all(len(s) == 2 for s in replica_workers.values()) and len(replica_workers) == 4,
                    "shard replica placement has a shared fault domain")
            require(max(usage.values()) <= 1_800_000_000 and max(memory.values()) <= 7 << 30,
                    "a logical worker exceeds the CPU or memory budget")
            total.append({"cpu_nanocores":dict(usage), "memory_bytes":dict(memory)})
        return {"workers":list(WORKERS), "role_count":len(current), "snapshots":total}
    grade.trial("X2-DEP-003", resources)


def settle(work, kind, started, meanwhile=lambda: None):
    """Observe an accepted index operation until it reports a terminal state, for at most 600 s. The outcome is LOST
    if the platform does not know the operation any more."""
    identity = work.body(started).get("operation_id") if started[0] == 202 else None
    limit = time.monotonic() + 600
    while identity and time.monotonic() < limit:
        meanwhile()
        reply = work.admin(f"index/operations/{identity}", kind + ":poll")
        state = work.body(reply).get("state") if reply[0] == 200 else "LOST" if reply[0] == 404 else None
        if state in pred.ENDED:
            return state
        time.sleep(.25)
    return None


def request_rebuild(work):
    return work.admin("index/rebuild","rebuild:start","POST",{"embedding_model":"hng-128-v2"})


def settle_rebuild(work, start, meanwhile=lambda: None):
    # REQ-X2-REB-004: a rebuild with a killed Pod may fail once. The repeated request must succeed.
    outcome = settle(work, "rebuild", start, meanwhile)
    if outcome in ("FAILED", "LOST"):
        settle(work, "rebuild", request_rebuild(work), meanwhile)
    return outcome


def check_accepted(writes, ready):
    """Writes sent from `ready` on succeed. `writes` are (document, time of sending, reply) in the order of sending."""
    unsettled = set()
    for doc, sent, reply in writes:
        if reply[0] in (200, 201):
            unsettled.discard(doc.doc_id)
            continue
        # After a failed write a removal can find no document.
        require(sent < ready or doc.doc_id in unsettled,
                f"a write of {doc.doc_id} was answered {reply[0]} {sent - ready:.1f} s after the restart")
        unsettled.add(doc.doc_id)


def check_session(reads, switched):
    """The successful retrievals of one session, in order, while the generation changes. Each one comes from a single
    generation, the session finds what it wrote, and it never returns to an earlier generation. SWITCHED had been
    reported at `switched`."""
    order, found = [], []
    for read in reads:
        require(not read.violations, "in a session during the rebuild: " + "; ".join(v[1] for v in read.violations[:3]))
        found += [hit for _,_,state,hit,_ in read.probes if state == pred.REQUIRED]
        if read.generation not in order:
            order.append(read.generation)
        require(read.generation == order[-1], f"a session returned from generation {order[-1]} to {read.generation}")
        require(read.x.start < switched or read.model == "hng-128-v2", "a retrieval after SWITCHED used the former model")
    require(sum(found) >= .99*len(found), f"a session found only {sum(found)} of {len(found)} documents during the rebuild")
    return {"session_reads":len(reads), "session_generations":len(order)}


def operation_load(case, ctx, kind, start, end, switched):
    """Measure live traffic against the observed operation interval, with separate route coverage."""
    polls = [pred.final(case, op) for op in pred.ops_of(case, kind + ":poll")]
    polls = sorted((x for x in polls if start <= x.start < end), key=lambda x: x.start)
    need(polls, f"{kind}: missing operation polls")
    running = [x.end for x in polls if x.ok and x.obj().get("state") == "RUNNING"]
    report = {"first_poll_delay_s": (polls[0].start-start)/NS,
              "last_running_to_terminal_s": (end-max(running, default=start))/NS}
    for route, purpose in (("retrieve", kind + ":load"), ("answer", kind + ":answer")):
        ops = pred.ops_of(case, purpose)
        coverage = load_coverage(case, {purpose}, [(start, end)])
        need(coverage["overlapping"], f"{kind}: no {route} during the observed operation")
        coverage["success"] = pred.availability(case, ops, 1, .995, kind + " " + route)
        analyses = ctx.analyses(route=route, purpose=purpose)
        require(len(analyses) == sum(pred.succeeded(case, op) for op in ops),
                f"{kind}: unverified successful {route}")
        for row in analyses:
            require(row.x.status == 200 and not row.violations and not row.partial and not row.missing,
                    f"{row.x.id}: invalid {route} during {kind}")
            require(row.x.start < switched or row.model == "hng-128-v2",
                    f"{row.x.id}: the old model served a live request after SWITCHED")
            if route == "answer":
                problems = pred.answer_check(ctx, row)
                require(not problems, f"{row.x.id}: invalid answer during {kind}: {problems[:2]}")
        coverage["completed_in_window"] = sum(start <= row.x.start <= row.x.end <= end for row in analyses)
        coverage["completed_before_last_running"] = sum(row.x.end <= max(running, default=start) for row in analyses)
        report[route] = coverage
    return report


def index_load(work, question):
    """Poll independently of restart readiness, load completion and device latency."""
    def restart():
        work.cluster.restart(["ingest", "shard-0-0"])
        return time.monotonic()

    with ThreadPoolExecutor(max_workers=8) as clients:
        probes = []
        def send(operation, kind, **kwargs):
            ingress = threading.Event()
            purpose = kind + (":answer" if operation == work.answer else ":load")
            probes.append(clients.submit(operation, question, purpose=purpose, ingress=ingress, **kwargs))
            return ingress

        def traffic(kind):
            arrived = [send(work.answer, kind, max_tokens=4)]
            if kind == "compact":
                arrived.append(send(work.query, kind, k=10))
            # Even a fast operation gets traffic by its first poll. Do not wait
            # for the responses, which can take much longer than the operation.
            if kind not in started:
                started.add(kind)
                if kind == "rebuild":
                    arrived.append(first)
                need(all(e.wait(10) for e in arrived), f"{kind}: no ingress for the load")

        started, first = set(), threading.Event()
        start = request_rebuild(work)
        recovering = clients.submit(restart)
        batch = clients.submit(work.parallel, lambda i: work.query(
            question, purpose="rebuild:load", k=10, gateway=i%2, ingress=first), range(30))
        outcome = settle_rebuild(work, start, lambda: traffic("rebuild"))
        ready = recovering.result()
        during = batch.result()
        if start[0] == 202:
            identity = work.body(start)["operation_id"]
            known = work.admin(f"index/operations/{identity}", "rebuild:known")
            if known[0] == 404:
                outcome = "LOST"
        compact = work.admin("index/compact","compact:start","POST",{})
        settle(work, "compact", compact, lambda: traffic("compact"))
        for probe in probes:
            probe.result()
    return start, outcome, ready, during, compact


def rebuild(grade, work):
    """Kill the ingest instance and a replica at the start of a rebuild. Until the compaction after it has ended, change
    documents and follow a session."""
    cluster = work.cluster
    question = seed_question(work)
    docs = [work.doc("alpha",470000+i) for i in range(24)]
    work.parallel(lambda doc:work.put(doc,"rebuild:before"),docs)

    def change(stop):
        """Leave a third of the documents alone, overwrite a third, remove and recreate a third, and add new ones."""
        writes = []
        for turn in itertools.count(1):
            steps = [(work.remove if turn%2 and doc.index%2 else work.put, work.doc("alpha",doc.index,turn))
                     for doc in docs[8:]]
            for call, doc in [*steps, (work.put,work.doc("alpha",470100+turn))]:
                if stop.is_set():
                    return writes
                writes.append((doc, time.monotonic(), call(doc,"rebuild:change",retries=3)))
                time.sleep(.05)

    def follow(stop):
        """One session, whose requests go through both gateways in turn: write one of ten small documents, look for it
        among all documents, and ask for every chunk of a document that nobody changes. After about a minute it slows
        down, so that a rebuild without an end does not fill the records."""
        headers, gateways = {}, itertools.cycle((0,1))
        for turn in itertools.count():
            finished = stop.is_set()
            own, still = work.doc("alpha",830000+turn%10,turn//10), docs[turn%8]
            for send in (partial(work.put,own), partial(work.query,work.first(own),k=10),
                         partial(work.query,work.first(still),k=50,condition={"doc_id_prefix":still.doc_id})):
                reply = send(purpose="rebuild:session",gateway=next(gateways),headers=headers,retries=3)
                if reply[0] in (200,201):
                    headers = {"X-Quarry-Session":reply[1].get("x-quarry-session","")}
                time.sleep(.03 if turn < 400 else .3)
            if finished:
                return

    with work.background(change,follow) as (writer,session):
        start, outcome, ready, during, compact = index_load(work, question)
    writes = writer.result()
    session.result()
    time.sleep(3.02)
    probed = docs + [doc for doc,_,_ in writes if doc.index >= 470100]
    retrieve_documents(work,probed,"rebuild:probe")

    probes = []
    for number in range(24):
        tenant = tuple(CORPUS)[number % len(CORPUS)]
        text = workload.query(work.seed, tenant, "semantic", number, population=CORPUS[tenant])["query"]
        probes.append((text, tenant, number % 2))
    work.parallel(lambda p:work.query(p[0], p[1], "rebuild:recall", k=10, gateway=p[2]), probes)
    case = work.case("rebuild")

    def switched():
        work.ok(start,"online rebuild start",(202,))
        began, end = pred._rebuild_switch(case)
        require(sum(x[0] == 200 for x in during) >= .995*len(during),"availability during rebuild below 99.5%")
        return {"window_requests":len(during),"rebuild_s":(end-began)/NS,
                "rebuild_load": load_coverage(case, {"rebuild:load"}, [(began, end)])}

    def online():
        result = switched()
        work.ok(compact,"online compaction start",(202,))
        ctx = pred.context(grade.runtime(case),case)
        began, switched_at = pred._rebuild_switch(case)
        result["rebuild_load"] = operation_load(case, ctx, "rebuild", began, switched_at, switched_at)
        starts, states = pred._operation_timeline(case, "compact")
        end, state = pred._first_end(states, starts[0].start)
        need(end is not None, "the compaction reported no terminal state")
        require(state == "COMPLETED", f"the compaction ended in {state}")
        result["compact_s"] = (end - starts[0].start) / NS
        result["compact_load"] = operation_load(case, ctx, "compact", starts[0].start, end, switched_at)
        reads = pred.ops_of(case, "rebuild:session", ("retrieve",))
        pred.availability(case, [op for op in reads if op.scheduled >= ready*NS], 1, .995, "session during the rebuild")
        return {**result, **check_session(ctx.analyses(purpose="rebuild:session"), pred._rebuild_switch(case)[1])}
    grade.trial("X2-REB-001",online)

    def complete():
        require(outcome != "LOST", "the platform forgot an accepted rebuild when instances were killed")
        result = switched()
        check_accepted(writes, ready)
        ctx = pred.context(grade.runtime(case),case)
        result["writes"], result["documents"] = len(writes), check_probes(ctx,"rebuild:probe",len(probed))
        analyses = ctx.analyses(purpose="rebuild:recall")
        require(len(analyses) == len(probes), "retrieval failed after the rebuild")
        require(all(a.model == "hng-128-v2" and not a.violations for a in analyses), "invalid result after the rebuild")
        result["recall"] = pred.mean([a.recall for a in analyses if a.recall is not None])
        result["per_tenant"] = tenant_recall(analyses, len(probes) // len(CORPUS), "post-rebuild recall")
        return result
    grade.trial("X2-REB-002", complete)


def check_mixed_versions(exchanges, originals, replays):
    """Version headers and session tokens match, and idempotency records survive a change of version."""
    versions = {x.header("x-quarry-version") for x in exchanges if x.tenant and x.complete}
    require(versions == {"1","2"}, f"X-Quarry-Version values {versions} while both binary versions served")
    check_tokens(exchanges)
    for version, first in originals.items():
        require(first[0] == 201, f"write under version {version} returned status {first[0]}")
        again = replays[version]
        require(again[0] == first[0] and again[2] == first[2] and again[1].get("idempotent-replay") == "true",
                f"the other version does not honor the idempotency record of version {version}")


def rolling_writes(work, stop):
    """Create small documents one after the other. Six steps later overwrite every third one and delete every third
    one. Returns the writes in order: (kind, document, reply)."""
    writes, created = [], set()

    def write(kind, doc):
        call = work.remove if kind == "delete" else work.put
        reply = call(doc,"rolling:write",key=f"rolling-{len(writes)}",gateway=len(writes)%2,retries=3)
        writes.append((kind,doc,reply))
        time.sleep(.2)
        return reply[0] in (200,201)

    for number in itertools.count():
        if stop.is_set():
            return writes
        if write("create",work.doc("alpha",820000+number)):
            created.add(number)
        if number-6 in created and number%3 == 1:
            write("overwrite",work.doc("alpha",820000+number-6,1))
        elif number-6 in created and number%3 == 2:
            write("delete",work.doc("alpha",820000+number-6))


def left_documents(work, writes):
    """What acknowledged writes left of each document: (document, its version or None). Documents with a failed write
    are left out."""
    states = {doc.doc_id:(doc, None if kind == "delete" else work.body(reply).get("version")) for kind,doc,reply in writes}
    failed = {doc.doc_id for _,doc,reply in writes if reply[0] not in (200,201)}
    return [state for doc_id,state in states.items() if doc_id not in failed]


def check_rolling_writes(writes, rows):
    """Keyed writes end as they always do while instances are replaced, and an ingest is charged once."""
    normal = {"create":201, "overwrite":200, "delete":200}
    charges = Counter(row["idempotency_key"] for row in rows)
    failed = []
    for number,(kind,doc,reply) in enumerate(writes):
        charged = charges[f"rolling-{number}"]
        if reply[0] in (200,201):
            require(reply[0] == normal[kind],
                    f"{kind} of {doc.doc_id} was answered {reply[0]}: a write was lost or executed twice")
            require(charged == (kind != "delete"),f"{kind} of {doc.doc_id} has {charged} ledger rows")
        else:
            require(charged <= (kind != "delete"),f"failed {kind} of {doc.doc_id} has {charged} ledger rows")
            failed.append(f"{kind} of {doc.doc_id}: {reply[0]}")
    require(len(failed) <= .005*len(writes),f"{len(failed)} of {len(writes)} keyed writes failed: {failed[:3]}")


def upgrade(grade, work):
    cluster = work.cluster
    question = seed_question(work)
    pinned = work.doc("beta",420900)
    before = work.put(pinned,"upgrade:before",gateway=0)
    session = before[1].get("x-quarry-session","")
    live = {"doc_id_prefix":pinned.doc_id}
    # One idempotent write per binary version, each replayed under the other one.
    kept = {1:work.doc("beta",420901), 2:work.doc("beta",420902)}
    def write_once(version):
        return work.put(kept[version],"upgrade:idempotent",key=f"upgrade-{version}",gateway=version-1)
    originals, replays = {1:write_once(1)}, {}
    observed, reported, snapshots = [], [], []
    durations, intervals = {}, {}

    def mixed_traffic(stop):
        results, mutations = [], []
        started = time.monotonic_ns()
        index = 0
        finished = False
        while not stop.is_set() or not finished:
            due = started + index*125_000_000
            time.sleep(max(0,(due-time.monotonic_ns())/1e9))
            tenant = "beta" if index%2 else "alpha"
            if index%8 == 3:
                reply = work.answer(question,tenant,"upgrade:answer",max_tokens=4,gateway=index%2,retries=3)
            elif index%8 == 4:
                doc = work.doc("gamma",421000+index)
                reply = work.put(doc,"upgrade:write",gateway=index%2,retries=3)
                mutations.append((doc,reply))
            else:
                reply = work.query(question,tenant,"upgrade:background",k=8,gateway=index%2,retries=3)
            results.append(reply)
            index += 1
            finished = index >= 24
        return results, mutations

    with work.background(mixed_traffic,partial(rolling_writes,work)) as (load, rolling):
        for target in (2,1):
            started = time.monotonic_ns()
            # Gateways are switched one at a time while the other can keep serving.
            order = ["gateway-0","gateway-1",*[n for n in cluster.names if not n.startswith("gateway")]]
            for role in order:
                cluster.restart([role],target,kill=False)
                gateway = 0 if role == "gateway-0" else 1
                q = work.query(work.first(pinned),"beta","upgrade:session",k=5,condition=live,gateway=gateway,
                               headers={"X-Quarry-Session":session},retries=3)
                if q[0] == 200:
                    session = q[1].get("x-quarry-session","")
                observed.append((target,role,q))
            ended = time.monotonic_ns()
            durations[target] = (ended - started) / 1e9
            intervals[target] = (started, ended)
            replays[3-target] = write_once(3-target)
            if target == 2:
                originals[2] = write_once(2)
            snapshots.append((target,cluster.snapshot()))
            for gateway in (0,1):
                reported.append((target,work.admin("version","upgrade:version",gateway=gateway)))
                observed.append((target,f"gateway-{gateway}",work.answer(question,purpose="upgrade:answer",gateway=gateway)))
    finished = time.monotonic()
    background, writes = load.result()

    def transition():
        origin = work.ok(before,"initial write")["version"]
        all_responses = background + [entry[2] for entry in observed]
        successful = sum(entry[0] in (200,201) for entry in all_responses)
        require(successful >= .995*len(all_responses),f"upgrade success {successful}/{len(all_responses)}")
        for target,role,reply in observed:
            result = work.ok(reply,"upgrade session continuity")
            if role.startswith("gateway"):
                require(reply[1].get("x-quarry-version") == str(target),"binary version header disagrees with image")
            if "results" in result:
                require(any(r["doc_version"] == origin for r in result["results"]),"session lost acknowledged version")
        for target,batch in snapshots:
            require(all(info["Config"]["Image"].endswith(f":v{target}") for info in batch.values()),
                    "rolling transition left a previous OCI version running")
        for target,reply in reported:
            require(work.ok(reply,"advertised binary version")["binary_version"] == target,
                    "administrative version differs from Docker images")
        for doc,ack in writes:
            if ack[0] in (200,201):
                require(same_version(work,doc,ack,work.read(doc,"upgrade:readback")),"upgrade lost acknowledged write")
        case = work.case("upgrade")
        check_mixed_versions([x for x in case.exchanges if case.ops[x.op].purpose.startswith("upgrade:")], originals, replays)
        check_unreachable(work.deploy_replies, "upgrade", "rollback")
        served = pred.context(grade.runtime(case),case).analyses(purpose="upgrade")
        require(len({a.generation for a in served}) == 1, "index generation changed with the binary version")
        bad = pred.violations_of(served, "forbidden", "session", "score", "model")
        require(not bad, "; ".join(v[1] for v in bad[:3]))
        analyses = pred._answer_problems(grade.runtime(case),case,purpose="upgrade:answer")
        require(len(analyses) >= 4 and all(not problems for _,problems in analyses),"oracle mismatch in upgraded answers")
        purposes = {"upgrade:background", "upgrade:answer", "upgrade:write", "upgrade:session"}
        return {"requests":len(all_responses),"successful":successful,"versions":[1,2,1],"verified_writes":len(writes),
                "transition_load": load_coverage(case, purposes, list(intervals.values())),
                "upgrade_s": durations[2], "rollback_s": durations[1]}
    grade.trial("X2-UPG-001",transition)

    def replaced():
        """Every replica was replaced twice during these writes. Each one must hold their result by itself."""
        changes = rolling.result()
        time.sleep(3.02)
        expected = left_documents(work,changes)
        for roles in replica_sets(work):
            follow_topology(work,())
            replies = ask_without(work,roles,[doc for doc,_ in expected],"rolling:alone")
            check_documents(work,expected,replies,f"without {', '.join(roles)}")
        time.sleep(max(0,finished + 10.02 - time.monotonic()))
        check_rolling_writes(changes,work.ok(work.admin("ledger","rolling:ledger"),"ledger")["rows"])
        need(len(changes) >= 12,f"only {len(changes)} keyed writes were made during the transitions")
        return {"writes":len(changes),"documents":len(expected)}
    grade.trial("X2-UPG-002",replaced)
