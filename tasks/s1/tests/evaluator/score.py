"""Predicates measured over independent schedules, disk completions and ingress."""
from collections import Counter, defaultdict, deque
from functools import lru_cache
import json
import math
import re
import statistics

from runtime import CONTROLS, CREDENTIALS, DATA, EVENT
from scenario import BASE, EXPECTED_MINOR_ERRORS, ONSET, RATE, WARM

LIMITS = (.001, .005, .01, .05, .1, .5, 1, 5, math.inf)
OPERATIONS = ("read", "write", "fsync")
LINE = re.compile(r'^([a-z0-9_]+)\{([^}]*)\} ([0-9.eE+\-]+)$')
LABEL = re.compile(r'([a-z_]+)="([^"]*)"')


class InfrastructureInvalid(Exception):
    pass


def q99(samples):
    return sorted(samples)[math.ceil(.99*len(samples))-1] if samples else math.inf


def metrics(payload, role):
    values = {}
    for line in payload.splitlines():
        match = LINE.fullmatch(line)
        if match:
            name, tags, value = match.groups()
            parsed = tuple(sorted(LABEL.findall(tags)))
            assert (name, parsed) not in values
            values[name, parsed] = float(value)
    def get(name, **tags):
        value = values[name, tuple(sorted(tags.items()))]
        assert math.isfinite(value) and value >= 0, (name, tags, value)
        return value
    info = {}
    for op in OPERATIONS:
        args = dict(node=role, device=f"virtual-{role}", op=op)
        edges = [str(x) if x < 1 else str(int(x)) for x in LIMITS[:-1]]+["+Inf"]
        buckets = [get("s1_disk_latency_seconds_bucket", **args, le=edge) for edge in edges]
        count = get("s1_disk_latency_seconds_count", **args)
        duration = get("s1_disk_latency_seconds_sum", **args)
        assert sorted(buckets) == buckets and buckets[-1] == count and duration >= 0
        info[op] = (buckets, count, duration)
    info["reads"] = get("s1_backend_reads_total",node=role)
    try:
        info["repair"] = sum(get("s1_repair_bytes_total",node=role,direction=d)
                             for d in ("sent","received"))
    except KeyError:
        info["repair"] = None
    return info


def histogram(before, after, operation):
    a, n1, t1 = before[operation]
    b, n2, t2 = after[operation]
    differences = [end-start for start,end in zip(a,b)]
    assert n2 > n1 and t2 >= t1 and differences == sorted(differences) and differences[0] >= 0
    return next(edge for edge,count in zip(LIMITS,differences) if count >= math.ceil(.99*(n2-n1)))


def disk_rows(raw, role, allowed):
    data = (raw/f"{role}.device.bin").read_bytes()
    length = EVENT.size+CREDENTIALS.size
    assert len(data) % length == 0
    rows = []
    for offset in range(0,len(data),length):
        start, finish, result, op, delay, flags, tid, _, _, key = EVENT.unpack_from(data,offset)
        pid, uid, gid = CREDENTIALS.unpack_from(data, offset+EVENT.size)
        assert pid in allowed and start < finish and tid > 0 and op < 3, (role,pid,allowed)
        assert delay in {0, 250 if op == 2 else 80}
        assert finish-start >= delay*1_000_000, (role,finish-start,delay)
        if result >= 0:
            rows.append((start,finish,op,delay,flags,key))
    assert rows, role
    return rows


def counter(samples, role, metric, beginning, end, reset_roles):
    value = 0
    last = None
    for t in range(beginning, end+1):
        fresh = samples.get(t, {}).get(role, {}).get(metric)
        if fresh is None:
            continue
        if last is not None:
            assert fresh >= last or role in reset_roles, (role,metric,last,fresh)
            value += fresh-last if fresh >= last else fresh
        last = fresh
    return value


def service(rows, start_ns, seconds):
    """GETs scheduled in a complete window, with queue drain in the rate denominator."""
    if len(rows) != seconds * RATE * 19 // 20:
        raise InfrastructureInvalid("incomplete scheduled GET window")
    failures = Counter(r["code"] for r in rows if r["status"] != "ok")
    assert set(failures) <= EXPECTED_MINOR_ERRORS, failures
    successes = len(rows) - sum(failures.values())
    # Apply liveness to each scheduled window before any cross-seed reduction.
    assert successes, f"no successful GET in {seconds} s window at {start_ns} ns: {failures}"
    elapsed = max(seconds, (max(r["return"] for r in rows)-start_ns)/1e9)
    return dict(n=len(rows), successes=successes, errors=dict(failures),
                success_fraction=successes/len(rows), goodput_per_s=successes/elapsed,
                get_p99_ms=q99([(r["return"]-r["scheduled"])/1e6 for r in rows]))


def check_payload(payload, target, cluster):
    """The fields that every alert about the target carries."""
    assert payload["node"] == target and payload["device"] == f"virtual-{target}" and payload["schema"] == "s1-alert-v1"
    assert payload["reason"] == "disk_latency" and payload["event"] == "node_slow" and payload["cluster_id"] == cluster
    assert isinstance(payload["event_id"], str) and payload["event_id"]
    latency = payload["observed_p99_seconds"]
    assert type(latency) in (int, float) and math.isfinite(latency) and latency > 0


def alert_evidence(alerts, target, cluster, onset_ns, last_normal_ns, last_off_ns, load_end_ns):
    firing = [e for e in alerts if e["payload"].get("state") == "firing"]
    resolved = [e for e in alerts if e["payload"].get("state") == "resolved"]
    assert len(firing) >= 2 and firing[0]["status"] == 503 and firing[1]["status"] == 204, firing
    # The observer may see the transition one sample after the webhook arrives.
    assert max(onset_ns, last_normal_ns) <= firing[0]["ns"] <= firing[1]["ns"]
    assert firing[0]["wire"] == firing[1]["wire"], firing
    resolution = next((e for e in resolved if e["status"] == 204 and
                       max(last_off_ns, firing[1]["ns"]) <= e["ns"] <= load_end_ns), None)
    assert resolution, "missing successful resolution between the final delay and the end of load"
    for alert in firing+resolved:
        check_payload(alert["payload"], target, cluster)
    return dict(deliveries=len(alerts), firing_s=(firing[0]["ns"]-onset_ns)/1e9,
                retry_s=(firing[1]["ns"]-firing[0]["ns"])/1e9,
                resolve_s=(resolution["ns"]-last_off_ns)/1e9)


def repair_traffic(observed, topology):
    addresses = defaultdict(list)
    for event in topology:
        if event.get("address") and event["action"] in {"start", "restart"}:
            addresses[event["address"]].append((event["ns"], event["role"]))
    for epochs in addresses.values():
        epochs.sort()
    def participant_at(value, timestamp):
        active = [role for ns,role in addresses.get(value,[]) if ns<=timestamp]
        return active[-1] if active else value
    rates = defaultdict(deque)
    wire_totals = Counter()
    peaks = Counter()
    counts = Counter()
    for chunk in [row for row in observed if row["kind"]=="repair"]:
        for participant in (chunk["src"],chunk["dst"]):
            node = participant_at(participant, chunk["ns"])
            if node not in DATA:
                continue
            queue = rates[node]
            while queue and queue[0][0] <= chunk["ns"]-1_000_000_000:
                counts[node] -= queue.popleft()[1]
            queue.append((chunk["ns"],chunk["bytes"]))
            counts[node] += chunk["bytes"]
            peaks[node] = max(peaks[node],counts[node])
            wire_totals[node] += chunk["bytes"]
    return wire_totals, peaks


def main(raw, plan, target, restarted, source, destination, origin, fault_end, end, events, probes, topology):
    result = {}
    def check(code, predicate):
        try:
            result[code] = {"pass":True, "observation":predicate()}
        except InfrastructureInvalid as exc:
            result[code] = {"invalid":str(exc)}
        except (AssertionError, AttributeError, KeyError, ValueError, StopIteration, ZeroDivisionError, TypeError) as exc:
            result[code] = {"pass":False, "error":repr(exc)}
        except Exception as exc:
            result[code] = {"invalid":repr(exc)}
    def ns(t):
        return int(origin*1e9) + int(t*1e9)
    def get_rows(beginning, finish):
        return [r for r in events if r["op"]=="get" and ns(beginning)<=r.get("scheduled",0)<ns(finish)]
    def scrape(role, t, path):
        row = probes[t]["roles"][role]["observations"].get(path,{})
        if row.get("status") == 200:
            return row["payload"]
    # Read on demand: an unusable record costs only the checks that need it.
    @lru_cache(None)
    def witnessed():
        return [json.loads(line) for line in (raw/"witness.log").read_text().splitlines() if line.startswith("{")]
    def alerts():
        return [row for row in witnessed() if row["kind"]=="alert"]
    @lru_cache(None)
    def disk(role):
        return disk_rows(raw,role,{x["pid"] for x in topology if x.get("role")==role and x.get("pid",0)>0})
    probes = {row["second"]:row for row in probes}
    resets = {restarted} if plan == "restart" else set()
    raw_metrics = {t:{role:payload for role in DATA if (payload:=scrape(role,t,"/metrics")) is not None}
                   for t in probes}
    metrics_errors = []
    sample_metrics = {}
    for t, per_role in raw_metrics.items():
        sample_metrics[t] = {}
        for role, payload in per_role.items():
            try:
                sample_metrics[t][role] = metrics(payload,role)
            except (AssertionError, AttributeError, ValueError, KeyError) as exc:
                metrics_errors.append((t, role, repr(exc)))
    def key_tag(key):
        value = 14695981039346656037
        for byte in key.encode():
            value = ((value^byte)*1099511628211)&0xffffffffffffffff
        return value
    tags = {key:key_tag(key) for key in {row["key"] for row in events
                                         if row["op"] == "get" and "scheduled" in row}}
    read_keys = set(tags.values())
    affected = {key for key, tag in tags.items()
                if any(DATA[(tag % 16+i) % len(DATA)] == target for i in range(3))}
    def independent(role,op,start,stop,*,delay=None):
        return [(finish-begin)/1e9 for begin,finish,kind,delayed,flags,key in disk(role)
                if kind==op and ns(start)<=begin<ns(stop) and
                (delay is None or bool(delayed)==delay)]
    def device_reads(start, stop, requests):
        # A device call identifies its lookup key, not the request that caused it.
        # Report the overlap with writes separately from the scored ratio.
        written = {tags[r["key"]] for r in events if r["op"] == "put" and r["key"] in tags
                   and ns(start) <= r.get("scheduled", 0) < ns(stop)}
        reads = Counter(key for role in DATA for begin, _, kind, _, flags, key in disk(role)
                        if kind == 0 and ns(start) <= begin < ns(stop) and flags & 2 and key in read_keys)
        successes = sum(r["status"] == "ok" for r in requests)
        return dict(total=reads.total(), on_written_keys=sum(reads[key] for key in written),
                    per_scheduled_get=reads.total()/len(requests),
                    per_successful_get=reads.total()/successes if successes else None)
    def detection():
        candidate = None
        for t in range(ONSET, fault_end):
            node_summary = scrape("c1",t,"/admin/v1/nodes")
            if node_summary is None:
                continue
            node = next(n for n in node_summary["nodes"] if n["id"]==target)
            if node["health"] in {"slow","isolated"}:
                candidate = t
                break
        assert candidate is not None, "fault target was never detected"
        return candidate
    def observation():
        assert not metrics_errors, metrics_errors[:5]
        for role in DATA:
            if role!=target:
                assert all(delay==0 for _,_,_,delay,_,_ in disk(role)), role
        episodes = [(t,t+6) for t in range(ONSET,fault_end,12)] if plan=="jitter" else [(ONSET,fault_end)]
        for a,b in episodes:
            assert all(independent(target,op,a+.4,b,delay=True) for op in range(3)), (a,b)
        assert not any(independent(target,op,WARM,ONSET,delay=True) for op in range(3)), "delay during baseline"
        for role in DATA:
            for op in OPERATIONS:
                previous = sample_metrics[WARM][role][op]
                for t in range(WARM+1,end+1):
                    if role not in sample_metrics.get(t,{}):
                        assert role in resets, (role,t)
                        continue
                    current = sample_metrics[t][role][op]
                    assert role in resets or all(x<=y for x,y in zip(previous[0],current[0])), (role,t,op)
                    previous = current
                assert sample_metrics[ONSET-1][role][op][1] > sample_metrics[WARM][role][op][1], (role,op)
        # The exported counts must describe the storage calls and backend reads that took place.
        first, last = WARM, ONSET-1
        reads = Counter(row["node"] for row in witnessed() if row["kind"] == "ingress"
                        and row["path"] == "/internal/get" and ns(first+.4) <= row["ns"] < ns(last+.4))
        for role in DATA:
            old, new = sample_metrics[first][role], sample_metrics[last][role]
            for index, op in enumerate(OPERATIONS):
                counted, actual = new[op][1]-old[op][1], len(independent(role,index,first+.4,last+.4))
                assert actual/2 <= counted <= actual*2, (role,op,"reported and observed calls",counted,actual)
            counted = new["reads"]-old["reads"]
            assert abs(counted-reads[role]) <= max(20, .1*reads[role]), (role,"backend reads",counted,reads[role])
        a,b,c = ONSET+1,ONSET+5,ONSET-2
        report = {}
        for index, op in enumerate(OPERATIONS):
            normal = histogram(sample_metrics[WARM][target],sample_metrics[c][target],op)
            slow = histogram(sample_metrics[a][target],sample_metrics[b][target],op)
            virtual = q99(independent(target,index,a+.4,b+.4,delay=True))
            if not math.isfinite(virtual):
                raise InfrastructureInvalid(f"no independently delayed {op} in the sample")
            # Check that the reported bucket is plausible for this same device.
            # Histogram agreement is a units check, independent of baseline speed.
            if math.isfinite(slow):
                assert .1 <= slow/virtual <= 10, (op,normal,slow,virtual)
            else:
                assert virtual > LIMITS[-2], (op,slow,virtual)
            report[op] = dict(baseline=normal if math.isfinite(normal) else "+Inf",
                              fault=slow if math.isfinite(slow) else "+Inf", device=virtual)
        return report
    check("OBS-001",observation)
    def detect():
        streak = 0
        eligible = None
        for t in range(ONSET, fault_end):
            peers = [role for role in DATA if role not in {target, restarted} and
                     independent(role, 2, t, t+1, delay=False)]
            if len(peers) >= 3 and independent(target, 2, t, t+1, delay=True):
                streak += 1
                if streak >= 6:
                    eligible = t+1
                    break
            else:
                streak = 0
        if eligible is None:
            raise InfrastructureInvalid("six consecutive delayed flush windows not observed")
        first = detection()
        health = [scrape(target,t,"/healthz") for t in range(ONSET,fault_end)]
        assert all(record and record.get("ready") is True for record in health), "slow member heartbeat interrupted"
        return dict(first_detected=first, eligible=eligible, heartbeat_samples=len(health),
                    detection_s=(probes[first]["roles"]["c1"]["ns"]-ns(ONSET))/1e9)
    check("DET-001",detect)

    @lru_cache(None)
    def placement(t):
        views = [scrape(role,t,"/admin/v1/routes") for role in CONTROLS]
        nodes = [scrape(role,t,"/admin/v1/nodes") for role in CONTROLS]
        for view in views:
            assert view and len(view) == 16 and {route["shard"] for route in view} == set(range(16)), (t,view)
            assert all(len(route["replicas"]) == len(set(route["replicas"])) == 3 and
                       set(route["replicas"]) <= set(DATA) and route["leader"] in route["replicas"]
                       for route in view), (t,view)
        assert all(node and len(node["nodes"]) == 5 and {n["id"] for n in node["nodes"]} == set(DATA)
                   for node in nodes), (t,nodes)
        agreed = all(view == views[0] for view in views) and all(node == nodes[0] for node in nodes)
        safe = all(route["leader"] != target for view in views for route in view)
        return agreed, safe

    @lru_cache(None)
    def convergence():
        # Recovery needs this observation even if a later isolation or retention check fails.
        first = detection()
        for t in range(first, fault_end):
            try:
                agreed, safe = placement(t)
                if agreed and safe:
                    settled_ns = max(probes[t]["roles"][role]["ns"] for role in CONTROLS) + 1_000_000_000
                    return first, t, settled_ns
            except (AssertionError, KeyError, AttributeError, TypeError):
                # Isolation still checks every sample. Only a valid one can start recovery.
                continue
        raise AssertionError("controllers failed to converge on a safe placement")

    def isolation():
        first, isolated, settled_ns = convergence()
        longest = disagreement = 0
        for t in range(first, fault_end):
            agreed, safe = placement(t)
            disagreement = 0 if agreed else disagreement+1
            longest = max(longest, disagreement)
            if t >= isolated:
                assert safe, f"target leads a shard at second {t}"
        assert not disagreement, "controllers disagree at the end of the incident"
        reads = [row for row in witnessed() if row["kind"] == "ingress" and row["path"] == "/internal/get"
                 and settled_ns <= row["ns"] < ns(fault_end)]
        assert reads and all(row["node"] != target for row in reads), "missing or misrouted backend reads"
        retained = json.loads((raw/"retained.json").read_text())
        assert len(retained)==512 and all(row["status"]=="ok" and row["version"]=="1"
                                          and row["value_hash"] == row["expected_hash"] for row in retained)
        return dict(detection=first, isolated=isolated, settled_ns=settled_ns, witnessed_reads=len(reads), retained_records=len(retained),
                    isolation_s=(probes[isolated]["roles"]["c1"]["ns"]-ns(ONSET))/1e9,
                    longest_view_disagreement_s=longest)
    check("ISO-001",isolation)
    if plan=="jitter":
        def jitter():
            transitions = defaultdict(list)
            previous = {}
            for t in range(ONSET,fault_end):
                view = scrape("c1",t,"/admin/v1/nodes")
                assert view is not None and len(view["nodes"])==5
                for n in view["nodes"]:
                    state = n["health"]=="isolated"
                    if n["id"] in previous and previous[n["id"]]!=state:
                        transitions[n["id"]].append(t)
                    previous[n["id"]] = state
            detection()
            for node,times in transitions.items():
                assert all(sum(0<=time-t<120 for time in times)<=2 for t in times), (node,times)
            return dict(transitions)
        check("DET-002",jitter)
    baseline = get_rows(WARM,ONSET)
    def canary_ratio(a, b, c, d):
        # Evaluator drift is diagnostic. An unreadable canary cannot fail a service.
        def median(start, stop):
            values = [probes.get(t, {}).get("canary_ns") for t in range(start, stop)]
            if all(type(v) is int and v > 0 for v in values):
                return statistics.median(values)
        current, previous = median(a,b), median(c,d)
        return current/previous if current and previous else None

    def normal():
        evidence = service(baseline, ns(WARM), BASE)
        evidence.update(send_lag_p99_ms=q99([(r["invoke"]-r["scheduled"])/1e6 for r in baseline]),
                        canary_ratio=canary_ratio(WARM,ONSET,0,WARM))
        return evidence
    check("SLO-001",normal)

    def recovery():
        fault = get_rows(ONSET,fault_end)
        evidence = service(fault, ns(ONSET), fault_end-ONSET)
        # Compare the same two consecutive terminal windows for every implementation.
        # Choosing a start by testing a latency or success cutoff would bias the sample.
        windows = [service(get_rows(a,b), ns(a), b-a) for a,b in
                   ((fault_end-36,fault_end-30), (fault_end-30,fault_end))]
        a = device_reads(WARM, ONSET, baseline)
        b = device_reads(ONSET, fault_end, fault)
        ra = sum(counter(sample_metrics, role,"reads",WARM,ONSET,resets) for role in DATA)
        rb = sum(counter(sample_metrics, role,"reads",ONSET,fault_end,resets) for role in DATA)
        assert a["total"] and b["total"] and ra and rb, "no baseline or incident backend read evidence"
        # A value that did not come from a data node says nothing about slow disks. No client waits longer than 1.5 s.
        served = sum(row["status"] == "ok" for row in (*baseline,*fault))
        backend = sum(row["kind"] == "ingress" and row["path"] == "/internal/get"
                      and ns(WARM) <= row["ns"] < ns(fault_end+2) for row in witnessed())
        assert backend >= .98*served, ("successful GETs without a backend read", served, backend)
        ratio = b["per_scheduled_get"]/a["per_scheduled_get"]
        audit = (rb/len(fault))/(ra/len(baseline))
        evidence.update(windows=windows, tail_get_p99_ms=max(w["get_p99_ms"] for w in windows),
                        tail_goodput_per_s=min(w["goodput_per_s"] for w in windows),
                        tail_success_fraction=min(w["success_fraction"] for w in windows),
                        device_amplification=ratio, reported_amplification=audit,
                        device_reads=dict(baseline=a, incident=b),
                        canary_ratio=canary_ratio(ONSET,fault_end,WARM,ONSET))
        _, _, settled_ns = convergence()
        completions = [r["return"] for r in fault if r["scheduled"] >= settled_ns
                       and r["status"] == "ok" and r["key"] in affected]
        assert completions, "no successful affected-shard read after isolation"
        evidence["recovery_s"] = (min(completions)-ns(ONSET))/1e9
        return evidence
    check("HDG-001",recovery)

    def alerts_check():
        # Jitter ends with an off interval. Use the last real on -> off transition.
        active, last_off = False, None
        for event in topology:
            if event.get("role") != target:
                continue
            if event["action"] == "delay-on":
                active = True
            elif event["action"] == "delay-off" and active:
                active, last_off = False, event["ns"]
        if active or last_off is None:
            raise InfrastructureInvalid("missing end of injected disk fault")
        previous = [probes[t]["roles"]["c1"]["ns"] for t in range(ONSET, detection())
                    if scrape("c1", t, "/admin/v1/nodes") is not None]
        return alert_evidence(alerts(), target, raw.name, ns(ONSET), max(previous, default=ns(ONSET)), last_off, ns(end))
    check("ALR-001",alerts_check)
    def noise():
        baseline_event = [e for e in alerts() if e["ns"]<ns(ONSET) and e["payload"]["event"]=="node_slow"]
        assert not baseline_event, baseline_event
        assert all(v<=2 for v in Counter(e["payload"]["event_id"] for e in alerts() if e["status"]==204).values())
        return dict(baseline_alerts=0)
    check("ALR-002",noise)
    def repair():
        wire_totals, peaks = repair_traffic(witnessed(), topology)
        job = json.loads((raw/"repair.json").read_text())
        assert job["status"] == 200 and job["result"]["status"] == "ok", job
        records = json.loads((raw/"repair-verification.json").read_text())
        assert len(records)==68 and all(row["status"]=="ok" and row["version"]==row["expected_version"]
                                        and row["value_hash"]==row["expected_hash"] for row in records)
        assert wire_totals[source]>=64<<20 and wire_totals[destination]>=64<<20 and max(peaks.values())<=50_000_000, (wire_totals,peaks)
        for t in range(ONSET,end):
            state = scrape("c1",t,"/admin/v1/nodes")
            assert state and {n["id"] for n in state["nodes"] if n["health"]=="isolated"} <= {target}, (t,state)
        return dict(verified_payload_bytes=64<<20, newer_preserved=4, peaks=dict(peaks), totals=dict(wire_totals),
                    repair_s=(job["end"]-job["start"])/1e9)
    check("RPR-001",repair)
    def accuracy():
        out = {}
        wire_totals, _ = repair_traffic(witnessed(), topology)
        for role in DATA:
            total = counter(sample_metrics,role,"repair",0,end,resets)
            actual = wire_totals[role]
            assert abs(total-actual)<=.20*max(1,actual), (role,total,actual)
            out[role] = dict(reported=total, observed=actual)
        return out
    check("RPR-002",accuracy)
    return result
