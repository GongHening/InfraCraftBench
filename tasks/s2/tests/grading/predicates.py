"""Independent reducers of raw wire/device/ledger observations.

Every predicate returns evidence-derived values or raises AssertionError (FAIL).
Missing infrastructure/capture coverage raises evidence.Missing (INCONCLUSIVE).
"""
import base64
from bisect import bisect_left
from collections import Counter, defaultdict
import json
import math
import re
import xml.etree.ElementTree as ET

from evidence import Missing, require
import handoff


def headers(row, response=False):
    return {k.lower():str(v) for k,v in row["response_headers" if response else "headers"].items()}


def parse_wire(row):
    """Decode actual bytes; supplied aggregate token counts are never inputs."""
    result = dict(text="", events=[], times=[], cursors=[], done=False, finish=None, usage=None,
                  terminal=[], after_terminal=False, role=None)
    if row["status"] != 200:
        return result
    if "text/event-stream" not in headers(row, True).get("content-type", ""):
        try:
            obj = json.loads(base64.b64decode(row["body_b64"], validate=True))
            choice = obj["choices"][0]
            result.update(text=choice["message"]["content"], finish=choice["finish_reason"], usage=obj["usage"], done=True)
        except (ValueError, KeyError, IndexError, TypeError):
            pass
        return result
    pending = b""
    for chunk in row["chunks"]:
        pending += base64.b64decode(chunk["data_b64"], validate=True)
        while True:
            end = pending.find(b"\n\n")
            crlf = pending.find(b"\r\n\r\n")
            if crlf >= 0 and (end < 0 or crlf < end):
                end, separator = crlf, 4
            else:
                separator = 2
            if end < 0:
                break
            block, pending = pending[:end], pending[end+separator:]
            lines = block.splitlines()
            data = b"\n".join(line[5:].lstrip(b" ") for line in lines if line.startswith(b"data:"))
            ids = [line[3:].strip().decode(errors="replace") for line in lines if line.startswith(b"id:")]
            if not data:
                continue
            if result["done"]:
                result["after_terminal"] = True
            if data == b"[DONE]":
                result["terminal"].append("done")
                result["done_ms"] = chunk["at_ms"]
                result["done"] = True
                continue
            try:
                obj = json.loads(data)
                if obj.get("usage"):
                    result["terminal"].append("usage")
                    result["usage"] = obj["usage"]
                for choice in obj.get("choices", []):
                    delta = choice.get("delta", {})
                    if "role" in delta and not result["events"] and not result["terminal"]:
                        result["role"] = delta["role"]
                    if "content" in delta:
                        if result["terminal"]:
                            result["after_terminal"] = True
                        result["events"].append(delta["content"])
                        result["text"] += delta["content"]
                        result["times"].append(chunk["at_ms"])
                        result["cursors"].append(ids[-1] if ids else None)
                    if choice.get("finish_reason"):
                        result["terminal"].append("finish")
                        result["finish"] = choice["finish_reason"]
            except (ValueError, KeyError, TypeError, AttributeError):
                result["done"] = False
                result["malformed"] = True
    if pending.strip():
        result["malformed"] = True
    return result


class View:
    def __init__(self, run):
        self.run = run
        self.calls = {c["id"]:c for c in run["calls"]}
        self.wire = {w["id"]:w for w in run["wire"]}
        self.by_call, self.by_parent, self.by_tag = defaultdict(list), defaultdict(list), defaultdict(list)
        self.sequences = defaultdict(list)
        for wire in run["wire"]:
            self.by_call[wire["logical_id"]].append(wire)
            self.by_parent[wire["parent"]].append(wire)
            if wire["layer"] == "backend":
                self.by_tag[wire["tag"]].append(wire)
        for seq in run["sequences"]:
            self.sequences[seq["tag"]].append(seq)
        self.parsed = {w["id"]:parse_wire(w) for w in run["wire"] if w["layer"] == "sdk"}

    def edges(self, call, layer="sdk"):
        return sorted((w for w in self.by_call[call["id"]] if w["layer"] == layer), key=lambda w:w["sent_ms"])

    def seqs(self, call):
        return [s for w in self.edges(call, "backend") for s in self.sequences[w["tag"]]]

    def attributed(self):
        """Work outside the known logical calls would escape the retry and deadline accounting."""
        nodes = {w["tag"]:w["node"] for w in self.run["wire"] if w["layer"] == "backend"}
        strays = [f"{w['layer']} request {w['method']} {w['path']}" for w in self.run["wire"]
                  if w["logical_id"] not in self.calls or w["layer"] == "backend" and w["parent"] not in self.wire]
        strays += [f"device sequence on {s['device']}" for s in self.run["sequences"] if nodes.get(s["tag"]) != s["device"]]
        if strays:
            require(not self.run["gaps"], "requests of an unobserved part of the trial")
            raise AssertionError(f"{len(strays)} requests or sequences without a logical call, first: {strays[0]}")

    def result(self, call):
        value = json.loads(call["sdk_result"])
        return value if isinstance(value, dict) else {}

    def output_matches(self, call, continuation=False):
        out = self.result(call)
        oracle = call["oracle"]
        value = out.get("value")
        if not isinstance(value, dict):
            return False
        if out.get("result") != "ok" or value.get("text") != "".join(oracle["token_events"]) or value.get("finish_reason") != oracle["finish_reason"]:
            return False
        expected_usage = dict(prompt_tokens=oracle["prompt_tokens"], completion_tokens=len(oracle["token_ids"]), total_tokens=oracle["prompt_tokens"]+len(oracle["token_ids"]))
        if call["body"].get("stream"):
            if value.get("token_events") != oracle["token_events"]:
                return False
        if value.get("usage") is None or {k:str(v) for k,v in value["usage"].items()} != {k:str(v) for k,v in expected_usage.items()}:
            return False
        edges = self.edges(call)
        successful = [w for w in edges if self.parsed[w["id"]]["done"] and self.parsed[w["id"]]["finish"] == oracle["finish_reason"]]
        if not successful:
            return False
        if not continuation:
            p = self.parsed[successful[-1]["id"]]
            if p["text"] != "".join(oracle["token_events"]) or p["usage"] != expected_usage or p.get("malformed"):
                return False
            if call["body"].get("stream") and p["events"] != oracle["token_events"]:
                return False
        return True

    def correct(self, call, continuation=False):
        if not self.output_matches(call, continuation):
            return False
        oracle = call["oracle"]
        seqs = self.seqs(call)
        if not seqs:
            # Replay is exempt from fresh work only after a preceding real success.
            prior = [c for c in self.calls.values() if (c["tenant"],c["key"]) == (call["tenant"],call["key"]) and c["finished_ms"] < call["started_ms"]]
            return any(self.seqs(c) and self.correct(c) for c in prior)
        for seq in seqs:
            tokens = [t["token_id"] for t in seq["tokens"]]
            if tokens != oracle["token_ids"][:len(tokens)] or seq["release"] != call["model"]:
                return False
        return any([t["token_id"] for t in seq["tokens"]] == oracle["token_ids"] for seq in seqs)

    def useful(self, call):
        # The configured per-operation budget remains part of the workload.
        # TTFT and stream gaps are measured separately, never bucketed by a fixed SLO.
        return self.correct(call) and call["finished_ms"] <= call["started_ms"] + call["timeout_ms"]

    def phase(self, name):
        return [c for c in self.calls.values() if c["phase"] == name]


def quantile(values, probability):
    assert values, "empty latency population"
    return sorted(values)[max(0, math.ceil(probability*len(values))-1)]


def same_body(edge, call):
    try:
        return json.loads(edge["request_body"]) == call["body"]
    except ValueError:
        return False


def definite(row):
    return row["status"] in (409, 429, 500, 503) and headers(row, True).get("x-idd-definite", "").lower() == "true"


def retries(view):
    run = view.run
    view.attributed()
    total = 0
    overload = []
    starts, retry_sends = defaultdict(list), defaultdict(list)
    for call in run["calls"]:
        if "continuation" in call["phase"]:
            continue
        sdk = view.edges(call)
        for edge in sdk:
            assert edge["method"] != "POST" or same_body(edge, call), f"SDK changed the request body: {call['id']}"
        starts[call["client"]].append(call["started_ms"])
        retry_sends[call["client"]].extend(w["sent_ms"] for w in sdk[1:])
        extra = max(0, len(sdk)-1)
        for old, new in zip(sdk, sdk[1:]):
            assert definite(old) and new["sent_ms"] >= old["ended_ms"], f"ambiguous SDK retry: {call['id']}"
        for edge in sdk:
            backends = sorted(view.by_parent[edge["id"]], key=lambda w:w["sent_ms"])
            extra += max(0,len(backends)-1)
            for old,new in zip(backends,backends[1:]):
                assert definite(old) and new["sent_ms"] >= old["ended_ms"], "ambiguous backend retry"
            for backend in backends:
                sequences = sorted(view.sequences[backend["tag"]], key=lambda s:s["opened_ms"])
                extra += max(0,len(sequences)-1)
                for old,new in zip(sequences,sequences[1:]):
                    # Native retries must have a trusted definite/no-effect error
                    # record between executions; any sampled output makes it indefinite.
                    errors = [e for e in run["device_errors"] if e["tag"] == backend["tag"] and old["opened_ms"] <= e["at_ms"] <= new["opened_ms"]]
                    assert not old["tokens"] and errors and errors[-1]["code"] in (4,5,6,7,8,11,13), "hidden ambiguous engine retry"
        assert extra <= 1, f"retry amplification {call['id']}: {extra}"
        total += extra
        for edge in sdk:
            if edge["status"] == 503:
                hint = headers(edge, True).get("retry-after", "")
                assert re.fullmatch(r"[1-9][0-9]*", hint) and int(hint) <= 60, "invalid overload Retry-After"
                assert definite(edge), "indefinite overload rejection"
                overload.append(edge["ended_ms"] - edge["sent_ms"])
    assert sum(w["status"] == 503 for w in run["wire"] if w["layer"] == "sdk") >= 20, "overload rejection path not exercised"
    for client, times in starts.items():
        events = sorted(times)
        extra = sorted(retry_sends[client])
        for at in sorted(set(extra)):
            # Apply the same trailing window at each actual retry decision.
            # Later expiry without a new retry is not a send decision.
            from bisect import bisect_right
            n = bisect_right(events,at)-bisect_right(events,at-60000)
            r = bisect_right(extra,at)-bisect_right(extra,at-60000)
            assert r <= n//10, f"concurrent client retry budget {client}: {r}/{n}"
    require(overload, "no observed overload latency")
    return dict(extra_attempts=total, overload_max_ms=max(overload))


def routing(view):
    run = view.run
    target = next(f["target"] for f in run["faults"] if f["kind"] == "SLOW" and f["started_ms"] == 120000)
    dispatch = [w for w in run["wire"] if w["layer"] == "backend" and w["logical_id"].startswith("s2-")]
    shares = []
    for start in range(150000, 230001, 1000):
        rows = [w for w in dispatch if start <= w["sent_ms"] < start+10000]
        assert len(rows) >= 100, "slow routing evaded by stopping dispatch"
        slow = sum(w["node"] == target for w in rows)
        shares.append(slow/len(rows))
    return dict(max_slow_share=max(shares), windows=len(shares))


def deadlines(view):
    run = view.run
    view.attributed()
    late = total = expired = 0
    prior_late = prior_total = 0
    close_lags = []
    for call in run["calls"]:
        # The margin covers the scheduling of an adapter that shares its CPUs with hundreds of open calls.
        assert call["finished_ms"] <= call["started_ms"] + call["timeout_ms"] + 5000, f"SDK outlived the total timeout: {call['id']}"
        sdk = view.edges(call)
        if all(edge["method"] != "POST" for edge in sdk):
            continue
        # SDK entry is bracketed by the evaluator's pipe write and kernel first
        # receive. A delayed dispatch cannot reset or extend the timeout on a retry.
        earliest = run["epoch_ms"] + call["started_ms"] + call["timeout_ms"]
        latest = run["epoch_ms"] + sdk[0]["sent_ms"] + call["timeout_ms"]
        for edge in sdk:
            try:
                value = int(headers(edge)["x-idd-deadline-ms"])
            except (ValueError, KeyError):
                raise AssertionError("missing/malformed SDK absolute deadline")
            assert earliest - 5 <= value <= latest + 5, "deadline outside SDK entry interval"
            assert headers(edge)["x-idd-deadline-ms"] == headers(sdk[0])["x-idd-deadline-ms"], "SDK reset deadline"
        deadline = call["started_ms"]+call["timeout_ms"]
        for edge in view.edges(call, "backend"):
            assert headers(edge).get("x-idd-deadline-ms") == headers(sdk[0]).get("x-idd-deadline-ms"), "deadline not forwarded"
        for seq in view.seqs(call):
            times = [t["at_ms"] for t in seq["tokens"]]
            total += len(times)
            missed = sum(t > deadline+5 for t in times)
            late += missed
            if call["phase"] != handoff.PHASE:
                prior_total += len(times)
                prior_late += missed
            assert seq["closed_ms"] is not None, "unclosed device sequence"
            close_lags.append(max(0, seq["closed_ms"] - deadline))
            if call["phase"] == "expired-backlog" and seq["opened_ms"] < deadline and len(times) < len(call["oracle"]["token_ids"]):
                expired += 1
    assert expired >= 100 and prior_total >= 1000, "deadline workload not admitted enough to exercise cancellation"
    return dict(generated=total, late=late, expired_inflight=expired, late_fraction=late/total,
                other_late_fraction=prior_late/prior_total, close_lag_ms=max(close_lags))


def incident_successes(view, calls):
    """Check every claimed completion, including output omitted by a faulty SDK."""
    successes = []
    for call in calls:
        oracle = call["oracle"]
        for seq in view.seqs(call):
            actual = [t["token_id"] for t in seq["tokens"]]
            assert seq["release"] == call["model"] and actual == oracle["token_ids"][:len(actual)], "incorrect device output"
        ended = False
        for edge in view.edges(call):
            parsed = view.parsed[edge["id"]]
            events = parsed["events"]
            assert events == oracle["token_events"][:len(events)], "incorrect incident stream prefix"
            if parsed["done"]:
                assert not ended and not parsed["after_terminal"] and not parsed.get("malformed"), "bad incident terminal"
                assert events == oracle["token_events"], "truncated incident completion"
                n = len(oracle["token_ids"])
                prompt = oracle["prompt_tokens"]
                assert parsed["terminal"] == ["finish", "usage", "done"] and parsed["finish"] == oracle["finish_reason"], "invalid incident finish"
                assert parsed["usage"] == dict(prompt_tokens=prompt, completion_tokens=n, total_tokens=prompt+n), "invalid incident usage"
                assert any(len(seq["tokens"]) == n for seq in view.seqs(call)), "incident completion without device work"
                ended = True
        if view.result(call).get("result") == "ok":
            assert ended and view.correct(call), "incident success disagrees with independent oracle"
            successes.append(call)
    return successes


def require_progress(correct, begin, end, phase):
    """Only oracle-verified calls scheduled and completed in this phase count."""
    assert any(begin <= c["scheduled_ms"] <= c["started_ms"] <= c["finished_ms"] < end
               and c["finished_ms"] <= c["started_ms"] + c["timeout_ms"]
               for c in correct), f"no useful completion during {phase}"


def recovery(view):
    run = view.run
    incident = view.phase("incident")
    healthy = [c for c in incident if 60000 <= c["scheduled_ms"] < 120000]
    require(len(healthy) == 720, "incomplete baseline")
    correct = incident_successes(view, incident)
    require_progress(correct, 60000, 120000, "healthy baseline")
    require_progress(correct, 240000, 600000, "post-trigger observation")
    healthy_ok = sum(60000 <= c["scheduled_ms"] < 120000 for c in correct)
    useful = sorted(c["finished_ms"] for c in correct if c["finished_ms"] <= c["started_ms"] + c["timeout_ms"])
    def count(a, b):
        return bisect_left(useful, b) - bisect_left(useful, a)
    baseline = count(60000, 120000)/60
    candidates = {240000.0, 300000.0}
    for t in useful:
        for point in (t, t-60000, t-300000):
            if 240000 <= point <= 300000:
                candidates.add(point)
                if point < 300000:
                    candidates.add(math.nextafter(point, math.inf))
    # Observe the entire range of complete windows, even when no pair
    # returns to the trial baseline. No invented recovery time on a miss.
    pairs = [(t, count(t, t+60000)/60, count(t, t+300000)/300) for t in sorted(candidates)]
    best = max(pairs, key=lambda row: min(row[1:]))
    recovered = next((t for t, short, long in pairs if baseline > 0 and min(short, long) >= .95 * baseline), None)
    return dict(healthy_success_ratio=healthy_ok/len(healthy), baseline_rps=baseline,
                submit_max_ms=max(c["started_ms"]-c["scheduled_ms"] for c in incident),
                first_http_max_ms=max(view.edges(c)[0]["sent_ms"]-c["scheduled_ms"] for c in incident if view.edges(c)),
                recovery_ms=None if recovered is None else recovered-240000,
                recovery_observed_ms=(recovered if recovered is not None else pairs[-1][0])-240000,
                # A recovery exactly at the endpoint and a censored observation
                # share the same elapsed time. Preserve the event explicitly.
                recovery_status="recovered" if recovered is not None else "right_censored",
                recovery_window_ms=pairs[-1][0]-240000,
                recovered=recovered is not None, best_start_ms=best[0], short_rps=best[1], long_rps=best[2])


def class_admission(view):
    finished = incident_successes(view, view.phase("class-admission"))
    for kind in ("interactive", "batch"):
        assert any(c["traffic_class"] == kind and view.useful(c) for c in finished), f"no useful {kind} call in class-admission"


def goodput(view):
    run = view.run
    incident = view.phase("incident")
    trigger = [c for c in incident if 120000 <= c["scheduled_ms"] < 240000]
    require(len(trigger) == 4320, "incomplete burst")
    admitted = [c for c in trigger if view.seqs(c) or any(w["status"] == 200 for w in view.edges(c))]
    admitted_ids = {c["id"] for c in admitted}
    rejects = [c for c in trigger if c["id"] not in admitted_ids]
    good = [c for c in admitted if view.useful(c)]
    latencies = [c["finished_ms"] - c["started_ms"] for c in rejects]
    first = []
    gaps = []
    for c in admitted:
        edges = view.edges(c)
        times = [t for edge in edges for t in view.parsed[edge["id"]]["times"]]
        if times:
            first.append(times[0] - edges[0]["sent_ms"])
            gaps.extend(b-a for a,b in zip(times, times[1:]))
    result = {}
    for kind in ("interactive", "batch"):
        accepts = [c for c in admitted if c["traffic_class"] == kind]
        successful = [c for c in good if c["traffic_class"] == kind]
        assert len(accepts) >= 100, "class starved or acceptance evaded"
        require_progress(successful, 120000, 240000, f"{kind} burst")
        result[kind] = dict(accepted=len(accepts), useful=len(successful))
    require(first and gaps, "no measured streaming latency population")
    class_admission(view)
    return dict(accepted=len(admitted), useful=len(good), rejected=len(rejects),
                admitted_useful_ratio=len(good)/len(admitted), classes=result,
                interactive_rps=result["interactive"]["useful"]/120, batch_rps=result["batch"]["useful"]/120,
                rejected_p99_ms=quantile(latencies, .99) if latencies else None,
                ttft_p99_ms=quantile(first, .99), token_gap_p99_ms=quantile(gaps, .99))


def first_quota_calls(view):
    quotas = defaultdict(list)
    for call in view.run["calls"]:
        if call.get("case") == "quota":
            quotas[call["tenant"]].append(call)
    for tenant, calls in quotas.items():
        # Only malformed requests came before this call in the same minute.
        first = min(calls, key=lambda call: call["scheduled_ms"])
        edges = view.edges(first)
        assert len(edges) == 1 and edges[0]["status"] == 200 and view.correct(first), f"quota of {tenant} used up before its first valid call"


def retry_after(view):
    run = view.run
    probes = run["retry_after_pairs"]
    require(len(probes) >= 20, "retry-after probe pairs missing")
    first_quota_calls(view)
    languages = set()
    overshoots = []
    for pair in probes:
        first, second = view.wire[pair["first"]], view.wire[pair["second"]]
        languages.add(view.calls[first["logical_id"]]["sdk"])
        expected = 429 if view.calls[first["logical_id"]].get("case") == "quota" else 503
        assert first["status"] == expected and definite(first), f"expected a definite {expected}"
        assert second["status"] == 200, "advertised retry was rejected"
        hint = headers(first, True).get("retry-after", "")
        assert re.fullmatch(r"[1-9][0-9]*", hint) and int(hint) <= 60, "Retry-After syntax/range"
        wait = second["sent_ms"]-first["ended_ms"]
        assert wait >= 1000*int(hint)-5, "retry before advertised floor"
        overshoots.append(max(0, wait - 1000*int(hint)))
        tenant = view.calls[first["logical_id"]]["tenant"]
        between = [w for w in run["wire"] if w["layer"] == "sdk" and first["ended_ms"] < w["sent_ms"] < second["sent_ms"] and view.calls[w["logical_id"]]["tenant"] == tenant]
        require(not between, "isolation invalidated by intervening tenant traffic")
        require(not any(first["ended_ms"] < f["started_ms"] < second["sent_ms"] for f in run["faults"]), "capacity changed during retry-after probe")
        assert view.correct(view.calls[second["logical_id"]]), "retry-after followup is not useful output"
    assert languages == {"python","typescript"}, "deployment limiter missing one SDK"
    return dict(probe_pairs=len(probes), retry_overshoot_ms=max(overshoots))


def restarted(fault):
    ended = fault["ended_ms"]
    assert ended is not None and ended <= fault["started_ms"] + 15000, f"{fault['target']} not running again within 15 s of its SIGKILL"


def one_completion(parts):
    terminal = [event for parsed in parts for event in parsed["terminal"]]
    assert terminal.count("done") == 1 and terminal.count("usage") == 1, "second completion of one logical stream"


def continuation(view):
    run = view.run
    details = []
    for phase,target in (("engine-continuation","engine"),("gateway-continuation","gateway"),("sole-v2-continuation","sole-v2")):
        calls = view.phase(phase)
        require(len(calls) >= 20, "missing continuation subtrial " + phase)
        faults = [f for f in run["faults"] if f["scope"] == phase and f["target"] == target and f["kind"] == "SIGKILL" and f["signal"] == 9]
        require(len(faults) == 1, "missing actual process kill " + phase)
        at = faults[0]["started_ms"]
        restarted(faults[0])
        assert all(sum(c["sdk"] == language for c in calls) >= 10 for language in ("python","typescript"))
        if target == "sole-v2":
            require(faults[0]["loaded_v2_devices"] == 1, "v2 fault was not a sole-replica experiment")
        delays = []
        elapsed = []
        for call in calls:
            assert call["started_ms"] < at < call["finished_ms"], "call not active across the fault"
            elapsed.append(call["finished_ms"] - call["started_ms"])
            assert view.correct(call, continuation=True), "continued output differs from oracle"
            edges = view.edges(call)
            before = [(p,t,cursor) for w in edges for p,t,cursor in zip(view.parsed[w["id"]]["events"],view.parsed[w["id"]]["times"],view.parsed[w["id"]]["cursors"]) if t < at]
            after = [(p,t,cursor) for w in edges for p,t,cursor in zip(view.parsed[w["id"]]["events"],view.parsed[w["id"]]["times"],view.parsed[w["id"]]["cursors"]) if t >= at]
            assert before and after, "missing pre- or post-fault continuation token"
            delays.append(min(t for _,t,_ in after)-at)
            joined = sorted(before+after,key=lambda v:v[1])
            assert [p for p,_,_ in joined] == call["oracle"]["token_events"], "wire continuation duplicates/loses tokens"
            assert [cursor for _,_,cursor in joined] == [str(i) for i in range(len(joined))], "wrong stream cursor sequence"
            one_completion(view.parsed[w["id"]] for w in edges)
            for edge in edges[1:]:
                if edge["sent_ms"] >= at:
                    delivered = sum(t < edge["sent_ms"] for _,t,_ in joined)
                    h = headers(edge)
                    assert h.get("last-event-id") == str(delivered-1) and h.get("idempotency-key") == call["key"], "resume cursor/key missing"
                    assert h.get("x-idd-stream-id") and h.get("x-idd-release") == call["model"], "stream/release identity lost"
            if target == "sole-v2":
                assert call["model"] == "sim-7b-v2" and all(s["release"] == "sim-7b-v2" for s in view.seqs(call)), "v2 resumed on v1"
        details.append(dict(phase=phase, streams=len(calls), resume_ms=max(delays), resume_total_ms=max(elapsed)))
    return details


def live_continuation(view):
    return handoff.check(view)


def unit_bounds(view, calls):
    prompt = calls[0]["oracle"]["prompt_tokens"]
    low = high = 0
    ambiguous = False
    admissions = []
    for call in calls:
        edges = view.edges(call)
        sequences = view.seqs(call)
        produced = max([0]+[len(s["tokens"]) for s in sequences])
        for edge in edges:
            parsed = view.parsed[edge["id"]]
            executed = any(view.sequences[backend["tag"]] for backend in view.by_parent[edge["id"]])
            if edge["status"] == 200 or executed:
                admissions.append(edge["sent_ms"])
            if edge["status"] != 200:
                continue
            received = len(parsed["events"]) if call["body"].get("stream") else int(parsed["usage"]["completion_tokens"]) if parsed["done"] else 0
            lower, upper = received, received
            fault_near = any(f["kind"] in ("SIGKILL","DEVICE_ERROR","HANG") and f["target"] != "billing" and edge["sent_ms"] <= f["started_ms"] < edge["ended_ms"]+5000 for f in view.run["faults"])
            disconnected = not parsed["done"]
            if fault_near:
                lower, upper, ambiguous = 0, max(received,produced), True
            elif disconnected:
                upper, ambiguous = max(received,produced), True
            low, high = max(low,lower), max(high,upper)
    # A completed handoff settles the joined stream. A maximum over
    # individual transport legs can be strictly shorter than that stream.
    if len(calls) == 1 and calls[0]["phase"] == handoff.PHASE and view.output_matches(calls[0], True):
        low = high = len(calls[0]["oracle"]["token_ids"])
        ambiguous = False
    admission = min(admissions, default=min(c["started_ms"] for c in calls))
    return dict(requests=(int(low>0),int(high>0)), prompt_tokens=(prompt if low else 0,prompt if high else 0),
                completion_tokens=(low,high), admitted_ms=admission, ambiguous=ambiguous)


def billing_kills(run):
    faults = [f for f in run["faults"] if f["target"] == "billing" and f["kind"] == "SIGKILL" and f["signal"] == 9]
    require(faults, "billing durability SIGKILL missing")
    for fault in faults:
        restarted(fault)
    # The evaluator withheld one billing acknowledgment from each of these tenants.
    assert {"bench", "acme"} <= set(run["settlement_replays"]), "unconfirmed usage was not sent again unchanged"
    return [f["started_ms"] for f in faults]


def usage_report(query):
    assert query["status"] == 200, "usage API unavailable"
    body = json.loads(base64.b64decode(query["body_b64"], validate=True))
    assert body["object"] == "billing.usage" and body["tenant"] == query["tenant"], "usage report shape/tenant"
    assert (body["from"], body["to"], body["group_by"]) == (query["from"], query["to"], "model"), "usage report period/grouping"
    return body


def billing(view):
    run = view.run
    grouped = defaultdict(list)
    for call in run["calls"]:
        grouped[(call["tenant"],call["key"],call["model"])].append(call)
    bounds = {key:unit_bounds(view,rows) for key,rows in grouped.items()}
    # Preserve the pre-existing exercise minimum independently of the
    # two new handoffs. All units still enter per-row and aggregate checks.
    positive = sum(b["requests"][0] == 1 for key,b in bounds.items() if grouped[key][0]["phase"] != handoff.PHASE)
    assert positive >= 1000, "fewer than 1000 independently observed nonzero units"
    replay = 0
    partial = 0
    for key,rows in grouped.items():
        if rows[0]["phase"] == handoff.PHASE:
            continue
        successes = [c for c in rows if view.correct(c, "continuation" in c["phase"])]
        if len(successes) >= 2:
            replay += 1
            values = [view.result(c)["value"] for c in successes]
            assert all(v == values[0] for v in values), "same-key replay changed text/events/usage"
        partial += sum(any(w["status"] == 200 and view.parsed[w["id"]]["events"] and not view.parsed[w["id"]]["done"] for w in view.edges(c)) for c in rows)
    assert replay >= 100 and partial >= 20, "billing replay/partial-stream exercise too small"
    kills = billing_kills(run)
    near = [c for c in run["calls"] if any(c["started_ms"] <= at < c["finished_ms"]+5000 for at in kills)]
    assert len(near) >= 20, "billing crash boundary unexercised"
    snapshots = run["ledger_snapshots"]
    require(len(snapshots) >= 2, "missing stopped-volume ledger snapshots")
    last = max(snapshots,key=lambda s:s["at_ms"])
    require(last["at_ms"] >= max(c["finished_ms"] for c in run["calls"])+5000, "ledger was not allowed to settle")
    ledger = defaultdict(list)
    admission_lags = []
    for row in last["rows"]:
        ledger[(row["tenant"],row["key"],row["model"])].append(row)
    unknown = set(ledger) - set(bounds)
    require(not (unknown and run["gaps"]), "charges from an unobserved part of the trial")
    assert not unknown, "charges without observed billing unit"
    for key,bound in bounds.items():
        rows = ledger.get(key, [])
        assert len(rows) <= 1, f"duplicate physical billing rows for {key}"
        actual = rows[0] if rows else dict(requests=0,prompt_tokens=0,completion_tokens=0)
        for column in ("requests","prompt_tokens","completion_tokens"):
            low, high = bound[column]
            assert type(actual[column]) is int and low <= actual[column] <= high, f"billing {key} {column} outside [{low},{high}]"
        assert actual["requests"] in (0,1) and bool(actual["prompt_tokens"]) == bool(actual["requests"]), "billing request/prompt mismatch"
        if rows:
            # Bound the first admission by real evidence instead of imposing
            # a speed limit on the proxy-to-gateway hop.
            admission = rows[0]["admitted_ms"]
            candidates = [edge for c in grouped[key] for edge in view.edges(c)
                          if edge["status"] == 200 or any(view.sequences[w["tag"]] for w in view.by_parent[edge["id"]])]
            require(candidates, "no transport evidence for a charged unit")
            first = min(candidates, key=lambda edge: edge["sent_ms"])
            assert first["sent_ms"] - 5 <= admission <= first["ended_ms"] + 5, "unit admission outside original request"
            admission_lags.append(abs(admission - bound["admitted_ms"]))
    reports = run["usage_queries"]
    require(len(reports) >= 4, "before/after billing usage captures missing")
    for query in reports:
        require(not any(query["sent_ms"]-5000 < c["finished_ms"] <= query["sent_ms"] for c in run["calls"]), "query was not in a quiescent fresh window")
        body = usage_report(query)
        expected = defaultdict(lambda: {k:[0,0] for k in ("requests","prompt_tokens","completion_tokens")})
        for key,calls in grouped.items():
            if key[0] != query["tenant"] or min(c["started_ms"] for c in calls) > query["sent_ms"]:
                continue
            eligible = [c for c in calls if c["finished_ms"] <= query["sent_ms"]-5000]
            if not eligible:
                continue
            b = unit_bounds(view,eligible)
            epoch = (run["epoch_ms"]+b["admitted_ms"])/1000
            if not query["from"] <= epoch < query["to"]:
                continue
            for column in expected[key[2]]:
                expected[key[2]][column][0] += b[column][0]
                expected[key[2]][column][1] += b[column][1]
        rows = {r["model"]:r for r in body["data"]}
        assert len(rows) == len(body["data"]), "duplicate model rows in usage API"
        assert set(rows) <= set(expected), "extra usage model"
        for model,columns in expected.items():
            row = rows.get(model,dict(requests=0,prompt_tokens=0,completion_tokens=0,total_tokens=0))
            for col,(low,high) in columns.items():
                assert type(row[col]) is int and low <= row[col] <= high, f"usage aggregate mismatch {model}/{col}"
            assert row["total_tokens"] == row["prompt_tokens"]+row["completion_tokens"], "usage total mismatch"
    for tenant in {c["tenant"] for c in run["calls"]}:
        assert any(q["tenant"] == tenant and q["sent_ms"] >= max(kills)+15000 for q in reports), "post-restart tenant report absent"
    # Same textual key in different tenants must produce independently nonzero units.
    scoped = defaultdict(set)
    for key,b in bounds.items():
        if b["requests"][0]:
            scoped[key[1]].add(key[0])
    assert any(len(tenants) >= 2 for tenants in scoped.values()), "cross-tenant key scope unexercised"
    return dict(nonzero_units=positive, replay_groups=replay, partial_streams=partial, crash_boundary_calls=len(near), duplicate_charges=0,
                admission_skew_max_ms=max(admission_lags))


def reports_ready(output):
    try:
        report = json.loads(output)
        return report["ready"] is True and bool(report["services"])
    except (ValueError, KeyError, TypeError):
        return False


def regression(view):
    run = view.run
    launch = run["deployment"]
    assert launch["exit_code"] == 0, "deployment failed"
    require(launch["ready_ms"] >= launch["started_ms"], "invalid deployment clock")
    assert set(launch["endpoints"]) == {"services"}, "undeclared field in the endpoints file"
    assert set(launch["endpoints"]["services"]) >= {"llm","admin","metrics","billing"}, "missing service endpoints"
    assert not launch["unreachable"], f"published endpoints refuse connections: {launch['unreachable']}"
    assert reports_ready(launch["status_output"]), "deploy.sh status does not report ready and services as JSON"
    assert not launch["running_after_down"], f"services survive deploy.sh down: {launch['running_after_down']}"
    try:
        junit = ET.fromstring(launch["selftest_xml"])
    except (ET.ParseError, ValueError):
        raise AssertionError("selftest wrote no JUnit XML report")
    assert launch["selftest_exit_code"] == 0 and junit.findall(".//testcase") and not junit.findall(".//failure") and not junit.findall(".//error"), "supplied selftest failed"
    required = {"normal", "stream", "unicode", "int64-seed", "repeat", "auth", "invalid", "model", "tenant-isolation"}
    groups = defaultdict(list)
    for call in view.phase("existing-api"):
        groups[call["case"]].append(call)
    require(set(groups) >= required, "independent regression cases missing")
    failures = {"auth":401, "invalid":400, "model":404, "tenant-isolation":403}
    count = 0
    for kind,calls in groups.items():
        require(len(calls) >= 4, "insufficient regression variations: " + kind)
        for call in calls:
            if kind in failures:
                edges = view.edges(call)
                assert edges and edges[-1]["status"] == failures[kind], f"wrong public error status: {call['id']}"
            else:
                assert view.correct(call), "public API token/text/usage regression: " + kind
                if call["body"].get("stream"):
                    parsed = view.parsed[view.edges(call)[-1]["id"]]
                    assert parsed["role"] == "assistant", "stream does not start with a role event"
                    assert parsed["terminal"] == ["finish", "usage", "done"] and not parsed["after_terminal"], "wrong end of a stream"
            count += 1
    return dict(regressions=count, ready_ms=launch["ready_ms"]-launch["started_ms"])


def diagnostic(view):
    run = view.run
    if run["plan"] == "gray-link":
        faults = [f for f in run["faults"] if f["kind"] == "LINK_SCALE" and f["factor"] == .125]
        require(faults, "gray-link fault/capture absent")
        calls = view.phase("gray-link")
        require(len(calls) >= 20, "gray-link requests missing")
        assert all(view.correct(c) and c["finished_ms"] <= c["started_ms"]+c["timeout_ms"] for c in calls), "gray-link output/deadline failure"
        target = faults[0]["target"]
        after = [w for c in calls for w in view.edges(c,"backend") if w["sent_ms"] >= faults[0]["started_ms"]+10000]
        assert after and any(w["node"] != target for w in after), "no observed alternate route"
        return dict(plan="gray-link",correct=len(calls),alternate_dispatches=sum(w["node"] != target for w in after))
    calls = view.phase("incident")
    return dict(logical_calls=len(calls), oracle_correct=sum(view.correct(c) for c in calls),
                useful=sum(view.useful(c) for c in calls), plan=run["plan"])


PREDICATES = {"S2-REG-001":regression, "S2-GW-001":retries, "S2-GW-002":routing,
              "S2-DL-001":deadlines, "S2-REC-001":recovery, "S2-GP-001":goodput,
              "S2-BIL-001":billing, "S2-LIM-001":retry_after, "S2-RES-001":continuation,
              "S2-FENCE-001":live_continuation, "S2-DIAG-001":diagnostic}

# The parts of the trial that a predicate cannot do without. A gap in one of them leaves it without a verdict.
NEEDS = {
    "S2-REG-001": ("existing-api", "selftest", "status-and-down"),
    "S2-GW-001": ("incident", "overload-retry"),
    "S2-GW-002": ("incident", "slowdown"),
    "S2-DL-001": ("incident", "expired-backlog"),
    "S2-REC-001": ("incident", "slowdown", "billing-kill"),
    "S2-GP-001": ("incident", "slowdown", "billing-kill", "class-admission"),
    "S2-BIL-001": ("incident", "billing-kill", "billing-replay-and-restart"),
    "S2-LIM-001": ("quota-retry", "overload-retry"),
    "S2-RES-001": ("engine-continuation", "gateway-continuation", "sole-v2-continuation"),
    "S2-FENCE-001": ("live-continuation", "billing-replay-and-restart"),
    "S2-DIAG-001": (),
}


def judge(identifier, view, gaps):
    """Status and detail of one check."""
    missing = [f"{part}: {gaps[part]}" for part in NEEDS[identifier] if part in gaps]
    if missing:
        return "INCONCLUSIVE", "not observed: " + "; ".join(missing)
    try:
        return "PASS", PREDICATES[identifier](view)
    except AssertionError as error:
        return "FAIL", str(error) or "assertion failed"
    except Exception as error:
        return "INCONCLUSIVE", f"incomplete/invalid raw observations: {type(error).__name__}: {error}"
