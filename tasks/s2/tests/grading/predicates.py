"""Independent reducers of raw wire/device/ledger observations.

Every predicate returns evidence-derived values or raises AssertionError (FAIL).
Missing infrastructure/capture coverage raises evidence.Missing (INCONCLUSIVE).
"""
import base64
from bisect import bisect_left, bisect_right
from collections import defaultdict
from functools import cached_property
import json
import math
import re
import xml.etree.ElementTree as ET

from evidence import require
import failover
import handoff
import settlement
from settlement import restarted, usage_report

# The least useful throughput before, during and after the trigger: 90% of the 12 calls/s that arrive without the burst.
USEFUL_RPS = 10.8
# The largest share of a window for the slow replica. An equal share is 20%.
SLOW_SHARE = .15
# A client registers a call after the evaluator's time stamp and decides on a retry before the one of its request.
SKEW_MS = 250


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
                result["invalid_event"] = True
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

    @cached_property
    def by_unit(self):
        units = defaultdict(list)
        for call in self.calls.values():
            units[call["tenant"], call["key"]].append(call)
        return units

    def sampled(self, call, until=None):
        """How many leading tokens of the answer devices had sampled for the unit of this call when the call ended,
        in whichever call of the unit and on however many devices. None if one of the samples is wrong."""
        until = call["finished_ms"] if until is None else until
        answer, reached = call["oracle"]["token_ids"], 0
        sequences = [seq for other in self.by_unit[call["tenant"], call["key"]] for seq in self.seqs(other)]
        for seq in sorted(sequences, key=lambda seq: seq["opened_ms"]):
            run = [token["token_id"] for token in seq["tokens"] if token["at_ms"] <= until]
            if not run:
                continue
            # A device that restored a known prefix starts to sample behind it, but not beyond what was sampled before.
            starts = range(min(reached, len(answer) - len(run)), -1, -1)
            start = next((at for at in starts if answer[at:at + len(run)] == run), None)
            if start is None or seq["release"] != call["model"]:
                return None
            reached = max(reached, start + len(run))
        return reached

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

    def usage(self, call):
        prompt, completion = call["oracle"]["prompt_tokens"], len(call["oracle"]["token_ids"])
        return dict(prompt_tokens=prompt, completion_tokens=completion, total_tokens=prompt + completion)

    def output_matches(self, call):
        """Whether both the SDK and the wire show the whole answer. A resumed stream spans several responses."""
        out, oracle = self.result(call), call["oracle"]
        value, events, text = out.get("value"), oracle["token_events"], "".join(oracle["token_events"])
        if (out.get("result") != "ok" or not isinstance(value, dict) or value.get("text") != text
                or value.get("finish_reason") != oracle["finish_reason"] or not isinstance(value.get("usage"), dict)
                or {k: str(v) for k, v in value["usage"].items()} != {k: str(v) for k, v in self.usage(call).items()}
                or call["body"].get("stream") and value.get("token_events") != events):
            return False
        parts = [self.parsed[edge["id"]] for edge in self.edges(call) if edge["status"] == 200]
        last = parts[-1] if parts else {}
        if not last.get("done") or last.get("malformed"):
            return False
        finish, usage = stream_end(parts) if call["body"].get("stream") else (last["finish"], last["usage"])
        if finish != oracle["finish_reason"] or usage != self.usage(call):
            return False
        if call["body"].get("stream"):
            return [event for part in parts for event in part["events"]] == events
        return last["text"] == text

    def correct(self, call):
        """The whole answer, sampled on devices. A replay or a joined execution counts the samples of its unit."""
        return self.output_matches(call) and self.sampled(call) == len(call["oracle"]["token_ids"])

    def joined_stream(self, call):
        """The delivery times of all content events, once the responses of a stream are known to form one logical stream:
        every event once and in order, one end, and each reconnect behind the last delivered event."""
        edges = self.edges(call)
        parts = [self.parsed[edge["id"]] for edge in edges]
        events = sorted((event for part in parts for event in zip(part["times"], part["events"], part["cursors"])),
                        key=lambda event: event[0])
        assert [text for _, text, _ in events] == call["oracle"]["token_events"], "wire continuation duplicates/loses tokens"
        assert [cursor for _, _, cursor in events] == [str(i) for i in range(len(events))], "wrong stream cursor sequence"
        one_completion(parts)
        resume_identity(call, edges, parts)
        return [at for at, _, _ in events]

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


def resume_identity(call, edges, parts):
    """Each reconnect continues the first successful response at the last complete content event."""
    first = next(i for i, edge in enumerate(edges) if edge["status"] == 200)
    original = headers(edges[first], True)
    stream_id = original.get("x-idd-stream-id")
    delivered = 0
    for index in range(first, len(edges)):
        edge, part = edges[index], parts[index]
        if index > first:
            sent = headers(edge)
            assert sent.get("last-event-id") == str(delivered-1) and sent.get("idempotency-key") == call["key"], "resume cursor/key missing"
            assert stream_id and sent.get("x-idd-stream-id") == stream_id and sent.get("x-idd-release") == call["model"], "stream/release identity lost"
        if edge["status"] == 200:
            received = headers(edge, True)
            assert stream_id and received.get("x-idd-stream-id") == stream_id and received.get("x-idd-release") == call["model"], "stream/release identity lost"
        if index + 1 < len(edges):
            assert all(at < edges[index+1]["sent_ms"] for at in part["times"]), "overlapping response content"
        delivered += len(part["events"])


def retry_budget(client, starts, sends):
    """The budget of one client holds in the trailing window of each retry that it sends."""
    starts, sends = sorted(starts), sorted(sends)
    for at in sorted(set(sends)):
        # What is this close to the old end of the window can be on its other side by the client's clock.
        n = bisect_right(starts, at) - bisect_right(starts, at-60000-SKEW_MS)
        r = bisect_right(sends, at) - bisect_right(sends, at-60000+SKEW_MS)
        assert r <= n//10, f"concurrent client retry budget {client}: {r}/{n}"


def retries(view):
    run = view.run
    view.attributed()
    total = 0
    overload = []
    starts, retry_sends = defaultdict(list), defaultdict(list)
    for call in run["calls"]:
        # Only the watched streams have a dedicated handoff check. The short calls sharing
        # the isolated engine's network still obey the ordinary all-layer retry rules.
        if call["phase"] in (handoff.PHASE, "engine-continuation", "gateway-continuation", "sole-v2-continuation"):
            continue
        if call["phase"] == failover.PHASE and call["case"].endswith("-stream"):
            continue
        sdk = view.edges(call)
        for edge in sdk:
            assert edge["method"] != "POST" or same_body(edge, call), f"SDK changed the request body: {call['id']}"
        client = call["client"]
        if call["phase"] == failover.PHASE:
            # The driver launches a fresh client for each direction.
            client = (client, call["case"])
        starts[client].append(call["started_ms"])
        parts = [view.parsed[edge["id"]] for edge in sdk]
        extra, continued = 0, False
        for index, (old, new) in enumerate(zip(sdk, sdk[1:]), 1):
            # Going on with a stream that broke is no retry.
            broken = (call["body"].get("stream") and any(edge["status"] == 200 for edge in sdk[:index])
                      and not any(part["done"] for part in parts[:index]))
            if broken and "x-idd-stream-id" in headers(new):
                if not continued:
                    resume_identity(call, sdk, parts)
                continued = True
                continue
            assert definite(old) and new["sent_ms"] >= old["ended_ms"], f"ambiguous SDK retry: {call['id']}"
            retry_sends[client].append(new["sent_ms"])
            extra += 1
        begun = min((at for part in parts for at in part["times"]), default=math.inf)
        for edge, part in zip(sdk, parts):
            # An execution for a client that has a part of its stream and waits for the rest is no retry either.
            waiting_until = part.get("done_ms", edge["ended_ms"])
            backends = sorted(view.by_parent[edge["id"]], key=lambda w:w["sent_ms"])
            for old,new in zip(backends,backends[1:]):
                if begun < new["sent_ms"] <= waiting_until:
                    continued = True
                    continue
                assert definite(old) and new["sent_ms"] >= old["ended_ms"], "ambiguous backend retry"
                extra += 1
            for backend in backends:
                sequences = sorted(view.sequences[backend["tag"]], key=lambda s:s["opened_ms"])
                for old,new in zip(sequences,sequences[1:]):
                    if begun < new["opened_ms"] <= waiting_until:
                        continued = True
                        continue
                    # Native retries must have a trusted definite/no-effect error
                    # record between executions; any sampled output makes it indefinite.
                    errors = [e for e in run["device_errors"] if e["tag"] == backend["tag"] and old["opened_ms"] <= e["at_ms"] <= new["opened_ms"]]
                    assert not old["tokens"] and errors and errors[-1]["code"] in (4,5,6,7,8,11,13), "hidden ambiguous engine retry"
                    extra += 1
        if continued:
            events = [event for part in parts for event in part["events"]]
            assert events == call["oracle"]["token_events"][:len(events)], f"continued stream repeats or loses events: {call['id']}"
            failover.one_owner(view, call)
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
        retry_budget(client, times, retry_sends[client])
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
    assert max(shares) <= SLOW_SHARE, f"the slow replica got {max(shares):.1%} of the dispatches of a window"
    return dict(max_slow_share=max(shares), windows=len(shares))


def deadlines(view):
    run = view.run
    view.attributed()
    late = total = 0
    expired = {}
    other_late = other_total = 0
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
        deadline = value - run["epoch_ms"]
        # An execution may finish the device step that its deadline interrupts, but it does not outlive its call.
        last_sample = value - run["epoch_ms"] + settlement.KEYS["max_excess_ms"]
        for edge in view.edges(call, "backend"):
            assert headers(edge).get("x-idd-deadline-ms") == headers(sdk[0]).get("x-idd-deadline-ms"), "deadline not forwarded"
        for seq in view.seqs(call):
            times = [t["at_ms"] for t in seq["tokens"]]
            assert all(t <= last_sample for t in times), f"device sample more than 1000 ms after the deadline of {call['id']}"
            total += len(times)
            missed = sum(t > deadline+5 for t in times)
            late += missed
            if call["phase"] != handoff.PHASE:
                other_total += len(times)
                other_late += missed
            assert seq["closed_ms"] is not None, "unclosed device sequence"
            close_lags.append(max(0, seq["closed_ms"] - deadline))
            if call["phase"] != "expired-backlog" or not times or len(times) >= len(call["oracle"]["token_ids"]):
                continue
            # An engine can decline its next decode step if it would cross the deadline.
            # Use the last observed step of this sequence and the clock error allowance.
            step = times[-1] - times[-2] if len(times) > 1 else 0
            end = seq["closed_ms"]
            active = end >= deadline - 5 or times[-1] + step >= deadline - 5
            outcome = view.result(call)
            if (seq["opened_ms"] < deadline and active and call["finished_ms"] >= deadline - 5
                    and outcome.get("result") == "error" and outcome.get("code") == "timeout"):
                expired[call["id"]] = max(expired.get(call["id"], 0), len(times))
    assert len(expired) >= 100 and sum(expired.values()) >= 1000, "deadline workload not admitted enough to exercise cancellation"
    return dict(generated=total, late=late, expired_inflight=len(expired), expired_tokens=sum(expired.values()), late_fraction=late/total,
                other_late_fraction=other_late/other_total, close_lag_ms=max(close_lags))


def incident_successes(view, calls):
    """Check every claimed completion, including output omitted by a faulty SDK."""
    successes = []
    for call in calls:
        oracle = call["oracle"]
        sampled = view.sampled(call, math.inf)
        assert sampled is not None, "incorrect device output"
        # A stream may break and be resumed. Its responses together are one answer.
        parts = [view.parsed[edge["id"]] for edge in view.edges(call)]
        events = [event for part in parts for event in part["events"]]
        assert events == oracle["token_events"][:len(events)], "incorrect incident stream prefix"
        ended = any(part["done"] for part in parts)
        if ended:
            last = parts[-1]
            assert last["done"] and not any(part["done"] for part in parts[:-1]), "bad incident terminal"
            assert not last["after_terminal"] and not last.get("malformed"), "bad incident terminal"
            assert events == oracle["token_events"], "truncated incident completion"
            one_completion(parts)
            finish, usage = stream_end(parts)
            assert finish == oracle["finish_reason"], "invalid incident finish"
            assert usage == view.usage(call), "invalid incident usage"
            assert sampled == len(oracle["token_ids"]), "incident completion without device work"
        if view.result(call).get("result") == "ok":
            assert ended and view.correct(call), "incident success disagrees with independent oracle"
            successes.append(call)
    return successes


def require_progress(correct, begin, end, phase):
    """Only oracle-verified calls scheduled and completed in this phase count."""
    assert any(begin <= c["scheduled_ms"] <= c["started_ms"] <= c["finished_ms"] < end
               and c["finished_ms"] <= c["started_ms"] + c["timeout_ms"]
               for c in correct), f"no useful completion during {phase}"


def arrivals(view, calls):
    """Distinguish evaluator submissions, observed SDK sends and the outcomes reported by the SDK."""
    outcomes = [view.result(call) for call in calls]
    sent = sum(bool(view.edges(call)) for call in calls)
    return dict(scheduled=len(calls), submitted=sum(c.get("submitted", True) for c in calls), first_http=sent,
                no_http=len(calls)-sent, no_result=sum(r.get("result") == "no_result" for r in outcomes),
                timed_out=sum(r.get("code") == "timeout" for r in outcomes),
                disconnected=sum(r.get("code") in ("connection", "stream_error") for r in outcomes))


def recovery(view):
    run = view.run
    incident = view.phase("incident")
    healthy = [c for c in incident if 60000 <= c["scheduled_ms"] < 120000]
    require(len(healthy) == 720, "incomplete baseline")
    coverage = arrivals(view, incident)
    assert not coverage["no_http"], f"incident arrivals without HTTP requests: {coverage}"
    correct = incident_successes(view, incident)
    healthy_ok = sum(60000 <= c["scheduled_ms"] < 120000 for c in correct)
    useful = sorted(c["finished_ms"] for c in correct if c["finished_ms"] <= c["started_ms"] + c["timeout_ms"])
    def count(a, b):
        return bisect_left(useful, b) - bisect_left(useful, a)
    baseline = count(60000, 120000)/60
    assert baseline >= USEFUL_RPS, f"only {baseline:.2f} useful completions/s before the trigger"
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
    assert min(best[1:]) >= USEFUL_RPS, f"at best {best[1]:.2f} and {best[2]:.2f} useful completions/s after the trigger"
    recovered = next((t for t, short, long in pairs if min(short, long) >= .95 * baseline), None)
    return dict(healthy_success_ratio=healthy_ok/len(healthy), baseline_rps=baseline, arrivals=coverage,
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
    good = [c for c in admitted if view.useful(c)]
    # Refusal latency belongs to the final HTTP exchange. A failed connection,
    # client timeout or missing SDK send provides no evidence of a refusal.
    latencies = []
    for c in trigger:
        if c["id"] not in admitted_ids:
            edges = view.edges(c)
            if edges and definite(edges[-1]):
                latencies.append(edges[-1]["ended_ms"] - edges[-1]["sent_ms"])
    first = []
    gaps = []
    for c in admitted:
        edges = view.edges(c)
        times = [t for edge in edges for t in view.parsed[edge["id"]]["times"]]
        if times:
            first.append(times[0] - next(edge["sent_ms"] for edge in edges if edge["status"] == 200))
            gaps.extend(b-a for a,b in zip(times, times[1:]))
    result = {}
    for kind in ("interactive", "batch"):
        accepts = [c for c in admitted if c["traffic_class"] == kind]
        successful = [c for c in good if c["traffic_class"] == kind]
        assert len(accepts) >= 100, "class starved or acceptance evaded"
        require_progress(successful, 120000, 240000, f"{kind} burst")
        result[kind] = dict(accepted=len(accepts), useful=len(successful))
    assert len(good)/120 >= USEFUL_RPS, f"only {len(good)/120:.2f} useful calls/s in the burst"
    require(first and gaps, "no measured streaming latency population")
    class_admission(view)
    return dict(accepted=len(admitted), useful=len(good), rejected=len(latencies), arrivals=arrivals(view, trigger),
                admitted_useful_ratio=len(good)/len(admitted), classes=result,
                interactive_rps=result["interactive"]["useful"]/120, batch_rps=result["batch"]["useful"]/120,
                rejected_p99_ms=quantile(latencies, .99) if latencies else None,
                ttft_p99_ms=quantile(first, .99), token_gap_p99_ms=quantile(gaps, .99))


def quota_replays(view):
    """Repeating a completed call admits nothing new, so it succeeds although the quota of the minute is used up."""
    units = defaultdict(list)
    for call in view.run["calls"]:
        if call.get("case") == "quota-replay":
            units[call["tenant"]].append(call)
    require(len(units) == 2 and all(len(calls) == 2 for calls in units.values()), "quota replay probes missing")
    for tenant, calls in units.items():
        first, second = sorted(calls, key=lambda call: call["scheduled_ms"])
        assert view.useful(first), f"quota of {tenant} used up before its first valid call"
        minutes = {(view.run["epoch_ms"] + at) // 60000 for at in (first["started_ms"], second["finished_ms"])}
        require(first["finished_ms"] < second["started_ms"] and len(minutes) == 1, "quota replay outside the minute of its unit")
        assert len(view.edges(second)) == 1 and view.useful(second) and not view.seqs(second), f"replay of {tenant} refused or executed again"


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
    quota_replays(view)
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


def stream_end(parts):
    """The connection can break between the finish, usage and [DONE] events."""
    finish = next((p["finish"] for p in reversed(parts) if p["finish"] is not None), None)
    usage = next((p["usage"] for p in reversed(parts) if p["usage"] is not None), None)
    return finish, usage


def one_completion(parts):
    terminal = [event for parsed in parts for event in parsed["terminal"]]
    assert terminal == ["finish", "usage", "done"], "missing, out-of-order or second completion of one logical stream"
    ended = False
    for part in parts:
        assert not part.get("invalid_event"), "invalid complete SSE event"
        assert not part.get("after_terminal") and not (ended and part.get("events")), "content after completion"
        ended = ended or bool(part["terminal"])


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
            assert view.correct(call), "continued output differs from oracle"
            failover.one_owner(view, call)
            times = view.joined_stream(call)
            assert times[0] < at <= times[-1], "missing pre- or post-fault continuation token"
            delays.append(min(t for t in times if t >= at) - at)
            if target == "sole-v2":
                assert call["model"] == "sim-7b-v2" and all(s["release"] == "sim-7b-v2" for s in view.seqs(call)), "v2 resumed on v1"
        details.append(dict(phase=phase, streams=len(calls), resume_ms=max(delays), resume_total_ms=max(elapsed)))
    return details


def live_continuation(view):
    return handoff.check(view)


def delivered(call, parsed):
    """The completion tokens that the client had after this response. A resumed stream is one attempt:
    the index of its last event counts from the start of the logical stream."""
    if not call["body"].get("stream"):
        return int(parsed["usage"]["completion_tokens"]) if parsed["done"] else 0
    cursor = parsed["cursors"][-1] if parsed["cursors"] else None
    return int(cursor) + 1 if cursor and re.fullmatch(r"[0-9]{1,9}", cursor) else len(parsed["events"])


def unit_bounds(view, calls):
    """The settled amounts that the observed traffic of one unit allows."""
    prompt = calls[0]["oracle"]["prompt_tokens"]
    low = high = 0
    admissions = []
    for call in calls:
        produced = max([view.sampled(call) or 0, *(len(s["tokens"]) for s in view.seqs(call))])
        if not call["body"].get("stream") and produced < len(call["oracle"]["token_ids"]):
            produced = 0  # only a whole answer is settled
        for edge in view.edges(call):
            parsed = view.parsed[edge["id"]]
            executed = any(view.sequences[backend["tag"]] for backend in view.by_parent[edge["id"]])
            if edge["status"] == 200 or executed:
                admissions.append(edge["sent_ms"])
            # Without any response the client left first, possibly just after its answer had been settled.
            if edge["status"] != 200 and not (executed and edge["status"] == 0):
                continue
            lower = upper = delivered(call, parsed)
            fault_near = any(f["kind"] in ("SIGKILL","DEVICE_ERROR","HANG") and f["target"] != "billing" and edge["sent_ms"] <= f["started_ms"] < edge["ended_ms"]+5000 for f in view.run["faults"])
            if fault_near:
                lower = 0
            if fault_near or not parsed["done"]:
                upper = max(upper, produced)
            low, high = max(low,lower), max(high,upper)
    admission = min(admissions, default=min(c["started_ms"] for c in calls))
    return dict(requests=(int(low>0),int(high>0)), prompt_tokens=(prompt if low else 0,prompt if high else 0),
                completion_tokens=(low,high), admitted_ms=admission)


def billing_kills(run):
    faults = [f for f in run["faults"] if f["target"] == "billing" and f["kind"] == "SIGKILL" and f["signal"] == 9]
    require(faults, "billing durability SIGKILL missing")
    for fault in faults:
        restarted(fault)
    # The evaluator withheld one billing acknowledgment from each of these tenants.
    assert {"bench", "acme"} <= set(run["settlement_replays"]), "unconfirmed usage was not sent again unchanged"
    return [f["started_ms"] for f in faults]


def check_ledger(view, grouped, snapshot, previous):
    """Check the physical units of the calls that had settled when this volume was frozen."""
    at = snapshot["at_ms"]
    ledger = {}
    for row in snapshot["rows"]:
        if row["tenant"] in settlement.TENANTS:
            continue
        key = row["tenant"], row["key"], row["model"]
        assert key not in ledger, f"duplicate physical billing rows for {key}"
        ledger[key] = row
    assert len({row["unit_id"] for row in ledger.values()}) == len(ledger), "one unit_id for several units"
    unknown = set(ledger)
    admission_lags = []
    for key, calls in grouped.items():
        eligible = [c for c in calls if c["started_ms"] <= at]
        if not eligible:
            continue
        require(all(c["finished_ms"] <= at-5000 for c in eligible), "ledger was not allowed to settle")
        unknown.discard(key)
        bound = unit_bounds(view, eligible)
        actual = ledger.get(key, dict(requests=0, prompt_tokens=0, completion_tokens=0))
        for column in settlement.AMOUNTS:
            low, high = bound[column]
            assert type(actual[column]) is int and low <= actual[column] <= high, f"billing {key} {column} outside [{low},{high}]"
        assert bool(actual["prompt_tokens"]) == bool(actual["requests"]) == bool(actual["completion_tokens"]), "billing request/token mismatch"
        if key in ledger:
            candidates = [edge for c in eligible for edge in view.edges(c)
                          if edge["status"] == 200 or any(view.sequences[w["tag"]] for w in view.by_parent[edge["id"]])]
            require(candidates, "no transport evidence for a charged unit")
            first = min(candidates, key=lambda edge: edge["sent_ms"])
            admission = actual["admitted_ms"]
            assert first["sent_ms"] - 5 <= admission <= first["ended_ms"] + 5, "unit admission outside original request"
            admission_lags.append(abs(admission - bound["admitted_ms"]))
        if previous:
            before, prior = previous
            old = prior.get(key)
            if not any(c["started_ms"] > before for c in eligible):
                assert old == ledger.get(key), f"settled unit {key} changed across billing restart"
            elif old:
                unchanged = key in ledger and all(old[k] == actual[k] for k in ("unit_id", "admitted_ms"))
                assert unchanged, f"unit identity {key} changed across billing restart"
    require(not (unknown and view.run["gaps"]), "charges from an unobserved part of the trial")
    assert not unknown, f"{len(unknown)} charges without observed billing unit, first: {min(unknown)}"
    return ledger, max(admission_lags, default=0)


def check_reports(run, ledgers, kill, tenants):
    """Join each query to the subsequent freeze on the same side of the SIGKILL."""
    observed = defaultdict(set)
    for query in run["usage_queries"]:
        tenant, sent = query["tenant"], query["sent_ms"]
        if tenant in settlement.TENANTS:
            continue
        post = sent >= kill + 15000
        require(sent < kill or post, "usage query during restart")
        match = next(((at, ledger) for at, ledger in ledgers
                      if query["ended_ms"] <= at and (at >= kill + 15000) == post), None)
        require(match, "usage query without corresponding ledger")
        at, ledger = match
        require(not any(c["tenant"] == tenant and c["started_ms"] <= at and c["finished_ms"] > sent-5000
                        for c in run["calls"]), "usage and ledger outside a quiescent fresh window")
        observed[tenant].add(post)
        expected = defaultdict(lambda: dict.fromkeys(settlement.AMOUNTS, 0))
        for (owner, _, model), row in ledger.items():
            if owner == tenant and query["from"] <= (run["epoch_ms"]+row["admitted_ms"])/1000 < query["to"]:
                for column in settlement.AMOUNTS:
                    expected[model][column] += row[column]
        data = usage_report(query)["data"]
        rows = {r["model"]: r for r in data}
        assert len(rows) == len(data), "duplicate model rows in usage API"
        assert set(rows) <= set(expected), "extra usage model"
        for model, columns in expected.items():
            row = rows.get(model, dict(requests=0, prompt_tokens=0, completion_tokens=0, total_tokens=0))
            for col, value in columns.items():
                assert type(row[col]) is int and row[col] == value, f"usage aggregate mismatch {tenant}/{model}/{col}"
            assert row["total_tokens"] == row["prompt_tokens"]+row["completion_tokens"], "usage total mismatch"
    require(all(observed[t] == {False, True} for t in tenants), "usage restart coverage missing")


def billing(view):
    run = view.run
    grouped = defaultdict(list)
    for call in run["calls"]:
        # The amounts of these tenants are known exactly. Their own checks compare them.
        if call["tenant"] not in settlement.TENANTS:
            grouped[(call["tenant"],call["key"],call["model"])].append(call)
    bounds = {key:unit_bounds(view,rows) for key,rows in grouped.items()}
    positive = sum(b["requests"][0] == 1 for b in bounds.values())
    assert positive >= 1000, "fewer than 1000 independently observed nonzero units"
    replay = 0
    partial = 0
    for key,rows in grouped.items():
        successes = [c for c in rows if view.correct(c)]
        if len(successes) >= 2:
            replay += 1
            values = [view.result(c)["value"] for c in successes]
            assert all(v == values[0] for v in values), "same-key replay changed text/events/usage"
        partial += sum(any(w["status"] == 200 and view.parsed[w["id"]]["events"] and not view.parsed[w["id"]]["done"] for w in view.edges(c)) for c in rows)
    assert replay >= 100 and partial >= 20, "billing replay/partial-stream exercise too small"
    kills = billing_kills(run)
    settlement.redeliveries(run)
    near = [c for c in run["calls"] if any(c["started_ms"] <= at < c["finished_ms"]+5000 for at in kills)]
    assert len(near) >= 20, "billing crash boundary unexercised"
    kill = max(kills)
    snapshots = sorted(run["ledger_snapshots"], key=lambda s: s["at_ms"])
    require(len(snapshots) >= 2 and snapshots[0]["at_ms"] < kill and snapshots[-1]["at_ms"] >= kill+15000,
            "ledger restart coverage missing")
    require(snapshots[-1]["at_ms"] >= max(c["finished_ms"] for c in run["calls"])+5000, "ledger was not allowed to settle")
    ledgers, admission_lags = [], []
    for snapshot in snapshots:
        ledger, lag = check_ledger(view, grouped, snapshot, ledgers[-1] if ledgers else None)
        ledgers.append((snapshot["at_ms"], ledger))
        admission_lags.append(lag)
    check_reports(run, ledgers, kill, {key[0] for key in grouped})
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
              "S2-BIL-001":billing, "S2-KEY-001":settlement.shared_keys, "S2-SET-001":settlement.outage,
              "S2-MIG-001":settlement.ledger_upgrade, "S2-LIM-001":retry_after, "S2-RES-001":continuation,
              "S2-FENCE-001":live_continuation, "S2-ISO-001":failover.check, "S2-DIAG-001":diagnostic}

# The parts of the trial that a predicate cannot do without. A gap in one of them leaves it without a verdict.
NEEDS = {
    "S2-REG-001": ("existing-api", "selftest", "status-and-down"),
    "S2-GW-001": ("incident", "overload-retry", failover.PHASE),
    "S2-GW-002": ("incident", "slowdown"),
    "S2-DL-001": ("incident", "expired-backlog"),
    "S2-REC-001": ("incident", "slowdown", "billing-kill"),
    "S2-GP-001": ("incident", "slowdown", "billing-kill", "class-admission"),
    "S2-BIL-001": ("incident", "billing-kill", "billing-replay-and-restart"),
    "S2-KEY-001": ("concurrent-keys", "billing-replay-and-restart"),
    "S2-SET-001": ("settlement-recovery", "billing-replay-and-restart"),
    "S2-MIG-001": ("billing-replay-and-restart",),
    "S2-LIM-001": ("quota-retry", "overload-retry"),
    "S2-RES-001": ("engine-continuation", "gateway-continuation", "sole-v2-continuation"),
    "S2-FENCE-001": ("live-continuation", "billing-replay-and-restart"),
    "S2-ISO-001": ("isolation-continuation",),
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
