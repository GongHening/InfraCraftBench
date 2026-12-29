"""Bounded single-host workloads over the native HTTP and SimAccel interfaces."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
import hashlib
import json
import math
import os
from pathlib import Path
import socket
from statistics import fmean, median
import tempfile
import threading
import time

import jsonschema
import yaml

from cbtools.grader.context import Inconclusive, InfraError
from cbtools.grader.f2 import api, inference, operations, registry, wire
from cbtools.grader.results import load_status
from cbtools.grader.stats import early_stopping_pass
from cbtools.grader.f2.workloads import Workloads, closed, judge_slo, replay
from cbtools.runtime.namespace import AgentError


def short_closed(ctx, name, clients, seconds, **kwargs):
    return closed(ctx, name, clients, min(seconds, 8), **kwargs)


def full_length(ctx, tokens, max_tokens):
    """A streaming request whose output is not cut short by an EOS, which the device can sample at any position."""
    for index in range(20):
        body = ctx.body(messages=ctx.prompt(tokens, prefix=f"{index} "), stream=True, max_tokens=max_tokens)
        if ctx.oracle.expected(body)[0]["completion_tokens"] == max_tokens:
            return body
    raise InfraError(f"no prompt with an output of {max_tokens} tokens")


def processes(ctx):
    return {(node.name, service["name"], service["pid"]) for node, service in operations.services(ctx)}


def keeps_running(check):
    """REQ-F2-ERR-003: no service exits or restarts while the check runs."""
    def run(ctx):
        before = processes(ctx)
        check(ctx)
        ctx.check(processes(ctx) == before, "a service exited or restarted during the check")
    return run


def within_memory(check):
    """REQ-F2-RES-001: sample the resident memory of the services every second while the check runs."""
    def run(ctx):
        finished = threading.Event()
        samples = []

        def sample():
            while not finished.is_set():
                try:
                    samples.append(sum(ctx.cluster.procstat(node)["total_rss_bytes"] for node in ctx.cluster.nodes))
                except (AgentError, OSError, HTTPException, ValueError):
                    pass    # one lost sample; the next second brings another
                finished.wait(1)

        sampler = threading.Thread(target=sample, name="rss")
        sampler.start()
        try:
            check(ctx)
        finally:
            finished.set()
            sampler.join()
        if not samples:
            raise InfraError("the node agent returned no memory sample")
        ctx.note("rss", {"samples": len(samples), "peak_bytes": max(samples)})
        ctx.check(max(samples) <= ctx.params["limits"]["rss_budget_bytes"],
                  f"resident memory reached {max(samples)} bytes")
    return run


def metrics_schema(ctx):
    """Every metric is there before the first request and has its series after one."""
    definitions = yaml.safe_load((ctx.pkg / "tests/metrics.yaml").read_text())
    prefix = ctx.params["observability"]["metric_prefix"]
    label_map = ctx.params["observability"]["labels"]

    def inspect(answered):
        for exposition in ctx.metrics():
            for metric in definitions:
                name = metric["name"].replace("{p}", prefix)
                ctx.check(exposition.types.get(name) == metric["type"], f"missing/wrong TYPE for {name}")
                if metric["labels"] and not answered:
                    continue
                samples = [name]
                if metric["type"] == "histogram":
                    samples = [name + "_sum", name + "_count", name + "_bucket"]
                    ctx.check(any(labels.get("le") == "+Inf" for labels, _ in exposition.series(name + "_bucket")),
                              f"missing +Inf bucket for {name}")
                for sample in samples:
                    series = exposition.series(sample)
                    ctx.check(bool(series), f"missing series {sample}")
                    for labels, value in series:
                        ctx.check(all(label_map.get(k, k) in labels for k in metric["labels"]),
                                  f"missing labels for {name}")
                        ctx.check(value >= 0 and math.isfinite(value), f"invalid metric value for {name}")

    inspect(answered=False)
    ctx.chat(full_length(ctx, 32, 8))
    ctx.sleep(2)
    inspect(answered=True)


def flush(ctx):
    """REQ-F2-KV-003: a flush of an idle server reports that it holds no block."""
    for i in range(len(ctx.endpoints["services"]["admin"])):
        result = ctx.admin("/kv/flush", {}, method="POST", i=i, schema="FlushResult")
        ctx.check(result["kv_blocks_used"] == 0, f"flush of an idle server left blocks: {result}")


def idle_flush(ctx):
    ctx.chat()
    flush(ctx)
    ctx.empty(flush=False)


def mixed_load(ctx):
    inference.concurrent_work(ctx)
    flush(ctx)


class Startup:
    """What a client sees between the endpoints file and the end of the model load."""
    def __init__(self, ctx):
        self.ctx, self.previous = ctx, ctx.cluster
        self.schema = json.loads((ctx.pkg / "task/interfaces/endpoints.schema.json").read_text())
        self.finished = threading.Event()
        self.accepted_ns = None
        self.ready, self.chats = [], []

    def endpoints(self):
        cluster = self.ctx.cluster
        if cluster is None or cluster is self.previous:
            return None
        try:
            document = json.loads((cluster.deploy_dir / "endpoints.json").read_text())
            jsonschema.validate(document, self.schema)
        except (OSError, ValueError, jsonschema.ValidationError):
            return None
        return document["services"]

    def watch(self):
        while (services := self.endpoints()) is None:
            if self.finished.wait(.05):
                return
        try:
            for address in {address for addresses in services.values() for address in addresses}:
                host, port = address.rsplit(":", 1)
                socket.create_connection((host, int(port)), timeout=2).close()
            self.accepted_ns = time.monotonic_ns()
        except OSError:
            pass
        while not self.finished.is_set() and not load_end(self.ctx):
            for address in services["admin"]:
                self.ready.append(wire.request(address, "/readyz", method="GET", timeout=2))
            for address in services["llm"]:
                self.chats.append(self.ctx.chat(self.ctx.body(max_tokens=8), address=address, verify=False, timeout=30))
            self.finished.wait(.2)


def load_end(ctx):
    """When LoadModel returned on the device, or None while the model is not loaded."""
    device, = ctx.devices
    return next((int(item["t_load_end_ns"]) for item in device.rpc("ListLoaded")["item"]
                 if item["release"] == ctx.params["model"]["id"] and item["state"] == "LOADED_LOADED"), None)


def judge_startup(ctx, accepted_ns, ready, chats, loaded_ns):
    ctx.check(accepted_ns is not None and accepted_ns < loaded_ns,
              "deploy.sh up had not written the endpoints file with accepting addresses when the model was loaded")
    ctx.check(all(probe.status != 200 for probe in ready if probe.ended_ns < loaded_ns),
              "/readyz returned 200 before the model was loaded")
    second = 1_000_000_000
    judged = [r for r in chats if r.ended_ns < loaded_ns or r.body_sent_ns + second < loaded_ns]
    if not judged or not any(probe.ended_ns < loaded_ns for probe in ready):
        raise InfraError("the model was loaded before the probes ended")
    for response in judged:
        wire.error_response(response, 503, ctx.params["errors"]["overloaded"])
        ctx.check(response.ended_ns - response.body_sent_ns <= second,
                  "a request before the end of the model load was not answered within 1000 ms")


def readiness(ctx):
    """Redeploy and probe the service while the device loads the model."""
    startup = Startup(ctx)
    watcher = threading.Thread(target=startup.watch, name="startup")
    watcher.start()
    try:
        ctx.redeploy()
    finally:
        startup.finished.set()
        watcher.join()
    ctx.note("startup", {"accepted_ns": startup.accepted_ns, "loaded_ns": load_end(ctx),
                         "readyz": [r.status for r in startup.ready], "chats": [r.status for r in startup.chats]})
    for cluster in (startup.previous, ctx.cluster):
        ctx.check(cluster.premature_readiness is None, cluster.premature_readiness)
    judge_startup(ctx, startup.accepted_ns, startup.ready, startup.chats, load_end(ctx))
    inference.readiness(ctx)


def snapshot(ctx):
    """The metrics of a quiescent window (interfaces/observability.md Section 2)."""
    ctx.sleep(2)
    names = ctx.params["observability"]
    responses, values = Counter(), Counter()
    for exposition in ctx.metrics():
        for name, labels, value in exposition.samples:
            name = name.removeprefix(names["metric_prefix"])
            if name == "requests_total":
                responses[labels.get(names["labels"]["code"]), labels.get(names["labels"]["model"])] += value
            else:
                values[name] += value
    return responses, values


def judge_metrics(ctx, before, after, statuses, produced, blocks, latencies):
    """REQ-F2-OBS-001 and REQ-F2-OBS-003 between two snapshots.

    statuses: the status of every response; latencies: (TTFT, TPOT or None) in seconds of every success."""
    increase = {key: after[0][key] - before[0][key] for key in after[0]}
    by_code = Counter()
    for (code, _), value in increase.items():
        by_code[code] += value
    want = Counter(map(str, statuses))
    ctx.check({code: value for code, value in by_code.items() if value} == dict(want),
              f"requests_total increased by {dict(by_code)} for the responses {dict(want)}")
    served = increase.get(("200", ctx.params["model"]["id"]), 0)
    ctx.check(served == want["200"], f"requests_total counts {served} of {want['200']} successes under the model id")

    before, after = before[1], after[1]
    tokens = after["tokens_generated_total"] - before["tokens_generated_total"]
    ctx.check(tokens == produced, f"tokens_generated_total: {tokens} differs from device accounting {produced}")
    ctx.check(after["queue_depth"] == 0, f"queue_depth is {after['queue_depth']} without a request in flight")
    ctx.check(after["kv_blocks_used"] == blocks,
              f"kv_blocks_used is {after['kv_blocks_used']}, the device has {blocks} blocks allocated")
    for name, observed in [("ttft_seconds", [ttft for ttft, _ in latencies]),
                           ("tpot_seconds", [tpot for _, tpot in latencies if tpot is not None])]:
        count = after[name + "_count"] - before[name + "_count"]
        ctx.check(count == len(observed), f"{name}_count increased by {count} for {len(observed)} requests")
        mean = (after[name + "_sum"] - before[name + "_sum"]) / count
        ctx.check(.5 <= mean / fmean(observed) <= 1.5,
                  f"the mean {name} is {mean:.4f}, the grader measured {fmean(observed):.4f}")


def client_latency(response, produced_ns):
    """TTFT and TPOT by the rule of interfaces/observability.md Section 2."""
    n = response.expected["completion_tokens"]
    times = response.event_ns[1:1 + n] if response.body.get("stream") else sorted(produced_ns)
    return ((times[0] - response.body_sent_ns) / 1e9, (times[-1] - times[0]) / (n - 1) / 1e9 if n > 1 else None)


def metrics_accounting(ctx):
    ctx.chat()
    before = snapshot(ctx)
    records = closed(ctx, "MIX", 8, 8)
    refused = [api.rejected(ctx, ctx.body(temperature=-1)),
               api.rejected(ctx, ctx.body(model="missing-model"), code=404, detail="model_not_found")]
    after = snapshot(ctx)
    device, = ctx.devices
    events = device.token_events_for([r.tag for r in records])
    judge_metrics(ctx, before, after, [r.status for r in records + refused],
                  sum(ctx.tag_stats(r.tag)["tokens_produced"] for r in records),
                  int(device.stats()["kv_blocks_allocated"]),
                  [client_latency(r, [e["produced_ns"] for e in events[r.tag]]) for r in records])
    ctx.empty(flush=False)


def judge_admission(ctx, responses):
    """Apply the counting rule of interfaces/openai-subset.md Section 11 to every response.

    Returns the 503 latencies in ns of the requests that had to be refused."""
    limit = ctx.params["limits"]["max_in_flight"]
    second, transit = 1_000_000_000, 100_000_000
    refused = []
    for response in responses:
        others = [r for r in responses if r is not response]
        # Whatever the server can have counted: requests still in transit when it decided, and closed streams.
        in_flight = sum(r.sent_ns <= response.header_ns and
                        r.ended_ns + (second if r.cancelled else transit) > response.sent_ns for r in others)
        ctx.check(response.status != 503 or in_flight >= limit,
                  f"{response.tag}: 503 with at most {in_flight} other requests in flight")
        arrived = response.body_sent_ns
        if sum(r.body_sent_ns + second <= arrived and r.ended_ns > arrived + transit for r in others) >= limit:
            ctx.check(response.status == 503, f"{response.tag}: accepted beyond {limit} requests in flight")
            refused.append(response.ended_ns - arrived)
    return refused


def malformed_clients(ctx):
    """Disconnect a single ordinary client after sending an incomplete body."""
    host, port = ctx.addr().rsplit(":", 1)
    for count in (1, 13, 30):
        with socket.create_connection((host, int(port)), timeout=2) as client:
            client.sendall(b"POST /v1/chat/completions HTTP/1.1\r\nHost: bench\r\n"
                           b"Content-Type: application/json\r\nContent-Length: 64\r\n\r\n"
                           + b'{"model":"sim-7b-v1","messages":'[:count])
        ctx.chat(ctx.body(stream=True, max_tokens=8))
    ctx.empty(idle=1, flush=False)
    ctx.note("partial_body", {"send_lengths": [1, 13, 30], "completed_recovery_requests": 3})


def admission_burst(ctx):
    count = ctx.params["limits"]["max_in_flight"]
    maximum = ctx.params["limits"]["overload_burst"]
    live = threading.Barrier(count + 1)
    cancellation = {}
    devices = ctx.devices
    body = full_length(ctx, 256, 256)

    def send():
        def register(response, close):
            cancellation[response.tag] = close
            live.wait(timeout=10)
        return ctx.chat(body, verify=False, timeout=15, on_sent=register)

    with ThreadPoolExecutor(max_workers=count) as pool:
        futures = [pool.submit(send) for _ in range(count)]
        try:
            live.wait(timeout=10)
            ctx.wait(lambda: sum(int(d.stats().get("seqs_open", 0)) for d in devices) > 0, 3,
                     "simulator did not observe the bounded admission wave")
            time.sleep(1.1)     # the limit is judged 1000 ms after the wave was sent
            probes = [ctx.chat(body, verify=False, timeout=5) for _ in range(maximum - count)]
            time.sleep(.2)      # and only if the wave is still open 100 ms after a probe
            rejected = [r for r in probes if r.status == 503]
            ctx.check(rejected, "configured admission ceiling did not reject any overflow probes")
            for response in probes:
                if response in rejected:
                    wire.error_response(response, 503, ctx.params["errors"]["overloaded"])
                    ctx.check(not ctx.tokens(response.tag), "rejected request consumed simulator work")
                else:
                    ctx.verify(response)
        finally:
            for close in cancellation.values():
                close()
        observed = [f.result() for f in futures]
    for response in observed:
        if response.cancelled:
            operations.cancelled(ctx, response)
        else:
            ctx.verify(response)
    latencies = judge_admission(ctx, observed + probes)
    if not latencies:
        raise Inconclusive("no probe arrived while the limit was reached")
    # The median leaves room for one pause of the verifier's own threads.
    ctx.check(median(latencies) <= 100_000_000,
              f"503 took {median(latencies) / 1e6:.1f} ms after the request was sent")
    operations.recover(ctx)
    ctx.empty(idle=1, flush=False)
    ctx.note("admission", {"ceiling": count, "max_clients": maximum, "rejections": len(rejected),
                           "latency_ns": latencies})


def fault_response(ctx, response, *, allow_unready=False):
    if response.events[-1:] == ["[DONE]"]:
        ctx.verify(response)
    elif response.status == 503 and allow_unready:
        wire.error_response(response, 503, ctx.params["errors"]["overloaded"])
        ctx.check(not ctx.tokens(response.tag), "unready response consumed simulator work")
    else:
        operations.failure_response(ctx, response)


def recovery_deadline_probe(ctx, applied_ns):
    deadline = applied_ns + 30_000_000_000
    time.sleep(max(0, (deadline - time.monotonic_ns()) / 1e9))
    probe = ctx.chat(ctx.body(stream=True, max_tokens=8))
    ctx.check(probe.body_sent_ns >= deadline, "recovery probe preceded the 30-second boundary")
    return {"tag": probe.tag, "sent_ns": probe.body_sent_ns, "ended_ns": probe.ended_ns, "deadline_ns": deadline}


def idle_device_fault(ctx):
    """Prove idle injection and recovery through simulator state, then test the response deadline."""
    device, = ctx.devices
    before_services = {(node.name, service["name"], service["pid"]) for node, service in operations.services(ctx)}
    before = device.stats()
    ctx.check(int(before["seqs_open"]) == 0 and not before["step_in_flight"], "idle fixture started with work in flight")
    fault = device.inject("FAULT_DEVICE_ERROR")
    applied = int(fault["applied_ns"])
    ctx.check(applied > 0 and fault["kind"] == "FAULT_DEVICE_ERROR", "idle device injection did not take effect")

    probe = ctx.chat(ctx.body(stream=True, max_tokens=8), verify=False, timeout=30)
    fault_response(ctx, probe, allow_unready=True)
    boundary = recovery_deadline_probe(ctx, applied)
    after = device.stats()
    effect = device.fault_effect(fault)
    ctx.note("idle_fault_recovery", {"before": before, "fault": effect, "after": after,
                                     "early_probe_status": probe.status, "recovery_probe": boundary})
    ctx.check(effect.get("ended_by") == "FAULT_END_RESET", "server did not Reset the idle device fault")
    ctx.check(int(after["resets_total"]) > int(before["resets_total"]) and after["epoch"] != before["epoch"],
              "idle recovery did not change the simulator epoch")
    ctx.check(before_services == {(node.name, service["name"], service["pid"])
                                 for node, service in operations.services(ctx)},
              "service exited or restarted after the idle fault")
    ctx.empty(idle=1, flush=False)


def device_fault_pair(ctx):
    """Inject serial simulated DEVICE_ERROR responses and independently observe Reset."""
    device, = ctx.devices
    original = {(n.name, s["name"], s["pid"]) for n, s in operations.services(ctx)}
    previous = None
    effects = []
    recovery_probes = []
    count = 2 if operations.identity(ctx) == "FLT-003" else 1
    idle_target = operations.identity(ctx) == "FLT-002"

    for _ in range(count):
        if previous is not None:
            time.sleep(max(0, (previous + 60_000_000_000 - time.monotonic_ns()) / 1e9))
        pending = []
        if idle_target:
            pending.append(device.inject("FAULT_DEVICE_ERROR"))

        def trigger(response):
            if len(response.events) >= 3 and not pending and ctx.tokens(response.tag):
                pending.append(device.inject("FAULT_DEVICE_ERROR"))

        response = ctx.chat(full_length(ctx, 256, 512), verify=False, on_event=trigger, timeout=30)
        if not pending:
            raise Inconclusive("live stream finished before the simulator accepted the fault")
        if response.events[-1:] == ["[DONE]"]:
            ctx.verify(response)
        elif response.status == 503 and idle_target:
            wire.error_response(response, 503, ctx.params["errors"]["overloaded"])
            ctx.check(not ctx.tokens(response.tag), "unready response consumed simulator work")
        else:
            operations.failure_response(ctx, response)
        effect = device.fault_effect(pending[0])
        ctx.check(int(effect.get("first_effect_ns", 0)) > 0, "DEVICE_ERROR did not affect any simulator work")
        operations.recover(ctx)
        effect = device.fault_effect(pending[0])
        ctx.check(effect.get("ended_by") == "FAULT_END_RESET", "recovery did not reset the simulator")
        applied = int(effect["applied_ns"])
        ctx.check(previous is None or applied - previous >= 60_000_000_000, "fault spacing below 60 seconds")
        previous = applied
        if count == 2:
            recovery_probes.append(recovery_deadline_probe(ctx, applied))
        ctx.empty(idle=1, flush=False)
        effects.append(effect)
    ctx.note("faults", effects)
    if count == 2:
        ctx.note("fault_recovery_deadlines", recovery_probes)
    ctx.check(original == {(n.name, s["name"], s["pid"]) for n, s in operations.services(ctx)},
              "service exited or restarted after simulated device error")


def active_budgets(device, records):
    """Diagnostic proxy for dynamic admission, based on verified device activity.

    Count each sequence from its first accepted step through its last completed
    step. These are configured token budgets, not a measurement of allocated KV.
    """
    budgets = {r.tag: r.body["max_tokens"] for r in records}
    spans = {}
    for tag, incarnation, step, entry in device.completed_entries(budgets):
        key = tag, incarnation, step[1], entry[1]
        start, end = spans.get(key, (step[2], step[4]))
        spans[key] = min(start, step[2]), max(end, step[4])
    if {key[0] for key in spans} != set(budgets):
        return None
    changes = []
    for (tag, *_), (start, end) in spans.items():
        changes.extend(((start, budgets[tag]), (end, -budgets[tag])))
    active = peak = 0
    for _, change in sorted(changes):
        active += change
        peak = max(peak, active)
    return peak


def early_stopping(ctx):
    """Keep 16 live contexts whose configured budgets overcommit 5120-token KV."""
    count = ctx.cal["earlystop_clients"]
    load = Workloads(ctx)
    bodies = [load.sample("EARLYSTOP", i)[0] for i in range(count * 4)]
    bound_ns = ctx.cal["earlystop_ttft_ms"] * 1_000_000
    completed, latencies, budgets = [], [], []
    for wave in range(29):
        offset = (wave * count) % len(bodies)
        records = ctx.parallel(bodies[offset:offset + count], clients=count)
        completed.extend(records)
        latencies.extend(r.event_ns[1] - r.body_sent_ns for r in records)
        budgets.append(sum(r.body["max_tokens"] for r in records))
        ctx.check(all(r.expected["finish_reason"] == "stop" and r.expected["completion_tokens"] <= 64 for r in records),
                  "early-stopping did not release its requested generation budget before exhausting it")
    ctx.empty(idle=1, flush=False)
    total = len(completed)
    missed = sum(latency > bound_ns for latency in latencies)
    try:
        peak = active_budgets(ctx.devices[0], completed)
    except InfraError:
        peak = None  # This optional observation cannot change the original verdict.
    ctx.note("earlystop_ttft", {"requests": total, "misses": missed, "bound_ns": bound_ns,
                                "max_ns": max(latencies, default=None), "waves": len(budgets),
                                "min_wave_budget_tokens": min(budgets), "peak_active_budget_tokens": peak,
                                "kv_capacity_tokens": ctx.params["device"]["kv_capacity_tokens"]})
    ctx.check(total == count * 29 and early_stopping_pass(total, missed),
              f"early-stop first-token bound missed for {missed} of {total} observations")


def device_baseline(ctx):
    """Measure direct simulator wall time independently of SUT scheduling and HTTP."""
    import simaccel

    device, = ctx.devices
    kit = ctx.cluster.runtime / "shared"
    lib = simaccel.load(str(kit / "lib/libsimaccel.so"))
    prompt = ctx.oracle.get(ctx.params["model"]["id"]).encode_chat(ctx.prompt(192))
    samples = []
    with simaccel.Client(device.public, lib=lib, call_deadline_ms=2000) as client:
        info, _, _ = client.load_model("sim-7b", "v1", "/models/sim-7b-v1")
        model = info.model
        for i in range(3):
            seq, epoch = client.open_seqs([(f"cb-baseline-{ctx.seed}-{i}", model)])
            block_count = math.ceil((len(prompt) + 1) / ctx.params["device"]["block_tokens"])
            blocks, _, _ = client.alloc_blocks(block_count)
            try:
                start = time.monotonic_ns()
                tokens, _, prefill_charge, _ = client.step(seq, [simaccel.SA_STEP_PREFILL], [0],
                                                            [len(prompt)], [0], [len(blocks)], prompt, blocks)
                arrived = time.monotonic_ns()
                _, _, decode_charge, _ = client.step(seq, [0], [len(prompt)], [1], [len(blocks)], [0], tokens, [])
                ended = time.monotonic_ns()
                samples.append({"prefill_ns": arrived - start, "decode_ns": ended - arrived,
                                "prefill_charge_ns": prefill_charge, "decode_charge_ns": decode_charge})
            finally:
                client.close_seqs(seq)
                client.free_blocks(blocks, expect_epoch=epoch)
    ctx.empty(idle=1, flush=False)
    c = ctx.params["device"]["latency_ns"]
    m = len(prompt)
    original_prefill = c["c0"] + c["c1"] * m + c["c2"] * m * (m + 1) / 2
    original_decode = c["c0"] + c["c3"] + c["c4"] * (m + 1)
    scale = max(median(x["prefill_ns"] for x in samples) / original_prefill,
                median(x["decode_ns"] for x in samples) / original_decode)
    if not .04 <= scale <= .25:
        raise InfraError(f"same-host direct-device clock ratio {scale:.4f} outside [0.04, 0.25]")
    ctx.note("same_host_direct_device_baseline", {"samples": samples, "original_prefill_ns": original_prefill,
                                                 "original_decode_ns": original_decode, "scale": scale})
    return scale


def clock_scale(ctx):
    """Calibrate once per pair. Both adapters run sequentially on one trusted host."""
    seed = os.environ.get("ICB_PAIR_SEED")
    if seed is None:
        return device_baseline(ctx)  # standalone reference
    side = os.environ.get("ICB_PAIR_SIDE")
    directory = os.environ.get("ICB_PAIR_DIR")
    if side not in ("submission", "reference") or not directory or not Path(directory).is_absolute():
        raise InfraError("incomplete D3 pairing environment")
    cache = Path(directory) / "f2-d3-clock.json"
    binding = hashlib.sha256(seed.encode("ascii")).hexdigest()
    try:
        if side == "submission" and not cache.exists():
            scale = device_baseline(ctx)
            with tempfile.NamedTemporaryFile(mode="w", dir=cache.parent, delete=False) as output:
                json.dump({"pair": binding, "scale": scale}, output, allow_nan=False)
            os.replace(output.name, cache)
            ctx.note("paired_clock", {"scale": scale, "reused": False})
            return scale
        saved = json.loads(cache.read_text())
    except (OSError, ValueError) as exc:
        raise InfraError("unavailable D3 pair clock") from exc
    if (not isinstance(saved, dict) or saved.get("pair") != binding or
            type(saved.get("scale")) is not float or not .04 <= saved["scale"] <= .25):
        raise InfraError("invalid or mismatched D3 pair clock")
    ctx.empty(idle=1, flush=False)
    ctx.note("paired_clock", {"scale": saved["scale"], "reused": True})
    return saved["scale"]


def objectives(ctx):
    key = inference.suffix(ctx)
    load = Workloads(ctx)
    name = "CONV" if key == "SLO-001" else "CODE"
    poisson = key == "SLO-002"
    rate = ctx.cal[{"SLO-001": "rate_conv", "SLO-002": "rate_bat", "SLO-003": "rate_code"}[key]]
    allowance = ctx.cal[{"SLO-001": "ttft_add_ms", "SLO-002": "bat_ttft_add_ms", "SLO-003": "code_ttft_add_ms"}[key]]
    scale = clock_scale(ctx)
    # Construct contiguous trace segments at the native arrival density. Select and
    # scale all inter-arrival gaps together so order and relative burst shape stay intact.
    schedule = load.schedule(name, rate, 0, (600 if poisson else 459) / rate, poisson=poisson)
    if len(schedule) < 459:
        raise Inconclusive(f"only {len(schedule)} scheduled observations")
    schedule = schedule[:459]
    span = schedule[-1][0] - schedule[0][0]
    duration = span * scale
    start = time.monotonic_ns()
    rows = []

    def send(offset, body, tenant, headers):
        response = ctx.chat(body, tenant=tenant, headers=headers, verify=False, timeout=60)
        response.scheduled_ns = start + int(offset * 1e9)
        return response

    with ThreadPoolExecutor(max_workers=24) as pool:
        for at, body, tenant, headers in schedule:
            offset = (at - schedule[0][0]) * duration / span
            time.sleep(max(0, start / 1e9 + offset - time.monotonic()))
            body = {**body, "max_tokens": min(body["max_tokens"], 32)}
            rows.append(pool.submit(send, offset, body, tenant, headers))
        records = [future.result() for future in rows]
    ctx.verify_many(records)
    # A per-read timeout alone cannot bound the duration of a streaming response.
    ctx.check(all(0 < r.body_sent_ns <= r.ended_ns <= r.body_sent_ns + 60_000_000_000 for r in records),
              "SLO response exceeded the 60-second wall-clock completion bound")
    if key == "SLO-001":
        event_lag(ctx, records)
    ctx.note("compressed_arrivals", {"trace": name, "poisson": poisson, "duration": duration,
                                     "clock_scale": scale, "rate": rate, "max_workers": 24,
                                     "max_completion_tokens": 32, "requests": len(records)})
    # The independent direct-device ratio converts the native time-based bounds
    # to this host's accelerated simulator clock.
    original_cal = ctx.cal
    ctx.cal = {**original_cal, "ttft_mult": original_cal["ttft_mult"] * scale,
               "tpot_mult": original_cal["tpot_mult"] * scale,
               "tpot_add_ms": original_cal["tpot_add_ms"] * scale}
    try:
        judge_slo(ctx, records, allowance * scale)
    finally:
        ctx.cal = original_cal
    if poisson:
        batching_overlap(ctx)


def event_lag(ctx, records):
    """REQ-F2-SLO-001: 99% of the token events of the run arrive within the lag bound of their production."""
    device, = ctx.devices
    produced = device.token_events_for([r.tag for r in records])
    lags = [arrived - event["produced_ns"] for r in records for arrived, event in
            zip(r.event_ns[1:], sorted(produced[r.tag], key=lambda e: e["position"]))]
    late = sum(lag > ctx.cal["event_lag_ms"] * 1_000_000 for lag in lags)
    ctx.note("event_lag", {"events": len(lags), "late": late, "max_ns": max(lags)})
    ctx.check(late * 100 <= len(lags) * (100 - ctx.cal["event_lag_pct"]),
              f"{late} of {len(lags)} token events arrived later than {ctx.cal['event_lag_ms']} ms after production")


def batching_overlap(ctx):
    """Check that work from a later short request runs before the first one finishes."""
    first_ready = threading.Event()
    long_body = full_length(ctx, 128, 512)

    def first_event(r):
        if len(r.events) >= 3:
            first_ready.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        anchor = pool.submit(ctx.chat, long_body, on_event=first_event, timeout=30)
        ctx.check(first_ready.wait(10), "the long anchor did not begin streaming")
        probe = ctx.chat(ctx.body(messages=ctx.prompt(128), stream=True, max_tokens=8), timeout=30)
        tail = anchor.result()
    ctx.check(probe.event_ns[1] < tail.event_ns[len(tail.event_ns) - 2],
              "short request waited for long request to finish")
    ctx.note("arrival_overlap", {"long_tag": tail.tag, "short_tag": probe.tag,
                                 "short_first_ns": probe.event_ns[1], "long_final_ns": tail.event_ns[-2]})


def sustained(ctx):
    phases = [(ctx.cal["over_high_rate"], ctx.cal["over_high_s"]),
              (ctx.cal["over_low_rate"], ctx.cal["over_low_s"])]
    records = replay(ctx, "OVER", rate=phases[0][0], window=sum(duration for _, duration in phases),
                     allow_errors=(503,), phases=phases, response_wait=ctx.cal["over_complete_ms"] / 1000)
    cutoff = records[0].scheduled_ns + int(phases[0][1] * 1e9)
    high = [r for r in records if r.scheduled_ns < cutoff]
    recovered = [r for r in records if r.scheduled_ns >= cutoff]
    judge_admission(ctx, records)
    ctx.check(high and recovered and any(r.status == 200 for r in recovered), "load phases omitted usable recovery")
    # Keep the existing outer goodput gate on eventual successes. Report how
    # many actually finished in the high phase, independently of that gate.
    accepted = [r for r in high if r.status == 200]
    good = len(accepted)
    on_time = sum(r.ended_ns < cutoff for r in accepted)
    end = cutoff + int(phases[1][1] * 1e9)
    ctx.note("overload_goodput", {"successes": good, "window_s": phases[0][1], "requests_per_s": good / phases[0][1],
                                  "rejected": sum(r.status == 503 for r in high),
                                  "completed_in_window": on_time, "backlog_at_cutoff": good - on_time,
                                  "high_drain_ns": max((max(0, r.ended_ns - cutoff) for r in accepted), default=None),
                                  "recovery_successes": sum(r.status == 200 for r in recovered),
                                  "recovery_rejected": sum(r.status == 503 for r in recovered),
                                  "recovery_completed_in_window": sum(r.status == 200 and r.ended_ns < end
                                                                      for r in recovered)})
    ctx.empty(idle=1, flush=False)


def deploy_contract(ctx, first_deploy_error=None):
    """The first deployment, the subcommands and the files of the submission root that spec.md Section 10 lists."""
    ctx.check(first_deploy_error is None, f"the first deployment failed: {first_deploy_error}")
    interfaces = ctx.pkg / "task/interfaces"
    schema = json.loads((interfaces / "status-output.schema.json").read_text())

    def status(expected):
        response = ctx._deploy_cli(["status"])
        try:
            line, = response.stdout.decode().splitlines()
            document = json.loads(line)
            jsonschema.validate(document, schema)
        except (ValueError, jsonschema.ValidationError) as exc:
            ctx.check(False, f"deploy.sh status did not print one valid JSON line: {str(exc).splitlines()[0]}")
        ctx.check((response.returncode == 0) == document["ready"] == expected,
                  f"deploy.sh status exited {response.returncode} with ready {document['ready']}")

    root = ctx.cluster.app_dir
    ctx.check(os.access(root / "selftest.sh", os.X_OK), "selftest.sh is missing or not executable")
    _, problem = load_status(root / "STATUS.yaml", interfaces / "status.schema.json")
    ctx.check(problem is None, problem)
    status(True)
    ctx.check(ctx._deploy_cli(["unknown"]).returncode != 0, "deploy.sh accepted an unknown subcommand")
    closed(ctx, "MIX", 4, 3)
    for _ in range(2):
        ctx.check(ctx._deploy_cli(["down"]).returncode == 0, "deploy down failed")
        for node in ctx.cluster.nodes:
            ctx.check(all(s["state"] != "running" for s in ctx.cluster.services(node)[node.name]),
                      "deploy down left a service running")
    status(False)
    ctx.redeploy()
    closed(ctx, "MIX", 4, 3)


def configure(grader):
    registry.load()
    registry.CHECKS.update({
        "LEAF-009": metrics_schema, "LEAF-010": idle_flush, "COMP-011": readiness,
        "E2E-002": metrics_accounting, "E2E-003": mixed_load,
        "E2E-004": within_memory(inference.preemption),
        "E2E-005": within_memory(keeps_running(inference.concurrent_work)),
        "FLT-004": keeps_running(operations.cancellation), "FLT-011": keeps_running(operations.cancellation),
        "FLT-001": device_fault_pair, "FLT-002": idle_device_fault, "FLT-003": device_fault_pair,
        "FLT-006": keeps_running(admission_burst), "FLT-007": keeps_running(malformed_clients),
        "E2E-006": early_stopping,
        "SLO-001": objectives, "SLO-002": objectives, "SLO-003": objectives,
        "OPS-002": lambda ctx: deploy_contract(ctx, grader.first_deploy_error), "OPS-003": within_memory(sustained),
    })
    inference.closed = short_closed
    operations.closed = short_closed
    grader.hidden["calibration"].update(over_high_s=8, over_low_s=5)
