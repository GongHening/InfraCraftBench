"""The checks of memory, preemption, fairness, speed and deployment, and the table of all checks of this task."""
from concurrent.futures import ThreadPoolExecutor, wait
from functools import wraps
from http.client import HTTPException
import hashlib
import json
import math
import os
from pathlib import Path
import random
import socket
from statistics import median
import tempfile
import threading
import time

import jsonschema

from native_grader.context import Inconclusive, InfraError
from native_grader.f2 import inference, registry, wire
from native_grader.results import load_status
from native_grader.stats import early_stopping_pass
from native_grader.f2.workloads import Workloads, closed, judge_slo, replay
from cbtools.runtime.namespace import AgentError

import cases
from cases import growing, lasting, often_holding
import faults
from faults import SECOND, TRANSIT, gone, judge_admission
import metrics
from metrics import preempted


def keeps_running(check):
    """REQ-F2-ERR-003: no service exits or is restarted while the check runs."""
    @wraps(check)
    def run(ctx):
        begin = int(time.time() * 1000)     # the clock of the node agent's events
        check(ctx)
        ended = [event for node in ctx.cluster.nodes for event in ctx.cluster.events(node)
                 if event["kind"] in ("exit", "restart") and event["time_ms"] >= begin]
        ctx.check(not ended, f"a service exited or was restarted during the check: {ended[:1]}")
    return run


def within_memory(check):
    """REQ-F2-RES-001: sample the resident memory of the services every second while the check runs."""
    @wraps(check)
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


# ---- device memory

def idle_flush(ctx):
    """LEAF-010: the answer to a flush of the idle server says that it holds no block, and the device agrees."""
    ctx.chat()
    for i in range(len(ctx.endpoints["services"]["admin"])):
        result = ctx.admin("/kv/flush", {}, method="POST", i=i, schema="FlushResult")
        ctx.check(result["kv_blocks_used"] == 0, f"flush of an idle server left blocks: {result}")
    ctx.empty(flush=False)


def flush_under_load(ctx):
    """E2E-003: flushes disturb none of 32 clients with WL-F2-MIX, and directly after the last response of 32 requests the device is
    empty without one."""
    with ThreadPoolExecutor(max_workers=1) as pool:
        load = pool.submit(closed, ctx, "MIX", 32, 8)
        while not load.done():
            ctx.flush()
            wait([load], timeout=2)
        load.result()
    samples = Workloads(ctx)
    bodies = [samples.sample("MIX", i)[0] for i in range(32)]
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        responses = list(pool.map(lambda body: ctx.chat(body, verify=False), bodies))
    ctx.empty(flush=False)     # before the comparison with the oracle, which takes time
    ctx.verify_many(responses)
    ctx.sleep(3)
    ctx.empty(flush=False)


def early_stopping(ctx):
    """E2E-006: waves of 16 requests that ask for four times the memory of the device and stop within 64 tokens. None of them waits
    for the tokens that the others will never generate."""
    count, waves = ctx.cal["earlystop_clients"], ctx.cal["earlystop_requests"] // ctx.cal["earlystop_clients"]
    load = Workloads(ctx)
    bodies = [load.sample("EARLYSTOP", i)[0] for i in range(count * 4)]
    completed = []
    for wave in range(waves):
        offset = wave * count % len(bodies)
        records = ctx.parallel(bodies[offset:offset + count], clients=count)
        ctx.check(all(r.expected["finish_reason"] == "stop" and r.expected["completion_tokens"] <= 64 for r in records),
                  "a request of WL-F2-EARLYSTOP did not stop within 64 tokens")
        completed.extend(records)
    ctx.empty(flush=False)
    latencies = [r.event_ns[1] - r.body_sent_ns for r in completed]
    missed = sum(latency > ctx.cal["earlystop_ttft_ms"] * 1_000_000 for latency in latencies)
    ctx.note("earlystop_ttft", {"requests": len(completed), "misses": missed, "max_ns": max(latencies),
                                "min_wave_budget_tokens": min(sum(r.body["max_tokens"] for r in completed[i:i + count])
                                                              for i in range(0, len(completed), count))})
    ctx.check(early_stopping_pass(len(completed), missed),
              f"the first token came too late for {missed} of {len(completed)} requests")


# ---- preemption

def outgrowing(ctx):
    """COMP-012: twelve requests that fit on the device at first and outgrow it together, streaming or not, with a seed or without
    one, match the oracle."""
    bodies = [{**growing(ctx), "stream": i % 4 != 0} for i in range(12)]
    for body in bodies[::3]:
        body["temperature"] = 1
        del body["seed"]
    preempted(ctx, ctx.parallel(bodies, clients=len(bodies)))
    ctx.empty(flush=False)


def held_text(ctx):
    """COMP-013: text that was held back when its request was preempted comes after the recomputation, with the token that releases
    it."""
    device, = ctx.devices
    for _ in range(4):
        responses = ctx.parallel([often_holding(ctx) for _ in range(12)], clients=12)
        records = preempted(ctx, responses)
        ctx.empty(flush=False)
        produced = device.token_events_for(records)
        held = 0
        for response in responses:
            texts, plain = (ctx.oracle.expected({**response.body, "stop": stop})[1] for stop in (response.body["stop"], None))
            for step, _ in records.get(response.tag, ()):
                known = sum(token["produced_ns"] <= step[2] for token in produced[response.tag])
                held += "".join(texts[:known]) != "".join(plain[:known])
        ctx.note("recomputations_with_held_text", held)
        if held:
            return
    raise Inconclusive("no request was preempted while text was held back")


def outgrowing_clients(ctx):
    """E2E-004: eight clients with WL-F2-PREEMPT, whose requests need more than twice the memory of the device."""
    preempted(ctx, closed(ctx, "PREEMPT", 8, 8))
    ctx.empty(flush=False)


def soak(ctx):
    """E2E-005: a run of WL-F2-SOAK. The clients that stay get their answers, and nothing of the requests of the others remains."""
    load = Workloads(ctx)
    card = load.cards["SOAK"]
    clients = [part["workload"].removeprefix("WL-F2-").removesuffix(".yaml")
               for part in card["components"] for _ in range(part["clients"])]
    bodies = {name: [load.sample(name, i)[0] for i in range(32)] for name in dict.fromkeys(clients)}
    live, lock = {}, threading.Lock()
    start = time.monotonic()

    def drive(index, name):
        def register(response, close):
            with lock:
                live[response.tag] = close

        records = []
        while time.monotonic() < start + card["window_s"]:
            body = bodies[name][(index + len(records) * len(clients)) % len(bodies[name])]
            response = ctx.chat(body, verify=False, on_sent=register, timeout=600,
                                wait_ms=load.cards[name].get("response_wait_ms", 120_000))
            with lock:
                live.pop(response.tag, None)
            records.append(response)
        return records

    with ThreadPoolExecutor(max_workers=len(clients)) as pool:
        jobs = [pool.submit(drive, *client) for client in enumerate(clients)]
        every = card["cancellation"]["every_s"]
        for at in range(every, card["window_s"], every):
            time.sleep(max(0, start + at - time.monotonic()))
            with lock:
                chosen = [live[tag] for tag in ctx.rng.sample(sorted(live), math.ceil(len(live) / 4))]
            for close in chosen:
                close()
        records = [response for job in jobs for response in job.result()]
    ctx.empty(flush=False)     # the last clients left 5 s before the end of the window
    left = [response for response in records if response.cancelled]
    ctx.note("soak", {"requests": len(records), "left": len(left)})
    ctx.verify_many([response for response in records if not response.cancelled])
    gone(ctx, left)


# ---- fairness

def judge_order(ctx, responses):
    """REQ-F2-PRE-003: a request with max_tokens of at most 128 ends within 30 s after the last request that was sent before it."""
    turns = []
    for response in responses:
        if response.body["max_tokens"] <= ctx.cal["fair_max_tokens"]:
            earlier = [r.ended_ns for r in responses if r is not response and r.body_sent_ns < response.body_sent_ns + TRANSIT]
            turns.append((response.ended_ns - max([response.body_sent_ns, *earlier])) / 1e6)
    ctx.note("longest_turn_ms", max(turns))
    ctx.check(max(turns) <= ctx.cal["fair_complete_ms"],
              f"a request ended {max(turns):.0f} ms after the last request that was sent before it")


def small_beside_large(ctx):
    """E2E-011: two clients send large requests, which never fit on the device together, and four send small ones. No small one waits
    until a large one has ended."""
    large = iter([lasting(ctx, prompt, stream=True, max_tokens=tokens) for prompt, tokens in ((3000, 700), (2900, 128), (3200, 500))])
    small = [lasting(ctx, 64, stream=True, max_tokens=ctx.rng.randint(8, 32)) for _ in range(16)]
    lock = threading.Lock()

    def send_large():
        records = []
        while True:
            with lock:
                body = next(large, None)
            if body is None:
                return records
            records.append(ctx.chat(body, verify=False))

    def send_small(index, others):
        pauses, records = random.Random(index), []
        while not all(job.done() for job in others):
            records.append(ctx.chat(small[(index + 4 * len(records)) % len(small)], verify=False))
            time.sleep(pauses.uniform(.1, .5))
        return records

    with ThreadPoolExecutor(max_workers=6) as pool:
        jobs = [pool.submit(send_large) for _ in range(2)]
        small_jobs = [pool.submit(send_small, index, jobs) for index in range(4)]
        waited = [response for job in jobs for response in job.result()]
        quick = [response for job in small_jobs for response in job.result()]
    ctx.verify_many(waited + quick)
    slowest = max(response.event_ns[1] - response.body_sent_ns for response in quick)
    ctx.note("small_requests", {"count": len(quick), "slowest_ttft_ms": slowest / 1e6})
    ctx.check(slowest <= ctx.cal["fair_ttft_ms"] * 1_000_000,
              f"a small request got its first token after {slowest / 1e6:.0f} ms next to two large ones")
    judge_order(ctx, waited + quick)
    ctx.empty(flush=False)


def large_among_small(ctx):
    """E2E-012: eight clients keep the device full, and each of their requests would fit whenever one of them has ended. A request
    that needs three quarters of the device gets its turn all the same."""
    bodies = [lasting(ctx, ctx.rng.randint(450, 550), stream=True, max_tokens=ctx.rng.randint(64, 160)) for _ in range(32)]
    large = lasting(ctx, 3900, stream=True, max_tokens=ctx.cal["fair_max_tokens"])
    served = threading.Event()

    def send(index, end):
        records = []
        while not served.is_set() and time.monotonic() < end:
            records.append(ctx.chat(bodies[(index + 8 * len(records)) % len(bodies)], verify=False))
        return records

    with ThreadPoolExecutor(max_workers=8) as pool:
        # The clients stop once the bound of the large request has passed, so that a server that starves it ends too.
        end = time.monotonic() + 10 + ctx.cal["fair_complete_ms"] / 1000
        jobs = [pool.submit(send, index, end) for index in range(8)]
        time.sleep(3)
        try:
            response = ctx.chat(large, verify=False)
        finally:
            served.set()
        records = [response, *(record for job in jobs for record in job.result())]
    ctx.verify_many(records)
    judge_order(ctx, records)
    ctx.empty(flush=False)


# ---- start-up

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
    judged = [r for r in chats if r.ended_ns < loaded_ns or r.body_sent_ns + SECOND < loaded_ns]
    if not judged or not any(probe.ended_ns < loaded_ns for probe in ready):
        raise InfraError("the model was loaded before the probes ended")
    for response in judged:
        wire.error_response(response, 503, ctx.params["errors"]["overloaded"])
        ctx.check(response.ended_ns - response.body_sent_ns <= SECOND,
                  "a request before the end of the model load was not answered within 1000 ms")


def readiness(ctx):
    """COMP-011: redeploy and probe the service while the device loads the model."""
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


# ---- speed

def device_baseline(ctx):
    """The wall time of the device's Steps divided by their modelled time, measured without the server."""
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
    c, m = ctx.params["device"]["latency_ns"], len(prompt)
    prefill = c["c0"] + c["c1"] * m + c["c2"] * m * (m + 1) / 2
    decode = c["c0"] + c["c3"] + c["c4"] * (m + 1)
    scale = max(median(sample["prefill_ns"] for sample in samples) / prefill,
                median(sample["decode_ns"] for sample in samples) / decode)
    if not .04 <= scale <= .25:
        raise InfraError(f"the clock ratio of the device is {scale:.4f}, outside [0.04, 0.25]")
    ctx.note("device_baseline", {"samples": samples, "prefill_ns": prefill, "decode_ns": decode, "scale": scale})
    return scale


def clock_scale(ctx):
    """The clock ratio of the device, measured once for a pair of runs, which take turns on one host."""
    seed = os.environ.get("ICB_PAIR_SEED")
    if seed is None:
        return device_baseline(ctx)     # a run of its own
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
    """SLO-001, SLO-002, SLO-003: the paired load of a workload. Every request succeeds in time, and the largest latency ratios are
    recorded for the comparison with the reference deployment."""
    key = inference.suffix(ctx)
    name, rate, allowance = {"SLO-001": ("CONV", "rate_conv", "ttft_add_ms"), "SLO-002": ("CODE", "rate_bat", "bat_ttft_add_ms"),
                             "SLO-003": ("CODE", "rate_code", "code_ttft_add_ms")}[key]
    rate, allowance, count = ctx.cal[rate], ctx.cal[allowance], ctx.cal["slo_requests"]
    poisson = key == "SLO-002"
    scale = clock_scale(ctx)
    schedule = Workloads(ctx).schedule(name, rate, 0, count / rate, poisson=poisson)[:count]
    if len(schedule) < count:
        raise InfraError(f"only {len(schedule)} arrivals in the plan")
    start = time.monotonic_ns()

    def send(offset, body, tenant, headers):
        response = ctx.chat(body, tenant=tenant, headers=headers, verify=False, timeout=60)
        response.scheduled_ns = start + int(offset * 1e9)
        return response

    jobs = []
    with ThreadPoolExecutor(max_workers=24) as pool:
        for at, body, tenant, headers in schedule:
            offset = at * scale     # Poisson arrivals include the first inter-arrival time.
            time.sleep(max(0, start / 1e9 + offset - time.monotonic()))
            body = {**body, "max_tokens": min(body["max_tokens"], ctx.cal["slo_max_tokens"])}
            jobs.append(pool.submit(send, offset, body, tenant, headers))
        records = [job.result() for job in jobs]
    ctx.verify_many(records)
    # The timeout of the client is one for each read, not for the whole of a stream.
    ctx.check(all(0 < r.body_sent_ns <= r.ended_ns <= r.body_sent_ns + 60 * SECOND for r in records),
              "a response took more than 60 s of wall time")
    if key == "SLO-001":
        event_lag(ctx, records)
    ctx.note("compressed_arrivals", {"trace": name, "poisson": poisson, "duration": schedule[-1][0] * scale,
                                     "clock_scale": scale, "rate": rate, "max_workers": 24,
                                     "max_completion_tokens": ctx.cal["slo_max_tokens"], "requests": len(records)})
    # The budgets are device time. The measured latencies are wall time.
    device_time = ctx.cal
    ctx.cal = {**device_time, **{field: device_time[field] * scale for field in ("ttft_mult", "tpot_mult", "tpot_add_ms")}}
    try:
        judge_slo(ctx, records, allowance * scale)
    finally:
        ctx.cal = device_time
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
    """REQ-F2-BAT-001: a short request that arrives during a long stream gets its first token before the long one has finished."""
    begun = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(ctx.chat, lasting(ctx, 128, stream=True, max_tokens=512), verify=False,
                          on_event=lambda response: begun.set() if len(response.events) > 2 else None)
        ctx.check(begun.wait(10), "the long stream did not begin within 10 s")
        short = ctx.chat(ctx.body(messages=ctx.prompt(128), stream=True, max_tokens=8), verify=False)
        long = job.result()
    ctx.verify_many([long, short])
    finish_ns = long.event_ns[long.expected["completion_tokens"] + 1]     # the role event is the first one
    ctx.note("batching_overlap", {"short_first_token_ns": short.event_ns[1], "long_finish_ns": finish_ns})
    ctx.check(short.event_ns[1] < finish_ns, "a short request waited until a long stream had finished")


# ---- overload and deployment

def sustained(ctx):
    """OPS-003: a run of WL-F2-OVER. No request is refused below the in-flight limit, every other one succeeds, and enough of those
    that were sent in the overload phase do."""
    phases = [(ctx.cal["over_high_rate"], ctx.cal["over_high_s"]), (ctx.cal["over_low_rate"], ctx.cal["over_low_s"])]
    records = replay(ctx, "OVER", rate=phases[0][0], window=sum(duration for _, duration in phases),
                     allow_errors=(503,), phases=phases, response_wait=ctx.cal["over_complete_ms"] / 1000)
    ctx.empty(idle=1, flush=False)
    judge_admission(ctx, records)
    start = records[0].scheduled_ns     # the first request is scheduled at the start of the run
    end = start + phases[0][1] * SECOND
    stop = end + phases[1][1] * SECOND
    intervals = ((start, end), (end, stop))
    statuses = [[r.status for r in records if lo <= r.body_sent_ns < hi] for lo, hi in intervals]
    served = [phase.count(200) for phase in statuses]
    goodput = served[0] / phases[0][1]
    ctx.note("overload_goodput", {"requests_per_s": goodput, "requests": list(map(len, statuses)), "served": served})
    # PRE-002 counts eventual successes by send time. Report completion and drain separately.
    last = max(r.ended_ns for r in records)
    ctx.note("overload_progress", {
        "completed": [sum(lo <= r.ended_ns < hi and r.status == 200 for r in records) for lo, hi in intervals],
        "outstanding": [sum(r.body_sent_ns < hi <= r.ended_ns for r in records) for _, hi in intervals],
        "sent_after_phases": sum(r.body_sent_ns >= stop for r in records),
        "last_response_ns": last,
        "drain_ms": max(0, last - stop) / 1e6,
    })
    ctx.check(goodput >= ctx.cal["over_goodput"], f"{goodput:.2f} requests per second of the overload phase succeeded")
    ctx.check(served[1], "no request of the second phase succeeded")


def deploy_contract(ctx, first_deploy_error=None):
    """OPS-002: the first deployment, the subcommands and the files of the submission root that spec.md Section 10 lists."""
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


# ---- the table of all checks

def configure(grader):
    """Register the task scenarios alongside the native API and inference checks."""
    @wraps(deploy_contract)
    def deployment(ctx):
        deploy_contract(ctx, grader.first_deploy_error)

    registry.load()
    registry.CHECKS.update({
        "LEAF-001": cases.validation, "LEAF-005": cases.context_limit, "LEAF-009": metrics.metrics_schema, "LEAF-010": idle_flush,
        **dict.fromkeys(("COMP-001", "COMP-002", "COMP-003", "COMP-004", "COMP-005", "COMP-006", "COMP-008"), cases.semantics),
        "COMP-011": readiness, "COMP-012": outgrowing, "COMP-013": held_text,
        "E2E-001": cases.mixed_load, "E2E-002": metrics.metrics_accuracy, "E2E-003": flush_under_load,
        "E2E-004": within_memory(outgrowing_clients), "E2E-005": within_memory(keeps_running(soak)), "E2E-006": early_stopping,
        "E2E-007": metrics.preemption_counter, "E2E-011": small_beside_large, "E2E-012": large_among_small,
        **{key: keeps_running(check) for key, check in {
            "FLT-001": faults.prefill_fault, "FLT-002": faults.idle_fault, "FLT-003": faults.interrupted_batch,
            "FLT-004": faults.disconnects, "FLT-005": faults.disconnects, "FLT-006": faults.overload,
            "FLT-007": faults.malformed_clients, "FLT-008": faults.aimed_disconnects, "FLT-009": faults.aimed_disconnects,
            "FLT-011": faults.cancellation_storm, "FLT-012": faults.preemption_faults,
            "FLT-013": faults.preemption_faults, "FLT-022": faults.generations_go_on, "FLT-023": faults.abandoned_places}.items()},
        "SLO-001": objectives, "SLO-002": objectives, "SLO-003": objectives,
        "OPS-001": faults.shutdown, "OPS-002": deployment, "OPS-003": within_memory(sustained), "OPS-005": faults.shutdown,
    })
