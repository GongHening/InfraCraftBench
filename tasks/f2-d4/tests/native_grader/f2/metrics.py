"""The metrics of the server against its responses and the records of the devices (interfaces/observability.md)."""
from collections import Counter
import math
import time

import yaml

from native_grader.context import Inconclusive
from native_grader.f2.api import rejected
from native_grader.f2.cases import lasting, shared_streams
from native_grader.f2.clients import accounting
from native_grader.f2.registry import check
from native_grader.f2.workloads import closed

TOTALS = ("tokens_generated_total", "prefix_cache_hit_tokens_total",
          *(f"{name}_seconds_{field}" for name in ("ttft", "tpot") for field in ("count", "sum")))


@check("LEAF-009")
def metrics_schema(ctx):
    """Every address has every metric before the first request, and a metric with labels has a series after one."""
    definitions = yaml.safe_load((ctx.pkg / "tests/metrics.yaml").read_text())
    prefix, label_map = (ctx.params["observability"][key] for key in ("metric_prefix", "labels"))

    def inspect(answered):
        expositions = ctx.metrics()
        for metric in definitions:
            name = metric["name"].replace("{p}", prefix)
            samples = [name]
            if metric["type"] == "histogram":
                samples = [name + "_sum", name + "_count", name + "_bucket"]
            found = 0
            for exposition in expositions:
                ctx.check(exposition.types.get(name) == metric["type"], f"missing/wrong TYPE for {name}")
                if metric["type"] == "histogram":
                    ctx.check(any(labels.get("le") == "+Inf" for labels, _ in exposition.series(name + "_bucket")),
                              f"missing +Inf bucket for {name}")
                for sample in samples:
                    series = exposition.series(sample)
                    found += len(series)
                    ctx.check(series or metric["labels"], f"missing series {sample}")
                    for labels, value in series:
                        expected = {label_map.get(k, k) for k in metric["labels"]}
                        if sample == name + "_bucket":
                            expected.add("le")
                        ctx.check(set(labels) == expected, f"wrong labels for {sample}: {labels}")
                        ctx.check(value >= 0 and math.isfinite(value), f"invalid metric value for {name}")
            ctx.check(found or not answered, f"{name} has no series after a request")

    inspect(answered=False)
    ctx.chat(lasting(ctx, 32, stream=True, max_tokens=8))
    ctx.sleep(2)     # the contract fixes the values for a quiescent window
    inspect(answered=True)


def count_key(code, model):
    """The contract fixes the model label only for status 200."""
    return str(code), model if str(code) == "200" else ""


def accounts(ctx):
    """One reading of the counters, with the number of tokens that the devices have produced for client requests."""
    prefix, labels = (ctx.params["observability"][key] for key in ("metric_prefix", "labels"))
    reading = {"responses": Counter(), **dict.fromkeys(TOTALS, 0)}
    for exposition in ctx.metrics():
        # A counter with labels has no series before its first increase.
        for found, value in exposition.series(prefix + "requests_total"):
            reading["responses"][count_key(found.get(labels["code"]), found.get(labels["model"]))] += value
        for name in TOTALS:
            reading[name] += sum(value for _, value in exposition.series(prefix + name))
    own = tuple(ctx.params["reserved"]["tag_prefixes"])   # work of the server that serves no request
    reading["produced"] = sum(int(tag["tokens_produced"]) for device in ctx.devices for tag in device.all_tags()
                              if not tag["tag"].startswith(own))
    return reading


def judge_gauges(ctx):
    """In a quiescent window nothing waits, and the server counts the blocks that the devices have allocated."""
    ctx.check(ctx.metric("queue_depth") == 0, "queue_depth is not 0 in a quiescent window")
    for _ in range(5):
        held, used = ctx.allocated_blocks(), ctx.metric("kv_blocks_used")
        if held == ctx.allocated_blocks():
            break
        time.sleep(.5)     # the server released cached blocks between the readings
    else:
        raise Inconclusive("no stable interval for comparing device allocation with kv_blocks_used")
    ctx.check(used == held, f"kv_blocks_used is {used}, the devices have {held} blocks allocated in a quiescent window")


def reconcile(ctx, before, responses, unseen=0):
    """Compare the metrics of a quiescent window with the responses and the devices since an earlier reading; return the new one.

    The clients of `unseen` more requests left without looking at the response: the server may have counted each of them or not."""
    ctx.sleep(2)
    after = accounts(ctx)
    extra = Counter(after["responses"])
    extra.subtract(before["responses"])
    extra.subtract(Counter(count_key(response.status, response.body["model"]) for response in responses))
    different = {key: n for key, n in extra.items() if n}
    ctx.check(min(extra.values(), default=0) >= 0 and sum(extra.values()) <= unseen,
              f"requests_total differs from the responses by {different}, {unseen} clients left unseen")
    counted, produced = (after[key] - before[key] for key in ("tokens_generated_total", "produced"))
    ctx.check(counted == produced, f"tokens_generated_total grew by {counted}, the devices produced {produced} tokens")
    succeeded = [response for response in responses if response.status == 200 and not response.cancelled]
    several = sum(response.expected["completion_tokens"] > 1 for response in succeeded)
    for name, requests in (("ttft", len(succeeded)), ("tpot", several)):
        count = after[f"{name}_seconds_count"] - before[f"{name}_seconds_count"]
        ctx.check(count == requests, f"{name}_seconds counted {count} requests instead of {requests}")
    judge_gauges(ctx)
    return after


def latency_means(ctx, responses, before, after):
    """The histograms saw the latencies that the grader measured: their means differ by less than one half."""
    produced = ctx.produced([response.tag for response in responses if not response.body.get("stream")])
    observed = {"ttft": [], "tpot": []}
    for response in responses:
        count = response.expected["completion_tokens"]
        if response.body.get("stream"):
            first, last = response.event_ns[1], response.event_ns[count]
        else:
            first, last = (produced[response.tag][i]["produced_ns"] for i in (0, -1))
        observed["ttft"].append((first - response.arrived_ns) / 1e9)
        if count > 1:
            observed["tpot"].append((last - first) / (count - 1) / 1e9)
    for name, samples in observed.items():
        count, total = (after[f"{name}_seconds_{field}"] - before[f"{name}_seconds_{field}"] for field in ("count", "sum"))
        ctx.check(samples and count == len(samples), f"missing or incorrect {name} observations")
        expected, actual = sum(samples) / len(samples), total / count
        ctx.note(f"{name}_seconds", {"mean": actual, "observed_mean": expected, "count": int(count)})
        ctx.check(.5 * expected <= actual <= 1.5 * expected,
                  f"{name}_seconds has a mean of {actual:.6f} s, observed {expected:.6f} s")


@check("E2E-002")
def metrics_accuracy(ctx):
    """The metrics agree with the responses and the devices, also about requests that were refused or given up."""
    ctx.sleep(2)
    before = accounts(ctx)
    records = [*closed(ctx, "MIX", 12, 8), ctx.chat(ctx.body(stream=False))]
    refused = [rejected(ctx, ctx.body(n=2)) for _ in range(2)]
    refused += [rejected(ctx, ctx.body(model="missing-model"), code=404, detail="model_not_found") for _ in range(3)]
    refused.append(rejected(ctx, ctx.body(), code=401, detail="invalid_api_key", tenant=None))
    refused.append(rejected(ctx, ctx.body(), code=403, error="permission_error", detail="tenant_suspended", tenant="paused"))
    given_up = [ctx.chat(lasting(ctx, 64, stream=True, max_tokens=256), verify=False, cancel_after=events)
                for events in (2, 10, 18, 26)]
    ctx.check(all(response.cancelled for response in given_up), "a stream ended before its client left")
    after = reconcile(ctx, before, records + refused + given_up)
    latency_means(ctx, records, before, after)
    ctx.at_rest()


# ---- preemption

def merged(ranges):
    """The same positions as disjoint ranges in ascending order."""
    result = []
    for start, end in sorted(ranges):
        if result and start <= result[-1][1]:
            result[-1] = result[-1][0], max(end, result[-1][1])
        else:
            result.append((start, end))
    return result


def recomputations(ctx, tags, *, check_starts=()):
    """The preemption records (observability.md Section 2) of each tag: the Step entries that write a position which an earlier entry
    of the tag wrote on the same device in the same epoch, as pairs of the Step and its entry, in the order of the Steps.

    A sequence that begins with cached blocks writes only the positions after them, so the written ranges have gaps."""
    records = {tag: [] for tag in tags}
    for device in ctx.devices:
        written = {}
        sequences = set()
        for tag, incarnation, step, entry in sorted(device.completed_entries(tags), key=lambda row: (row[1], row[2][2])):
            epoch, start, end = (tag, incarnation, step[1]), entry[2], entry[2] + entry[3]
            sequence = epoch, entry[1]
            ranges = written.get(epoch, [])
            if any(start < high and low < end for low, high in ranges):
                # Only the first Step of a reopened sequence has to be a
                # non-sampling prefill. The final chunk may sample (FAQ-24).
                if tag in check_starts and sequence not in sequences:
                    ctx.check(entry[4] & 3 == 3, f"{tag}: recomputation must start with PREFILL and NO_SAMPLE")
                records[tag].append((step, entry))
            sequences.add(sequence)
            written[epoch] = merged([*ranges, (start, end)])
    return records


def preempted(ctx, responses):
    """The preemption records of the requests that have any. Without one, a test of preemption says nothing (spec.md Section 6.7)."""
    # Two complete deliveries under one tag can both start with a fresh generation.
    single = {r.tag for r in responses if not r.first_attempt.get("sent_complete_ns")}
    repeated = recomputations(ctx, [r.tag for r in responses], check_starts=single)
    records = {tag: rows for tag, rows in repeated.items() if rows}
    ctx.note("preemption", {"requests": len(responses), "records": {tag: len(rows) for tag, rows in records.items()}})
    if not records:
        raise Inconclusive("the records of the devices show no preemption")
    return records


@check("E2E-007")
def preemption_counter(ctx):
    """The counter lies between the number of preempted requests and the number of their preemption records."""
    ctx.sleep(2)
    before = ctx.metric("preemptions_total")
    records = preempted(ctx, closed(ctx, "PREEMPT", 24, 12))
    ctx.sleep(2)
    counted, entries = ctx.metric("preemptions_total") - before, sum(map(len, records.values()))
    ctx.check(len(records) <= counted <= entries,
              f"preemptions_total grew by {counted}; the devices show {len(records)} preempted requests with {entries} records")
    ctx.at_rest()


# ---- prefix cache

def judge_hits(ctx, before, after, responses):
    """REQ-F2-OBS-005: the hit counter and the prefill tokens of the devices add up to the prompts. Returns the hits by request."""
    if any(recomputations(ctx, [response.tag for response in responses]).values()):
        raise Inconclusive("a request was preempted, so its prefill tokens do not show what came from the cache")
    totals = accounting(ctx, [response.tag for response in responses])
    prefilled = [sum(int(row["prefill_tokens"]) for row in rows) for rows in zip(*totals)]
    decoded = [sum(int(row["decode_tokens"]) for row in rows) for rows in zip(*totals)]
    hits = [response.expected["prompt_tokens"] - tokens for response, tokens in zip(responses, prefilled)]
    counted = after["prefix_cache_hit_tokens_total"] - before["prefix_cache_hit_tokens_total"]
    ctx.note("prefix_accounting", [*ctx.notes.get("prefix_accounting", []),
                                   {"metric_hits": counted, "device_hits": sum(hits), "by_request": hits}])
    width = ctx.params["device"]["block_tokens"]
    for response, reused, decode in zip(responses, hits, decoded):
        ctx.check(0 <= reused < response.expected["prompt_tokens"] and reused % width == 0,
                  f"{response.tag}: {reused} prompt tokens were not prefilled, which is no number of whole cached blocks")
        ctx.check(decode == response.expected["completion_tokens"] - 1,
                  f"{response.tag}: {decode} tokens were written without the flag of a prefill")
    ctx.check(counted == sum(hits), f"the hit counter grew by {counted}, the devices show {sum(hits)} prompt tokens from the cache")
    return hits


@check("COMP-018")
def prefix_metrics(ctx):
    """Prompts that come again, while they are cached and after others have displaced them, and prompts that share their beginning
    with others in flight: the hit counter agrees with the devices about all of them."""
    ctx.chat()
    ctx.empty()
    ctx.sleep(2)
    prompts = [ctx.prompt(6144, prefix=f"{ctx.seed:x}:{index:x} distinct prompt ") for index in range(20)]
    # Pairs of a cold and a warm request, then more distinct blocks than the devices hold together, then the first ones again.
    order = [index for index in range(8) for _ in range(2)] + list(range(8, 20)) + list(range(12))
    before = accounts(ctx)
    records = [ctx.chat(ctx.body(messages=prompts[index], stream=True, max_tokens=32)) for index in order]
    after = reconcile(ctx, before, records)
    hits = judge_hits(ctx, before, after, records)
    ctx.check(hits[0] == 0, "the first request of a prompt did not prefill all of it")
    ctx.check(any(hits), "no request took blocks from the prefix cache")
    bodies = shared_streams(ctx, 4096, 64, 12, 32)
    together = ctx.parallel(bodies, clients=len(bodies))
    judge_hits(ctx, after, reconcile(ctx, after, together), together)
    ctx.empty()
