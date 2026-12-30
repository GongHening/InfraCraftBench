"""The metrics of the server against its responses and the records of the device (interfaces/observability.md)."""
from collections import Counter
import math

import yaml

from native_grader.context import Inconclusive
from native_grader.f2 import api
from native_grader.f2.workloads import closed

from cases import lasting


def metrics_schema(ctx):
    """LEAF-009: every metric is there before the first request and has its series after one."""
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
    ctx.chat(lasting(ctx, 32, stream=True, max_tokens=8))
    ctx.sleep(2)     # the contract fixes the values for a quiescent window
    inspect(answered=True)


def count_key(code, model):
    """The contract fixes the model label only for status 200."""
    return str(code), model if str(code) == "200" else ""


def accounts(ctx):
    """One reading of the counters, with the number of tokens that the device has produced for client requests."""
    prefix, labels = (ctx.params["observability"][key] for key in ("metric_prefix", "labels"))
    names = ["tokens_generated_total",
             *(f"{name}_seconds_{field}" for name in ("ttft", "tpot") for field in ("count", "sum"))]
    reading = {"responses": Counter(), **dict.fromkeys(names, 0)}
    for exposition in ctx.metrics():
        # A counter with labels has no series before its first increase.
        for found, value in exposition.series(prefix + "requests_total"):
            reading["responses"][count_key(found.get(labels["code"]), found.get(labels["model"]))] += value
        for name in names:
            reading[name] += sum(value for _, value in exposition.series(prefix + name))
    own = tuple(ctx.params["reserved"]["tag_prefixes"])   # work of the server that serves no request
    reading["produced"] = sum(int(tag["tokens_produced"]) for device in ctx.devices for tag in device.tags()
                              if not tag["tag"].startswith(own))
    return reading


def reconcile(ctx, before, responses, unseen=0):
    """Compare the metrics of a quiescent window with the responses and the device since an earlier reading; return the new one.

    The clients of `unseen` more requests left without looking at the response: the server may have counted each of them or not."""
    ctx.sleep(2)
    after = accounts(ctx)
    extra = Counter(after["responses"])
    extra.subtract(before["responses"])
    extra.subtract(Counter(count_key(response.status, response.body["model"]) for response in responses))
    different = {key: n for key, n in extra.items() if n}
    ctx.check(min(extra.values()) >= 0 and sum(extra.values()) <= unseen,
              f"requests_total differs from the responses by {different}, {unseen} clients left unseen")
    counted, produced = (after[key] - before[key] for key in ("tokens_generated_total", "produced"))
    ctx.check(counted == produced, f"tokens_generated_total grew by {counted}, the device produced {produced} tokens")
    succeeded = [response for response in responses if response.status == 200 and not response.cancelled]
    several = sum(response.expected["completion_tokens"] > 1 for response in succeeded)
    for name, requests in (("ttft", len(succeeded)), ("tpot", several)):
        count = after[f"{name}_seconds_count"] - before[f"{name}_seconds_count"]
        ctx.check(count == requests, f"{name}_seconds counted {count} requests instead of {requests}")
    ctx.check(ctx.metric("queue_depth") == 0, "queue_depth is not 0 in a quiescent window")
    held = sum(int(device.stats()["kv_blocks_allocated"]) for device in ctx.devices)
    ctx.check(ctx.metric("kv_blocks_used") == held,
              f"kv_blocks_used differs from the {held} blocks that the device has allocated in a quiescent window")
    return after


def latency_means(ctx, responses, before, after):
    """The histograms saw the latencies that the grader measured: their means differ by less than one half."""
    device, = ctx.devices
    produced = device.token_events_for([response.tag for response in responses if not response.body.get("stream")])
    observed = {"ttft": [], "tpot": []}
    for response in responses:
        count = response.expected["completion_tokens"]
        if response.body.get("stream"):
            first, last = response.event_ns[1], response.event_ns[count]
        else:
            times = sorted(token["produced_ns"] for token in produced[response.tag])
            first, last = times[0], times[-1]
        observed["ttft"].append((first - response.body_sent_ns) / 1e9)
        if count > 1:
            observed["tpot"].append((last - first) / (count - 1) / 1e9)
    for name, samples in observed.items():
        count, total = (after[f"{name}_seconds_{field}"] - before[f"{name}_seconds_{field}"] for field in ("count", "sum"))
        expected, actual = sum(samples) / len(samples), total / count
        ctx.note(f"{name}_seconds", {"mean": actual, "observed_mean": expected, "count": int(count)})
        ctx.check(.5 * expected <= actual <= 1.5 * expected,
                  f"{name}_seconds has a mean of {actual:.6f} s, observed {expected:.6f} s")


def metrics_accuracy(ctx):
    """E2E-002: the metrics agree with the responses and the device, also about requests that were refused or given up."""
    before = accounts(ctx)
    records = [*closed(ctx, "MIX", 8, 8), ctx.chat(ctx.body(stream=False))]
    refused = [api.rejected(ctx, ctx.body(n=2)) for _ in range(2)]
    refused += [api.rejected(ctx, ctx.body(model="missing-model"), code=404, detail="model_not_found") for _ in range(3)]
    given_up = [ctx.chat(lasting(ctx, 64, stream=True, max_tokens=256), verify=False, cancel_after=events)
                for events in (2, 10, 18, 26)]
    ctx.check(all(response.cancelled for response in given_up), "a stream ended before its client left")
    after = reconcile(ctx, before, records + refused + given_up)
    latency_means(ctx, records, before, after)
    ctx.empty(flush=False)


def recomputations(device, tags):
    """The preemption records (observability.md Section 2) of each tag: the Step entries that write a position which an earlier entry
    of the tag wrote in the same epoch, as pairs of the Step and its entry, in the order of the Steps."""
    written, records = {}, {tag: [] for tag in tags}
    for tag, incarnation, step, entry in sorted(device.completed_entries(tags), key=lambda row: (row[1], row[2][2])):
        epoch, (position, size) = (tag, incarnation, step[1]), entry[2:4]
        end = written.get(epoch, 0)
        if position < end:
            records[tag].append((step, entry))
        written[epoch] = max(end, position + size)
    return records


def preempted(ctx, responses):
    """The preemption records of the requests that have any. Without one, a test of preemption says nothing (spec.md Section 6.7)."""
    device, = ctx.devices
    records = recomputations(device, [response.tag for response in responses])
    records = {tag: rows for tag, rows in records.items() if rows}
    ctx.note("preemption", {"requests": len(responses), "records": {tag: len(rows) for tag, rows in records.items()}})
    if not records:
        raise Inconclusive("the device's records show no preemption")
    return records


def preemption_counter(ctx):
    """E2E-007: the counter lies between the number of preempted requests and the number of their preemption records."""
    before = ctx.metric("preemptions_total")
    records = preempted(ctx, closed(ctx, "PREEMPT", 8, 8))
    ctx.sleep(2)
    counted, entries = ctx.metric("preemptions_total") - before, sum(map(len, records.values()))
    ctx.check(len(records) <= counted <= entries,
              f"preemptions_total grew by {counted}; the device shows {len(records)} preempted requests with {entries} records")
    ctx.empty(flush=False)
