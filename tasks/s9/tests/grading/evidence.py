"""Load and validate the signed 24-node evidence bundle.

The bundle carries raw observations only. Anything precomputed (a pass flag,
a percentile, a share) is rejected by the schema; predicates recompute.
"""
import hashlib
import hmac
import json
import math
import os

from common import InfraError, Missing, canonical, corrupt_deliveries, need
from oracle import GRADED_LAYOUT, GRADED_TOTAL

HERE = os.path.dirname(os.path.abspath(__file__))
PLANS = ("healthy", "skew", "hostile", "crash", "origin-errors")
NODES = tuple("n{:02d}".format(i) for i in range(1, 25))
CAP = 200_000_000
SOURCES = {"origin": "evaluator-egress-proxy", "fabric": "evaluator-fabric-proxy",
           "publication": "node-agent-fanotify+poll", "content": "node-agent-sha256",
           "loads": "engine-probe-parent-hash", "process": "host-process-events", "ingress": "nic-counters"}


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key}")
        result[key] = value
    return result


def finite_number(text):
    number = float(text)
    if not math.isfinite(number):
        raise ValueError("nonfinite JSON number")
    return number


def load(path, key_file, source_hash, seeds):
    """Returns {(plan, seed): run}. Raises Missing for any untrusted or incomplete bundle."""
    need(path is not None and key_file is not None, "no topology evidence bundle and key were provided")
    need(source_hash is not None, "submission digest unavailable")
    try:
        import jsonschema
    except ImportError as exc:
        raise Missing("jsonschema is not installed in the evaluator environment") from exc
    try:
        with open(path, encoding="utf-8") as handle:
            wrapper = json.load(handle, object_pairs_hook=unique_object,
                                parse_float=finite_number, parse_constant=finite_number)
        with open(os.path.join(HERE, "evidence.schema.json"), encoding="utf-8") as handle:
            schema = json.load(handle)
    except (OSError, ValueError) as exc:
        raise Missing("evidence unreadable: {}".format(exc)) from exc
    try:
        jsonschema.validate(wrapper, schema)
    except jsonschema.ValidationError as exc:
        raise Missing("evidence schema: {} at {}".format(exc.message, list(exc.absolute_path)[:6])) from exc
    except jsonschema.SchemaError as exc:
        raise InfraError("evaluator evidence schema invalid: {}".format(exc.message)) from exc
    try:
        with open(key_file, "rb") as handle:
            key = handle.read()
    except OSError as exc:
        raise InfraError("evidence key unreadable: {}".format(exc)) from exc
    need(len(key) >= 32, "evidence key shorter than 32 bytes")
    signature = hmac.new(key, canonical(wrapper["payload"]), hashlib.sha256).hexdigest()
    need(hmac.compare_digest(signature, wrapper["hmac_sha256"]), "evidence signature invalid")
    payload = wrapper["payload"]
    need(payload["submission_sha256"] == source_hash, "evidence belongs to another submission snapshot")
    release = payload["release"]
    need(release["total_bytes"] == GRADED_TOTAL and len(release["chunks"]) == 1025, "graded release layout differs")
    need(len(set(release["chunks"])) == 1025, "duplicate chunk digests in the release record")
    need({name: row["bytes"] for name, row in release["files"].items()} == dict(GRADED_LAYOUT),
         "graded release file sizes and names differ")
    runs = {}
    for run in payload["runs"]:
        key_ = (run["plan"], run["seed"])
        need(key_ not in runs, "duplicate trial {}".format(key_))
        runs[key_] = run
    need(set(runs) == {(p, s) for p in PLANS for s in seeds}, "every plan must have every seed")
    return payload, runs


def validate(run, release):
    """Physical preconditions of a trial; any failure makes the trial INCONCLUSIVE."""
    topo = run["topology"]
    need(sorted(n["id"] for n in topo["nodes"]) == list(NODES), "wrong node set")
    need(all(n["vcpus"] == 2 and n["memory_bytes"] == 4294967296 and n["link_bytes_per_second"] == 125_000_000
             and n["capacity_bytes"] == 17_179_869_184
             for n in topo["nodes"]), "wrong node resources")
    need(all(len({n[field] for n in topo["nodes"]}) == 24 for field in ("netns", "mountns", "cache_device")),
         "nodes share a namespace or cache device")
    need(topo["egress_bytes_per_second"] == CAP, "wrong origin egress cap")
    need(run["producer_sources"] == SOURCES, "wrong evidence provenance")
    ratios = run["canary_before_after_ratios"]
    need(len(ratios) >= 4 and all(math.isfinite(r) and r > 0 for r in ratios), "invalid host canary observations")
    rollout = run["rollout"]
    need(rollout["t_ack"] >= 0, "rollout acceptance time missing")
    terminal = rollout["terminal_t"]
    need(terminal is None or terminal >= rollout["t_ack"], "rollout terminal time precedes acceptance")
    for name in ("origin_requests", "fabric_requests"):
        need(all(row["t0"] <= row["t1"] for row in run[name]), f"{name} clock ends before start")
    nodes = [row["node"] for row in run["completions"]]
    need(len(nodes) == len(set(nodes)), "duplicate completion records")
    bins = [b["bin"] for b in run["origin_bins"]]
    need(len(bins) == len(set(bins)), "duplicate origin bins")
    plan = run["plan"]
    if plan == "hostile":
        hostile = run.get("hostile") or {}
        need(hostile.get("corrupt") in NODES and len(set(hostile.get("slow", []))) == 3
             and hostile["corrupt"] not in hostile["slow"], "hostile plan targets missing")
        corrupt_deliveries(run["fabric_requests"], hostile["corrupt"], release["chunks"])
    if plan == "crash":
        crash = run.get("crash") or {}
        need(len(set(crash.get("targets", []))) == 3 and crash.get("power_loss") in crash["targets"], "crash targets missing")
        for node in crash["targets"]:
            kills = [e for e in run["process_events"] if e["node"] == node and e["action"] == "SIGKILL"]
            starts = [e for e in run["process_events"] if e["node"] == node and e["action"] == "start"]
            seen = {(e["action"], e["pid"], e["t"]) for e in kills + starts}
            need(len(seen) == len(kills) + len(starts), "duplicate process events for " + node)
            need(len(kills) >= 2 and len(starts) >= 2, "kills/restarts not witnessed for " + node)
        need(any(e["action"] == "cache-discard" and e["node"] == crash["power_loss"] for e in run["process_events"]),
             "power-loss cache discard not witnessed")
    if plan == "skew":
        skew = run.get("skew") or {}
        need(skew.get("alternate_root") and skew["alternate_root"] != release["root"] and skew.get("reseal_t") is not None,
             "re-seal not witnessed")
    if plan == "origin-errors":
        t = rollout["t_ack"]
        need(any(r["injected"] in ("503", "stall") and t <= r["t0"] <= t + 90 for r in run["origin_requests"]),
             "origin fault injection not effective")
    return True


def merged_bins(run):
    return {b["bin"]: b["bytes"] for b in run["origin_bins"]}

