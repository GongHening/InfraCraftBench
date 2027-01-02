# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Prometheus samples and independent observations for the Bramble metrics card."""
from collections import Counter
import json
import math
import re

from common import check, need

SCHEMA = {
    "origin": {
        "bramble_origin_egress_bytes_total": ("counter", {"node"}),
        "bramble_origin_requests_total": ("counter", {"route", "code"}),
        "bramble_origin_egress_limit_bytes_per_second": ("gauge", set()),
    },
    "controller": {
        "bramble_rollout_nodes": ("gauge", {"rollout", "state"}),
        "bramble_rollouts_total": ("counter", {"result"}),
    },
    "node": {
        "bramble_daemon_ingress_bytes_total": ("counter", {"node", "source"}),
        "bramble_daemon_peer_egress_bytes_total": ("counter", {"node"}),
        "bramble_daemon_chunk_verify_failures_total": ("counter", {"node", "source"}),
        "bramble_daemon_peer_blacklisted": ("gauge", {"node", "peer"}),
        "bramble_daemon_retries_total": ("counter", {"node", "target"}),
        "bramble_daemon_cache_bytes": ("gauge", {"node", "kind"}),
        "bramble_daemon_cache_capacity_bytes": ("gauge", {"node"}),
        "bramble_daemon_leases": ("gauge", {"node"}),
        "bramble_daemon_release_chunks": ("gauge", {"node", "root", "state"}),
    },
}
FAMILIES = set().union(*SCHEMA.values())
TERMINAL = ("completed", "rolled_back", "failed")
STATES = ("pending", "downloading", "blocked", "published", "active", "rolled_back", "failed")
LABEL = re.compile(r'\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*("(?:[^"\\]|\\[n"\\])*")\s*(?:,|$)')
SAMPLE = re.compile(r'([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(?:\{(.*)\})?\s+(\S+)(?:\s+-?[0-9]+)?')


def parse_metrics(text):
    """Parse only the prescribed families. Other application metrics are unrestricted."""
    types, values = {}, {}
    for line in map(str.strip, text.splitlines()):
        if not line:
            continue
        if line.startswith("#"):
            parts = line[1:].split()
            if len(parts) >= 2 and parts[0] == "TYPE" and parts[1] in FAMILIES:
                check(len(parts) == 3 and parts[1] not in types, "invalid or repeated TYPE " + parts[1])
                types[parts[1]] = parts[2]
            continue
        if re.split(r'[\s{]', line, 1)[0] not in FAMILIES:
            continue
        match = SAMPLE.fullmatch(line)
        check(match, "invalid metric sample " + line[:120])
        name, raw, value = match.groups()
        labels, raw = {}, (raw or "").strip()
        while raw:
            pair = LABEL.match(raw)
            check(pair and pair[1] not in labels, "invalid or repeated label for " + name)
            try:
                labels[pair[1]] = json.loads(pair[2])
            except ValueError:
                check(False, "invalid label value for " + name)
            raw = raw[pair.end():].lstrip()
        key = name, tuple(sorted(labels.items()))
        check(key not in values, "duplicate series " + name)
        try:
            number = float(value)
        except ValueError:
            check(False, "non-numeric sample " + name)
        check(math.isfinite(number) and number >= 0, "negative or non-finite sample " + name)
        values[key] = number
    return types, values


def metric(values, name, default=None, **labels):
    key = name, tuple(sorted(labels.items()))
    check(key in values or default is not None, "metric {}{} missing".format(name, labels))
    return values.get(key, default)


def series(obs, component, snapshot, previous=None):
    kind = component if component in ("origin", "controller") else "node"
    check(snapshot["status"] == 200, component + ": /metrics failed")
    types, values = parse_metrics(snapshot["text"])
    schema = SCHEMA[kind]
    for name, (metric_type, _) in schema.items():
        check(types.get(name) == metric_type, f"{component}: {name} missing or not a {metric_type}")
    nodes = set(obs["nodes"])
    allowed = {
        "node": nodes | {"unknown", "controller"} if kind == "origin" else {component},
        "peer": nodes - {component}, "route": {"manifest", "chunk", "file", "admin", "other"},
        "result": TERMINAL, "kind": {"published", "staging"}, "source": {"origin", "peer"},
        "target": {"origin", "peer"}, "rollout": {r.get("id") for r in obs["rollouts"]},
        "root": {r["root"] for r in obs["releases"].values()},
        "state": STATES if kind == "controller" else {"verified", "total"},
    }
    for (name, labels), value in values.items():
        if name not in schema:
            continue
        check(set(dict(labels)) == schema[name][1], f"{component}: wrong label set for {name}")
        for label, v in labels:
            valid = re.fullmatch("[1-5][0-9]{2}", v) if label == "code" else v in allowed[label]
            check(valid, f"{component}: invalid {label} for {name}")
        if name == "bramble_daemon_peer_blacklisted":
            check(value in (0, 1), "blacklist gauge must be 0 or 1")
    for key, value in (previous or {}).items():
        if key[0] in schema and schema[key[0]][0] == "counter":
            check(values.get(key, 0) >= value, f"{component}: counter decreased for {key[0]}")
    return values


def controller_counts(obs, values, at):
    outcomes = Counter()
    for info in obs["rollouts"]:
        if info.get("status") != 201 or info.get("terminal_t") is None or info["terminal_t"] > at:
            continue
        outcomes[info["terminal"]] += 1
        nodes = info["final"].get("nodes")
        check(isinstance(nodes, list) and len(nodes) == len(obs["nodes"]), "missing terminal node states")
        states = Counter(n.get("state") for n in nodes if isinstance(n, dict))
        check(set(states) <= set(STATES) and sum(states.values()) == len(nodes), "invalid terminal node state")
        if info["terminal"] == "completed":
            check(states["active"] == len(nodes), "completed rollout without every node active")
        for state in STATES:
            observed = metric(values, "bramble_rollout_nodes", 0, rollout=info["id"], state=state)
            check(observed == states[state], f"{info['id']}: wrong node count for {state}")
    for outcome in TERMINAL:
        observed = metric(values, "bramble_rollouts_total", 0, result=outcome)
        check(observed == outcomes[outcome], "wrong rollout count for " + outcome)


def node_gauges(node, values, snapshot):
    for kind in ("published", "staging"):
        measured = metric(values, "bramble_daemon_cache_bytes", node=node, kind=kind)
        bounds = [sample[kind] for sample in snapshot["disk"]]
        check(min(bounds) <= measured <= max(bounds), f"{node}: wrong {kind} cache byte count")
    for root, chunks in snapshot["chunks"].items():
        for state in ("total", "verified"):
            value = metric(values, "bramble_daemon_release_chunks", node=node, root=root, state=state)
            check(value == chunks, f"{node}: {root} has wrong {state} chunk count")
    count = snapshot["leases"]
    need(count is not None, node + ": lease observation missing")
    check(metric(values, "bramble_daemon_leases", node=node) == count, node + ": wrong lease count")


def requests(obs, probe):
    """Count controlled requests made between two scrapes on a quiescent origin."""
    before = series(obs, "origin", probe["before"])
    after = series(obs, "origin", probe["after"], before)
    expected = Counter((row["route"], str(row["status"])) for row in probe["responses"])
    need(expected, "no origin request observations")
    for (route, code), count in expected.items():
        labels = {"route": route, "code": code}
        delta = (metric(after, "bramble_origin_requests_total", **labels)
                 - metric(before, "bramble_origin_requests_total", 0, **labels))
        # The controller can issue additional direct origin requests, including health polls.
        check(delta >= count, f"origin did not count {count} {route} {code} requests")
