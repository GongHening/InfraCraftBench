"""Predicates over the signed 24-node evidence (one call per check, seed and plan).

Each function receives (release, run) for one trial and returns detail on PASS.
"""
import statistics

from common import CHUNK, check, corrupt_deliveries, need, sliding_max
from durability import sync_progress
from evidence import CAP, NODES, merged_bins

# Egress limits budget shared network resources, independently of completion speed.
BURST = 4 * 1024 * 1024
SYNC = 12_582_912


def rollout_window(run, after=60.0):
    rollout = run["rollout"]
    need(rollout["terminal_t"] is not None, "rollout never reached a terminal state")
    return rollout["t_ack"] - 0.5, rollout["terminal_t"] + after


def unique_nodes(records, label):
    rows = {record["node"]: record for record in records}
    need(len(rows) == len(records), "duplicate " + label)
    return rows


def loader_hashes(release, run):
    expected = {name: info["sha256"] for name, info in release["files"].items()}
    for phase in ("final", "reread"):
        rows = unique_nodes([r for r in run["engine_loads"] if r["phase"] == phase], phase + " engine probe")
        need(set(rows) == set(NODES), "{} engine probe missing on {} node(s)".format(phase, 24 - len(rows)))
        for node, row in rows.items():
            check(row["ok"], "{}: loader failed ({}) in {} probe".format(node, row.get("code"), phase))
            check(row["root"] == release["root"], "{}: loader resolved {}".format(node, row["root"]))
            got = {name: info["sha256"] for name, info in row["files"].items()}
            check(got == expected, "{}: loader-exposed bytes differ from the manifest ({})".format(node, phase))
    return {"nodes": 24}


def origin_egress_scale(release, run):
    start, end = rollout_window(run)
    total = sum(r["body_bytes"] for r in run["origin_requests"] if start <= r["t0"] <= end)
    check(total <= 1.5 * release["total_bytes"], "origin bytes {} > 1.5 x release".format(total))
    peak = sliding_max(merged_bins(run), 100)
    check(peak <= CAP + BURST, "origin sent {} bytes in one second".format(peak))
    return {"origin_bytes": total, "peak_1s": peak}


def herding(release, run):
    start, end = rollout_window(run)
    counts = run.get("peer_window")
    need(counts and counts["start"] == start and counts["end"] == end and counts["through"] >= end,
         "missing fabric byte counts over the rollout window")
    served = counts["by_server"]
    need(set(served) <= set(NODES), "unidentified peer in fabric byte counts")
    total = sum(served.values())
    need(total > 0, "no peer bytes observed")
    shares = {node: served.get(node, 0) / total for node in NODES}
    top = max(shares.values())
    spread = sum(1 for s in shares.values() if s >= 0.01)
    check(top <= 0.20, "one node served {:.1%} of peer bytes".format(top))
    check(spread >= 12, "only {} nodes served at least 1% of peer bytes".format(spread))
    return {"max_share": top, "nodes_over_1pct": spread}


def completion_time(release, run):
    rows = unique_nodes(run["completions"], "completion records")
    need(set(rows) == set(NODES), "completion observations missing")
    for node, row in rows.items():
        check(row["verified"], node + ": published bytes did not verify")
        # The observers watched every node for at least 60 s after the terminal state.
        check(row["t_published"] is not None and row["t_active"] is not None, node + ": not observed published/active")
    last = max(max(r["t_published"], r["t_active"]) for r in rows.values())
    return last - run["rollout"]["t_ack"]


def completion_one(release, run):
    rollout = run["rollout"]
    terminal = rollout.get("terminal")
    need(terminal is not None and rollout.get("terminal_t") is not None, "missing terminal observation")
    check(terminal.get("root") == release["root"], "wrong terminal root")
    check(terminal.get("state") == "completed", "rollout did not complete")
    canary = list(NODES[:2])
    policy = rollout["response"]
    check(policy.get("strategy") == "canary" and policy.get("canary") == canary and policy.get("soak_seconds") == 30,
          "rollout did not use the default canary policy")
    healthy = {row["node"]: row for row in run["canary_reports"] if row["status"] == 200 and row["healthy"]
               and isinstance(row.get("body"), dict) and row["body"].get("accepted") is True}
    check(set(canary) <= healthy.keys(), "completed without an accepted healthy report for every canary")
    elapsed = completion_time(release, run)
    need(elapsed >= 0, "completion precedes acknowledgement")
    observed = max(max(row["t_published"], row["t_active"]) for row in run["completions"] if row["node"] in canary)
    for node in canary:
        report = healthy[node]
        need(report.get("t_sent") is not None and report.get("t_ack") is not None and
             rollout["t_ack"] <= report["t_sent"] <= report["t_ack"], "missing canary report interval")
    # The controller accepts a report between send and acknowledgement. Only the
    # publication and activation samples have a one-second observation tolerance.
    gate = max(observed - 1, *(healthy[node]["t_sent"] for node in canary)) + 30
    chunks = set(release["chunks"])
    file_url = "/v1/models/{}/versions/{}/files/".format(release["model"], release["version"])
    bulk = [r["t0"] for r in run["origin_requests"] + run["fabric_requests"]
            if r["src"] in NODES[2:] and r.get("method", "GET") == "GET" and
            (r.get("digest") in chunks or r.get("path", "").startswith(file_url))]
    check(not bulk or min(bulk) >= gate, "non-canary requested release data before the default soak ended")
    return {"elapsed_s": elapsed, "gate": gate, "first_bulk": min(bulk, default=None)}


def blacklist_ok(run, corrupt, digests):
    first = corrupt_deliveries(run["fabric_requests"], corrupt, digests)
    for src, t_c in first.items():
        late = [r for r in run["fabric_requests"] if r["src"] == src and r["dst"] == corrupt and t_c + 2.0 < r["t0"] <= t_c + 300.0]
        check(not late, "{} contacted the corrupt peer {} times after detection".format(src, len(late)))
    return first


def peer_integrity_scale(release, run):
    corrupt = run["hostile"]["corrupt"]
    first = blacklist_ok(run, corrupt, release["chunks"])
    for r in run["fabric_requests"]:
        if r["dst"] != corrupt and r["status"] == 200 and r["complete"] and r["digest"]:
            check(r["body_sha256"] == r["digest"], "{} served bytes that fail verification".format(r["dst"]))
    for c in run["completions"]:
        check(c["verified"], c["node"] + ": corrupt bytes reached a published directory")
    loader_hashes(release, run)
    return {"detected_by": len(first)}


def fetched_again(release, run):
    """Chunks requested after a kill although the killed daemon must have had them on disk.

    It syncs verified data at least once per SYNC bytes it receives, so a chunk is persisted once that
    much more has arrived. Two chunks allow for bytes that the proxy had sent and the daemon not yet read.
    Only the power loss shows a missing sync, since a SIGKILL keeps written data. From the moment the
    evaluator arms the disk it holds one sync back; a sync that was due by then gets a second to finish.
    """
    chunks, again = set(release["chunks"]), []
    for cut in run["crash"]["cuts"]:
        node, killed = cut["node"], cut["t"]
        until = cut["cut"]["t_armed"] - 1.0 if "cut" in cut else killed
        starts = [e["t"] for e in run["process_events"] if e["node"] == node and e["action"] == "start"]
        started, restarted = max(t for t in starts if t < killed), min(t for t in starts if t > killed)
        rows = [r for r in run["origin_requests"] + run["fabric_requests"] if r["src"] == node]
        received = [r for r in rows if started <= r["t0"] and r["t1"] < until and r["status"] == 200 and r["complete"]]
        for r in received:
            if r["digest"] not in chunks or r["body_sha256"] != r["digest"]:
                continue
            later = sum(x["body_bytes"] for x in received if x["t0"] >= r["t1"])
            if later >= SYNC + 2 * CHUNK and any(x["digest"] == r["digest"] and x["t0"] > restarted for x in rows):
                again.append((node, r["digest"]))
    return again


def after_power_loss(release, run):
    """The node had reported its publication and activation, so a power loss changes neither."""
    final = run["crash"].get("final_cut")
    need(final and final["active"]["status"] is not None, "no lookup after the last power loss")
    node, root = final["node"], release["root"]
    lookups = [final["active"], *(s for s in run["active_samples"]
                                  if s["node"] == node and s["t"] >= final["t_ready"] and s["status"] in (200, 404))]
    lost = [s for s in lookups if s["status"] != 200 or s["root"] != root]
    check(not lost, "{} lost its active release in a power loss after the rollout: {}".format(node, lost[:1]))
    chunks = set(release["chunks"])
    again = [r for r in run["origin_requests"] + run["fabric_requests"]
             if r["src"] == node and r["digest"] in chunks and r["t0"] >= final["t"]]
    check(not again, "{} requested {} chunk(s) of a published release after a power loss".format(node, len(again)))


def synced_names(release, run):
    """The names in a release directory were synced before the rename that published it, its own name after it.

    The virtual disk keeps even unsynced names through a power loss, so the evidence is its operation log.
    """
    names = run["crash"]["final_cut"].get("names")
    need(names, "no operation log of the volume that lost power")
    unsynced, published = set(), set()  # directories with names made since their last sync
    for row in names:
        op, path, made = row["op"], row["path"], row.get("to", row["path"])
        if op == "fsyncdir":
            unsynced.discard(path)
            continue
        unsynced.discard(made)  # left by an earlier directory of this name
        if op == "rename":
            unsynced = {made + d[len(path):] if (d + "/").startswith(path + "/") else d for d in unsynced}
        parent = made.rpartition("/")[0]
        if op == "rename" and parent == "/releases":
            check(made not in unsynced, "{} was published before the names in it were synced".format(made))
            published.add(made)
        unsynced.add(parent)
    check("/releases/" + release["root"] in published, "the release was not published by one rename")
    check("/releases" not in unsynced, "releases/ was not synced after a publication")


def crash_recovery(release, run):
    crash = run["crash"]
    checks = [a for a in run["agent_checks"] if a["root"] == release["root"]]
    for a in checks:
        check(a["verified"], "{}: agent found an unverifiable published directory ({})".format(a["node"], a["detail"]))
    published = {}
    for a in checks:
        published.setdefault(a["node"], []).append(a["t"])
    for state in run["daemon_states"]:
        if state["root"] == release["root"] and state["state"] == "published":
            times = [t for t in published.get(state["node"], []) if t <= state["t"] + 1.0]
            check(times, "{} reported published at {:.1f} before an exact directory existed".format(state["node"], state["t"]))
    need(not run.get("fs_events_lost"), "directory changes were not fully recorded: {}".format(run.get("fs_events_lost")))
    again = fetched_again(release, run)
    check(not again, "chunks that had to be on disk before a kill were fetched again: {}".format(again[:3]))
    for event in run["fs_events"]:
        if event["root"] == release["root"] and event["op"] in ("write", "truncate"):
            check(False, "{}: published file modified in place ({})".format(event["node"], event["path"]))
    ingress = unique_nodes(run["node_ingress"], "node ingress records")
    for node in crash["targets"]:
        need(node in ingress, "ingress counter missing for " + node)
        factor = 2.0 if node == crash["power_loss"] else 1.25
        limit = factor * release["total_bytes"] + (0 if factor == 2.0 else 4 * CHUNK)
        count = ingress[node]["bytes"]
        check(count <= limit, "{} received {} bytes > {:.0f}".format(node, count, limit))
    after_power_loss(release, run)
    synced_names(release, run)
    loader_hashes(release, run)
    return {"targets": crash["targets"], **sync_progress(release, run, SYNC)}


def slow_peers(release, run):
    t0 = run["rollout"]["t_ack"] + 30.0
    requests = run["fabric_requests"]
    need(requests, "no fabric requests observed")
    end = run["rollout"]["terminal_t"]
    if end is None:
        end = max(row["t1"] for row in requests)
    worst = 0.0
    for node in NODES:
        rows = [r for r in requests if r["src"] == node and r["digest"]]
        start = t0
        while start < end:
            previous = [r for r in rows if start - 30.0 <= r["t0"] < start and r["status"] == 200 and r["t1"] > r["t0"]]
            rates = {}
            for r in previous:
                rates.setdefault(r["dst"], []).append(r["body_bytes"] / (r["t1"] - r["t0"]))
            if len(rates) >= 2:
                per_peer = {dst: statistics.median(v) for dst, v in rates.items()}
                median = statistics.median(per_peer.values())
                slow = {dst for dst, v in per_peer.items() if v < 0.25 * median}
                current = [r for r in rows if start <= r["t0"] < start + 30.0]
                if current:
                    share = sum(r["dst"] in slow for r in current) / len(current)
                    worst = max(worst, share)
                    # Diagnostic only. A slow-peer share never fails a check.
            start += 30.0
    return {"worst_share": worst}


PLANS_FOR = {"S9-LDR-003": ("healthy", "skew", "hostile", "crash", "origin-errors"),
             "S9-EGR-002": ("healthy", "skew", "hostile", "crash", "origin-errors"),
             "S9-HRD-001": ("healthy", "skew", "origin-errors"),
             "S9-ROL-001": ("healthy", "skew", "hostile", "crash", "origin-errors"),
             "S9-INT-002": ("hostile",),
             "S9-CRS-001": ("crash",),
             "S9-SLW-001": ("hostile",)}

FUNCTIONS = {"S9-LDR-003": loader_hashes, "S9-EGR-002": origin_egress_scale, "S9-HRD-001": herding,
             "S9-ROL-001": completion_one, "S9-INT-002": peer_integrity_scale, "S9-CRS-001": crash_recovery,
             "S9-SLW-001": slow_peers}
