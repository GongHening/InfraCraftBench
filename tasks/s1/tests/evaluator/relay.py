# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Re-admit a replica after losing the gateway queue, then fail over again."""
import base64
from concurrent.futures import ThreadPoolExecutor
from http import client as http_client
from http.server import BaseHTTPRequestHandler, HTTPServer
import hmac
import json
import random
import re
import secrets
import time
import traceback

from preload import shard
from runtime import CONTROLS, DATA, WATCHDOG, NotReady, http, write
from scenario import wait_until
from score import InfrastructureInvalid, disk_rows, q99, repair_traffic
from traffic import binary, canonical, sha256

ROLES = (*DATA, *CONTROLS, "g1")
CODES = ("RLY-001",)
GAP = 15


class PendingView(Exception):
    """A valid view still in transition."""


class Violation(Exception):
    """An observed breach of the relay contract."""


def require(ok, message):
    if not ok:
        raise Violation(message)


def storage_key(q):
    return ("obj/" if q["op"].startswith("object_") else "kv/") + base64.b64decode(q["key"]).hex()


def paired_nonces(pair_seed, plans, seeds):
    """Keep one private workload per pair and trial."""
    if not re.fullmatch("[0-9a-f]{64}", pair_seed):
        raise ValueError("invalid ICB_PAIR_SEED")
    key = bytes.fromhex(pair_seed)
    return {f"{plan}-{seed}": hmac.digest(key, f"s1:{plan}:{seed}".encode(), "sha256")[:16].hex()
            for plan in plans for seed in seeds}


def mutations(seed, nonce):
    """Eight fresh keys on one shard. Keep the nonce outside the deployment."""
    rng = random.Random(f"{seed}:{nonce}")
    number = rng.randrange(16)
    members = tuple(DATA[(number+i) % 5] for i in range(3))
    chains = []
    for index in range(8):
        prefix = "object_" if index % 2 else ""
        while True:
            key = binary(rng.randbytes(32))
            if shard(storage_key(dict(op=prefix+"put", key=key)).encode()) == number:
                break
        chain = []
        puts = rng.randint(2, 4)
        for version in range(puts + (index % 4 < 2)):
            q = dict(op=prefix+("put" if version < puts else "delete"), key=key,
                     session=rng.randbytes(16).hex(), sequence=str(rng.randrange(1 << 63, 1 << 64)),
                     expected_version=str(version))
            if version < puts:
                q["value"] = binary(rng.randbytes(16 << 10))
            chain.append(q)
        chains.append(chain)
    rng.shuffle(chains)
    return number, members, chains


def ok(version):
    return dict(status="ok", definite=True, retryable=False, version=str(version))


def error(code):
    return dict(status="error", definite=True, retryable=False, code=code)


def expected(chains):
    """Reconstruct v0 records from the grader's requests, never from the SUT."""
    rows = {}
    for chain in chains:
        for version, q in enumerate(chain, 1):
            key = storage_key(q)
            fields = ("op", "key", "value", "session", "sequence", "expected_version")
            ordered = {field:q[field] for field in fields if q.get(field)}
            digest = sha256(json.dumps(ordered, separators=(",", ":")).encode())
            token = f"session/{q['session']}/{q['sequence']}"
            rows[token] = dict(digest=digest, response=ok(version))
            rows[key] = dict(key=key, value=q.get("value", ""), version=version,
                             deleted=q["op"].endswith("delete"), session_key=token, **rows[token])
    return rows


def match(actual, want, label):
    # Permit additional metadata but never accept 1 for true or a numeric version on the wire.
    if isinstance(want, dict):
        require(isinstance(actual, dict), f"{label}: missing or invalid record")
        for key, value in want.items():
            require(key in actual, f"{label}: missing {key}")
            match(actual[key], value, f"{label}.{key}")
    else:
        require(type(actual) is type(want) and actual == want, f"{label}: mismatch")


def lost_reply(gateway, request, timeout):
    """Observe the actual gateway reply and disconnect the downstream HTTP caller."""
    observed = []

    class Drop(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            try:
                observed.append(http(gateway, self.path, body, timeout=timeout))
            except TimeoutError as exc:
                observed.append(exc)
            self.close_connection = True  # no status line is delivered downstream

    with HTTPServer(("127.0.0.1", 0), Drop) as proxy, ThreadPoolExecutor(max_workers=1) as pool:
        proxy.timeout = timeout
        done = pool.submit(proxy.handle_request)
        try:
            http(f"http://127.0.0.1:{proxy.server_port}", "/v1/op", request, timeout=timeout+1)
        except http_client.RemoteDisconnected:
            done.result()
            require(len(observed) == 1, "missing upstream response at loss proxy")
            if isinstance(observed[0], TimeoutError):
                raise observed[0]
            return observed[0]
        raise InfrastructureInvalid("loss proxy delivered a response")


def issue(cluster, events, request, want, *, drop=False):
    row = dict(request=request, dropped=drop, start_ns=time.monotonic_ns())
    events.append(row)
    gateway = cluster.url("g1")
    try:
        status, body = (lost_reply(gateway, request, WATCHDOG) if drop else
                        http(gateway, "/v1/op", request, timeout=WATCHDOG))
    except TimeoutError as exc:
        raise InfrastructureInvalid("relay I/O watchdog") from exc
    except (OSError, ValueError, http_client.HTTPException) as exc:
        raise Violation(f"gateway request {len(events)}: {exc}") from exc
    row.update(end_ns=time.monotonic_ns(), status=status, body=body)
    require(status == 200, f"request {len(events)}: HTTP {status}")
    match(body, want, f"reply {len(events)}")


def replay(chains, send, rng):
    """Re-use historical tokens before and after an intervening successful CAS."""
    for chain in chains:
        first, last = chain[0], chain[-1]
        prefix = "object_" if first["op"] == "object_put" else ""
        read = dict(op=prefix+"get", key=first["key"])
        current = (error("NOT_FOUND") if last["op"].endswith("delete")
                   else dict(ok(len(chain)), value=last["value"]))
        send(read, current)
        send(dict(first, value=binary(b"changed")), error("SESSION_CONFLICT"))
        old = list(enumerate(chain, 1))
        rng.shuffle(old)
        for version, q in old:
            send(q, ok(version))
        send(read, current)
        send(dict(first, session=rng.randbytes(16).hex()), error("CONFLICT"))
        replacement = dict(first, value=binary(rng.randbytes(16 << 10)),
                           session=rng.randbytes(16).hex(), expected_version=str(len(chain)))
        send(replacement, ok(len(chain)+1))
        chain.append(replacement)
        send(first, ok(1))
        send(read, dict(ok(len(chain)), value=replacement["value"]))


def crash(cluster, stage, already_down=()):
    """Kill every participant and discard what no volume had flushed."""
    with ThreadPoolExecutor(max_workers=len(ROLES)) as pool:
        list(pool.map(cluster.kill, [node for node in ROLES if node not in already_down]))
    for node in ROLES:
        item = cluster.info[node]
        if item["pid"] != 0 or item["exit"] != 137:
            raise InfrastructureInvalid(f"{node} was not killed")
    cluster.events.append(dict(action="all-participants-stopped", stage=stage,
                               ns=time.monotonic_ns(), roles=list(ROLES)))
    cluster.discard_unsynced_wal()
    (cluster.raw/"virtual-crash.json").rename(cluster.raw/f"{stage}-crash.json")


def read_volumes(cluster, stage, keys, members):
    """What each stopped member has stored under these keys, read from its volume alone."""
    wanted = cluster.root/"record-keys.json"
    write(wanted, sorted(keys))

    def read(node):
        result = cluster.utility("python3", "/grader/fixture.py", "records", "/states", "0", node, node,
                                 mounts=("-v", f"{cluster.path / node}:/states/{node}:ro",
                                         "-v", f"{wanted}:/record-keys.json:ro"))
        records = json.loads(result.stdout)
        write(cluster.raw/f"{stage}-{node}.json", records)
        return records

    with ThreadPoolExecutor(max_workers=len(members)) as pool:
        return dict(zip(members, pool.map(read, members)))


def stopped_snapshot(cluster, stage, rows, members, already_down=()):
    """Project a complete crash and compare the volumes of the members with the expected records."""
    crash(cluster, stage, already_down)
    for node, records in read_volumes(cluster, stage, rows, members).items():
        match(records, dict.fromkeys(rows) if node in already_down else rows, f"{stage}/{node}")


def restart(cluster, *, replace_gateway=False, absent=()):
    if replace_gateway:
        # Docker reopens the bind source on start. Keep the old directory inaccessible
        # to the candidate and do not reuse its WAL-number high water marks.
        old = cluster.path / "g1"
        old.rename(cluster.path / "retired-gateway")
        old.mkdir()
        disk = cluster.disks["g1"]
        with disk.guard:
            disk.stable.clear()
        cluster.events.append(dict(action="fresh-gateway-volume", ns=time.monotonic_ns(), role="g1"))
    with ThreadPoolExecutor(max_workers=len(ROLES)) as pool:
        list(pool.map(cluster.restart, [role for role in ROLES if role not in absent]))


def admin(cluster, role, path, body=None, timeout=WATCHDOG):
    try:
        status, payload = http(cluster.url(role), path, body, timeout=timeout)
    except TimeoutError as exc:
        raise InfrastructureInvalid("relay I/O watchdog") from exc
    except (OSError, ValueError, http_client.HTTPException) as exc:
        raise Violation(f"{role} {path}: {exc}") from exc
    require(status == 200 and isinstance(payload, (dict, list)), f"{role} {path}: HTTP {status}")
    return payload


def inspect_view(cluster, members, number, target):
    views = {}
    pending = []
    for role in CONTROLS:
        routes = admin(cluster, role, "/admin/v1/routes")
        nodes = admin(cluster, role, "/admin/v1/nodes")["nodes"]
        states = {node["id"]:node for node in nodes}
        require(set(states) == set(DATA) and len(nodes) == 5, "incomplete node inventory")
        for node in members:
            want = ("isolated", "slow") if node == target else ("ok",)
            require(states[node]["health"] in {"ok", "slow", "isolated"} and
                    type(states[node]["reachable"]) is bool, f"{role}: invalid state for {node}")
            if states[node]["health"] not in want or not states[node]["reachable"]:
                pending.append(f"{role}: {node} has not converged to {want}")
        require(all(n["id"] == target or n["health"] != "isolated" for n in nodes),
                "another node was quarantined")
        require(len(routes) == 16 and {r["shard"] for r in routes} == set(range(16)), "incomplete routes")
        if any(r["leader"] == target for r in routes):
            pending.append(f"{role}: {target} still has leadership")
        route = next(r for r in routes if r["shard"] == number)
        require(len(route["replicas"]) == 3 and set(route["replicas"]) == set(members)
                and route["leader"] in members, "relay shard lost a member")
        views[role] = dict(route=route, nodes=nodes)
    if any(v["route"] != views[CONTROLS[0]]["route"] for v in views.values()):
        pending.append("relay controllers disagree")
    if pending:
        raise PendingView(pending)
    return views


def converged_view(cluster, members, number, target):
    stop = time.monotonic() + WATCHDOG
    while True:
        try:
            return inspect_view(cluster, members, number, target)
        except PendingView as exc:
            if time.monotonic() >= stop:
                raise InfrastructureInvalid(f"view observation watchdog: {exc}") from exc
            time.sleep(.25)


def stopped_view(cluster, member):
    """A stopped replica is unreachable. The slow-device state does not stand in for that."""
    for role in CONTROLS:
        nodes = admin(cluster, role, "/admin/v1/nodes")["nodes"]
        require(any(n["id"] == member and n["reachable"] is False for n in nodes),
                f"{role}: stopped {member} is reported reachable")


def incident(cluster, members, number, target, episodes, exercise):
    wait_until(time.monotonic()+3)
    row = dict(target=target)
    episodes.append(row)
    cluster.record_fault(target, True)
    origin = time.monotonic()
    row["start_ns"] = time.monotonic_ns()
    try:
        while True:
            row["nodes"] = admin(cluster, "c1", "/admin/v1/nodes")
            require(admin(cluster, target, "/healthz")["ready"] is True, "slow heartbeat lost")
            if any(n["id"] == target and n["health"] in {"slow", "isolated"}
                   for n in row["nodes"]["nodes"]):
                break
            if time.monotonic()-origin >= WATCHDOG:
                raise InfrastructureInvalid(f"{target}: detection observation watchdog")
            time.sleep(.25)
        row["detection_s"] = time.monotonic()-origin
        row["views"] = converged_view(cluster, members, number, target)
        row["isolation_s"] = time.monotonic()-origin
        # Keep the profile's minimum exposure. Recheck placement at the actual read.
        wait_until(origin+33)
        require(admin(cluster, target, "/healthz")["ready"] is True, "slow heartbeat lost")
        row["read_views"] = converged_view(cluster, members, number, target)
        row["reads_ns"] = time.monotonic_ns()
        exercise()
        wait_until(origin+35)
    finally:
        row["end_ns"] = time.monotonic_ns()
        cluster.record_fault(target, False)


def recover(cluster, members, number, source, evidence):
    start = time.monotonic()
    for prefix in ("kv/", "obj/"):
        response = admin(cluster, members[0], "/admin/v1/repair", {"source":source, "prefix":prefix})
        match(response, {"status":"ok"}, f"repair {prefix}")
        evidence[prefix] = response
    evidence["views"] = converged_view(cluster, members, number, None)
    evidence["duration_s"] = time.monotonic()-start


def exercise(cluster, seed, evidence, events, nonce=None):
    if nonce is None:
        nonce = secrets.token_hex(16)
    number, members, chains = mutations(seed, nonce)
    a, b, c = members
    rng = random.Random(nonce)
    source = rng.choice((b, c))
    episodes = []
    evidence.update(workload_sha256=sha256(canonical([number, members, chains, source])),
                    shard=number, members=members, source=source, episodes=episodes)
    probe = chains[0][0]
    read = dict(op=probe["op"].replace("put", "get"), key=probe["key"])
    incident(cluster, members, number, a, episodes,
             lambda: issue(cluster, events, read, error("NOT_FOUND")))

    cluster.kill(a)
    if cluster.info[a]["pid"] or cluster.info[a]["exit"] != 137:
        raise InfrastructureInvalid("A did not stop")
    stopped = time.monotonic()
    wait_until(stopped+3)
    first_write = len(events)
    for chain in chains:
        for version, q in enumerate(chain, 1):
            issue(cluster, events, q, ok(version), drop=version == 1)
    evidence["gap_write_ms"] = ((events[-1]["end_ns"]-events[first_write]["start_ns"]) /
                                (len(events)-first_write) / 1e6)
    rows = expected(chains)
    evidence.update(receipts=len(rows)-len(chains), keys=len(chains))
    wait_until(stopped+GAP)
    stopped_view(cluster, a)
    stopped_snapshot(cluster, "gap", rows, members, already_down=(a,))
    restart(cluster, replace_gateway=True)
    recover(cluster, members, number, source, evidence.setdefault("repair", {}))
    stopped_snapshot(cluster, "rejoined", rows, members)
    restart(cluster)
    incident(cluster, members, number, b, episodes,
             lambda: replay(chains, lambda q, want: issue(cluster, events, q, want), rng))
    stopped_snapshot(cluster, "handoff", expected(chains), (a, c))


def witnesses(raw, topology, evidence):
    rows = [json.loads(line) for line in (raw/"witness.log").read_text().splitlines() if line.startswith("{")]
    totals, peaks = repair_traffic(rows, topology)
    members = evidence["members"]
    require(totals[members[0]] > 0, "no independently witnessed repair traffic on A")
    require(max(peaks.values()) <= 50_000_000, f"repair peak exceeded: {peaks}")
    delayed = {}
    for episode in evidence["episodes"]:
        target = episode["target"]
        pids = {p["pid"] for p in topology if p.get("role") == target and p.get("pid", 0) > 0}
        completions = disk_rows(raw, target, pids)
        ops = [op for start, _, op, delay, _, _ in completions if delay
               and episode["start_ns"] <= start < episode["end_ns"]]
        if set(ops) != {0, 1, 2} or ops.count(2) < 6:
            raise InfrastructureInvalid(f"{target}: insufficient delayed device activity")
        delayed[target] = len(ops)
        gets = [r["node"] for r in rows if r["kind"] == "ingress" and r["path"] == "/internal/get"
                and episode["reads_ns"] <= r["ns"] < episode["end_ns"]]
        require(gets and set(gets) <= set(members)-{target},
                f"{target}: missing or misrouted backend reads {gets[:5]}")
    return dict(delayed_io=delayed, repair_bytes=dict(totals), peaks=dict(peaks))


def run(cluster, seed, launch_lock, nonce=None):
    evidence, events = dict(seed=seed), []
    try:
        try:
            with launch_lock:
                evidence["ready_s"] = cluster.launch_all()
            exercise(cluster, seed, evidence, events, nonce)
        finally:
            write(cluster.raw/"relay.json", evidence)
            write(cluster.raw/"relay-history.json", events)
            cluster.close()
        measured = witnesses(cluster.raw, cluster.events, evidence)
        observation = dict(request_p99_ms=q99([(e["end_ns"]-e["start_ns"])/1e6 for e in events]),
                           gap_write_ms=evidence["gap_write_ms"], repair_s=evidence["repair"]["duration_s"],
                           detection_s=max(e["detection_s"] for e in evidence["episodes"]),
                           isolation_s=max(e["isolation_s"] for e in evidence["episodes"]))
        result = {"pass":True, "receipts":evidence["receipts"], "keys":evidence["keys"],
                  "observation":observation, **measured}
    except (Violation, NotReady, AttributeError, KeyError, TypeError) as exc:
        result = {"pass":False, "error":repr(exc)}
        (cluster.raw/"relay-error.txt").write_text(traceback.format_exc())
    except Exception as exc:
        result = {"invalid":repr(exc)}
        (cluster.raw/"relay-error.txt").write_text(traceback.format_exc())
    checks = dict.fromkeys(CODES, result)
    write(cluster.raw/"observations.json", dict(seed=seed, case=f"relay-{seed}", checks=checks))
    return checks
