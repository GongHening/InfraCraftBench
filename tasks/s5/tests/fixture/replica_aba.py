# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Event-driven replica retirement test. Imported only by the private trial collector."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import time


EC = "REPLICAS_RECLAIMED"
REPLICATED = "REPLICATED"


class Violation(AssertionError):
    pass


def require(ok, detail):
    if not ok:
        raise Violation(detail)


def check_cut(row, entry, nodes, primary, epoch, state, cycle):
    """Compare a quiescent layout with all independent TDWC observations.

    The corpus object spans two chunks. Its only stripe has two data, three
    parity and four virtual positions. No invalid, extra or duplicate files
    may disguise the disappearance or reappearance of a location.
    """
    obj = entry["object_id"]
    number = int(obj)
    member = row["cluster"][primary]
    require(member["status"] == 200 and member["body"]["role"] == "primary" and
            member["body"]["meta_epoch"] == epoch, "metadata term changed")
    view = row["views"][obj]
    require(view["state"] == state and view["live"] and view["version"] == entry["version"] and
            view["size"] == str(len(entry["data"])) and not view["pending_stripes"],
            "stable object identity or state changed")
    require(type(view["replica_cycle"]) is int and view["replica_cycle"] == cycle,
            "unexpected administrative replica cycle")
    require(not row["invalid"], "damaged container at a stable cut")
    chunks = view["chunks"]
    require([ch["index"] for ch in chunks] == [0, 1], "expected both chunks")
    expected = set()
    generation = None
    if state == REPLICATED:
        require(not view["stripes"], "replicated state exposes stripes")
        for ch in chunks:
            holders = [ref["node"] for ref in ch["replicas"]]
            require(len(holders) == 3 and len({nodes[n]["rack"] for n in holders}) == 3,
                    "replica placement is not three-rack")
            expected.update((n, ("r", number, ch["index"])) for n in holders)
    else:
        require(state == EC and all(not ch["replicas"] for ch in chunks), "replicas still listed")
        stripe, = view["stripes"]
        generation = stripe["generation"]
        require(stripe["index"] == 0 and stripe["data_count"] == 2 and
                type(generation) is int and cycle < generation <= 0xffffffff,
                "missing or reused committed generation")
        frags = stripe["fragments"]
        require(sorted(f["frag_index"] for f in frags) == [0, 1, 6, 7, 8] and
                len({f["node"] for f in frags}) == 5 and
                max(Counter(nodes[f["node"]]["rack"] for f in frags).values()) <= 3,
                "stripe placement is incomplete or invalid")
        expected.update((f["node"], ("f", number, 0, generation, f["frag_index"])) for f in frags)
    files = [item for item in row["containers"] if item["identity"][1] == number]
    actual = [(item["node"], tuple(item["identity"])) for item in files]
    require(len(actual) == len(expected) and set(actual) == expected,
            "missing, duplicated, or unreclaimed files for target")
    for item in files:
        require(item["object_size"] == len(entry["data"]), "wrong TDWC object size")
        if state == REPLICATED:
            require(item["replica_cycle"] == cycle and (cycle == 0 or item["header_version"] == 2),
                    "TDWC replica cycle differs from the reconstructed generation")
    return view, generation, {(node, ident[2]) for node, ident in expected if ident[0] == "r"}


def receipts(records, since, primary, epoch, obj, cycle, placements):
    """Only an actual successful DELETE from this primary counts as an old intent."""
    pending = {(node, f"/v1/chunks/{obj}/{index}"): index for node, index in placements}
    found = {}
    for item in records:
        if "replica_delete" not in item or item["time"] < since or item["source"] != primary:
            continue
        node = item["target"]
        key = node, item["replica_delete"]
        if key not in pending:
            continue
        require(not item["background"] and item["epoch"] == epoch and item["cycle"] == str(cycle),
                "unconditional, wrong-cycle or wrong-epoch reclaim")
        if item["status"] == 204:
            found[node, pending[key]] = item
    return found if placements and found.keys() == placements else None


def run(t):
    """Use trial.py's observer, clients and controller, never the submission's code."""
    detail = {"rollbacks": [], "probes": [], "cycles_s": [], "restarts_s": []}
    replayed = False
    try:
        base = t.ready()
        leader = t.raw("GET", base + "/admin/v1/cluster").json()
        primary, epoch = leader["self"], leader["meta_epoch"]
        config = t.INVENTORY["config"]
        key = "rollback/" + str(t.RNG.getrandbits(64))
        t.make(key, 7 * 1024 * 1024 + t.RNG.randrange(65536), "preload")
        t.make("small", 2048, "preload")
        t.traffic("baseline", "aba-ingest", [key], 12)
        require(all(op["status"] == "ok" for op in t.OPS), "baseline operation failed")
        entry = t.LEDGER[key]
        obj = entry["object_id"]
        detail.update(primary=primary, epoch=epoch, object_id=obj)

        def cut(label, state, cycle):
            t.CLUSTER.wait_state(obj, {state}, 120)
            row = t.sample(label)
            obsolete = "r" if state == EC else "f"
            paths = [Path(item["path"]) for item in row["containers"]
                     if tuple(item.get("identity", ())[:2]) == (obsolete, int(obj))]
            if paths:
                if not t.wait_for(lambda: not any(p.exists() for p in paths), 120):
                    raise t.client.ObservationTimeout("retirement observation incomplete")
                row = t.sample(label + "-retired")
            return check_cut(row, entry, t.NODES, primary, epoch, state, cycle)

        def migrate(round_no, before, locations, control=None):
            cycle = before["replica_cycle"]
            started = time.monotonic()
            if control is None:
                t.CLUSTER.force_migrate(obj)
            else:
                control()
            view, generation, _ = cut(f"ec-{round_no}", EC, cycle)
            require(int(view["layout_epoch"]) > int(before["layout_epoch"]), "migration layout did not advance")
            found = t.wait_for(lambda: receipts(t.wire()[1], started, primary, epoch, obj, cycle, locations), 30)
            if not found:
                raise t.client.ObservationTimeout("missing receipt for conditional DELETE")
            detail["cycles_s"].append(time.monotonic() - started)
            require(t.op("ec-check", "range", key)["status"] == "ok", "EC range failed")
            return view, generation, found

        def boot(node):
            started = time.monotonic()
            t.command("start", node)

            def healthy():
                reply = t.probe_node(node)
                return reply.status == 200 and reply.json().get("ready") is True
            if not t.wait_for(healthy, 120):
                raise t.client.ObservationTimeout(f"restart of {node} not observed")
            detail["restarts_s"].append(time.monotonic() - started)

        before, _, placed = cut("initial", REPLICATED, 0)
        t.CLUSTER.set_migration("running")
        retired = {}
        reused = []
        # Do not count the upload cycle. Five *restored* placements in
        # each four-node rack force reuse even with rotating placement.
        for number in range(1, 6):
            ec, generation, intents = migrate(number, before, placed)
            if before["replica_cycle"]:
                retired.update(intents)
            started = time.monotonic()
            reply = t.CLUSTER.rollback(obj)
            require(reply.json().get("state") == "REHYDRATING", "rollback did not enter REHYDRATING")
            before, _, placed = cut(f"restored-{number}", REPLICATED, generation)
            detail["cycles_s"].append(time.monotonic() - started)
            require(int(before["layout_epoch"]) > int(ec["layout_epoch"]), "rollback layout did not advance")
            detail["rollbacks"].append({"generation": generation, "locations": sorted(placed)})
            ready_at = t.t() + config["rollback_hold_s"] + .2
            reused = sorted(placed & retired.keys())
            if reused:
                break
            time.sleep(max(0, ready_at - t.t()))
        require(reused, "no reuse after five complete rollbacks")
        node, index = t.RNG.choice(reused)
        intent = retired[node, index]
        detail["captured"] = intent
        url = t.NODES[node]["url"] + intent["replica_delete"]
        expected = entry["data"][index*t.CHUNK:(index+1)*t.CHUNK]
        peers = sorted(n for n, i in placed if i == index and n != node)
        t.command("kill", node)
        require(t.probe_node(node).status == 503, "restart target remained reachable")
        boot(node)
        require(t.raw("GET", t.NODES[node]["url"] + "/internal/v1/epoch").json().get("max_epoch") == epoch,
                "restarted replica did not retain the metadata epoch")

        def on_disk(label):
            row = t.sample(label)
            view, _, now = check_cut(row, entry, t.NODES, primary, epoch, REPLICATED, generation)
            require(now == placed and view["layout_epoch"] == before["layout_epoch"],
                    "replay changed the live replica layout")
            target, = [item for item in row["containers"] if item["node"] == node and
                       tuple(item["identity"]) == ("r", int(obj), index)]
            require(target["payload_sha256"] == t.digest(expected), "wrong target payload")
            return target

        def probe(value, wanted, code=None):
            headers = {"x-tide-meta-epoch": intent["epoch"]}
            if value is not None:
                headers["x-tide-replica-cycle"] = value
            response = t.client.request("DELETE", url, headers=headers, timeout=5)
            event = {"kind": "conditional-delete", "node": node, "path": intent["replica_delete"],
                     "headers": headers, "status": response.status, "t": t.t()}
            detail["probes"].append(event)
            t.dump("faults.jsonl", event)
            require(response.status == wanted, f"DELETE for cycle {value}: expected {wanted}, got {response.status}")
            if code:
                body = response.json()
                require(body.get("code") == code and body.get("definite") is True and body.get("retryable") is False,
                        "incorrect error code or mutation certainty")

        stopped = []
        try:
            for peer in peers:
                t.command("kill", peer)
                stopped.append(peer)
                require(t.probe_node(peer).status == 503, "alternate replica remained reachable")
            # The two other replicas are offline only after the target is
            # healthy again and every EC fragment has physically disappeared.
            prior = on_disk("before-replay")
            probe(intent["cycle"], 409, "STALE_REPLICA")
            replayed = True
            probe(None, 400, "INVALID_ARGUMENT")
            probe("4294967296", 400, "INVALID_ARGUMENT")
            probe("00", 400, "INVALID_ARGUMENT")
            probe("0", 409, "STALE_REPLICA")
            if generation < 0xffffffff:
                probe(str(generation + 1), 409, "STALE_REPLICA")
            probe(intent["cycle"], 409, "STALE_REPLICA")
            after = on_disk("after-replay")
            require(prior == after, "stale request modified or replaced the observed file")
            direct = t.client.request("GET", url, timeout=5)
            detail["direct_sha256"] = t.digest(direct.body)
            require(direct.status == 200 and direct.body == expected and
                    direct.headers.get("x-tide-crc32c") == f"{t.codec.crc32c(expected):08x}",
                    "reused node did not return the original verified bytes in isolation")
        finally:
            for peer in stopped:
                boot(peer)

        # A guard which rejects all GC would trivially preserve the replica.
        # Require a genuine next-cycle delete of that exact path, then retry it.
        time.sleep(max(0, ready_at - t.t()))

        def current_retry():
            # Use exactly the same client path as the stale attempt. Hold
            # only the primary's matching request while the retry is sent.
            # This rejects implementations which ignore all external deletes.
            hold = {"node": node, "primary": primary, "path": intent["replica_delete"],
                    "cycle": str(generation)}

            def held():
                return any(event.get("held_reclaim") == hold for event in t.wire()[1])

            with ThreadPoolExecutor(max_workers=1) as pool:
                t.command("hold_reclaim", hold)
                try:
                    accepted = pool.submit(t.CLUSTER.force_migrate, obj)
                    if not t.wait_for(held, 120):
                        raise t.client.ObservationTimeout("no current-cycle primary DELETE reached the relay")
                    path = Path(after["path"])
                    require(path.exists(), "replica disappeared before the valid retry")
                    probe(str(generation), 204)
                    require(not path.exists(), "valid current retry acknowledged without unlink")
                    require(not any(event.get("released_reclaim") == hold for event in t.wire()[1]),
                            "primary command escaped before the retry was measured")
                    detail["conditional_unlink"] = hold
                finally:
                    t.command("hold_reclaim")
                accepted.result()

        _, _, fresh = migrate(number + 1, before, placed, current_retry)
        detail["current"] = fresh[node, index]
        gone = t.client.request("GET", url, timeout=5)
        require(gone.status == 410 and gone.json().get("code") == "STALE_LAYOUT",
                "replica still served after valid retirement")
        probe(str(generation), 204)
        check_cut(t.sample("after-delete-retry"), entry, t.NODES, primary, epoch, EC, generation)
        t.check("RBK-003", True, max_cycle_s=max(detail["cycles_s"]),
                max_restart_s=max(detail["restarts_s"]), **detail)
    except (t.client.Missing, TimeoutError, RuntimeError) as exc:
        t.check("RBK-003", None, error=str(exc), **detail)
    except (Violation, t.client.Violation, OSError, ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
        # A wrong HTTP response is still a real replay. Never turn a missing
        # transport observation or an incomplete setup into positive coverage.
        replayed = replayed or bool(detail["probes"])
        t.check("RBK-003", False, error=str(exc), **detail)
    return replayed
