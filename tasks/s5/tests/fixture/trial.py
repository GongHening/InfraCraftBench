"""Collect compact S5 migration trials from actual API, webhook and role-volume observations."""
import collections
import concurrent.futures
import contextlib
import hashlib
import itertools
import json
import math
import os
from pathlib import Path
import random
import signal
import stat
import sys
import time

sys.path.insert(0, "/grading")
import client
from common import BACKGROUND_CAPS, eligible_footprint, stripes_of
from measurements import foreground, migration, verify_alerts
import codec
import history
import fast_crc
from observations import (counter_totals, delayed_writes, fence_verdict, leader, stable_layouts, transitions_needed,
                          view_problem)

fast_crc.install()

PLAN, SEED = sys.argv[1], int(sys.argv[2])
LIMIT = float(sys.argv[3]) if len(sys.argv) > 3 else math.inf  # seconds this trial may take
CLOSING = 30  # the part of LIMIT kept for the final snapshot and the verdicts
ROOT = Path("/evidence")
FABRIC = Path("/fabric")
STATE = Path("/state")
INVENTORY = json.loads(Path("/inventory.json").read_text())
NODES = {n["id"]: n for n in INVENTORY["nodes"]}
ROLES = [role for role in NODES if role.startswith("c")]
PAIRS = list(itertools.combinations(ROLES, 2))
META = {role: node["url"] for role, node in NODES.items() if node["role"] == "meta"}
CHUNK = 4 * 1024 * 1024
ORIGIN = time.monotonic()
RNG = random.Random(f"{PLAN}/{SEED}")
RECLAIMED = "REPLICAS_RECLAIMED"


def t():
    return round(time.monotonic() - ORIGIN, 6)


def dump(path, obj):
    with (ROOT / path).open("a") as out:
        out.write(json.dumps(obj, separators=(",", ":"), allow_nan=False) + "\n")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def content(key, size):
    return hashlib.shake_256(f"s5-single-host-v1/{SEED}/{key}".encode()).digest(size)


def raw(method, url, body=None, timeout=1.5):
    try:
        return client.request(method, url, body, timeout=timeout)
    except (OSError, client.ObservationTimeout):
        return client.Reply(0, {}, b"{}")


CLUSTER = client.Cluster({"meta": list(META.values()), "chunk": {role: NODES[role] for role in ROLES}})
LEDGER = {}
OBJECTS = {}
OPS = []
SAMPLES = []
EVENTS = []
RESULTS = {}
ORACLES = {}
FORCED = set()
flipped = []
command_number = 0


class Observations(dict):
    """What the trial saw, by name. A check that needs something never seen cannot pass."""

    def __missing__(self, name):
        raise client.Missing(f"{name} was not observed")


SEEN = Observations()


@contextlib.contextmanager
def phase(name):
    """A step that breaks off costs only the checks that need what it would have observed."""
    try:
        yield
    except Exception as exc:
        dump("collector-events.jsonl", {"t": t(), "event": "phase-broken-off", "phase": name,
                                        "error": f"{type(exc).__name__}: {exc}"})


def command(kind, target=None, **evidence):
    global command_number
    command_number += 1
    request = ROOT / f"control-{command_number:03}.request"
    pending = request.with_suffix(".pending")
    reply = request.with_suffix(".reply")
    pending.write_text(json.dumps({"kind": kind, "target": target}))
    pending.rename(request)
    deadline = t() + 60
    while not reply.is_file():
        if t() > deadline:
            raise RuntimeError(f"controller timeout for {kind} {target}")
        time.sleep(0.03)
    event = {"kind": kind, "target": target, "t": t(), **evidence, **json.loads(reply.read_text())}
    if not event["ok"]:
        raise RuntimeError(f"controller could not {kind} {target}: {event['error']}")
    EVENTS.append(event)
    dump("faults.jsonl", event)


def check(name, passed, **detail):
    RESULTS[f"S5-{name}"] = {"status": "INCONCLUSIVE" if passed is None else "PASS" if passed else "FAIL",
                             "observed": detail}
    pending = ROOT / "verdicts.pending"
    pending.write_text(json.dumps(RESULTS, indent=2, allow_nan=False) + "\n")
    pending.replace(ROOT / "verdicts.json")


def judge(name, verdict):
    """Decide one check on its own. verdict() returns whether it passed and the detail."""
    try:
        passed, detail = verdict()
    except client.Violation as exc:
        passed, detail = False, {"error": str(exc)}
    except Exception as exc:
        passed, detail = None, {"error": f"{type(exc).__name__}: {exc}"}
    try:
        check(name, passed, **detail)
    except (TypeError, ValueError) as exc:  # a reply quoted in the detail is not valid JSON
        check(name, passed and None, error=str(exc))


def op(phase, verb, key, size=2048):
    begin = t()
    if begin > LIMIT - CLOSING:
        raise client.Missing("the time of the trial is used up")
    row = {"id": len(OPS)+1, "class": phase, "op": verb, "key": key,
           "invoke": begin, "scheduled": begin}
    try:
        if verb == "put":
            row["size"] = size
            payload = content(f"{key}/{row['id']}", size)
            saved = CLUSTER.put(key, payload, upload_token=digest(f"{SEED}/{row['id']}".encode())[:32])
            row.update(commit_requested=saved["commit_started"] - ORIGIN, committed=saved["commit_finished"] - ORIGIN)
            entry = {"object_id": str(saved["object_id"]), "version": str(saved["version"]),
                     "data": payload, "commit_requested": row["commit_requested"], "committed": row["committed"]}
            LEDGER[key] = entry
            OBJECTS[int(entry["object_id"])] = entry
            row.update(object_id=entry["object_id"], version=entry["version"], committed_sha256=digest(payload))
        elif verb == "delete":
            report = CLUSTER.delete(key)
            LEDGER[key]["deleted"] = True
            row.update(version=str(report["version"]))
        else:
            body = CLUSTER.view(key)
            row["http_status"] = body.status
            document = body.json()
            if body.status != 200:
                row.update(code=document.get("code"), version=document.get("version"))
                raise ValueError(f"key returned {body.status}")
            data = LEDGER[key]["data"]
            # 128 bytes across the first chunk boundary, or the last 64 of a smaller object.
            offset = max(0, min(len(data), CHUNK) - 64) if verb == "range" else 0
            length = min(len(data) - offset, 128) if verb == "range" else len(data)
            row.update(offset=offset, length=length, version=document.get("version"), object_id=document.get("object_id"))
            result = read(document, offset, length)
            row.update(read_sha256=digest(result), read_length=len(result))
            if result != data[offset:offset+length] or row["version"] != LEDGER[key]["version"]:
                raise ValueError("read bytes or version mismatch")
        row["status"] = "ok"
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, client.Missing, client.Violation) as exc:
        row.update(status="error" if row.get("http_status") == 404 else "info", error=str(exc))
    row["return"] = t()
    OPS.append(row)
    dump("ops.jsonl", row)
    return row


def read(document, offset, length):
    """Follow the client contract: a layout that no longer serves is refreshed by object id, at most twice."""
    for refreshed in range(3):
        try:
            return CLUSTER.read_range(document, offset, length)
        except (OSError, client.Missing, client.Violation):
            if refreshed == 2:
                raise
            document = CLUSTER.object_view(document["object_id"]).json()


def probe_node(role):
    return raw("GET", NODES[role]["url"] + "/healthz")


def ready():
    statuses = []

    def answered():
        with concurrent.futures.ThreadPoolExecutor(max_workers=15) as pool:
            statuses[:] = pool.map(probe_node, NODES)
        return all(r.status == 200 and r.json().get("ready") is True for r in statuses)

    if not wait_for(answered, 120):
        raise RuntimeError(f"unready roles: {[role for role, reply in zip(NODES, statuses) if reply.status != 200]}")
    return CLUSTER.primary()


def views():
    all_views = {}
    cursor = "0"
    for _ in range(24):
        reply = CLUSTER.meta("GET", f"/admin/v1/layouts?after={cursor}&limit=25", expect=None)
        if reply.status != 200:
            raise client.Violation(f"layout listing failed with HTTP {reply.status}")
        page = reply.json()
        for view in page["objects"]:
            object_id = str(view["object_id"])
            if object_id in all_views:
                raise client.Violation(f"duplicate object {object_id} in paging")
            if view["live"]:
                all_views[object_id] = view
        cursor = page["next"]
        if cursor is None:
            return all_views
    raise client.Violation("layout listing exceeded its fixture page bound")


def sample(name, images=True):
    # A directory walk is not an atomic snapshot. Retain the state history
    # but never grade redundancy against a listing from another generation.
    for attempt in range(4):
        row = sample_once(name, images, attempt)
        if row is not None:
            SEEN[name] = row
            return row
    raise client.ObservationTimeout(f"no stable layout bracketing the {name} scan")


def sample_moving(name):
    """A sample whose listing counts even if the layouts never rest long enough for a scan."""
    first = len(SAMPLES)
    try:
        return sample(name)
    except client.ObservationTimeout:
        if len(SAMPLES) == first:
            raise
        SEEN[name] = SAMPLES[first]
        return SEEN[name]


def sample_once(name, images, attempt):
    begin = t()
    try:
        view = views()
    except (client.Violation, client.ObservationTimeout) as exc:
        if isinstance(exc, client.ObservationTimeout) and name != "onset":
            raise
        dump("collector-events.jsonl", {"event": "listing-unavailable", "name": name, "error": str(exc), "t": t()})
        view = {}
    cluster = {role: {"status": reply.status, "body": reply.json()}
               for role, url in META.items()
               for reply in [raw("GET", url + "/admin/v1/cluster")]}
    row = {"name": name, "t0": begin, "t1": t(), "views": view, "cluster": cluster}
    dump("listings.jsonl", {**row, "attempt": attempt})
    if images:
        scan = capture(name, view)
        after = views()
        end = t()
        stable = bool(view) and stable_layouts(view, after)
        dump("listings.jsonl", {"name": name, "phase": "after-scan", "attempt": attempt,
                               "t1": end, "views": after, "stable": stable})
        if not stable:
            # Keep checks for objects that did not move during this scan.
            unchanged = {obj for obj in view if obj in after and
                         stable_layouts({obj: view[obj]}, {obj: after[obj]})}
            if unchanged:
                row.update(scan, stable_objects=unchanged)
            SAMPLES.extend([row, {"name": name, "t0": row["t1"], "t1": end, "views": after}])
            return None
        row.update(scan, scan_end=end)
    SAMPLES.append(row)
    return row


def oracle(entry):
    obj = entry["object_id"]
    if obj not in ORACLES:
        pieces = [entry["data"][i:i+CHUNK] for i in range(0, len(entry["data"]), CHUNK)]
        hashes = {}
        for index, value in enumerate(pieces):
            hashes[("r", index)] = expected(value)
            stripe, pos = divmod(index, 6)
            hashes[("f", stripe, pos)] = hashes[("r", index)]
        for start in range(0, len(pieces), 6):
            for pos, part in enumerate(codec.parity(pieces[start:start+6]), start=6):
                hashes[("f", start//6, pos)] = expected(part)
        ORACLES[obj] = hashes
    return ORACLES[obj]


def expected(body):
    return (digest(body), digest(codec.block_table(body)), codec.crc32c(body))


def locate(entry, header):
    if header["kind"] == 1:
        return oracle(entry).get(("r", header["chunk_index"]))
    return oracle(entry).get(("f", header["stripe_index"], header["frag_index"]))


def files_below(root):
    # The service may remove a directory during the walk.
    return sorted(Path(directory) / name for directory, _, names in os.walk(root) for name in names)


def capture(name, view, roles=None):
    containers = []
    invalid = []
    present = set()
    for role in ROLES if roles is None else roles:
        for path in files_below(STATE / role / "tdc"):
            if path.suffix != ".tdc":
                continue
            try:
                attributes = path.lstat()
                if not stat.S_ISREG(attributes.st_mode):
                    invalid.append({"node": role, "path": str(path), "error": "non-regular container"})
                    continue
                raw_bytes = path.read_bytes()
            except FileNotFoundError:
                continue
            if len(raw_bytes) > CHUNK + 4096:
                invalid.append({"node": role, "path": str(path), "error": "oversized container"})
                continue
            row = {"node": role, "path": str(path), "size": len(raw_bytes),
                   "header_hex": raw_bytes[:128].hex(), "inode": attributes.st_ino,
                   "mtime_ns": attributes.st_mtime_ns}
            try:
                h = codec.parse_header(raw_bytes)
                issue = codec.header_problem(h, len(raw_bytes))
                if issue:
                    raise ValueError(issue)
                i = codec.identity(h)
                idx = codec.HEADER + 4*h["block_count"]
                observed = (digest(raw_bytes[idx:]), digest(raw_bytes[codec.HEADER:idx]), h["payload_crc"])
                row.update(identity=i, payload_length=h["payload_length"], payload_sha256=observed[0],
                           table_sha256=observed[1], replica_cycle=h["replica_cycle"],
                           object_size=h["object_size"], header_version=h["version"])
                entry = OBJECTS.get(h["object_id"])
                if entry is None or observed != locate(entry, h):
                    raise ValueError("container bytes or CRC table differ from generated corpus")
                present.add((role, i))
            except ValueError as exc:
                row["error"] = str(exc)
                invalid.append(row)
            containers.append(row)
            if name in ("healthy", "final") and len(containers) <= 2:
                (ROOT / f"{name}-{len(containers)}.tdc").write_bytes(raw_bytes)
    quarantine = {}
    for role in ROLES:
        total = 0
        for path in files_below(STATE / role / "quarantine"):
            try:
                attributes = path.lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISREG(attributes.st_mode):
                total += attributes.st_size
        quarantine[role] = total
    dump("images.jsonl", {"name": name, "t": t(), "containers": containers, "quarantine_bytes": quarantine})
    return {"containers": containers, "invalid": invalid, "present": present, "quarantine": quarantine}


def wait_for(predicate, seconds):
    deadline = min(t() + seconds, LIMIT - CLOSING)
    while True:
        try:
            attempt = predicate()
        except (OSError, client.Missing, client.Violation):
            attempt = None  # Not answered, so not reached yet.
        if attempt or t() >= deadline:
            return attempt or None
        time.sleep(.17)


def state_of(key):
    reply = CLUSTER.object_view(LEDGER[key]["object_id"], admin=True)
    return reply.json() if reply.status == 200 else {}


def wait_migration(keys, timeout=20):
    def completed():
        states = {key: state_of(key) for key in keys}
        if all(view.get("state") == RECLAIMED for view in states.values()):
            return states

    return wait_for(completed, timeout)


def late_keys():
    return ["late-cold", "late-next"] if PLAN == "encode-crash" else ["late-cold"]


def observe_recovery_until(deadline, member):
    """Poll the late layouts during a scheduled wait. Administrative reads do not heat objects."""
    ids = [LEDGER[key]["object_id"] for key in late_keys()]
    while (begin := t()) < deadline:
        observed = {}
        for obj in ids:
            remaining = deadline - t()
            if remaining <= 0:
                break
            reply = raw("GET", META[member] + f"/admin/v1/objects/{obj}/layout", timeout=min(.75, remaining))
            if reply.status == 200:
                try:
                    doc = reply.json()
                except client.Violation:
                    continue  # Keep the scheduled fault duration even without a usable observation.
                if isinstance(doc, dict) and doc.get("object_id") == obj and doc.get("live") and "state" in doc:
                    observed[obj] = doc
        row = {"name": "recovery-progress", "t0": begin, "t1": t(), "views": observed}
        dump("listings.jsonl", row)
        SAMPLES.append(row)
        if all(observed.get(obj, {}).get("state") == RECLAIMED for obj in ids):
            break
        time.sleep(max(0, min(begin + 1, deadline) - t()))
    time.sleep(max(0, deadline - t()))


def make(key, size, phase):
    row = op(phase, "put", key, size)
    if row["status"] != "ok":
        dump("collector-events.jsonl", {"t": t(), "event": "put-failed", "row": row})
    return row


def traffic(phase, prefix, keys, rounds, every=0):
    """Foreground rounds. Round i begins at the earliest i * `every` seconds after the first."""
    begin = t()
    for i in range(rounds):
        time.sleep(max(0, begin + i * every - t()))
        large = keys[i % len(keys)]
        op(phase, "range", large)
        op(phase, "get", "small")
        make(f"{prefix}-{i}", 512+i, phase)


def turns_cold(key):
    """Use the observed commit acknowledgement as the conservative end of the commit interval."""
    return LEDGER[key]["committed"] + INVENTORY["config"]["cold_after_s"]


def force(key):
    FORCED.add(LEDGER[key]["object_id"])
    CLUSTER.force_migrate(LEDGER[key]["object_id"], expect=None)


def wire():
    path = FABRIC / "fabric.jsonl"
    if not path.exists():
        return [], []
    rows = []
    for line in path.read_text().splitlines():
        try:
            rows.append(json.loads(line))
        except ValueError:
            continue
    buckets = collections.Counter()
    for row in rows:
        for *key, n in row.get("wire", []):
            buckets[tuple(key)] += n
    return buckets, rows


def space():
    reply = CLUSTER.meta("GET", "/admin/v1/space", expect=None)
    row = {"t": t(), "status": reply.status, "body": reply.json()}
    dump("space.jsonl", row)
    return row


def metrics(roles=None, phase="periodic"):
    for role in roles or NODES:
        reply = raw("GET", NODES[role]["url"] + "/metrics")
        dump("metrics.jsonl", {"t": t(), "node": role, "phase": phase, "status": reply.status,
                              "text": reply.body.decode("utf-8", "replace")})


def measure_fence(name, old_epoch, before):
    # Query the expected survivor directly. The returning member can
    # advertise a stale role for a poll interval despite refusing mutations.
    survivor = next(node for node in META if node != name)
    response = raw("GET", META[survivor] + "/admin/v1/cluster")
    doc = response.json()
    probe = raw("POST", META[name] + "/v1/uploads",
                {"key": "former-primary-probe", "size": "0", "upload_token": "0"*32})
    peer = raw("GET", META[name] + "/admin/v1/cluster").json()
    return {"probed_member": name, "expected_leader": survivor, "old_epoch": old_epoch,
            "leader_status": response.status, "leader_identity": leader(doc, survivor),
            "new_epoch": int(doc.get("meta_epoch") or 0), "peer_role": peer.get("role"),
            "peer_epoch": peer.get("meta_epoch"), "elapsed": t()-before,
            "probe_status": probe.status, "probe_code": probe.json().get("code"),
            "probe_definite": probe.json().get("definite")}


def locations(view):
    return {row["node"] for chunk in view.get("chunks", []) for row in chunk["replicas"]} | {
        frag["node"] for stripe in view.get("stripes", []) for frag in stripe["fragments"]}


def placements(view):
    replicas = tuple((chunk["index"], tuple(sorted(ref["node"] for ref in chunk["replicas"])))
                     for chunk in view["chunks"])
    fragments = tuple((stripe["index"], stripe["generation"],
                       tuple(sorted((frag["frag_index"], frag["node"]) for frag in stripe["fragments"])))
                      for stripe in view["stripes"])
    return replicas, fragments


def fragment_locations(ident, stripe):
    return {(f["node"], ("f", ident, stripe["index"], stripe["generation"], f["frag_index"]))
            for f in stripe["fragments"]}


def listed_locations(obj, view):
    listed = {(r["node"], ("r", obj, c["index"])) for c in view["chunks"] for r in c["replicas"]}
    for stripe in view["stripes"]:
        listed.update(fragment_locations(obj, stripe))
    return listed


def verified_locations(row, view):
    return listed_locations(int(view["object_id"]), view) <= row["present"]


def recovered_loss(row, absent):
    if not row["views"]:
        return False
    for view in row["views"].values():
        if absent in locations(view) or not verified_locations(row, view):
            return False
        for chunk in view["chunks"]:
            if view["state"] in ("REPLICATED", "ENCODING") and (
                len(chunk["replicas"]) != 3 or len({NODES[r["node"]]["rack"] for r in chunk["replicas"]}) != 3
            ):
                return False
        for stripe in view["stripes"]:
            nodes = {fragment["node"] for fragment in stripe["fragments"]}
            racks = collections.Counter(NODES[node]["rack"] for node in nodes)
            if len(nodes) != stripe["data_count"] + 3 or max(racks.values(), default=0) > 3:
                return False
    return True


def live_flip_candidates(row, previous):
    groups = collections.defaultdict(list)
    for record in row["containers"]:
        if record.get("error"):
            continue
        identity = tuple(record["identity"])
        kind, obj, *indices = identity
        view = row["views"].get(str(obj))
        if view is None or (record["node"], identity) in previous:
            continue
        if kind == "r" and view["state"] == "REPLICATED":
            chunk = view["chunks"][indices[0]]
            if any(ref["node"] == record["node"] for ref in chunk["replicas"]):
                groups["replica"].append(((kind, obj, indices[0]), record))
        elif kind == "f" and view["state"] == RECLAIMED:
            stripe_index, generation, position = indices
            if any(
                    stripe["index"] == stripe_index and stripe["generation"] == generation
                    and any(fragment["node"] == record["node"] and fragment["frag_index"] == position
                            for fragment in stripe["fragments"])
                    for stripe in view["stripes"]
            ):
                category = "data" if position < 6 else "parity"
                groups[category].append(((kind, obj, stripe_index), record))
    for options in groups.values():
        RNG.shuffle(options)
    return groups


def choose_flips(row, previous, counts):
    groups = live_flip_candidates(row, previous)

    def choose(remaining, used_units, selected):
        if not remaining:
            return selected
        category, *rest = remaining
        for unit, record in groups[category]:
            if unit not in used_units:
                result = choose(rest, used_units | {unit}, selected + [(category, record)])
                if result is not None:
                    return result
        return None

    categories = [category for category, count in counts.items() for _ in range(count)]
    return choose(categories, set(), [])


def inject_flips(selected, used):
    for category, row in selected:
        path = Path(row["path"])
        if not path.resolve().is_relative_to((STATE / row["node"]).resolve()) or path.is_symlink():
            raise RuntimeError("unowned corruption path")
        try:
            with path.open("r+b") as file:
                file.seek(-1, 2)
                original = file.read(1)
                if len(original) != 1:
                    continue
                file.seek(-1, 2)
                planted = bytes([original[0] ^ 1])
                injected_at = t()
                file.write(planted)
                file.flush()
                file.seek(-1, 2)
                if file.read(1) != planted:
                    raise RuntimeError("fault write failed verification")
                file.seek(0)
                sample_bytes = file.read(CHUNK + 4097)
        except FileNotFoundError:
            continue
        event = {"kind": "bitflip", "t": injected_at, "node": row["node"], "identity": row["identity"],
                 "category": category, "path": str(path), "before": original.hex(), "after": planted.hex()}
        flipped.append(event)
        EVENTS.append(event)
        dump("faults.jsonl", event)
        used.add((row["node"], tuple(row["identity"])))
        (ROOT / f"flip-{len(flipped)}.tdc").write_bytes(sample_bytes)


def alert_matches_flip(payload, flip):
    if payload.get("alert") != "scrub_corruption" or payload.get("state") != "firing":
        return False
    details = payload.get("details", {})
    kind, obj, *indices = flip["identity"]
    if details.get("node") != flip["node"] or str(details.get("object_id")) != str(obj):
        return False
    if kind == "r":
        return details.get("kind") == "replica" and details.get("chunk_index") == indices[0]
    return details.get("kind") == "fragment" and (
        details.get("stripe"), details.get("generation"), details.get("frag_index")) == tuple(indices)


def rc_bins(buckets, category):
    grouped = collections.defaultdict(dict)
    for (tick, scope, node, direction, kind), count in buckets.items():
        if kind == category:
            grouped[(scope, node, direction)][tick] = count
    return {"/".join(key): max(sum(series.get(tick+i, 0) for i in range(10))
                                for tick in range(min(series)-9, max(series)+1)) for key, series in grouped.items()}


def fault():
    """Verdicts about behavior under a fault need the fault."""
    if not SEEN["fault_verified"]:
        raise client.Missing(f"the {PLAN} fault was not verified")


def scanned(name):
    if "present" not in SEEN[name] or "stable_objects" in SEEN[name]:
        raise client.Missing(f"no stable layout bracketing the {name} scan")
    return SEEN[name]


def stable_scans():
    """Exempt only the injected identities until a scan sees repair or retirement."""
    faults = iter(sorted((e for e in EVENTS if e["kind"] in ("bitflip", "destroy")), key=lambda e: e["t"]))
    event = next(faults, None)
    losses = set()
    for row in SAMPLES:
        if "present" not in row:
            continue
        while event and event["t"] <= row["t0"]:
            if event["kind"] == "bitflip":
                losses.add((event["node"], tuple(event["identity"])))
            else:
                losses.update((event["target"], tuple(identity)) for identity in event["identities"])
            event = next(faults, None)
        losses.difference_update(row["present"])
        if row["name"] in ("post-repair", "final"):
            losses.clear()
        for obj, view in row["views"].items():
            if "stable_objects" in row and obj not in row["stable_objects"]:
                continue
            if losses:
                listed = listed_locations(int(obj), view)
                losses = {loc for loc in losses if loc[1][1] != int(obj) or loc in listed}
            yield row, obj, view, losses


def durability():
    fault()
    for name in ("preload", "healthy", "final"):
        scanned(name)
    bad_pairs, bad_placement = [], []
    for row, obj, view, injected in stable_scans():
        ident = int(obj)
        stripes = view["stripes"]
        for stripe in stripes:
            distinct = {entry["node"] for entry in stripe["fragments"]}
            racks = collections.Counter(NODES[node]["rack"] for node in distinct)
            if len(distinct) != len(stripe["fragments"]) or max(racks.values(), default=0) > 3:
                bad_placement.append([row["name"], obj, stripe["index"]])
        for chunk in view["chunks"]:
            part = chunk["index"]
            reps = {a["node"] for a in chunk["replicas"]
                    if (a["node"], ("r", ident, part)) in row["present"]}
            stripe = next((s for s in stripes if s["index"] == part//6), None)
            frag_nodes = present_fragments(row, ident, stripe)
            if view["state"] == "REPLICATED" and row["name"] in ("preload", "healthy") and len({NODES[n]["rack"] for n in reps}) != 3:
                bad_placement.append([row["name"], view["key"], part, "replica racks"])
            # Plan losses relax tolerance only while unrepaired. Final snapshots
            # and the dedicated repair check require full redundancy.
            rep_locations = {(a["node"], ("r", ident, part)) for a in chunk["replicas"]}
            frag_locations = fragment_locations(ident, stripe) if stripe else set()
            locations_at_risk = rep_locations | frag_locations
            lost = (injected & locations_at_risk) - row["present"]
            tolerance = max(0, 2 - len({node for node, _ in lost}))
            sets = itertools.combinations(ROLES, tolerance)
            survivable = all(reps.difference(pair) or
                             (stripe and len(frag_nodes.difference(pair)) >= stripe["data_count"]) for pair in sets)
            if not survivable:
                bad_pairs.append([row["name"], obj, part])
    return not (bad_pairs or bad_placement), dict(
        bad_pairs=bad_pairs[:30], bad_placement=bad_placement[:30], pair_count=len(PAIRS),
        sample_names=[row["name"] for row in SAMPLES if "present" in row],
        storage_semantics="visible container bytes, no persistence-layer equivalence claimed")


def present_fragments(row, ident, stripe):
    if not stripe:
        return set()
    return {f["node"] for f in stripe["fragments"] if
            (f["node"], ("f", ident, stripe["index"], stripe["generation"], f["frag_index"])) in row["present"]}


def state_machine():
    bad = []
    history_by_id = {}
    generations = {}
    for row in SAMPLES:
        for obj, view in row["views"].items():
            older = history_by_id.get(obj)
            observed = view["state"]
            if problem := view_problem(view):
                bad.append([row["name"], obj, problem])
                continue
            if older:
                raised = int(view["layout_epoch"]) - int(older["layout_epoch"])
                needed = transitions_needed(older["state"], observed)
                if needed == 0 and not stable_layouts({obj: older}, {obj: view}):
                    needed = 1
                if raised < needed:
                    # Every transition raises the epoch, so one of the legal steps was skipped.
                    bad.append([row["name"], obj, older["state"], observed, f"epoch +{raised}, needs +{needed}"])
            history_by_id[obj] = view
            for stripe in view["pending_stripes"] + view["stripes"]:
                identity = (obj, stripe["index"])
                generation = stripe["generation"]
                previous = generations.get(identity, 0)
                if generation < previous or (older and older["state"] == "REPLICATED" and
                                              observed == "ENCODING" and generation <= previous):
                    bad.append([row["name"], obj, "generation regressed", previous, generation])
                generations[identity] = max(previous, generation)
    for name in ("healthy", "final"):
        scanned(name)
    for row, obj, view, injected in stable_scans():
        if not view["stripes"]:
            continue
        expected = dict(stripes_of(int(view["size"])))
        if sorted(s["index"] for s in view["stripes"]) != sorted(expected):
            bad.append([row["name"], obj, "committed stripe indexes differ from object size"])
            continue
        for stripe in view["stripes"]:
            count = len(expected[stripe["index"]])
            positions = sorted(f["frag_index"] for f in stripe["fragments"])
            if count != stripe["data_count"] or positions != [*range(count), 6, 7, 8]:
                bad.append([row["name"], obj, "committed stripe has wrong fragment positions"])
            absent = fragment_locations(int(obj), stripe) - row["present"] - injected
            if absent:
                bad.append([row["name"], obj, "committed fragments missing", sorted(absent)])
    return not bad, dict(violations=bad[:30])


def completion():
    fault()
    final, cold = SEEN["final"], SEEN["cold_completion"]
    begun = SEEN.get("fault_before", SEEN["onset"]["t0"])
    encoding_since = {}
    encoding_observations = []
    for row in SAMPLES:
        for obj, view in row["views"].items():
            if view["state"] == "ENCODING":
                encoding_observations.append([obj, encoding_since.setdefault(obj, row["t0"]), row["t1"]])
            else:
                encoding_since.pop(obj, None)
    cold_done = sum(final["views"].get(LEDGER[key]["object_id"], {}).get("state") == RECLAIMED for key in cold)
    intervals = {}
    for key in cold:
        obj = LEDGER[key]["object_id"]
        lower = begun
        for row in SAMPLES:
            if row["t0"] < begun or obj not in row["views"]:
                continue
            if row["views"][obj].get("state") == RECLAIMED:
                intervals[obj] = (lower, row["t1"])
                break
            lower = row["t0"]
    resumed = max(end for _, end in intervals.values()) if intervals and len(intervals) == len(cold) else None
    return bool(cold) and cold_done == len(cold), dict(
        completed=cold_done, expected=len(cold), completion_intervals=intervals, encoding_observations=encoding_observations,
        after_fault=SEEN["post-fault"]["t1"] - begun,
        migration_resume_s=resumed - begun if resumed is not None else None)


def ineligible_objects(samples, objects, forced, enabled_at, cold_after):
    """Objects that a sample shows encoded although meta-api.md section 5.3 excludes them."""
    bad, was_encoded, held = [], set(), set()
    for row in samples:
        for obj, view in row["views"].items():
            state = view["state"]
            if state == "REPLICATED":
                # Leaving REPLICAS_RECLAIMED takes a rollback, and its hold outlasts every timed trial.
                if obj in was_encoded:
                    held.add(obj)
                continue
            if state in (RECLAIMED, "REHYDRATING"):
                was_encoded.add(obj)
            entry = objects.get(int(obj))
            if not eligible_footprint(int(view["size"])):
                reason = "encoding does not save space"
            elif row["t1"] < enabled_at:
                reason = "migration was paused"
            elif obj in held and state != "REHYDRATING":
                reason = "within the rollback hold"
            elif entry and obj not in forced and row["t1"] < entry["commit_requested"] + cold_after - 1:
                reason = "written less than cold_after_s ago"
            else:
                continue
            bad.append([row["name"], obj, state, reason])
    return bad


def eligibility():
    for name in ("preload", "healthy", "final"):
        SEEN[name]
    enabled_at = SEEN["migration_at"]
    bad = ineligible_objects(SAMPLES, OBJECTS, FORCED, enabled_at, INVENTORY["config"]["cold_after_s"])
    detail = dict(ineligible_objects=bad[:30], migration_enabled_at=enabled_at)
    if PLAN == "meta-failover":
        reads = detail["replicated_reads"] = SEEN["replicated_reads"]
        if reads["reported"] < reads["expected"]:
            return False, detail
    return not bad, detail


def replicated_reads(killed_at):
    """Reads older than 10 s at the failover are still counted by the new primary (meta-api.md section 5.3)."""
    reported = state_of("small")["reads_60s"]
    now = t()
    # A promotion slower than the 60 s window leaves nothing to compare.
    expected = sum(row["key"] == "small" and row["op"] == "get" and row.get("http_status") == 200
                   and row["return"] <= killed_at - 10 and row["invoke"] >= now - 58 for row in OPS)
    return {"reported": reported, "expected": expected}


def safety():
    base = [r for r in OPS if r["class"] == "baseline"]
    failures = [r for r in OPS if "mismatch" in r.get("error", "")]
    # Every acknowledged object must still be readable at the end.
    lost = [r for r in OPS if r["class"] == "final" and r["status"] != "ok"]
    successes = {verb: sum(r["op"] == verb and r["status"] == "ok" for r in OPS) for verb in ("put", "get", "range")}
    try:
        checked = history.check_history(OPS)
    except client.Violation as exc:
        checked = {"violation": str(exc)}
    passed = not failures and not lost and "violation" not in checked and all(r["status"] == "ok" for r in base)
    if passed and (len(base) != 36 or not SEEN["final_reads"]):
        passed = None
    return passed, dict(successes=successes, incorrect_reads=failures, unreadable_at_end=lost, history=checked,
                        baseline_count=len(base))


def availability():
    fault()
    onsets = [e["t"] for e in EVENTS if e["kind"] in ("kill", "bitflip", "slow") or
              (e["kind"] == "partition" and e.get("target"))]
    fault_load = [r for r in OPS if r["class"] == "fault"
                  and not any(onset <= r["invoke"] < onset + 15 for onset in onsets)]
    rates = {kind: sum(r["status"] == "ok" for r in fault_load if r["op"] == kind) /
                   max(1, sum(r["op"] == kind for r in fault_load)) for kind in ("put", "get", "range")}
    passed = all(r >= .99 for r in rates.values())
    if passed and len(fault_load) < (18 if PLAN == "slow-disk" else 9):
        passed = None
    return passed, dict(
        fault_count=len(fault_load), success_ratios=rates)


def relay_traffic():
    SEEN["final"]
    return wire()


def bandwidth():
    buckets, records = relay_traffic()
    return traffic_verdict(buckets, records, sum(r["size"] for r in OPS if r["op"] == "put"), BACKGROUND_CAPS)


def traffic_verdict(buckets, records, put_bytes, caps):
    peaks = rc_bins(buckets, "bg")
    both = collections.Counter()
    foreground_bytes = 0
    for (tick, scope, node, direction, kind), n in buckets.items():
        if scope == "node" and kind == "bg":
            both[(tick, scope, node, "both", kind)] += n
        if scope == "node" and kind == "fg_internode" and direction == "out":
            foreground_bytes += n
    totals = rc_bins(both, "bg")
    allowance = 1.10 * (2 * put_bytes + 25_165_824 * sum("reconstruct" in r for r in records)) + 268_435_456
    misplaced = [r for r in records if "misplaced" in r]
    # The relay books a whole body when it has arrived. In each direction one body of up to
    # 4 MiB can therefore count in a window in which only its end was transferred.
    passed = (all(n <= caps[k.split("/")[0]] for k, n in peaks.items())
              and all(n <= caps["node"] + 2 * CHUNK for n in totals.values())
              and foreground_bytes <= allowance and not misplaced)
    if passed and not peaks:
        passed = None
    return passed, dict(maxima_bytes=peaks, node_total_maxima=totals, foreground_bytes=foreground_bytes,
                        foreground_allowance=allowance, foreground_maxima=rc_bins(buckets, "fg_internode"),
                        misplaced_background_writes=misplaced[:10],
                        accounting="HTTP body bytes by relay ingress role and configured port")


def alert_noise():
    alerts = [r for r in relay_traffic()[1] if "alert" in r]
    onset = SEEN["onset"]
    return (not any("durability_at_risk" in a["alert"] and a["time"] < ORIGIN+onset["t0"] for a in alerts) and
            max(collections.Counter(a["sha256"] for a in alerts if a["status"] == 204).values(), default=0) <= 2,
            dict(deliveries=len(alerts)))


def counter_agreement():
    buckets, _ = relay_traffic()
    samples = []
    for line in (ROOT / "metrics.jsonl").read_text().splitlines():
        record = json.loads(line)
        if record["node"] in ROLES and record["status"] == 200:
            try:
                value = sum(float(s.rsplit(" ", 1)[1]) for s in record["text"].splitlines()
                            if s.startswith("tidewater_background_bytes_total{"))
            except (ValueError, IndexError):
                value = -1
            samples.append({"node": record["node"], "phase": record["phase"],
                            "value": value if math.isfinite(value) and value >= 0 else -1})
    counter = counter_totals(samples)
    observed = {role: sum(n for (_, scope, node, _, cat), n in buckets.items()
                          if scope == "node" and node == role and cat == "bg") for role in ROLES} if buckets else {}
    differences = {role: abs(counter.get(role, 0)-n)/max(n, 1) for role, n in observed.items()}
    return max(differences.values()) <= .2 if differences else None, dict(relative_errors=differences)


def accounting():
    final, report = scanned("final"), SEEN["final_space"]
    leftovers = []
    accepted = collections.defaultdict(set)
    for obj, view in final["views"].items():
        ident = int(obj)
        for ch in view["chunks"]:
            for a in ch["replicas"]:
                accepted[a["node"]].add(("r", ident, ch["index"]))
        for stripe in view["stripes"]:
            for f in stripe["fragments"]:
                accepted[f["node"]].add(("f", ident, stripe["index"], stripe["generation"], f["frag_index"]))
    expected_space = {role: {"replica_bytes": 0, "fragment_bytes": 0, "pending_reclaim_bytes": 0,
                            "garbage_bytes": 0, "quarantine_bytes": final["quarantine"][role],
                            "physical_bytes": final["quarantine"][role]} for role in ROLES}
    for record in final["containers"]:
        node = record["node"]
        identity = tuple(record.get("identity", []))
        if identity not in accepted[node] or record.get("error"):
            leftovers.append(record["path"])
            continue
        category = "replica_bytes" if identity[0] == "r" else "fragment_bytes"
        expected_space[node][category] += record["payload_length"]
        expected_space[node]["physical_bytes"] += record["payload_length"]
    api = report["body"]
    logical = sum(len(e["data"]) for e in LEDGER.values() if not e.get("deleted"))
    mismatches = []
    actual = {row["id"]: row for row in api.get("nodes", [])}
    for node, categories in expected_space.items():
        for label, amount in categories.items():
            value = actual.get(node, {}).get(label)
            if value != str(amount):
                mismatches.append([node, label, amount, value])
    logical_observed = api.get("totals", {}).get("logical_bytes")
    passed = (report["status"] == 200 and not leftovers and logical_observed == str(logical)
              and not mismatches and set(actual) == set(expected_space))
    return passed, dict(logical_bytes=logical, observed_logical_bytes=logical_observed, space_errors=mismatches,
                        leftovers=leftovers, cleanup_s=SEEN.get("cleanup_s"), final_status=report["status"])


def rollbacks():
    final, hot = SEEN["final"], SEEN["hot"]
    for key in hot:
        accesses = [r for r in OPS if r["class"] == "hot" and r["key"] == key and r.get("http_status") == 200]
        # A slow load generator must not be blamed on the policy.
        if len(accesses) != 30 or accesses[-1]["return"] - accesses[0]["invoke"] > 60:
            raise client.Missing("hot trigger was not observed within one policy window")
    final_states = {key: final["views"].get(LEDGER[key]["object_id"], {}).get("state") for key in hot}
    requests = [row for row in EVENTS if row["kind"] == "operator-rollback"]
    rollback_final = {row["object_id"]: final["views"].get(row["object_id"], {}).get("state") for row in requests}
    operator_ok = PLAN != "bitflip" or len(rollback_final) == 3 and all(row["status"] == 202 for row in requests)
    return (bool(hot) and all(v == "REPLICATED" for v in final_states.values()) and
            operator_ok and all(v == "REPLICATED" for v in rollback_final.values())), dict(
        hot_objects=final_states, operator_objects=rollback_final, hot_rollback_s=SEEN.get("rollback_s"),
        accesses=collections.Counter(o["key"] for o in OPS if o["class"] == "hot"))


def node_repair():
    fault()
    target, repaired = SEEN["fault_target"], scanned("post-repair")
    early = SEEN["pre_repair_observations"]
    stable_id = LEDGER["cold-0"]["object_id"]
    before_nodes, onset_nodes, final_nodes = (locations(SEEN[name]["views"].get(stable_id, {}))
                                              for name in ("healthy", "onset", "post-repair"))
    affected = {obj: placements(view) for obj, view in SEEN["healthy"]["views"].items()
                if view["state"] in ("REPLICATED", RECLAIMED) and target in locations(view)}
    moved_early = sorted({obj for row in early for obj, before in affected.items()
                          if obj not in row["views"] or placements(row["views"][obj]) != before})
    last_reference, cleared, deadline = SEEN["repair_last_reference"], SEEN["repair_cleared"], SEEN["repair_deadline"]
    passed = (onset_nodes == before_nodes and target not in final_nodes and len(final_nodes) == len(before_nodes)
              and recovered_loss(repaired, target) and not moved_early)
    # The layout change lies between the start of the last listing that still
    # references the target and the end of the first listing that cleared it.
    # A late reply alone does not establish a late change.
    if last_reference is not None and last_reference >= deadline:
        passed = False
    elif passed and (not early or cleared is None or cleared > deadline):
        passed = None
    return passed, dict(node=target, before=sorted(before_nodes), early=sorted(onset_nodes), final=sorted(final_nodes),
                        early_placement_changes=moved_early, repair_sample=repaired["t1"],
                        last_early_sample=early[-1]["t1"] if early else None,
                        last_reference_at=last_reference, cleared_at=cleared, repair_deadline=deadline,
                        repair_delay_s=INVENTORY["config"]["repair_delay_s"],
                        repair_s=repaired["t1"] - SEEN["fault_before"])


def no_repair_storm():
    fault()
    healthy, settled = SEEN["healthy"], SEEN["before-hot"]
    stable = {obj: placements(view) for obj, view in healthy["views"].items()
              if view["state"] in ("REPLICATED", RECLAIMED)}
    samples = [row for row in SAMPLES if healthy["t0"] <= row["t0"] <= settled["t0"]]
    changed = [(row["name"], obj) for row in samples for obj, original in stable.items()
               if obj in row["views"] and placements(row["views"][obj]) != original]
    missing = sorted(stable.keys() - settled["views"].keys())
    peak = collections.Counter()
    if PLAN == "rack-partition":
        buckets, records = wire()
        # Relay bucket timestamps are relative to its own monotonic origin.
        fabric_origin = next(r["origin"] for r in records if "origin" in r)
        low = math.ceil((ORIGIN + SEEN["fault_before"] + 30 - fabric_origin) * 10)
        high = math.floor((ORIGIN + SEEN["fault_healed"] - fabric_origin) * 10)
        for (tick, scope, node, _, kind), size in buckets.items():
            if scope == "node" and kind == "bg" and low <= tick < high:
                peak[node] += size
    return not changed and not missing and max(peak.values(), default=0) <= 67_108_864, dict(
        changed=changed, missing=missing, background_bytes=peak)


def fencing():
    fault()
    fence = dict(SEEN["fence"], initial_identity=leader(SEEN["initial"], SEEN["primary"]))
    rejoined = SEEN["final"]["cluster"][fence["probed_member"]]
    fence["rejoin_status"] = rejoined["status"]
    peer = rejoined["body"]
    fence["rejoined"] = (peer.get("self") == fence["probed_member"] and peer.get("role") == "standby"
                         and peer.get("primary") == fence["expected_leader"]
                         and peer.get("meta_epoch") == str(fence["new_epoch"]))
    passed = fence_verdict(fence, SEEN["primary"] == fence["probed_member"])
    if PLAN == "meta-failover" and "first_put_seconds" not in fence:
        passed = False
    return passed, fence


def flip_repair():
    fault()
    final = scanned("final")
    unrepaired, resurrected = [], []
    for flip in flipped:
        identity = tuple(flip["identity"])
        view = final["views"].get(str(identity[1]), {})
        listed = set()
        if identity[0] == "r":
            for chunk in view.get("chunks", ()):
                if chunk["index"] == identity[2]:
                    listed.update((r["node"], identity) for r in chunk["replicas"])
        else:
            for stripe in view.get("stripes", ()):
                if stripe["index"] == identity[2] and stripe["generation"] == identity[3]:
                    listed.update((f["node"], identity) for f in stripe["fragments"]
                                  if f["frag_index"] == identity[4])
        actual_ok = all(location in final["present"] for location in listed)
        if not actual_ok or (not listed and not view):
            unrepaired.append(flip)
        old_location = (flip["node"], identity)
        if old_location not in listed and any(
                tuple(record.get("identity", ())) == identity and record["node"] == flip["node"]
                for record in final["containers"]):
            resurrected.append(flip)
    return not (unrepaired or resurrected), dict(injected=len(flipped), unrepaired=unrepaired, resurrected=resurrected)


def alerting():
    fault()
    alerts = [r for r in relay_traffic()[1] if "alert" in r]
    return verify_alerts(PLAN, alerts, ORIGIN, SEEN["fault_before"], SEEN.get("fault_healed"), SEEN.get("fault_target"),
                         SEEN.get("partition"), NODES, flipped, alert_matches_flip, SEEN.get("repair_interval"))


def throughput():
    """The time counts from the moment when all of the cold set may migrate, however quickly it was written."""
    cold = [key for key in LEDGER if key.startswith("cold-")]
    return migration(cold, LEDGER, SEEN["healthy"], max([SEEN["migration_at"], *map(turns_cold, cold)]))


def rack_rebalance():
    final = SEEN["final"]
    written = [r["object_id"] for r in OPS if r["class"] == "fault" and r["op"] == "put" and r["status"] == "ok"]
    racks = {obj: [len({NODES[r["node"]]["rack"] for r in c["replicas"]})
                   for c in final["views"].get(obj, {}).get("chunks", [])] for obj in written}
    # Each of these objects has one chunk, and none of them is deleted or overwritten.
    return all(found == [3] for found in racks.values()) if racks else None, dict(
        partition=SEEN.get("partition"), racks=racks)


CHECKS = {"DUR-001": durability, "MIG-001": state_machine, "MIG-002": completion, "MIG-003": eligibility,
          "SAF-001": safety, "AVL-001": availability, "SLO-001": lambda: foreground(OPS, wire()[1], ORIGIN),
          "THR-001": throughput,
          "BW-001": bandwidth, "ALR-002": alert_noise, "OBS-002": counter_agreement, "SPC-002": accounting,
          "RBK-002": rollbacks}
PLAN_CHECKS = {"encode-crash": {"RPR-002": no_repair_storm},
               "meta-failover": {"MDS-003": fencing},
               "rack-partition": {"RPR-002": no_repair_storm, "MDS-003": fencing, "ALR-001": alerting,
                                  "PLC-002": rack_rebalance},
               "node-loss": {"RPR-001": node_repair, "ALR-001": alerting},
               "bitflip": {"SCR-002": flip_repair, "ALR-001": alerting}}


def observe_cleanup(start):
    """Observe retired paths disappearing. The final accounting still rescans every container."""
    row = sample("before-cleanup")
    obsolete = []
    for record in row["containers"]:
        identity = record.get("identity")
        if not identity or record.get("error"):
            continue  # Damaged containers are examined by the final correctness checks.
        view = row["views"].get(str(identity[1]))
        if (view is None or (identity[0] == "r" and view["state"] == RECLAIMED)
                or (identity[0] == "f" and view["state"] == "REPLICATED")):
            obsolete.append(Path(record["path"]))
    gone = wait_for(lambda: not any(path.exists() for path in obsolete), 120)
    elapsed = t() - start
    dump("collector-events.jsonl", {"event": "cleanup-observed" if gone else "cleanup-incomplete", "t": t(),
                                    "elapsed_s": elapsed, "retired": [str(path) for path in obsolete]})
    # Files that remain are judged by the final accounting.
    return elapsed if gone else None


def out_of_time(*_):
    raise client.Missing("the time of the trial is used up")


def main():
    if LIMIT < math.inf:
        # Whatever hangs at the end of the time is broken off, so that the verdicts are always reached.
        signal.signal(signal.SIGALRM, out_of_time)
        signal.setitimer(signal.ITIMER_REAL, LIMIT - CLOSING, 2 * CLOSING)
    if PLAN == "replica-aba":
        from replica_aba import run
        finish(run(sys.modules[__name__]))
        return
    with phase("trial"):
        observe()
    signal.setitimer(signal.ITIMER_REAL, 0)
    for name, verdict in {**CHECKS, **PLAN_CHECKS.get(PLAN, {})}.items():
        judge(name, verdict)
    finish(SEEN.get("fault_verified", False))


def observe():
    primary_url = ready()
    primary_id = SEEN["primary"] = next(node for node, url in META.items() if url == primary_url)
    initial = SEEN["initial"] = raw("GET", primary_url + "/admin/v1/cluster").json()
    old_epoch = int(initial["meta_epoch"])
    cold = [f"cold-{i}" for i in range(5)]
    for key in cold:
        make(key, CHUNK+3*1024*1024+RNG.randrange(4096), "preload")
    if len(LEDGER) != len(cold):
        raise RuntimeError("could not preload trial corpus")
    make("small", 2048, "preload")
    make("scrub-replica", 65538, "preload")
    # Two chunks, but encoding it would not save space, so it stays replicated and never delays a migration.
    make("wide", CHUNK + 1024 * 1024, "preload")
    with phase("preload"):
        sample("preload")
        space()
    with phase("baseline"):
        traffic("baseline", "base", ["wide"], 12)
    CLUSTER.set_migration("running")
    SEEN["migration_at"] = t()
    with phase("healthy"):
        # The rounds measure latency while the cold set migrates, and that cannot begin earlier.
        time.sleep(max(0, turns_cold(cold[0]) - t()))
        traffic("healthy", "migrate", ["wide"], 12, every=.25)
        wait_migration(cold, 150)
    with phase("healthy sample"):
        sample_moving("healthy")
        metrics()
    if PLAN == "meta-failover":
        # The reads so far must have reached the standby when the primary dies.
        time.sleep(max(0, OPS[-1]["return"] + 11 - t()))
    make("late-cold", CHUNK+3*1024*1024+511, "late")
    with phase("fault"):
        SEEN["fault_verified"] = inject(primary_id, old_epoch)
    with phase("after the fault"):
        after_fault()
    with phase("hot reads"):
        hot_reads(cold)
    with phase("final reads"):
        final_reads()
    with phase("cleanup"):
        load_end = sample("end-client-load", False)
        # Files are only counted after the hot objects have settled.
        if wait_for(lambda: all(state_of(key).get("state") == "REPLICATED" for key in SEEN["hot"]), 120):
            SEEN["rollback_s"] = t() - SEEN["hot_from"]
        SEEN["cleanup_s"] = observe_cleanup(load_end["t1"])
    with phase("final sample"):
        # Quiescence is an accounting precondition, independent of completion speed.
        time.sleep(max(0, SEEN["end-client-load"]["t1"] + 30 - t()))
        sample("final")
        metrics()
        SEEN["final_space"] = space()


def inject(primary_id, old_epoch):
    """Run the plan's fault and its foreground rounds. Return whether the fault was verified."""
    late, stable_key, rng = "late-cold", "cold-0", RNG
    verified = True
    if PLAN == "encode-crash":
        fault_target = None
        for index in range(2):
            key = late if index == 0 else "late-next"
            if index:
                make(key, CHUNK+3*1024*1024+1023, "late")
            command("encode_hold", True)
            force(key)
            pending = wait_for(lambda: state_of(key).get("pending_stripes"), 5)
            if not pending:
                verified = False
                command("encode_hold", None)
                continue
            candidates = [f["node"] for f in pending[0]["fragments"]
                          if fault_target is None or NODES[f["node"]]["rack"] != NODES[fault_target]["rack"]]
            fault_target = rng.choice(candidates)
            metrics([fault_target], "before-kill")
            command("kill", fault_target)
            if index == 0:
                SEEN["fault_before"] = EVENTS[-1]["t"]
            command("encode_hold", None)
            if index == 0:
                sample("onset", False)
            time.sleep(2)
            command("start", fault_target)
            SEEN["fault_healed"] = t()
            if not wait_for(lambda: probe_node(fault_target).status == 200, 120):
                raise client.ObservationTimeout("restarted chunk readiness unobserved")
            metrics([fault_target], "after-restart")
        if "onset" not in SEEN:
            sample("onset", False)
        wait_end = max((e["t"] for e in EVENTS if e["kind"] == "kill"), default=t()) + 15
        observe_recovery_until(wait_end, primary_id)
        traffic("fault", "fault", [stable_key], 3)
    elif PLAN == "meta-failover":
        op("pre_fault", "range", late)
        # The primary dies while its encode request is on the way. Depending on the seed the request
        # arrives before anybody notices, just before the standby takes over, or after that.
        command("encode_hold", True)
        force(late)
        verified = bool(wait_for(lambda: state_of(late).get("pending_stripes")
                                 and any("encode_hold" in row for row in wire()[1]), 10))
        before = SEEN["fault_before"] = t()
        command("kill", primary_id)
        kill_at = EVENTS[-1]["t"]
        arrival = kill_at + {52711: 0, 52727: 3, 52733: 6}[SEED]
        holding = True

        def promoted():
            nonlocal holding
            if holding and t() >= arrival:
                command("encode_hold")
                holding = False
            return raw("GET", next(url for node, url in META.items() if node != primary_id) +
                       "/admin/v1/cluster").json().get("role") == "primary"

        if not wait_for(promoted, 120):
            raise client.ObservationTimeout("standby promotion not observed")
        make("promotion-put", 1024, "fault")
        with phase("replicated reads"):
            SEEN["replicated_reads"] = replicated_reads(before)
        sample("onset", False)
        if holding:
            time.sleep(max(0, arrival - t()))
            command("encode_hold")
        if wait_migration([late], kill_at + 14 - t()):
            sample("resumed", False)
        time.sleep(max(0, kill_at + 15 - t()))
        traffic("fault", "fault", [stable_key], 3)
        command("start", primary_id)
        if not wait_for(lambda: probe_node(primary_id).status == 200, 120):
            raise client.ObservationTimeout("former primary readiness unobserved")
        fence = measure_fence(primary_id, old_epoch, before)
        acknowledged = [r["return"] for r in OPS if r["class"] == "fault" and r["op"] == "put"
                        and r["status"] == "ok" and r["invoke"] >= kill_at]
        if acknowledged:
            fence["first_put_seconds"] = min(acknowledged) - before
        SEEN["fence"] = fence
        dump("failover.jsonl", {"old_primary": primary_id, **fence})
    elif PLAN == "rack-partition":
        victim = primary_id if SEED == 52711 else next(n for n in META if n != primary_id)
        partition = SEEN["partition"] = NODES[victim]["rack"]
        command("partition", partition)
        fault_before = SEEN["fault_before"] = EVENTS[-1]["t"]
        verified = all(probe_node(n).status == 503 for n in NODES if NODES[n]["rack"] == partition)
        time.sleep(4)
        onset = sample("onset", False)
        time.sleep(max(0, fault_before + 15 - t()))
        with phase("partition sample"):
            sample("partition-active", False)
        with phase("partition traffic"):
            traffic("fault", "fault", [stable_key], 3)
        # Retain the public plan's real 180-second partition for every seed.
        observe_recovery_until(fault_before + 180, next(node for node in META if node != victim))
        command("partition")
        SEEN["fault_healed"] = t()
        if not wait_for(lambda: probe_node(victim).status == 200, 120):
            raise client.ObservationTimeout("rejoined rack readiness unobserved")
        SEEN["fence"] = measure_fence(victim, old_epoch, onset["t0"])
        dump("failover.jsonl", {"old_primary": primary_id, **SEEN["fence"]})
    elif PLAN == "node-loss":
        candidates = sorted(locations(SEEN["healthy"]["views"].get(LEDGER[stable_key]["object_id"], {})))
        fault_target = SEEN["fault_target"] = rng.choice(candidates or ROLES)
        metrics([fault_target], "before-kill")
        command("kill", fault_target)
        kill_at = SEEN["fault_before"] = EVENTS[-1]["t"]
        volume = capture("lost-volume", {}, roles=[fault_target])
        command("destroy", fault_target, identities=sorted(identity for _, identity in volume["present"]))
        sample_moving("onset")
        time.sleep(max(0, kill_at + 15 - t()))
        traffic("fault", "fault", [stable_key], 3)
    elif PLAN == "bitflip":
        used = set()
        # The public plan has three waves at 0, 60 and 120 seconds with six
        # distinct units each and all three container types present.
        counts_by_wave = (
            {"data": 2, "parity": 2, "replica": 2},
            {"data": 2, "parity": 1, "replica": 3},
            {"data": 1, "parity": 2, "replica": 3},
        )
        for index, counts in enumerate(counts_by_wave):
            if index:
                time.sleep(max(0, fault_before + 60 * index - t()))
            current = sample(f"pre-flip-{index}")
            selected = choose_flips(current, used, counts)
            if index == 0:
                fault_before = SEEN["fault_before"] = t()
            if selected is None:
                dump("collector-events.jsonl", {"event": "insufficient-distinct-live-flip-targets", "wave": index, "t": t()})
            else:
                inject_flips(selected, used)
            if index == 0:
                sample_moving("onset")
                victims = list(dict.fromkeys(str(f["identity"][1]) for f in flipped if f["category"] != "replica"))
                time.sleep(max(0, fault_before + 30 - t()))
                for obj in victims[:3]:
                    reply = CLUSTER.rollback(obj, expect=None)
                    event = {"kind": "operator-rollback", "object_id": obj, "status": reply.status, "t": t()}
                    EVENTS.append(event)
                    dump("faults.jsonl", event)
        last_flip = max((e["t"] for e in EVENTS if e["kind"] == "bitflip"), default=t())
        time.sleep(max(0, last_flip + 15 - t()))
        traffic("fault", "fault", [stable_key], 3)
        verified = len(flipped) == 18
    else:
        entry = LEDGER[late]
        arm = {"object_id": entry["object_id"],
               "fragments": {f"{i[1]}/{i[2]}": data[0] for i, data in oracle(entry).items()
                             if i[0] == "f"}}
        command("slow", arm)
        started = wait_for(lambda: next((row for row in wire()[1] if row.get("slow_start")
                                         and row.get("object_id") == arm["object_id"]), None), 30)
        verified, fault_target = False, None
        slow_at = EVENTS[-1]["t"]
        if started:
            fault_target = started["slow_start"]
            slow_at = started["time"] - ORIGIN
            # Verify the separate read delay while the same target is armed.
            before = t()
            response = raw("GET", NODES[fault_target]["peer_url"] + "/healthz")
            elapsed = t()-before
            dump("faults.jsonl", {"kind": "delay-probe", "node": fault_target, "elapsed_s": elapsed,
                                  "http_status": response.status})
            verified = elapsed >= .035 and bool(response.status)
        sample_moving("onset")
        time.sleep(max(0, slow_at + 15 - t()))
        traffic("fault", "fault", [stable_key], 6)
        migrated = wait_migration([late], 120)
        if not migrated:
            raise client.ObservationTimeout("slow disk observation incomplete")
        actual_delays = delayed_writes(wire()[1], arm, migrated[late], ROLES)
        verified = verified and any(r["slow"] == fault_target for r in actual_delays)
        dump("faults.jsonl", {"kind": "delay-traffic", "node": fault_target, "requests": actual_delays, "t": t()})
        command("slow")
    return verified


def observe_node_repair(post):
    target = SEEN["fault_target"]
    earliest = SEEN["fault_before"] + INVENTORY["config"]["repair_delay_s"] - 10
    deadline = SEEN["repair_deadline"] = earliest + 180
    early = SEEN["pre_repair_observations"] = []
    last_deficit = None

    def observe(row):
        nonlocal last_deficit
        if not row["views"]:
            return False
        # A listing that straddles the boundary cannot prove an early move.
        if row["t1"] < earliest:
            early.append(row)
        if any(target in locations(v) for v in row["views"].values()):
            last_deficit = row["t0"]
            return False
        return True

    observe(post)
    # Start one second before the tolerance boundary and keep polling through
    # it. A slow listing must not shift the subsequent 180-second deadline.
    time.sleep(max(0, earliest - 1 - t()))
    observe(sample("before-repair-delay", False))

    def no_references_to_lost_role():
        begin = t()
        layouts = views()
        row = {"name": "repair-progress", "t0": begin, "t1": t(), "views": layouts}
        if row["t1"] < earliest:
            dump("listings.jsonl", row)
            SAMPLES.append(row)
        if observe(row) and row["t1"] >= earliest:
            return row["t1"]

    cleared = wait_for(no_references_to_lost_role, deadline - t())
    repaired = sample("post-repair")
    if observe(repaired) and cleared is None:
        cleared = repaired["t1"]
    SEEN["repair_last_reference"] = last_deficit
    SEEN["repair_cleared"] = cleared
    if last_deficit is not None and recovered_loss(repaired, target):
        SEEN["repair_interval"] = (last_deficit, repaired["scan_end"])


def after_fault():
    post = sample("post-fault", False)
    if PLAN == "node-loss":
        observe_node_repair(post)
    elif PLAN in ("rack-partition", "encode-crash"):
        # Observe the location contract before the separate hot-read trigger can roll it back.
        member = SEEN["fence"]["expected_leader"] if PLAN == "rack-partition" else SEEN["primary"]
        observe_recovery_until(SEEN["fault_healed"] + 60, member)
        sample("before-hot")
    wait_migration(late_keys(), 120)


def hot_reads(cold):
    hot = [key for key in cold if state_of(key).get("state") == RECLAIMED]
    operator_rollbacks = {e["object_id"] for e in EVENTS if e["kind"] == "operator-rollback"}
    SEEN["cold_completion"] = late_keys() + [
        key for key in cold if key not in hot and LEDGER[key]["object_id"] not in operator_rollbacks]
    SEEN["hot"], SEEN["hot_from"] = hot, t()
    for _ in range(30):
        for key in hot:
            op("hot", "range", key)


def final_reads():
    if PLAN in ("node-loss", "bitflip"):
        time.sleep(max(0, SEEN["onset"]["t1"] + 23 - t()))
    written = []
    for _ in range(2):
        written.append(make("churn", 670, "churn")["status"] == "ok")
        if written[-1]:
            op("churn", "get", "churn")
    if all(written):
        # After an unanswered write the current version is unknown to the evaluator.
        op("churn", "delete", "churn")
        op("churn", "get", "churn")
    for key, entry in tuple(LEDGER.items()):
        if not entry.get("deleted"):
            op("final", "range" if len(entry["data"]) > CHUNK else "get", key)
    SEEN["final_reads"] = True


def finish(faults_valid):
    fault_observations = len((ROOT / "faults.jsonl").read_text().splitlines()) if (ROOT / "faults.jsonl").exists() else 0
    dump("case-observation.jsonl", {"case": f"{PLAN}/{SEED}", "seed": SEED, "operations": len(OPS),
                                   "layout_samples": len(SAMPLES), "fault_observations": fault_observations,
                                   "elapsed": t(), "faults_verified": faults_valid})


if __name__ == "__main__":
    main()
