"""Replication, pointer ordering, consistent prefix, registry and alias-history predicates."""
from __future__ import annotations

from common import NS, REGIONS, Incomplete, coverage, decimal, other, percentile, require, rows, sha_bytes

FAULT_EVENTS = ("wan-throttle", "wan-partition", "worker-stop", "region-blackout", "region-isolation", "upgrade",
                "device-fault")
SETTLE_NS = 60 * NS
LARGE_OBJECT = 8 << 20


def fault_windows(e, c):
    windows = []
    for name in FAULT_EVENTS:
        starts = e.events(c, name + "-start")
        ends = e.events(c, name + "-end")
        for index, start in enumerate(starts):
            end = ends[index]["at_ns"] if index < len(ends) else c["ended_ns"]
            windows.append((start["at_ns"], end + SETTLE_NS))
    return windows


def write_index(c):
    return {w["id"]: w for w in rows(c, "writes")}


def secondary_at(e, c, at_ns):
    epoch, holder = e.holder_at(c, at_ns)
    if holder is None:
        raise Incomplete("no primary at %d" % at_ns)
    return other(holder)


def marker_observation(e, c, ack, item, target):
    get = e.http(c, item["http_id"])
    coverage(get.get("transport") != "timeout", "marker read timed out")
    coverage(get["method"] == "GET" and get["region"] == target and get["path"] == ack["path"]
             and get["send_ns"] >= ack["end_ns"] and get["first_byte_ns"] == item["first_visible_ns"]
             and get["first_byte_ns"] >= get["send_ns"], "unbound marker observation")
    require(e.ok(get) and e.body(c, get) == e.sent(c, ack), "marker visible in %s with other bytes" % target)
    return get


def marker_delays(e, c, start_ns, end_ns, exclude=()):
    writes = write_index(c)
    delays = []
    for marker in rows(c, "markers"):
        write = writes.get(marker["write_id"])
        if write is None:
            raise Incomplete("marker without its write record")
        ack = e.http(c, write["http_id"])
        if not e.ok(ack) or not start_ns <= ack["end_ns"] <= end_ns:
            continue
        if any(a <= ack["end_ns"] <= b for a, b in exclude):
            continue
        target = secondary_at(e, c, ack["end_ns"])
        visible = [v for v in marker.get("visible", []) if v["region"] == target]
        if not visible:
            delays.append((marker, None, None))
            continue
        item = visible[0]
        get = marker_observation(e, c, ack, item, target)
        upper = (get["first_byte_ns"] - ack["end_ns"]) / NS
        lower = 0.0
        if item.get("last_absent_http_id"):
            absent = e.http(c, item["last_absent_http_id"])
            coverage(absent["region"] == target and absent["path"] == get["path"]
                     and absent["status"] == 404 and absent["transport"] is None,
                     "invalid negative marker observation")
            lower = max(0.0, (absent["send_ns"] - ack["end_ns"]) / NS)
        delays.append((marker, lower, max(0.0, upper)))
    return delays


def visibility_in_window(e, c, start_ns, end_ns, minimum=30, exclude=()):
    delays = marker_delays(e, c, start_ns, end_ns, exclude)
    coverage(len(delays) >= minimum, "markers in the measured window: %d" % len(delays))
    missing = sum(upper is None for _, _, upper in delays)
    require(not missing, "%d acknowledged markers never became visible in the secondary" % missing)
    coverage(all(low <= high for _, low, high in delays), "reversed marker observation interval")
    return [high for _, _, high in delays]


def visibility(e, c):
    """X5-REP-001 (REQ-X5-REP-001)."""
    windows = fault_windows(e, c)
    values = visibility_in_window(e, c, c["started_ns"], c["ended_ns"], minimum=300, exclude=windows)
    final = e.objects(e.snapshot(c, "west", "final"))
    checked = 0
    for write in rows(c, "writes"):
        if write.get("writer") != "routed" or write.get("kind") != "put" or write.get("bytes", 0) > (1 << 20):
            continue
        ack = e.http(c, write["http_id"])
        if not e.ok(ack) or any(a <= ack["end_ns"] <= b for a, b in windows):
            continue
        if secondary_at(e, c, ack["end_ns"]) != "west":
            continue
        entry = final.get((write["tenant"], write["namespace"], write["key"]))
        require(entry is not None and entry["sha256"] == write["sha256"],
                "acknowledged mutation missing in the secondary: " + write["key"])
        checked += 1
    coverage(checked >= 500, "baseline acknowledged mutations checked: %d" % checked)
    deleted = [e.http(c, probe["http_id"]) for probe in rows(c, "object_probes")]
    deleted = [record["path"].split("/", 5)[4:] for record in deleted if record["method"] == "DELETE" and e.ok(record)]
    coverage(deleted, "no acknowledged deletion")
    for namespace, key in deleted:
        require(("alpha", namespace, key) not in final, "deleted object still visible in the secondary: " + key)
    return {"markers": len(values), "p95_s": percentile(values, 0.95), "max_s": max(values), "mutations": checked}


def pointer_order(e, c):
    """X5-REP-002 (REQ-X5-REP-002): no dangling reference observed by any scan.

    An alias also references the record of the version it names; that reference has no digest.
    """
    kinds = set()
    scans = rows(c, "pointer_scans", 20)
    listed = {}
    for scan in scans:
        read = e.http(c, scan["read_http_id"])
        if e.ok(read):
            listed.setdefault((scan["region"], scan["kind"], scan["pointer"]), []).append(read["send_ns"])
    undecided = []
    for scan in scans:
        read = e.http(c, scan["read_http_id"])
        if not e.ok(read):
            continue
        kinds.add(scan["kind"])
        for reference in rows(scan, "references"):
            get = e.http(c, reference["get_http_id"])
            coverage(get["send_ns"] >= read["end_ns"], "reference fetched before its pointer was read")
            require(get.get("region") == scan["region"], "reference fetched from another region")
            where = "%s in %s, referenced by the %s %s" % (reference["key"], scan["region"], scan["kind"], scan["pointer"])
            if not e.ok(get):
                coverage(get.get("transport") is None, "no answer to a reference read: " + where)
                # The list read precedes the fetch. Only a later read that still lists the pointer shows the
                # pointer and the missing object at the same time; a pointer removed with its objects between
                # the two reads (resynchronisation of a former primary) is not a dangling reference.
                relisted = any(at >= get["end_ns"]
                               for at in listed.get((scan["region"], scan["kind"], scan["pointer"]), ()))
                require(not relisted, "dangling reference: %s answered %s" % (where, get.get("status")))
                undecided.append("%s answered %s and the pointer was not listed again" % (where, get.get("status")))
                continue
            if reference["sha256"] is None:
                continue
            if get["method"] == "HEAD":
                require(e.header(get, "etag") == '"%s"' % reference["sha256"], "dangling reference (digest): " + where)
            else:
                body = get.get("response_body") or {}
                if body.get("bytes", 0) > LARGE_OBJECT:
                    require(body.get("sha256") == reference["sha256"], "dangling reference (bytes): " + where)
                else:
                    require(sha_bytes(e.body(c, get)) == reference["sha256"], "dangling reference (bytes): " + where)
    wanted = {"version", "alias"} | ({"checkpoint"} if c["family"] in ("switchover", "regionloss") else set())
    coverage(wanted <= kinds, "pointer kinds scanned %s, need %s" % (sorted(kinds), sorted(wanted)))
    coverage(not undecided, "; ".join(undecided[:2]))
    return {"scans": len(scans), "kinds": sorted(kinds)}


def consistent_prefix(e, c):
    """X5-REP-003 (REQ-X5-REP-003)."""
    writes = write_index(c)
    reads = 0
    for chain in rows(c, "chains", 5):
        acks = []
        for write_id in chain["write_ids"]:
            record = e.http(c, writes[write_id]["http_id"])
            acks.append(record)
        if not all(e.ok(r) for r in acks):
            continue
        for first, second in zip(acks, acks[1:]):
            coverage(second["send_ns"] >= first["end_ns"], "chain writes were not issued sequentially")
        keys = chain["keys"]
        for read in chain.get("reads", []):
            record = e.http(c, read["http_id"])
            if not e.ok(record):
                continue
            page = e.json_body(c, record) or {}
            present = {item["key"] for item in page.get("objects", [])}
            observed = [k in present for k in keys]
            require(observed == sorted(observed, reverse=True),
                    "LIST in %s shows chain %s out of commit order: %s" % (read["region"], chain["chain_id"],
                                                                          "".join("1" if x else "0" for x in observed)))
            reads += any(observed)
    coverage(reads >= 20, "nonempty chain LIST observations: %d" % reads)
    return {"chain_reads": reads}


def partition_catchup(e, c):
    """X5-REP-004 (REQ-X5-REP-004)."""
    start, end = e.event(c, "wan-partition-start")["at_ns"], e.event(c, "wan-partition-end")["at_ns"]
    delays = marker_delays(e, c, start, end)
    coverage(len(delays) >= 60, "markers acknowledged during the partition: %d" % len(delays))
    writes = write_index(c)
    catchup = []
    for marker, lower, upper in delays:
        require(upper is not None, "marker acknowledged during the partition never replicated")
        ack = e.http(c, writes[marker["write_id"]]["http_id"])
        coverage(lower <= upper, "reversed marker observation interval")
        catchup.append(max(0, ack["end_ns"] + upper * NS - end) / NS)
    primary = other(secondary_at(e, c, start))
    secondary = other(primary)
    final = e.objects(e.snapshot(c, secondary, "post-heal"))
    checked = 0
    for write in rows(c, "writes"):
        if write.get("kind") != "put":
            continue
        ack = e.http(c, write["http_id"])
        if not e.ok(ack) or ack.get("region") != primary or not start <= ack["end_ns"] <= end:
            continue
        version = (e.json_body(c, ack) or {}).get("version_id")
        entry = final.get((write["tenant"], write["namespace"], write["key"]))
        require(entry is not None and entry["sha256"] == write["sha256"], "partition-time write lost: " + write["key"])
        require(entry["version_id"] == version, "partition-time write applied as another version: " + write["key"])
        checked += 1
    coverage(checked >= 100, "partition-time mutations checked: %d" % checked)
    return {"markers": len(delays), "mutations": checked, "catchup_s": max(catchup)}


def control_priority(e, c):
    """X5-REP-005 (REQ-X5-REP-005, SHOULD)."""
    start, end = e.event(c, "wan-throttle-start")["at_ns"], e.event(c, "wan-throttle-end")["at_ns"]
    published = [x for x in e.events(c, "release-publish") if start <= x["at_ns"] <= end]
    coverage(any(x.get("detail", {}).get("bytes", 0) >= 256 << 20 for x in published),
             "no large release replicated during the throttle")
    polls = sorted((p for p in rows(c, "alias_polls")), key=lambda p: e.http(c, p["http_id"])["end_ns"])
    delays = []
    for write in rows(c, "writes"):
        if write.get("kind") != "alias":
            continue
        ack = e.http(c, write["http_id"])
        if not e.ok(ack) or not start <= ack["end_ns"] <= end:
            continue
        seq = decimal((e.json_body(c, ack) or {}).get("seq"))
        target = secondary_at(e, c, ack["end_ns"])
        seen = None
        sampled = False
        for poll in polls:
            record = e.http(c, poll["http_id"])
            if (poll["region"] == target and poll["tenant"] == write["tenant"] and poll["alias"] == write["alias"]
                    and e.ok(record) and record["send_ns"] >= ack["end_ns"] and record["end_ns"] <= end):
                sampled = True
                body = e.json_body(c, record) or {}
                if decimal(body.get("seq", "0")) >= seq:
                    seen = record["end_ns"]
                    break
        coverage(sampled, "no secondary alias poll after acknowledgement during the throttle")
        require(seen is not None, "alias update never observed during bulk replication")
        delays.append((seen - ack["end_ns"]) / NS)
    coverage(len(delays) >= 3, "alias updates during the throttle: %d" % len(delays))
    return {"alias_updates": len(delays), "max_alias_s": max(delays)}


REGISTRY_PROBES = {"version-ok": (201, None), "version-missing-blob": (422, "BLOB_MISSING"),
                   "version-bad-sha": (422, "CHECKSUM_MISMATCH"), "alias-cas-ok": (200, None),
                   "alias-cas-stale": (409, "CONFLICT"), "secondary-version": (421, "REGION_NOT_PRIMARY"),
                   "secondary-alias": (421, "REGION_NOT_PRIMARY"), "version-read-primary": (200, None),
                   "version-read-secondary": (200, None)}


def registry_api(e, c):
    """X5-REG-001 (REQ-X5-REG-001)."""
    probes = {p["name"]: p for p in rows(c, "registry_probes", len(REGISTRY_PROBES))}
    coverage(set(REGISTRY_PROBES) <= set(probes), "registry probes missing")
    records = {}
    for name, (status, code) in REGISTRY_PROBES.items():
        record = e.http(c, probes[name]["http_id"])
        records[name] = record
        require(record.get("status") == status, "registry probe %s answered %s" % (name, record.get("status")))
        if code:
            require((e.error(c, record) or {}).get("code") == code, "registry probe %s error code" % name)
    created = e.json_body(c, records["version-ok"]) or {}
    for name in ("version-read-primary", "version-read-secondary"):
        require(e.json_body(c, records[name]) == created, "registry version record changed or differs in " + name)
    contents = {}
    for snapshot in rows(c, "snapshots"):
        for version in snapshot.get("versions", []):
            key = (snapshot["region"], version["tenant"], version["model"], version["version"])
            digest = (version["native_release"], version.get("adapter"), version["manifest_sha256"])
            require(contents.setdefault(key, digest) == digest, "version %s@%s denotes different content in %s" % (
                version["model"], version["version"], snapshot["region"]))
    return {"probes": len(REGISTRY_PROBES), "versions": len(contents)}


def alias_history(e, c):
    """X5-REG-002 (REQ-X5-REG-002)."""
    committed = {}
    for write in rows(c, "writes"):
        if write.get("kind") != "alias":
            continue
        record = e.http(c, write["http_id"])
        if not e.ok(record):
            continue
        body = e.json_body(c, record) or {}
        triple = (body.get("alias"), body.get("ref"), decimal(body.get("seq")), decimal(body.get("epoch")))
        key = (write["tenant"], *triple)
        committed.setdefault(key, (record["region"], record["end_ns"]))
    coverage(len(committed) >= 5, "acknowledged alias updates: %d" % len(committed))
    promotions = [g for g in e.grants(c) if g.get("via") == "acquire"][1:]
    orphaned = set()
    survivor = None
    rejoin_ns = None
    if promotions and c["family"] in ("regionloss", "partition"):
        survivor = promotions[0]["holder"]
        snapshot = e.snapshot(c, survivor, "promotion")
        held = {(a["tenant"], a["alias"]): decimal(a["seq"]) for a in snapshot.get("aliases", [])}
        for key, (region, _) in committed.items():
            tenant, alias, _, seq, epoch = key
            if (region == other(survivor) and seq > held.get((tenant, alias), 0)
                    and epoch < decimal(promotions[0]["epoch"])):
                orphaned.add(key)
        rejoin_ns = e.event(c, "rejoin")["at_ns"]
    observed = 0
    for region in REGIONS:
        last = {}
        resets = {}
        polls = sorted((p for p in rows(c, "alias_polls") if p["region"] == region),
                       key=lambda p: e.http(c, p["http_id"])["end_ns"])
        for poll in polls:
            record = e.http(c, poll["http_id"])
            if not e.ok(record):
                continue
            body = e.json_body(c, record) or {}
            triple = (body.get("alias"), body.get("ref"), decimal(body.get("seq")), decimal(body.get("epoch")))
            identity = (poll["tenant"], triple[0])
            key = (poll["tenant"], *triple)
            require(key in committed, "alias read in %s returned an unacknowledged target %r" % (region, triple))
            if survivor == region and record["send_ns"] >= promotions[0]["granted_ns"]:
                require(key not in orphaned, "survivor exposed an alias update of the lost primary")
            previous = last.get(identity)
            if previous is not None and triple[2] < previous:
                allowed = (survivor is not None and region == other(survivor) and rejoin_ns is not None
                           and record["send_ns"] >= rejoin_ns and resets.get(identity, 0) == 0)
                require(allowed, "alias %s went backwards in %s (seq %d -> %d)" % (triple[0], region, previous, triple[2]))
                resets[identity] = resets.get(identity, 0) + 1
            last[identity] = triple[2]
            observed += 1
    coverage(observed >= 100, "alias reads: %d" % observed)
    return {"committed": len(committed), "reads": observed, "orphaned": len(orphaned)}
