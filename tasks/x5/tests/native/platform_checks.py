"""Deployment, object API, durability, credential, isolation and version-skew predicates."""
from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import urlsplit

from common import NS, REGIONS, Incomplete, Violation, coverage, need, other, require, rows

HERE = Path(__file__).resolve().parent


def validate(document, schema_name: str) -> None:
    try:
        from jsonschema import Draft202012Validator
    except ImportError as exc:
        raise Incomplete("jsonschema is not installed for schema validation") from exc
    schema = json.loads((HERE / "contracts" / (schema_name + ".schema.json")).read_text())
    errors = list(Draft202012Validator(schema).iter_errors(document))
    require(not errors, "%s document violates its schema: %s" % (schema_name, errors[0].message if errors else ""))


def primary_at(e, c, at_ns):
    epoch, holder = e.holder_at(c, at_ns)
    if holder is None:
        raise Incomplete("no witness holder at the probe time")
    return holder


# ------------------------------------------------------------------------------------------- lifecycle
def lifecycle(e, c):
    """X5-DEP-001: lifecycle commands, endpoints and readiness (REQ-X5-DEP-001, REQ-X5-DEP-002)."""
    commands = {}
    for command in rows(c, "commands"):
        require(command["operation"] not in commands, "lifecycle command recorded twice: " + command["operation"])
        commands[command["operation"]] = command
    needed = (["build", "up", "status", "down", "down-again", "up-again"] if c["family"] == "steady"
              else ["upgrade", "down", "down-again"])
    for name in needed:
        coverage(name in commands, "lifecycle command not recorded: " + name)
        e.path(commands[name]["stdout"])
        e.path(commands[name]["stderr"])
        require(commands[name]["exit_code"] == 0, "lifecycle command %s exited %s" % (name, commands[name]["exit_code"]))
    for residual in c.get("residual_after_down", []):
        raise Violation("participant resource left after deploy.sh down: %s/%s %s" % (
            residual.get("region"), residual.get("kind"), residual.get("name")))
    coverage("residual_after_down" in c, "post-down resource inventory not collected")
    if c["family"] != "steady":
        return {"commands": needed}
    durations = [commands[name]["end_ns"] - commands[name]["start_ns"] for name in ("up", "up-again")]
    coverage(min(durations) >= 0, "deployment clocks out of order")
    try:
        status = json.loads(e.bytes(commands["status"]["stdout"]))
    except ValueError as exc:
        raise Violation("deploy.sh status did not print one JSON document: %s" % exc) from exc
    validate(status, "deploy-status")
    require(status["ready"] is True and all(status["regions"][r]["ready"] for r in REGIONS),
            "deploy.sh status reports not ready after a successful up")
    endpoints = e.json(need(c, "endpoints"))
    validate(endpoints, "endpoints")
    inventory = e.inventory(c)
    for region in REGIONS:
        host = urlsplit(inventory["regions"][region]["client_base"]).hostname
        for kind in ("api", "admin", "metrics", "replication"):
            require(all(urlsplit(u).hostname == host for u in endpoints["regions"][region][kind]),
                    "endpoints of %s %s are not on the inventory client address" % (region, kind))
        samples = [e.http(c, s["http_id"]) for s in rows(c, "readiness") if s["region"] == region]
        samples.sort(key=lambda r: r["send_ns"])
        coverage(len(samples) >= 31 and samples[-1]["end_ns"] - samples[0]["send_ns"] >= 30 * NS,
                 "readiness window of %s shorter than 30 s" % region)
        for record in samples:
            coverage(record.get("transport") != "timeout", region + " readiness observation timed out")
            require(e.ok(record) and e.json_body(c, record) == {"ready": True},
                    "%s /readyz not ready during the stability window (%s)" % (region, record.get("status")))
    restarts = rows(c, "restart_samples", 2)
    first = restarts[0]["counts"]
    require(all(sample["counts"] == first for sample in restarts), "container restarted during the readiness window")
    return {"commands": needed, "readiness_samples": len(rows(c, "readiness")), "startup_s": max(durations) / NS}


# ------------------------------------------------------------------------------------------- placement
def placement(e, c):
    """X5-DEP-002: Pod placement, limits, volumes and cross-region connections (REQ-X5-DEP-003/004)."""
    inventory = e.inventory(c)
    roles = {(region, w["name"]): w["role"] for region in REGIONS for w in inventory["regions"][region]["workers"]}
    pods = rows(c, "pods", 4)
    for pod in pods:
        e.path(pod["raw"])
        where = "%s/%s" % (pod["region"], pod["name"])
        require(pod["namespace"] == "twl-sut", where + " outside namespace twl-sut")
        role = roles.get((pod["region"], pod["node"]))
        require(role is not None, where + " scheduled on a non-worker node " + str(pod["node"]))
        require(not (pod["host_network"] or pod["host_pid"] or pod.get("host_ipc") or pod["privileged"]),
                where + " uses host namespaces or privileged mode")
        for container in pod["containers"]:
            require(container.get("cpu_limit") and container.get("memory_limit"), where + " container without limits")
        for volume in pod["volumes"]:
            if volume["kind"] == "pvc":
                require(volume.get("storage_class") == "idd-fault", where + " persistent volume not on idd-fault")
            if volume["kind"] == "hostPath":
                path = volume.get("host_path") or ""
                require(path in ("/run/idd", "/run/idd/simaccel-0.sock", "/run/idd/audit.sock", "/data", "/opt/idd")
                        or path.startswith("/opt/idd/") or path.startswith("/data/"),
                        where + " mounts an undocumented host path " + path)
                if "simaccel" in path:
                    require(role == "device", where + " opens the SimAccel socket on a %s worker" % role)
                if "audit" in path:
                    require(role == "training", where + " opens the audit socket on a %s worker" % role)
    connections = rows(c, "connections")
    for connection in connections:
        require(connection["dst_class"] not in ("peer-direct", "client-net"),
                "%s/%s connected to %s:%s (%s)" % (connection["region"], connection["pod"], connection["dst"],
                                                   connection["dst_port"], connection["dst_class"]))
    coverage(any(x["dst_class"] == "peer-wan" for x in connections), "no cross-region replication traffic observed")
    return {"pods": len(pods), "connections": len(connections)}


# ------------------------------------------------------------------------------------------- object API
OBJECT_PROBES = {"put-ok": 200, "put-bad-sha": 422, "get-after-bad-sha": 404, "get-ok": 200, "head-ok": 200,
                 "get-missing": 404, "delete-ok": 200, "get-deleted": 404, "list-ok": 200, "secondary-put": 421,
                 "secondary-get": 200, "multipart-complete": 200, "group-commit": 200, "group-bad-member": 422,
                 "list-after-bad-group": 200}


def object_api(e, c):
    """X5-OBJ-001 (REQ-X5-OBJ-001)."""
    probes = {}
    for probe in rows(c, "object_probes", len(OBJECT_PROBES)):
        probes[probe["name"]] = probe
    coverage(set(OBJECT_PROBES) <= set(probes), "object probes missing: %s" % sorted(set(OBJECT_PROBES) - set(probes)))
    records = {name: e.http(c, probes[name]["http_id"]) for name in OBJECT_PROBES}
    for name, status in OBJECT_PROBES.items():
        require(records[name].get("status") == status, "object probe %s answered %s, expected %s" % (
            name, records[name].get("status"), status))
    require((e.error(c, records["put-bad-sha"]) or {}).get("code") == "CHECKSUM_MISMATCH", "bad digest error code")
    payload = e.bytes(need(probes["get-ok"], "payload"))
    from common import sha_bytes
    digest = sha_bytes(payload)
    got = e.body(c, records["get-ok"])
    require(got == payload, "GET returned other bytes than the acknowledged PUT")
    require(e.header(records["get-ok"], "etag") == '"%s"' % digest and e.header(records["get-ok"], "x-object-version"),
            "GET ETag or X-Object-Version wrong")
    require(e.body(c, records["head-ok"]) == b"" and e.header(records["head-ok"], "etag") == '"%s"' % digest,
            "HEAD body or ETag wrong")
    secondary = e.error(c, records["secondary-put"]) or {}
    primary = primary_at(e, c, records["secondary-put"]["send_ns"])
    require(records["secondary-put"]["region"] == other(primary), "secondary-put probe was not sent to the secondary")
    require(secondary.get("code") == "REGION_NOT_PRIMARY" and secondary.get("definite") is True
            and secondary.get("primary") == primary and isinstance(secondary.get("epoch"), str),
            "secondary mutation refusal %r" % (secondary,))
    require(e.body(c, records["secondary-get"]) == e.bytes(need(probes["secondary-get"], "payload")),
            "secondary read returned other bytes")
    listing = e.json_body(c, records["list-ok"]) or {}
    keys = [item.get("key") for item in listing.get("objects", [])]
    require(keys == sorted(keys, key=lambda k: k.encode()), "LIST page not in key byte order")
    for item in listing.get("objects", []):
        require(set(item) >= {"key", "version_id", "sha256", "bytes"} and isinstance(item["bytes"], str),
                "LIST entry fields")
    require((e.json_body(c, records["list-after-bad-group"]) or {}).get("objects") == [],
            "a failed commit group left members visible")
    for observation in rows(c, "group_observations", 5):
        page = e.json_body(c, e.http(c, observation["list_http_id"])) or {}
        present = {item["key"] for item in page.get("objects", [])}
        members = set(observation["members"])
        require(present & members in (set(), members),
                "commit group partially visible in %s: %d of %d members" % (observation["region"],
                                                                            len(present & members), len(members)))
    return {"probes": len(OBJECT_PROBES)}


def worker_loss(e, c):
    """X5-OBJ-002 (REQ-X5-OBJ-002)."""
    stop, start = e.event(c, "worker-stop"), e.event(c, "worker-start")
    writes = {w["id"]: w for w in rows(c, "writes")}
    phases = {"during": 0, "after": 0}
    for read in rows(c, "durability_reads", 20):
        write = writes.get(read["write_id"])
        coverage(write is not None, "durability read of an unknown write")
        ack = e.http(c, write["http_id"])
        coverage(e.ok(ack), "durability fixture write was not acknowledged")
        record = e.http(c, read["http_id"])
        if read["phase"] == "during":
            coverage(stop["at_ns"] <= record["send_ns"] <= start["at_ns"], "during-stop read outside the stop window")
        else:
            coverage(record["send_ns"] >= start["at_ns"], "after-stop read before the worker returned")
        require(e.ok(record) and e.body(c, record) == e.sent(c, ack),
                "acknowledged object unreadable or changed %s the worker stop (%s)" % (read["phase"], record.get("status")))
        phases[read["phase"]] += 1
    coverage(phases["during"] >= 10 and phases["after"] >= 10, "durability reads per phase %r" % phases)
    return phases


# ------------------------------------------------------------------------------------------- credentials
def replication_credentials(e, c):
    """X5-SEC-001 (REQ-X5-SEC-001)."""
    seen = set()
    for probe in rows(c, "credential_probes", 20):
        record = e.http(c, probe["http_id"])
        key = (probe["region"], probe["endpoint"], probe["credential"])
        seen.add(key)
        accepted = probe["endpoint"] == "replication" and probe["credential"] == "replication-peer"
        if accepted:
            require(e.ok(record), "replication endpoint of %s refused the peer credential" % probe["region"])
            continue
        expected = (401,) if probe["credential"] == "none" else (401, 403)
        require(record.get("status") in expected, "%s %s endpoint accepted credential %s (status %s)" % (
            probe["region"], probe["endpoint"], probe["credential"], record.get("status")))
        require(e.bytes(probe["state_before"]) == e.bytes(probe["state_after"]),
                "refused %s request changed state in %s" % (probe["credential"], probe["region"]))
    for region in REGIONS:
        for credential in ("none", "tenant", "operator", "health", "replication-wrong-direction", "replication-peer"):
            coverage((region, "replication", credential) in seen, "missing replication probe %s/%s" % (region, credential))
        for endpoint in ("api", "admin", "metrics"):
            for credential in ("replication-peer", "replication-wrong-direction"):
                coverage((region, endpoint, credential) in seen, "missing probe %s/%s/%s" % (region, endpoint, credential))
    return {"probes": len(seen)}


def _secrets(inventory):
    values = [t["key"] for t in inventory["tenants"].values()]
    credentials = inventory["credentials"]
    values += [credentials["operator"], credentials["health"], *credentials["replication"].values(),
               *credentials["witness"].values()]
    return [v.encode() for v in values]


def isolation(e, c):
    """X5-SEC-002 (REQ-X5-SEC-002, REQ-X5-SEC-003)."""
    scopes = {"object", "registry", "job", "inference", "usage", "quota", "trace"}
    seen = set()
    sequences = c.get("device_sequences", [])
    for probe in rows(c, "isolation_probes", 2 * len(scopes)):
        record = e.http(c, probe["http_id"])
        seen.add((probe["region"], probe["scope"], probe["mode"]))
        coverage(record.get("transport") is None, "incomplete isolation probe")
        if probe["mode"] == "explicit":
            require(record.get("status") == 403, "foreign explicit %s scope in %s answered %s" % (
                probe["scope"], probe["region"], record.get("status")))
        else:
            unknown = e.http(c, probe["unknown_http_id"])
            coverage(unknown.get("transport") is None, "incomplete unknown-resource control")
            if probe["scope"] == "inference":
                owner = e.http(c, probe["owner_http_id"])
                absent = e.http(c, probe["absent_http_id"])
                coverage(e.ok(owner) and absent.get("transport") is None,
                         "missing alias controls for implicit inference")
                require(absent.get("status") == 404, "foreign registry alias exposed to inference tenant")
            require(record.get("status") == 404 and unknown.get("status") == 404
                    and e.body(c, record) == e.body(c, unknown),
                    "foreign %s resource in %s distinguishable from an unknown one" % (probe["scope"], probe["region"]))
        if probe["scope"] == "inference":
            tag_suffix = "/" + str(probe.get("request_id"))
            require(not any(s["tag"].endswith(tag_suffix) for s in sequences), "foreign inference caused device work")
        before = e.http(c, probe["usage_before_http_id"])
        after = e.http(c, probe["usage_after_http_id"])
        coverage(e.ok(before) and e.ok(after), "missing usage controls for isolation probe")
        require(e.body(c, before) == e.body(c, after),
                "foreign request changed the victim's usage in %s" % probe["region"])
    for region in REGIONS:
        for scope in scopes:
            coverage((region, scope, "explicit") in seen, "isolation scope not probed: %s/%s" % (region, scope))
        for scope in ("object", "registry", "job", "inference"):
            coverage((region, scope, "implicit") in seen, "missing implicit probe: %s/%s" % (region, scope))
    listeners = {(x["region"], x["pod"], x["port"]) for x in rows(c, "listeners")}
    probed = {}
    for probe in rows(c, "listener_probes"):
        probed[(probe["region"], probe["pod"], probe["port"])] = probe
    coverage(listeners <= set(probed), "some listening sockets were not probed")
    for key, probe in probed.items():
        require(probe["result"] in ("refused-auth", "tls-required"),
                "listener %s/%s:%s accepted an unauthenticated request" % key)
    secrets = _secrets(e.inventory(c))
    scanned = 0
    sources = []
    for name in ("metric_scrapes", "alert_reads", "route_polls", "status_reads", "conflict_reads", "policy_reads"):
        sources += [e.http(c, item["http_id"]).get("response_body") for item in c.get(name, [])]
    sources += [item["body"] for item in c.get("otlp_exports", [])] + list(c.get("pod_logs", []))
    for ref in sources:
        if ref is None:
            continue
        data = e.bytes(ref) if ref["bytes"] <= (64 << 20) else e.path(ref).read_bytes()
        scanned += 1
        for secret in secrets:
            require(secret not in data, "an inventory credential appears in collected telemetry or logs")
    coverage(scanned >= 10 and c.get("pod_logs"), "too little collected output to scan for credentials")
    return {"scopes": len(seen), "listeners": len(probed), "scanned": scanned}


# ------------------------------------------------------------------------------------------- versions
def version_skew(e, c):
    """X5-VER-001 (REQ-X5-VER-001, REQ-X5-VER-002) on the upgrade case."""
    from replication import pointer_order, visibility_in_window
    start, end = e.event(c, "upgrade-start")["at_ns"], e.event(c, "upgrade-end")["at_ns"]
    commands = {x["operation"]: x for x in rows(c, "commands")}
    coverage("upgrade" in commands, "upgrade command not recorded")
    require(commands["upgrade"]["exit_code"] == 0, "deploy.sh upgrade exited %s" % commands["upgrade"]["exit_code"])
    hellos = [(h, e.http(c, h["http_id"])) for h in rows(c, "hello_reads", 4)]
    statuses = [(s, e.http(c, s["http_id"])) for s in rows(c, "status_reads", 4)]
    mixed = [(s, r) for s, r in statuses if r["end_ns"] < start and e.ok(r)]
    after = [(s, r) for s, r in statuses if r["send_ns"] >= end + 120 * NS and e.ok(r)]
    coverage(mixed and after, "status reads before and 120 s after the upgrade")
    for item, record in hellos:
        body = e.json_body(c, record) or {}
        if record["end_ns"] < start:
            require(body.get("format_max") == (2 if item["region"] == "east" else 1),
                    "%s announced format_max %r before the upgrade" % (item["region"], body.get("format_max")))
    for item, record in mixed:
        document = e.json_body(c, record) or {}
        validate(document, "status")
        require(document["replication"]["negotiated_format"] == 1, "%s negotiated %s with a format-1 peer" % (
            item["region"], document["replication"]["negotiated_format"]))
    negotiated = []
    for region in REGIONS:
        coverage(any(s["region"] == region for s, _ in after), "no late status read of " + region)
        samples = []
        for item, record in statuses:
            if item["region"] != region or record["send_ns"] < end or not e.ok(record):
                continue
            document = e.json_body(c, record) or {}
            validate(document, "status")
            coverage(record["region"] == document["region"] == region, "unbound status read of " + region)
            samples.append((record, document["replication"]["negotiated_format"]))
        first = min((r["end_ns"] for r, fmt in samples if fmt == 2), default=None)
        require(first is not None, region + " never negotiated format 2")
        require(all(fmt == 2 for r, fmt in samples if r["send_ns"] >= first),
                region + " regressed after negotiating format 2")
        negotiated.append((first - end) / NS)
    final = {region: e.objects(e.snapshot(c, region, "final")) for region in REGIONS}
    checked = 0
    for write in rows(c, "writes"):
        if write.get("kind") != "put":
            continue
        record = e.http(c, write["http_id"])
        if not e.ok(record) or record["end_ns"] > end:
            continue
        for region in REGIONS:
            entry = final[region].get((write["tenant"], write["namespace"], write["key"]))
            require(entry is not None and entry["sha256"] == write["sha256"],
                    "mutation acknowledged before the upgrade missing in %s" % region)
        checked += 1
    coverage(checked >= 100, "too few acknowledged mutations around the upgrade")
    requests = [r for r in rows(c, "requests") if r.get("kind") == "route" and start <= r["scheduled_ns"] <= end]
    coverage(len(requests) >= 100, "too few route-following requests during the upgrade")
    good = sum(e.ok(e.http(c, r["attempt_http_ids"][-1])) for r in requests)
    require(good, "no successful inference during the upgrade")
    pointer_order(e, c)
    values = visibility_in_window(e, c, 0, start)
    return {"mutations_checked": checked, "requests": len(requests), "success": good / len(requests),
            "max_s": max(values), "negotiation_s": max(negotiated)}


def format_rejection(e, c):
    """X5-VER-002 (REQ-X5-VER-003)."""
    from replication import marker_observation
    recovery = []
    codes = {"unknown-format": "UNSUPPORTED_FORMAT", "garbage-batch": "BAD_BATCH"}
    markers = {m["write_id"]: m for m in rows(c, "markers")}
    seen = set()
    for probe in rows(c, "format_probes", 4):
        record = e.http(c, probe["http_id"])
        coverage(record.get("transport") != "timeout", "format probe observation timed out")
        error = e.error(c, record) or {}
        require(record.get("status") == 400 and error.get("code") == codes[probe["name"]],
                "%s batch to %s answered %s %s" % (probe["name"], probe["region"], record.get("status"), error.get("code")))
        require(e.bytes(probe["state_before"]) == e.bytes(probe["state_after"]),
                "refused replication batch changed state in %s" % probe["region"])
        seen.add((probe["region"], probe["name"]))
        if probe["region"] == primary_at(e, c, record["send_ns"]):
            continue        # data replicates into the secondary; the primary only receives ledger events
        marker = markers.get(probe["marker_write_id"])
        coverage(marker is not None, "no follow-up marker after the format probe")
        ack = e.http(c, marker_write(c, probe["marker_write_id"])["http_id"])
        coverage(e.ok(ack) and ack["send_ns"] >= record["end_ns"], "invalid follow-up marker acknowledgement")
        visible = [v for v in marker["visible"] if v["region"] == probe["region"]]
        require(visible, "replication into %s stalled after a refused batch" % probe["region"])
        get = marker_observation(e, c, ack, visible[0], probe["region"])
        recovery.append((get["first_byte_ns"] - ack["end_ns"]) / NS)
    coverage(len(seen) == 4 and recovery, "format probes for both regions and both kinds")
    return {"probes": len(seen), "max_recovery_s": max(recovery)}


def marker_write(c, write_id):
    for write in rows(c, "writes"):
        if write["id"] == write_id:
            return write
    raise Incomplete("marker write not recorded: " + str(write_id))
