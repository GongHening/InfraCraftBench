"""Observability predicates: metrics and status agreement, lag accuracy, alerts, cross-region traces, dashboard."""
from __future__ import annotations

import json
import re

from common import MS, NS, REGIONS, Incomplete, coverage, decimal, other, require, rows
from evidence import metric, prometheus

REQUIRED_EVERY_SCRAPE = ("twl_geo_epoch", "twl_geo_role", "twl_route_document_epoch",
                         "twl_replication_negotiated_format")
REQUIRED_IN_CASE = ("twl_geo_lease_remaining_seconds", "twl_replication_lag_seconds",
                    "twl_replication_applied_records_total", "twl_fenced_writes_total", "twl_conflicts_open",
                    "twl_quota_used_tokens", "twl_inference_requests_total")
ROLES = ("primary", "secondary", "draining", "fenced")


def scrapes(e, c, region=None):
    return [(subject, (record["send_ns"] + record["end_ns"]) // 2, samples)
            for subject, record, samples in scrape_records(e, c, region)]


def scrape_records(e, c, region=None):
    result = []
    for item in rows(c, "metric_scrapes"):
        if region is not None and item["region"] != region:
            continue
        record = e.http(c, item["http_id"])
        if not e.ok(record):
            continue
        result.append((item["region"], record, prometheus(e.body(c, record).decode("utf-8", "replace"))))
    return sorted(result, key=lambda x: (x[1]["send_ns"] + x[1]["end_ns"]) // 2)


def cut_windows(e, c):
    """Intervals during which a region can know neither the witness nor its peer."""
    windows = []
    for name in ("region-isolation", "region-blackout"):
        for start in e.events(c, name + "-start"):
            ends = [x["at_ns"] for x in e.events(c, name + "-end") if x["at_ns"] > start["at_ns"]]
            windows.append((start["region"], start["at_ns"], (ends[0] if ends else c["ended_ns"]) + 30 * NS))
    return windows


def is_cut(windows, region, at):
    return any(r == region and a <= at <= b for r, a, b in windows)


def drain_intervals(e, c, grants):
    """Bind accepted switchover acknowledgments to adjacent independent witness transfers."""
    moves = [row for row in c.get("switchovers", []) if row.get("kind") in ("planned", "drill")]
    if not moves:
        return {}
    operator = e.inventory(c)["credentials"]["operator"]
    wire_transfers = {}
    for line in e.bytes(c["witness"]["log"]).splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            return {}
        if not isinstance(row, dict):
            return {}
        if (row.get("method"), row.get("path"), row.get("status")) == (
                "POST", "/v1/leases/twinlake-primary:transfer", 200) and type(row.get("at_ns")) is int:
            wire_transfers.setdefault(row["at_ns"], []).append(row)

    accepted = {}
    for move in moves:
        try:
            record = e.http(c, move.get("request_http_id"))
            request = json.loads(e.sent(c, record))
            response = e.json_body(c, record)
        except (Incomplete, ValueError):
            continue
        if (not e.ok(record) or record["status"] != 202 or record.get("method") != "POST"
                or record.get("path") != "/geo/v1/switchover"
                or e.request_header(record, "authorization") != "Bearer " + operator
                or not isinstance(request, dict) or not isinstance(response, dict)):
            continue
        source, target, epoch = response.get("from"), response.get("to"), response.get("expected_epoch")
        identity = response.get("id")
        if (source not in REGIONS or target != other(source) or record.get("region") not in (source, target)
                or not isinstance(identity, str) or not identity or identity != move.get("id")
                or (source, target) != (move.get("from"), move.get("to"))
                or response.get("state") != "DRAINING"
                or (request.get("to"), request.get("expected_epoch")) != (target, epoch)
                or not isinstance(epoch, str)):
            continue
        accepted.setdefault((source, target, epoch), []).append((record["send_ns"], record["end_ns"]))

    intervals = {}
    for old, new in zip(grants, grants[1:]):
        source, target = old["holder"], new["holder"]
        epoch, successor = decimal(old["epoch"]), decimal(new["epoch"])
        start, end = old["granted_ns"], new["granted_ns"]
        acks = accepted.get((source, target, str(epoch)), [])
        transfers = wire_transfers.get(end, [])
        if (len(acks) != 1 or len(transfers) != 1 or source not in REGIONS or target != other(source)
                or successor != epoch + 1 or new.get("via") != "transfer"
                or old.get("released_ns") != end or not start <= acks[0][0] <= acks[0][1] < end):
            continue
        ttl = old.get("ttl_ms")
        if type(ttl) is not int or ttl <= 0:
            continue
        lease = [start, *old.get("renewals_ns", []), end]
        if any(not 0 <= after - before < ttl * MS for before, after in zip(lease, lease[1:])):
            continue
        transfer = transfers[0]
        request, response = transfer.get("request"), transfer.get("response")
        if (transfer.get("region") != source or not isinstance(request, dict) or not isinstance(response, dict)
                or (request.get("holder"), request.get("to"), request.get("epoch")) != (source, target, str(epoch))
                or request.get("ttl_ms") != new.get("ttl_ms")
                or (response.get("holder"), response.get("epoch")) != (target, str(successor))):
            continue
        intervals[(source, epoch)] = acks[0][1], end
    return intervals


def in_verified_drain(intervals, record, region, epoch):
    interval = intervals.get((region, epoch))
    return (interval is not None and record.get("region") == region
            and interval[0] <= record["send_ns"] <= record["end_ns"] < interval[1])


def metrics_status(e, c):
    """X5-OBS-001 (REQ-X5-OBS-001)."""
    from platform_checks import validate
    data = scrape_records(e, c)
    coverage(len(data) >= 120, "metric scrapes: %d" % len(data))
    names = set()
    grants = e.grants(c)
    drains = drain_intervals(e, c, grants)
    windows = cut_windows(e, c)
    for region, record, samples in data:
        at = (record["send_ns"] + record["end_ns"]) // 2
        present = {name for name, _ in samples}
        names |= present
        for name in REQUIRED_EVERY_SCRAPE:
            require(name in present, "scrape of %s lacks %s" % (region, name))
        roles = {role: metric(samples, "twl_geo_role", region=region, role=role) for role in ROLES}
        require(all(len(v) == 1 for v in roles.values()) and sum(v[0] for v in roles.values()) == 1,
                "twl_geo_role of %s is not one-hot over the four roles" % region)
        active = [g for g in grants if g["granted_ns"] + 10 * NS <= at]
        later = [g for g in grants if g["granted_ns"] <= at]
        if not active or len(active) != len(later):
            continue                                    # within 10 s of an epoch change
        current = active[-1]
        epoch, holder = decimal(current["epoch"]), current["holder"]
        if is_cut(windows, region, at):
            require(roles["primary"][0] == 0 or region == holder, "cut-off region %s still reports primary" % region)
            continue
        values = metric(samples, "twl_geo_epoch", region=region)
        if epoch < 2 ** 53:
            require(values and int(values[0]) == epoch, "%s reports epoch %r, witness epoch %d" % (region, values, epoch))
        draining = (record.get("method") == "GET" and record.get("path") == "/metrics"
                    and region == holder and epoch < 2 ** 53 and values == [epoch]
                    and all(readings == [int(role == "draining")] for role, readings in roles.items())
                    and in_verified_drain(drains, record, region, epoch))
        require(draining or (roles["primary"][0] == 1) == (region == holder),
                "%s role gauge disagrees with the witness" % region)
    for name in REQUIRED_IN_CASE:
        require(name in names, "metric family %s never exported" % name)
    statuses = 0
    for item in rows(c, "status_reads"):
        record = e.http(c, item["http_id"])
        if not e.ok(record):
            continue
        document = e.json_body(c, record) or {}
        validate(document, "status")
        at = record["end_ns"]
        active = [g for g in grants if g["granted_ns"] + 10 * NS <= record["send_ns"]]
        if not active or len(active) != len([g for g in grants if g["granted_ns"] <= at]) \
                or is_cut(windows, item["region"], at):
            continue
        epoch, holder = decimal(active[-1]["epoch"]), active[-1]["holder"]
        draining = (record.get("method") == "GET" and record.get("path") == "/geo/v1/status"
                    and document["role"] == "draining" and item["region"] == document["region"]
                    == document["primary"] == holder
                    and in_verified_drain(drains, record, holder, epoch))
        require(decimal(document["epoch"]) == epoch
                and (draining or (document["role"] == "primary") == (item["region"] == holder)),
                "status of %s disagrees with the witness" % item["region"])
        statuses += 1
    coverage(statuses >= 20, "status documents checked: %d" % statuses)
    return {"scrapes": len(data), "statuses": statuses}


def measured_lag(e, c):
    """Return a function t -> the evaluator-measured lags (seconds) of the secondary that the markers allow.

    A marker is certainly not applied at t when t is no later than the send of a negative poll that preceded its
    first positive read, and it is certainly applied from the first byte of that positive read on. The lag is the
    age of the oldest marker that is not applied, so it is one of the returned ages (0 when every marker is
    applied). A marker without a captured visibility bracket stays possibly pending."""
    from replication import write_index, secondary_at
    writes = write_index(c)
    spans = []
    for marker in rows(c, "markers", 100):
        ack = e.http(c, writes[marker["write_id"]]["http_id"])
        if not e.ok(ack):
            continue
        target = secondary_at(e, c, ack["end_ns"])
        visible = next((v for v in marker.get("visible", []) if v["region"] == target), None)
        first_visible = last_absent = None
        if visible is not None:
            present = e.http(c, visible["http_id"])
            coverage(e.ok(present) and e.body(c, present) == e.sent(c, ack),
                     "marker response does not establish visibility")
            first_visible = present["first_byte_ns"]
            if visible.get("last_absent_http_id"):
                absent = e.http(c, visible["last_absent_http_id"])
                coverage(absent["region"] == target and absent["path"] == present["path"]
                         and absent["status"] == 404 and absent["transport"] is None,
                         "invalid absence sample for marker")
                last_absent = absent["send_ns"]
            elif "last_absent_ns" in visible:
                # The older observer only kept the first byte of a 404 with
                # an 800 ms client deadline, which bounds its send time.
                last_absent = visible["last_absent_ns"] - 800 * MS
        spans.append((ack["end_ns"], last_absent, first_visible, target))

    def lag(at, target):
        certain = 0.0
        possible = {0.0}
        for ack, absent, present, region in spans:
            if region != target or ack > at:
                continue
            age = (at - ack) / NS
            if absent is not None and at <= absent:
                certain = max(certain, age)
            if present is None or at < present:
                possible.add(age)
        return sorted(age for age in possible if age >= certain)

    return lag


def lag_accuracy(e, c):
    """X5-OBS-002 (REQ-X5-OBS-002)."""
    lag = measured_lag(e, c)
    skew = e.events(c, "skew-set")
    coverage(skew, "no clock offset injected")
    good, possibly_good, undecided, unmeasurable, total, large, skewed = 0, 0, 0, 0, 0, 0, 0
    for region, at, samples in scrapes(e, c):
        epoch, holder = e.holder_at(c, at)
        if holder is None or region == holder:
            continue
        values = metric(samples, "twl_replication_lag_seconds", source=holder, target=region)
        require(len(values) == 1, "secondary %s does not export one lag series for %s" % (region, holder))
        measured = lag(at, region)
        error = [abs(values[0] - age) for age in measured]
        bound = [err <= max(5.0, 0.5 * age) for err, age in zip(error, measured)]
        require(any(bound), "lag metric %.1f s vs measured %.1f-%.1f s" % (values[0], measured[0], measured[-1]))
        # While markers of a large lag become visible within one poll interval, the allowed lags lie so far
        # apart that no value is within the bound of all of them. Such a scrape cannot be judged, whatever
        # the secondary exports. It is counted apart, and a case may have one.
        limits = [max(5.0, 0.5 * age) for age in measured]
        if max(age - limit for age, limit in zip(measured, limits)) > min(age + limit for age, limit in zip(measured, limits)):
            unmeasurable += 1
        else:
            undecided += not all(bound)
        tolerance = [err <= max(1.5, 0.25 * age) for err, age in zip(error, measured)]
        good += all(tolerance)
        possibly_good += any(tolerance)
        total += 1
        large += measured[0] >= 30
        skewed += any(s["at_ns"] <= at for s in skew)
    coverage(total >= 300 and large >= 10 and skewed >= 100,
             "lag samples %d, with lag >= 30 s %d, under clock offset %d" % (total, large, skewed))
    require(possibly_good >= 0.95 * total,
            "lag metric within tolerance for %.1f%% of scrapes" % (100.0 * possibly_good / total))
    # A scrape inside a marker visibility bracket can match one possible lag and miss another.
    coverage(not undecided, "%d scrapes fall where the markers cannot decide the 50%% bound" % undecided)
    coverage(unmeasurable <= 1, "%d scrapes fall where no value can meet the 50%% bound of every allowed lag" % unmeasurable)
    coverage(good >= 0.95 * total,
             "lag metric certainly within tolerance for %.1f%% of scrapes" % (100.0 * good / total))
    return {"scrapes": total, "within_tolerance": good, "unmeasurable": unmeasurable}


def alert_reads(e, c):
    result = []
    for item in rows(c, "alert_reads"):
        record = e.http(c, item["http_id"])
        if not e.ok(record):
            continue
        names = {a.get("name") for a in (e.json_body(c, record) or {}).get("alerts", [])}
        result.append((item["region"], record["send_ns"], names))
    return sorted(result, key=lambda x: x[1])


def judge_alert(reads, region, name, conditions, label, possible=None, undecided=None):
    """conditions: (start_ns, end_ns) intervals in which the condition certainly holds in this region;
    possible: intervals in which it may hold (a superset, default conditions)."""
    exercised = 0
    for start, end in conditions:
        if end - start >= 60 * NS:
            # A long interval inferred from the other region's poll clock
            # alone cannot certify that this region served the alert.
            sampled = False
            for r, at, names in reads:
                if r == region and start + 60 * NS <= at < end:
                    sampled = True
                    require(name in names, "%s not firing in %s %.0f s after its condition (%s)" % (
                        name, region, (at - start) / NS, label))
            exercised += int(sampled)
    possible = conditions if possible is None else possible
    for start, end in possible:
        if end - start >= 60 * NS:
            for r, at, names in reads:
                if r == region and start + 60 * NS <= at < end and name not in names and undecided is not None:
                    undecided.append("%s absent in %s %.0f s after a condition the evidence cannot exclude (%s)" % (
                        name, region, (at - start) / NS, label))
    for r, at, names in reads:
        if r != region or name not in names:
            continue
        # 30 s of slack before the evaluator's condition start absorbs measurement differences.
        recent = any(begin - 30 * NS <= at <= finish + 120 * NS for begin, finish in possible)
        require(recent, "%s listed in %s although its condition was false for 120 s" % (name, region))
    return exercised


def lag_conditions(e, c, lag, region, times, bound, certain):
    """Intervals in which the lag of region was above bound for 30 s, by the lowest (certain) or the highest
    (possible) lag the markers allow at each sample time."""
    pick = min if certain else max
    conditions, above_since, last = [], None, None
    for at in times:
        _, holder = e.holder_at(c, at)
        value = pick(lag(at, region)) if holder and holder != region else 0.0
        if value > bound:
            above_since = at if above_since is None else above_since
            last = at
        elif above_since is not None:
            if (last if certain else at) - above_since > 30 * NS:
                conditions.append((above_since + 30 * NS, last + 1 if certain else at))
            above_since = None
    if above_since is not None:
        end = last + 1 if certain else c["ended_ns"]
        if (last if certain else end) - above_since > 30 * NS:
            conditions.append((above_since + 30 * NS, end))
    return conditions


def alerts(e, c):
    """X5-OBS-003 (REQ-X5-OBS-003)."""
    reads = alert_reads(e, c)
    coverage(len(reads) >= 50, "alert reads: %d" % len(reads))
    exercised, undecided = {}, []
    policies = [e.json_body(c, e.http(c, p["http_id"])) or {} for p in rows(c, "policy_reads")]
    bound = min(p.get("rpo_bound_ms", 15000) for p in policies) / 1000.0
    if c["family"] == "steady":
        lag = measured_lag(e, c)
        times = sorted({at for _, at, _ in reads})
        for region in REGIONS:
            exercised["lag"] = exercised.get("lag", 0) + judge_alert(
                reads, region, "GeoReplicationLagHigh", lag_conditions(e, c, lag, region, times, bound / 2, True),
                "lag", lag_conditions(e, c, lag, region, times, bound / 2, False), undecided)
    peer = []
    for name in ("wan-partition", "region-blackout", "region-isolation"):
        for start in e.events(c, name + "-start"):
            ends = [x["at_ns"] for x in e.events(c, name + "-end") if x["at_ns"] > start["at_ns"]]
            peer.append((name, start.get("region"), start["at_ns"] + 30 * NS, ends[0] if ends else c["ended_ns"]))
    for region in REGIONS:
        # A frozen or isolated region is not expected to report (observability.md section 3), but its own
        # peer exchange is down as well, so listing the alert there is allowed.
        conditions = [(a, b) for name, lost, a, b in peer if name == "wan-partition" or lost != region]
        exercised["peer"] = exercised.get("peer", 0) + judge_alert(
            reads, region, "GeoPeerUnreachable", conditions, "peer", [(a, b) for _, _, a, b in peer])
    if c["family"] == "regionloss":
        conflicts = []
        for item in [*rows(c, "conflict_reads"), *c.get("conflict_alert_reads", [])]:
            record = e.http(c, item["http_id"])
            if e.ok(record) and (e.json_body(c, record) or {}).get("conflicts"):
                conflicts.append(record["end_ns"])
        resolutions = [e.http(c, r["http_id"]) for r in c.get("resolutions", [])]
        if conflicts and resolutions:
            # Conflicts exist from the first conflict list read that shows one until the last resolution. They
            # can be detected as early as the rejoin and the last resolution completes by its response.
            certain = [(min(conflicts), max(r["send_ns"] for r in resolutions))]
            rejoin = min(min(conflicts), e.event(c, "rejoin")["at_ns"])
            possible = [(rejoin, max(r["end_ns"] for r in resolutions))]
            for region in REGIONS:
                exercised["conflicts"] = exercised.get("conflicts", 0) + judge_alert(
                    reads, region, "GeoConflictsPending", certain, "conflicts", possible)
    wanted = {"steady": ("lag", "peer"), "regionloss": ("peer", "conflicts")}[c["family"]]
    for key in wanted:
        coverage(exercised.get(key), "alert condition %s not exercised" % key)
    coverage(not undecided, "; ".join(undecided[:3]))
    return exercised


def otlp_spans(e, c):
    spans = []
    for export in rows(c, "otlp_exports", 1):
        try:
            import json
            document = json.loads(e.bytes(export["body"]))
        except ValueError as exc:
            raise Incomplete("OTLP export is not JSON") from exc
        for resource in document.get("resourceSpans", []):
            for scope in resource.get("scopeSpans", []):
                for span in scope.get("spans", []):
                    attributes = {}
                    for item in span.get("attributes", []):
                        value = item.get("value", {})
                        attributes[item.get("key")] = next(iter(value.values()), None) if value else None
                    spans.append({"trace": span.get("traceId", "").lower(), "id": span.get("spanId", "").lower(),
                                  "parent": (span.get("parentSpanId") or "").lower(), "name": span.get("name"),
                                  "attributes": attributes, "received_ns": export["received_ns"],
                                  "collector": export["collector_region"]})
    return spans


def traces(e, c):
    """X5-OBS-004 (REQ-X5-OBS-004)."""
    spans = otlp_spans(e, c)
    by_trace = {}
    for span in spans:
        require(span["attributes"].get("twl.region") in REGIONS, "span %s lacks twl.region" % span["name"])
        epoch = span["attributes"].get("twl.epoch")
        require(isinstance(epoch, str) and re.fullmatch(r"[1-9][0-9]*", epoch), "span %s lacks twl.epoch" % span["name"])
        require(span["collector"] == span["attributes"]["twl.region"], "span exported to the other region's collector")
        by_trace.setdefault(span["trace"], []).append(span)

    def ancestors(span, members):
        index = {s["id"]: s for s in members}
        seen, current = [], span
        while current["parent"] in index and current["parent"] not in [s["id"] for s in seen]:
            current = index[current["parent"]]
            seen.append(current)
        return seen

    replicated = 0
    commit_delays, apply_delays = [], []
    for write in rows(c, "writes"):
        record = e.http(c, write["http_id"])
        parent = e.request_header(record, "traceparent")
        if not parent or not e.ok(record):
            continue
        trace = parent.split("-")[1].lower()
        members = by_trace.get(trace, [])
        primary = record["region"]
        commits = [s for s in members if s["name"] == "twl.mutation.commit" and s["attributes"]["twl.region"] == primary]
        applies = [s for s in members if s["name"] == "twl.replication.apply" and s["attributes"]["twl.region"] == other(primary)]
        require(commits, "traced mutation without a commit span")
        require(applies, "replication apply span missing in %s for a traced mutation" % other(primary))
        require(any(any(a["attributes"]["twl.region"] == primary for a in ancestors(s, members)) for s in applies),
                "apply span is not a descendant of a span of the primary")
        # Export may already be complete by the time the writer receives its ACK.
        for spans, delays in ((commits, commit_delays), (applies, apply_delays)):
            for span in spans:
                coverage(span["received_ns"] >= record["send_ns"], "span predates its traced mutation")
                delays.append(max(0, span["received_ns"] - record["end_ns"]) / NS)
        replicated += 1
    coverage(replicated >= 20, "traced replicated mutations: %d" % replicated)
    forwarded = 0
    for request in rows(c, "requests"):
        if not request.get("attempt_http_ids"):
            continue
        record = e.http(c, request["attempt_http_ids"][-1])
        parent = e.request_header(record, "traceparent")
        if not parent or not e.ok(record) or e.header(record, "x-idd-served-region") == record["region"]:
            continue
        members = by_trace.get(parent.split("-")[1].lower(), [])
        forwards = [s for s in members if s["name"] == "twl.inference.forward" and s["attributes"]["twl.region"] == record["region"]]
        serves = [s for s in members if s["name"] == "twl.inference.serve" and s["attributes"]["twl.region"] == other(record["region"])]
        require(forwards and serves and any(s["parent"] in {f["id"] for f in forwards} for s in serves),
                "forwarded request %s lacks linked spans in both regions" % request["id"])
        forwarded += 1
    coverage(forwarded >= 10, "traced forwarded requests: %d" % forwarded)
    return {"replicated": replicated, "forwarded": forwarded,
            "commit_export_s": max(commit_delays), "apply_export_s": max(apply_delays)}


def dashboard(e, c):
    """X5-OBS-005 (REQ-X5-OBS-005, SHOULD)."""
    names = set()
    for _, _, samples in scrapes(e, c):
        names |= {name for name, _ in samples}
    require({"twl_replication_backlog_records", "twl_replication_backlog_bytes"} <= names, "backlog metrics missing")
    reads = [e.http(c, r["http_id"]) for r in rows(c, "dashboard_reads")]
    reads = [r for r in reads if e.ok(r)]
    require(reads, "dashboard definition unavailable")
    document = e.json_body(c, reads[-1]) or {}
    require(document.get("format") == "twl-dashboard-v1" and document.get("panels"), "dashboard format")
    for panel in document["panels"]:
        for name in re.findall(r"\btwl_[a-z0-9_]+", panel.get("expr", "")):
            base = re.sub(r"_(bucket|sum|count)$", "", name)
            require(name in names or base in names, "dashboard references unexported metric " + name)
    return {"panels": len(document["panels"])}
