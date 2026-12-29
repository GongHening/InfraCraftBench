"""Private OTLP/HTTP trace collector and observed telemetry predicates."""
import base64
import collections
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import secrets
import shutil
import struct
import threading
import time

from common import MS, NS, need, require
import predicates as pred
from recording import Journal, ref


def protobuf_fields(data):
    """Read OTLP protobuf wire fields, with bounded data supplied by the collector."""
    pos, total, result = 0, len(data), collections.defaultdict(list)

    def number():
        nonlocal pos
        value = 0
        for bit in range(0,70,7):
            octet = data[pos]
            pos += 1
            value |= (octet & 127) << bit
            if octet < 128:
                return value
        raise ValueError("invalid varint")

    while pos < total:
        tag = number()
        kind, key = tag&7,tag>>3
        if key == 0:
            raise ValueError("protobuf tag 0")
        if kind == 0:
            value = number()
        elif kind in (1,2,5):
            n = (8 if kind == 1 else 4) if kind != 2 else number()
            if pos+n > total:
                raise ValueError("truncated protobuf field")
            value = data[pos:pos+n]
            pos += n
        else:
            raise ValueError("unsupported protobuf field")
        result[key].append(value)
    return result


def scalar(fields, key, default=b""):
    return fields[key][-1] if fields.get(key) else default


def attributes_proto(items):
    values = {}
    for item in items:
        entry = protobuf_fields(item)
        key = scalar(entry,1).decode()
        any_value = protobuf_fields(scalar(entry,2))
        if 1 in any_value:
            value = scalar(any_value,1).decode()
        elif 2 in any_value:
            value = bool(scalar(any_value,2))
        elif 3 in any_value:
            value = scalar(any_value,3)
            if value >= 1 << 63:
                value -= 1 << 64
        elif 4 in any_value:
            value = struct.unpack("<d",scalar(any_value,4))[0]
        else:
            value = {"raw_base64":base64.b64encode(scalar(entry,2)).decode()}
        values[key] = value
    return values


def spans_proto(raw, received):
    for group in protobuf_fields(raw)[1]:
        rs = protobuf_fields(group)
        resource = attributes_proto(protobuf_fields(scalar(rs,1))[1])
        for scope in rs[2]:
            for serialized in protobuf_fields(scope)[2]:
                fields = protobuf_fields(serialized)
                links = [protobuf_fields(link) for link in fields[13]]
                yield dict(received_ns=received, trace_id=scalar(fields,1).hex(), span_id=scalar(fields,2).hex(),
                           parent_span_id=scalar(fields,4).hex(), name=scalar(fields,5).decode(),
                           start_unix_ns=int.from_bytes(scalar(fields,7),"little"),
                           end_unix_ns=int.from_bytes(scalar(fields,8),"little"),
                           attributes=attributes_proto(fields[9]), resource=resource,
                           links=[dict(trace_id=scalar(link,1).hex(),span_id=scalar(link,2).hex()) for link in links])


def attributes_json(items):
    out = {}
    for entry in items:
        value = entry["value"]
        if "intValue" in value:
            out[entry["key"]] = int(value["intValue"])
        else:
            out[entry["key"]] = next(iter(value.values()))
    return out


def spans_json(raw, received):
    for rs in json.loads(raw)["resourceSpans"]:
        resource = attributes_json(rs.get("resource",{}).get("attributes",[]))
        for scope in rs.get("scopeSpans",[]):
            for span in scope.get("spans",[]):
                yield dict(received_ns=received, trace_id=span["traceId"], span_id=span["spanId"],
                           parent_span_id=span.get("parentSpanId",""), name=span["name"],
                           start_unix_ns=int(span["startTimeUnixNano"]), end_unix_ns=int(span["endTimeUnixNano"]),
                           attributes=attributes_json(span.get("attributes",[])),resource=resource,
                           links=[dict(trace_id=l["traceId"],span_id=l["spanId"]) for l in span.get("links",[])])


class Collector:
    def __init__(self,address,out):
        self.lock = threading.Lock()
        self.raw = Journal(out/"otlp-raw.jsonl")
        self.spans = Journal(out/"otlp.jsonl")
        owner = self
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*_):
                pass

            def do_POST(self):
                code = 400
                try:
                    if self.path != "/v1/traces":
                        self.send_error(404)
                        return
                    size = int(self.headers.get("Content-Length","0"))
                    if not 0 < size <= 1 << 20:
                        raise ValueError("OTLP content length outside collector limit")
                    raw = self.rfile.read(size)
                    received = time.monotonic_ns()
                    if self.headers.get("Content-Encoding") == "gzip":
                        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
                            raw = stream.read((4 << 20)+1)
                    if len(raw) > 4 << 20:
                        raise ValueError("decoded trace body too large")
                    kind = self.headers.get("Content-Type","")
                    code = owner.record(raw, kind, received)
                except (KeyError,IndexError,ValueError,TypeError,OSError) as exc:
                    with owner.lock:
                        owner.raw.write({"collector_error":str(exc)})
                self.send_response(code)
                self.send_header("Content-Length","0")
                self.end_headers()

        self.http = ThreadingHTTPServer((address,0),Handler)
        self.thread = threading.Thread(target=self.http.serve_forever,daemon=True)
        self.thread.start()
        self.address = f"http://{address}:{self.http.server_port}"

    def record(self, raw, kind, received):
        with self.lock:
            self.raw.write({"received_ns":received,"content_type":kind,"body_b64":base64.b64encode(raw).decode()})
            parse = spans_json if "json" in kind else spans_proto
            try:
                for row in parse(raw,received):
                    self.spans.write(row)
            except (KeyError,IndexError,ValueError,TypeError) as exc:
                self.raw.write({"collector_error":str(exc)})
                return 400
            return 200

    def snapshot(self):
        # Freeze both journals at the same completed POST. Journal.write
        # flushes each record. Future exports must not change either digest.
        with self.lock:
            frozen = []
            for journal in (self.spans, self.raw):
                path = journal.path.with_suffix(".snapshot.jsonl")
                with journal.path.open("rb") as source, path.open("xb") as target:
                    shutil.copyfileobj(source, target)
                frozen.append(path)
            return frozen

    def stop(self):
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()
        self.raw.close()
        self.spans.close()


def observability(grade,work):
    cluster = work.cluster
    question = work.first(work.doc("alpha",59))[:180]
    def headers():
        return {"traceparent":f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"}
    traced_docs = [work.doc("beta",444000+i) for i in range(50)]
    work.parallel(lambda d:work.put(d,"obs:ingest",headers=headers()),traced_docs)
    work.parallel(lambda i:work.query(question,purpose="obs:retrieve",headers=headers()),range(100))
    work.parallel(lambda i:work.answer(question,purpose="obs:answer",headers=headers()),range(20), workers=4)
    for i in range(12):
        work.send("POST","/v1/retrieve",purpose="obs:bad",body={"query":question,"k":0},headers=headers())
    for tenant in work.config["tenants"]:
        work.usage(tenant,"usage-quiet")
    time.sleep(15.05)
    quiet = time.monotonic_ns()
    metrics = Journal(cluster.path/"metrics.jsonl")
    try:
        for i, endpoint in enumerate(cluster.endpoints["metrics"]):
            answer = work.send("GET","/metrics",credential="operator",kind="metrics",purpose="metrics",gateway=i)
            metrics.write(dict(t_ns=time.monotonic_ns(), endpoint=endpoint,status=answer[0],
                               body_b64=base64.b64encode(answer[2]).decode()))
    finally:
        metrics.close()

    logs = []
    for role, name in cluster.names.items():
        cluster.save_logs(role,name)
        logs.append(ref(cluster.path/f"{role}.log",cluster.path))
    spans, raw_exports = cluster.telemetry.snapshot()
    data = work.case("observability",otlp=spans,metrics_scrapes=metrics.path,
                     quiet_scrape={"t_ns":quiet,"scrapes":ref(metrics.path,cluster.path)},logs=logs)
    grade.run_pred("X2-OBS-001",data,pred.traces)
    grade.run_pred("X2-OBS-002",data,pred.metrics)
    grade.run_pred("X2-OBS-004",data,pred.error_trace_ids)

    def leak():
        result = pred.telemetry_leakage(grade.runtime(data),data)
        from world import workload
        secret_values = [value.encode() for value in cluster.credentials.values() if isinstance(value,str)]
        secret_values += [x.encode() for x in cluster.credentials["tenants"].values()]
        for row in data.evidence.jsonl(ref(raw_exports,cluster.path)):
            if "collector_error" in row:
                raise ValueError("collector could not decode telemetry: "+row["collector_error"])
            raw = base64.b64decode(row["body_b64"])
            require(not pred.MARKER.search(raw) and not any(s in raw for s in secret_values)
                    and question.encode() not in raw,"forbidden content in raw trace export")
        return result
    grade.trial("X2-ISO-003",leak)


def alerting(grade,work):
    grade.trial("X2-OBS-003", lambda: alerts(work))


def alerts(work):
    cluster = work.cluster
    from faults import disconnected
    initial = work.admin("alerts","alerts:pre")
    first = work.ok(initial,"alert endpoint").get("alerts",[])
    types = {"QuarryShardDegraded","QuarryFreshnessLagHigh"}
    require(not any(a.get("name") in types for a in first),"fault alert fired before fault")
    measurements = {}
    # Partitioning is the participant's choice (index.md section 1).
    # Keep one replica of every shard serving while ensuring the new
    # write cannot reach all replicas, irrespective of placement.
    lag_roles = [f"shard-{i}-0" for i in range(work.config["index"]["shards"])]
    for roles, name in ((["shard-0-0"],"QuarryShardDegraded"),(lag_roles,"QuarryFreshnessLagHigh")):
        with disconnected(cluster,roles):
            if name == "QuarryFreshnessLagHigh":
                reply = work.put(work.doc("beta",444050),"alerts:lag-write")
                need(reply[0] in (200,201), f"lag fault write was not acknowledged (status {reply[0]})")
                time.sleep(3.02)
            begun = time.monotonic()
            detected = None
            while time.monotonic() - begun < 300:
                body = work.ok(work.admin("alerts","alerts:during"),"alert polling")
                if any(a.get("name") == name and a.get("state") == "firing" for a in body["alerts"]):
                    detected = time.monotonic()-begun
                    break
                time.sleep(4.9)
            need(detected is not None, f"{name} firing observation watchdog expired")
        healed = time.monotonic()
        cleared = None
        while time.monotonic() - healed < 300:
            body = work.ok(work.admin("alerts","alerts:after"),"alert recovery polling")
            if all(a.get("name") != name for a in body["alerts"]):
                cleared = time.monotonic()-healed
                break
            time.sleep(4.9)
        need(cleared is not None, f"{name} clearing observation watchdog expired")
        measurements[name] = {"firing_s":detected,"clear_s":cleared}
    return {"alerts": measurements,
            "alert_fire_s": max(m["firing_s"] for m in measurements.values()),
            "alert_clear_s": max(m["clear_s"] for m in measurements.values())}
