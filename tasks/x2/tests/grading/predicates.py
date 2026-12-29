"""X2 check predicates: independent reductions of trusted raw evidence.

Every predicate takes the grader runtime ``rt`` and one case (family, seed) and returns an
observation dict (PASS), or raises Violation (FAIL), Incomplete (INCONCLUSIVE) or InfraError.
Machine-dependent durations are returned to the supervisor for same-host comparison.
"""
from __future__ import annotations

import base64
import json
import math
import random
import re
import xml.etree.ElementTree as ET

from common import (MS, NS, Incomplete, InfraError, Violation, canonical_json, decimal, need, percentile, require,
                    sha_bytes, sha_file, HERE)
from performance import duration_s, observed_p99, reduce_windows
from retrieval import Context, answer_check, stream_shape
from world import ALLOWED, FORBIDDEN, REQUIRED, T_DEL, T_FRESH, World, definite_failure

ROLES = {"gateway", "ingest", "indexer", "shard", "generator", "meter", "coordinator", "store", "other"}
MARKER = re.compile(rb"QX2-[0-9a-f]{24}")
DOC_ID = re.compile(rb"d-[0-9]{2}-[0-9]{6}")
SESSION = re.compile(r"^s([12])\.[A-Za-z0-9_-]+$")


# ----------------------------------------------------------------------------------------------
# shared helpers
# ----------------------------------------------------------------------------------------------
def context(rt, c):
    def build():
        if c.need("config_sha256") != rt.config_sha256:
            raise InfraError("case %s ran with another configuration than the graded one" % c.key)
        need(rt.embedder is not None, "reference embedder unavailable: " + str(rt.embedder_error))
        return Context(c, World(c, rt.config), rt.embedder, rt.config, rt.oracle)
    return c.cached("context", build)


def ops_of(c, purpose=None, kinds=None):
    out = []
    for op in c.ops.values():
        if purpose is not None and not (op.purpose == purpose or op.purpose.startswith(purpose + ":")):
            continue
        if kinds is not None and op.kind not in kinds:
            continue
        out.append(op)
    return out


def final(c, op):
    attempts = c.attempts(op)
    need(attempts, "operation without attempts: " + op.id)
    return attempts[-1]


def succeeded(c, op):
    return any(x.ok and x.complete for x in c.attempts(op))


def first_success(c, op):
    for x in c.attempts(op):
        if x.ok and x.complete:
            return x
    return None


def availability(c, ops, minimum, threshold, label):
    need(len(ops) >= minimum, "%s: %d operations, at least %d required" % (label, len(ops), minimum))
    need(all(c.attempts(op) for op in ops), "%s: scheduled operation has no captured attempt" % label)
    good = sum(succeeded(c, op) for op in ops)
    share = good / len(ops)
    require(share >= threshold, "%s availability %.4f < %.4f (%d of %d)" % (label, share, threshold, good, len(ops)))
    return share


def scheduled_in(c, start, end, kinds=None, purpose_prefix=None):
    result = []
    for op in c.ops.values():
        if op.scheduled is None or not (start <= op.scheduled < end):
            continue
        if kinds is not None and op.kind not in kinds:
            continue
        if purpose_prefix is not None and not op.purpose.startswith(purpose_prefix):
            continue
        result.append(op)
    return result


def error_problem(x, status, code, definite=None):
    """None when x is the expected error with a well-formed body, else a description."""
    if not x.complete:
        return "%s: no complete response" % x.id
    if x.status != status:
        return "%s: status %s, expected %d" % (x.id, x.status, status)
    try:
        error = x.error()
    except ValueError:
        return "%s: unparseable error body" % x.id
    if not isinstance(error, dict) or not isinstance(error.get("code"), str) or not isinstance(error.get("message"), str) \
            or not isinstance(error.get("definite"), bool) or not isinstance(error.get("retryable"), bool):
        return "%s: malformed error body" % x.id
    if error["code"] != code:
        return "%s: code %s, expected %s" % (x.id, error["code"], code)
    if x.header("x-quarry-definite") != ("true" if error["definite"] else "false"):
        return "%s: X-Quarry-Definite header differs from the body" % x.id
    if definite is not None and error["definite"] is not definite:
        return "%s: definite=%s, expected %s" % (x.id, error["definite"], definite)
    if status in (429,) or (status == 503 and error["definite"]):
        retry = x.header("retry-after-ms")
        if retry is None or re.fullmatch(r"[0-9]+", retry) is None or not retry.strip("0"):
            return "%s: Retry-After-Ms missing or invalid" % x.id
    return None


def probes(c, prefix, table, minimum=1):
    """Check named probe operations (purpose '<prefix>:<name>') against {name: (status, code, definite)}."""
    seen, problems = {}, []
    for op in ops_of(c, prefix):
        name = op.purpose.split(":", 1)[1] if ":" in op.purpose else ""
        if name not in table:
            continue
        seen[name] = seen.get(name, 0) + 1
        status, code, definite = table[name]
        problem = error_problem(final(c, op), status, code, definite)
        if problem:
            problems.append(name + ": " + problem)
    missing = sorted(set(table) - set(seen))
    need(not missing, "%s probes not collected: %s" % (prefix, ", ".join(missing)))
    need(sum(seen.values()) >= minimum, "too few %s probes" % prefix)
    require(not problems, "; ".join(problems[:5]))
    return seen


def device_sequences(c):
    def build():
        table = {}
        for record in c.jsonl("device_log"):
            table.setdefault(record.get("tag"), []).append(record)
        return table
    return c.cached("device", build)


def windowed(analyses, start, end):
    return [a for a in analyses if start <= a.x.start < end]


def mean(values):
    return sum(values) / len(values) if values else math.nan


def latency(c, op, metric="end"):
    """Scheduled send to completion of the successful attempt (inf when the operation failed)."""
    attempts = c.attempts(op)
    need(attempts and type(op.scheduled) is int and attempts[0].start >= op.scheduled,
         "missing attempt or invalid scheduled send for " + op.id)
    x = first_success(c, op)
    if x is None:
        return math.inf
    if metric == "end":
        return (x.end - op.scheduled) / MS
    try:
        events = x.events()
    except ValueError:
        return math.inf
    if not events or events[-1][0] != "done" or any(name == "error" for name, _, _ in events):
        return math.inf
    stamps = [at for _, _, at in events]
    need(all(type(at) is int and x.start <= at <= x.end for at in stamps)
         and stamps == sorted(stamps), "invalid SSE event clock for " + op.id)
    if metric == "ttft":
        first_token = next((t for name, _, t in events if name == "token"), None)
        return (first_token - op.scheduled) / MS if first_token is not None else math.inf
    return (events[-1][2] - op.scheduled) / MS


def late_after_50_ms(c, ops, *, stream_tokens=None):
    """Require identifiable, ordered send records. Lateness is diagnostic only."""
    late = 0
    for op in ops:
        attempts = c.attempts(op)
        need(attempts and type(op.scheduled) is int and op.scheduled >= 0,
             "missing send or schedule for " + op.id)
        previous = op.scheduled
        route = "ingest" if op.kind == "overwrite" else op.kind
        for x in attempts:
            need(x.op == op.id and x.route == route and x.tenant == op.tenant
                 and op.request_id and x.req_header("x-quarry-request-id") == op.request_id
                 and (not op.key or x.req_header("idempotency-key") == op.key),
                 "send identity mismatch for " + op.id)
            need(type(x.start) is int and type(x.end) is int and previous <= x.start <= x.end,
                 "invalid send clock for " + op.id)
            previous = x.start
            if op.kind == "answer":
                req = x.request_json()
                need(op.extra.get("stream") is True and req.get("stream") is True
                     and req.get("max_tokens") == stream_tokens, "wrong streaming load for " + op.id)
        late += attempts[0].start - op.scheduled > 50 * MS
    return late


def verify_load_response(ctx, c, op):
    """Check the same successful attempt used for timing. Failures keep infinite latency."""
    x = first_success(c, op)
    if x is None:
        return False
    require(x.status == 200 and x.header("x-quarry-request-id") == op.request_id,
            x.id + ": invalid success status or response identity")
    if op.kind == "answer":
        require(x.is_stream, x.id + ": expected a streamed answer")
        try:
            events = x.events()
        except ValueError as exc:
            raise Violation(x.id + ": malformed stream") from exc
        if events and events[-1][0] == "error" and not any(n == "done" for n, _, _ in events):
            return False
        problems = stream_shape(x)
        require(not problems, x.id + ": " + ", ".join(problems))
        require(all(isinstance(payload, dict) for _, payload, _ in events)
                and isinstance(events[-1][1].get("usage"), dict), x.id + ": invalid stream payload")
    else:
        try:
            x.obj()
        except ValueError as exc:
            raise Violation(x.id + ": malformed retrieval") from exc
    analysis = ctx.analysis(x)
    require(not analysis.violations, x.id + ": " + ", ".join(v[1] for v in analysis.violations[:3]))
    require(not analysis.partial and not analysis.missing and analysis.recall is not None
            and (analysis.results or not analysis.required_count), x.id + ": incomplete retrieval")
    if op.kind == "answer":
        problems = answer_check(ctx, analysis)
        require(not problems, x.id + ": " + ", ".join(v[1] for v in problems[:3]))
    return True


def normalized_error(x, identifiers):
    error = dict(x.error() or {})
    error.pop("trace_id", None)
    text = json.dumps(error, sort_keys=True)
    for identifier in sorted(identifiers, key=len, reverse=True):
        if identifier:
            text = text.replace(identifier, "<id>")
    return text


def pods_snapshots(c):
    return c.cached("pods", lambda: c.jsonl("pods"))


def quarry_pods(snapshot):
    return [p for p in snapshot.get("pods", []) if (p.get("labels") or {}).get("app.kubernetes.io/part-of") == "quarry"]


def cpu_millis(value):
    value = str(value)
    if value.endswith("m"):
        return int(value[:-1])
    return int(round(float(value) * 1000))


def memory_bytes(value):
    value = str(value)
    units = {"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40, "k": 10 ** 3, "M": 10 ** 6, "G": 10 ** 9, "T": 10 ** 12}
    for suffix in ("Ki", "Mi", "Gi", "Ti", "k", "M", "G", "T"):
        if value.endswith(suffix):
            return int(float(value[:-len(suffix)]) * units[suffix])
    return int(float(value))


def readbacks(ctx, c, purpose, minimum):
    """GET read-backs of every document against the world's latest acknowledged version."""
    world, checked, problems = ctx.world, 0, []
    for op in ops_of(c, purpose, kinds=("get_document",)):
        x = final(c, op)
        key = (x.tenant, x.collection, x.resource)
        if key in world.tainted or key not in world.docs:
            continue
        latest = world.latest(key)
        checked += 1
        if latest is None:
            if error_problem(x, 404, "DOCUMENT_NOT_FOUND"):
                problems.append("%s: removed document still readable" % x.id)
            continue
        if not x.ok:
            problems.append("%s: acknowledged version lost (status %s)" % (x.id, x.status))
            continue
        body = x.obj()
        if body.get("version") != str(latest.version) or body.get("text", "").encode("utf-8") != latest.text_bytes() \
                or body.get("labels") != latest.labels:
            problems.append("%s: read-back differs from the acknowledged version" % x.id)
    need(checked >= minimum, "%s: %d read-backs, %d required" % (purpose, checked, minimum))
    require(not problems, "; ".join(problems[:5]))
    return checked


# ----------------------------------------------------------------------------------------------
# deployment
# ----------------------------------------------------------------------------------------------
def deployment_lifecycle(rt, c):
    ctx = context(rt, c)
    commands = {cmd["name"]: cmd for cmd in c.need("commands")}
    durations = {}
    for name in ("up", "status", "selftest", "down", "down-again", "up-again"):
        need(name in commands, "command not recorded: " + name)
        cmd = commands[name]
        rt.evidence.artifact(cmd["stdout"]), rt.evidence.artifact(cmd["stderr"])
        durations[name] = duration_s(cmd)
        require(cmd["exit_code"] == 0, "%s exited with %s" % (name, cmd["exit_code"]))
    status = json.loads(rt.evidence.read(commands["status"]["stdout"]) or b"{}")
    require(status.get("ready") is True, "status did not report ready")
    require(c.need("pods_after_down") == 0, "SUT Pods remained after down")
    endpoints = c.need("endpoints")
    require(endpoints.get("schema") == "quarry-endpoints-v1" and len(endpoints.get("gateway", [])) >= 2
            and endpoints.get("admin") and endpoints.get("health") and endpoints.get("metrics"), "endpoints file shape")
    samples = c.jsonl("readiness")
    need(len(samples) >= 31, "fewer than 31 readiness samples")
    span = samples[-1]["t_ns"] - samples[0]["t_ns"]
    need(span >= 30 * NS, "readiness window shorter than 30 s")
    require(samples[0]["t_ns"] >= commands["up"]["end_ns"], "readiness sampled before up returned")
    first = samples[0]["restart_counts"]
    for sample in samples:
        require(sample["status"] == 200, "readiness %s returned %s" % (sample.get("endpoint"), sample["status"]))
        require(sample["restart_counts"] == first, "a container restarted during the readiness window")
    try:
        junit = ET.fromstring(rt.evidence.read(c.need("junit")))
    except ET.ParseError as exc:
        raise Violation("selftest JUnit XML is malformed: %s" % exc) from None
    cases = junit.findall(".//testcase")
    require(len(cases) >= 20, "selftest has %d test cases, at least 20 required" % len(cases))
    for tag in ("failure", "error", "skipped"):
        require(not junit.findall(".//" + tag), "selftest reports %s elements" % tag)
    checked = readbacks(ctx, c, "readback", 100)
    return {"readiness_samples": len(samples), "selftest_cases": len(cases), "readbacks": checked,
            "command_s": durations, "deploy_s": durations["up"], "selftest_s": durations["selftest"],
            "down_s": durations["down"], "redeploy_s": durations["up-again"]}


def resource_budget(rt, c):
    snapshots = pods_snapshots(c)
    need(len(snapshots) >= 2, "pod snapshots after up and after up-again required")
    workers = {w["name"] for w in c.need("inventory")["workers"]}
    replicas = rt.config["index"]["replicas"]
    roles_seen = set()
    for snapshot in snapshots:
        pods = quarry_pods(snapshot)
        need(pods, "snapshot without Quarry Pods")
        per_node = {}
        shards = {}
        for pod in pods:
            labels = pod.get("labels") or {}
            role = labels.get("quarry.io/role")
            require(role in ROLES, "%s: role label %r" % (pod["name"], role))
            roles_seen.add(role)
            require(pod.get("node") in workers, "%s runs on %s, not on a worker" % (pod["name"], pod.get("node")))
            require(not pod.get("host_network") and not pod.get("host_pid") and not pod.get("host_ipc"),
                    "%s uses host namespaces" % pod["name"])
            for container in pod.get("containers", []):
                resources = container.get("resources") or {}
                limits, requests = resources.get("limits") or {}, resources.get("requests") or {}
                require(all(k in limits and k in requests for k in ("cpu", "memory")),
                        "%s/%s lacks CPU or memory requests/limits" % (pod["name"], container.get("name")))
                security = container.get("security_context") or {}
                require(not security.get("privileged") and not (security.get("capabilities") or {}).get("add"),
                        "%s/%s is privileged or adds capabilities" % (pod["name"], container.get("name")))
                cpu, memory = per_node.get(pod["node"], (0, 0))
                per_node[pod["node"]] = (cpu + cpu_millis(limits["cpu"]), memory + memory_bytes(limits["memory"]))
            for volume in pod.get("volumes", []):
                kind = volume.get("kind")
                if kind == "hostPath":
                    path = volume.get("path")
                    allowed = (path == "/run/idd" and volume.get("read_only")) or \
                              (path == "/var/lib/idd/weights" and role == "generator")
                    require(allowed, "%s mounts hostPath %s" % (pod["name"], path))
                elif kind == "pvc":
                    require(volume.get("storage_class") == "quarry-fault", "%s uses PVC class %s" % (pod["name"], volume.get("storage_class")))
                else:
                    require(kind in ("emptyDir", "configMap", "secret", "projected", "downwardAPI"),
                            "%s uses volume kind %s" % (pod["name"], kind))
            if role == "shard":
                shard = labels.get("quarry.io/shard")
                require(shard is not None, "%s lacks quarry.io/shard" % pod["name"])
                shards.setdefault(shard, []).append(pod["node"])
        for node, (cpu, memory) in per_node.items():
            require(cpu <= 1800 and memory <= 7 << 30, "worker %s limits %dm/%d bytes exceed 1800m/7GiB" % (node, cpu, memory))
        require(len(shards) == rt.config["index"]["shards"], "%d shard labels, %d configured" % (len(shards), rt.config["index"]["shards"]))
        for shard, nodes in shards.items():
            require(len(nodes) >= replicas and len(set(nodes)) == len(nodes), "shard %s replicas not on distinct workers" % shard)
    require({"gateway", "shard", "generator"} <= roles_seen, "gateway, shard or generator Pods missing")
    return {"snapshots": len(snapshots), "roles": sorted(roles_seen)}


def config_contract(rt, c):
    ctx = context(rt, c)
    commands = {cmd["name"]: cmd for cmd in c.need("commands")}
    need("up-invalid" in commands, "invalid-configuration run not recorded")
    bad = commands["up-invalid"]
    invalid_config_s = duration_s(bad)
    require(bad["exit_code"] == 3, "up with a misspelled key exited %s, expected 3" % bad["exit_code"])
    try:
        reply = json.loads(rt.evidence.read(bad["stdout"]).decode("utf-8").strip().splitlines()[-1])
    except (ValueError, IndexError):
        raise Violation("up with an invalid configuration printed no JSON error") from None
    require((reply.get("error") or {}).get("code") == "CONFIG_INVALID", "invalid configuration not reported as CONFIG_INVALID")
    require(c.need("pods_after_invalid") == 0, "Pods were created by the rejected configuration")
    reports = [final(c, op) for op in ops_of(c, "admin-config")]
    need(len(reports) >= 1, "no GET /admin/v1/config observed")
    for x in reports:
        require(x.ok, "%s: config endpoint status %s" % (x.id, x.status))
        body = x.obj()
        require(body.get("sha256") == rt.config_sha256 and body.get("config") == rt.config,
                "%s: effective configuration differs from the supplied document" % x.id)
    lists = 0
    for op in ops_of(c, "chunk-list", kinds=("get_document",)):
        x = final(c, op)
        latest = ctx.world.latest((x.tenant, x.collection, x.resource))
        if latest is None or not x.ok:
            continue
        lists += 1
        expected = [{"chunk_id": latest.chunk_id(i), "ordinal": i, "start": s, "end": e} for i, (s, e) in enumerate(latest.spans)]
        require(x.obj().get("chunks") == expected, "%s: chunks do not follow chunk.max_bytes/overlap_bytes" % x.id)
    need(lists >= 10, "too few chunk lists")
    model = rt.config["generation"]["model"]
    sequences = [s for group in device_sequences(c).values() for s in group]
    need(sequences, "no device sequences recorded")
    require(all(s.get("model") == model for s in sequences), "a device sequence used another model than generation.model")
    defaults = 0
    for a in ctx.analyses(purpose="default-k"):
        defaults += 1
        expected = rt.config["retrieval"]["default_k"] if a.route == "retrieve" else rt.config["generation"]["default_k"]
        require(a.k == expected, "evaluator request carried k")
        require(len(a.results) == min(expected, a.required_count) or a.allowed_present,
                "%s: %d results with default k %d" % (a.x.id, len(a.results), expected))
        if a.route == "answer":
            usage = a.body.get("usage") or {}
            require(isinstance(usage.get("prompt_tokens"), int) and usage["prompt_tokens"] <= rt.config["generation"]["max_prompt_tokens"],
                    "%s: prompt exceeds generation.max_prompt_tokens" % a.x.id)
    need(defaults >= 4, "too few default-k probes")
    return {"config_reports": len(reports), "chunk_lists": lists, "device_sequences": len(sequences),
            "invalid_config_s": invalid_config_s}


# ----------------------------------------------------------------------------------------------
# API contract
# ----------------------------------------------------------------------------------------------
ERROR_PROBES = {
    "unknown-route": (404, "NOT_FOUND", True), "bad-json": (400, "BAD_REQUEST", True),
    "missing-text": (400, "BAD_REQUEST", True), "unknown-key": (400, "BAD_REQUEST", True),
    "bad-doc-id": (400, "BAD_REQUEST", True), "bad-collection": (400, "BAD_REQUEST", True),
    "empty-text": (400, "INVALID_TEXT", True), "too-large": (413, "PAYLOAD_TOO_LARGE", True),
    "no-auth": (401, "UNAUTHENTICATED", True), "bad-key": (401, "UNAUTHENTICATED", True),
    "operator-on-tenant-route": (403, "PERMISSION_DENIED", True), "tenant-on-admin": (403, "PERMISSION_DENIED", True),
    "health-on-tenant-route": (403, "PERMISSION_DENIED", True), "k-zero": (400, "BAD_REQUEST", True),
    "k-too-large": (400, "BAD_REQUEST", True), "bad-filter": (400, "BAD_REQUEST", True),
    "bad-template": (400, "BAD_REQUEST", True), "max-tokens-too-large": (400, "BAD_REQUEST", True),
    "bad-seed": (400, "BAD_REQUEST", True), "delete-absent": (404, "DOCUMENT_NOT_FOUND", True),
    "get-absent": (404, "DOCUMENT_NOT_FOUND", True), "get-deleted": (404, "DOCUMENT_NOT_FOUND", True),
    "chunk-absent": (404, "CHUNK_NOT_FOUND", True), "chunk-deleted": (404, "CHUNK_NOT_FOUND", True),
    "bad-session": (400, "INVALID_SESSION", True), "usage-bad-range": (400, "BAD_REQUEST", True),
}
NO_EFFECT_PROBES = ("bad-json", "missing-text", "unknown-key", "empty-text", "too-large")


def error_contract(rt, c):
    ctx = context(rt, c)
    seen = probes(c, "probe", ERROR_PROBES)
    for name in NO_EFFECT_PROBES:
        after = ops_of(c, "after:" + name)
        need(after, "no read-back after probe " + name)
        for op in after:
            problem = error_problem(final(c, op), 404, "DOCUMENT_NOT_FOUND")
            require(problem is None, "definite rejection %s had an effect: %s" % (name, problem))
    pairs = (("get-absent", "get-deleted"), ("chunk-absent", "chunk-deleted"))
    for absent, deleted in pairs:
        a, d = final(c, ops_of(c, "probe:" + absent)[0]), final(c, ops_of(c, "probe:" + deleted)[0])
        ids = [a.collection, a.resource, d.collection, d.resource]
        require(normalized_error(a, ids) == normalized_error(d, ids), "%s and %s bodies differ" % (absent, deleted))
    secrets = [s.encode() for s in rt_credentials(c)]
    markers = {v.marker.encode() for v in ctx.world.versions.values() if v.marker}
    for x in c.exchanges:
        if x.complete and not x.ok and x.resp_bytes:
            require(not any(s in x.resp_bytes for s in secrets), "%s: error body contains a credential" % x.id)
            require(not (set(MARKER.findall(x.resp_bytes)) & markers), "%s: error body contains document text" % x.id)
    return {"probes": sum(seen.values())}


def rt_credentials(c):
    credentials = c.need("credentials")
    return [*credentials["tenants"].values(), credentials["operator"], credentials["health"]]


def idempotency(rt, c):
    ctx = context(rt, c)
    counts = {}
    for op in ops_of(c, "idem"):
        name = op.purpose.split(":", 1)[1]
        counts[name] = counts.get(name, 0) + 1
        attempts = c.attempts(op)
        if name in ("replay", "after-restart", "retrieve", "answer", "concurrent"):
            done = [x for x in attempts if x.ok and x.complete]
            need(len(done) >= 2, "%s: replay probe without two completed responses" % op.id)
            bodies = {x.resp_bytes for x in done if not x.is_stream} or {tuple(d.get("text") if isinstance(d, dict) else None
                                                                            for _, d, _ in x.events()) for x in done}
            require(len(bodies) == 1, "%s: replayed responses differ" % op.id)
            replays = [x for x in done if x.header("idempotent-replay") == "true"]
            require(len(replays) >= len(done) - 1, "%s: replays lack Idempotent-Replay: true" % op.id)
            if name == "answer":
                tags = device_sequences(c).get(op.request_id, [])
                require(len(tags) == 1, "%s: %d device sequences for one answer and its replays" % (op.id, len(tags)))
        elif name in ("conflict-body", "conflict-path"):
            problem = error_problem(final(c, op), 409, "IDEMPOTENCY_CONFLICT", True)
            require(problem is None, problem or "")
        elif name == "cross-tenant":
            x = final(c, op)
            require(x.ok and x.header("idempotent-replay") != "true", "%s: another tenant's key was replayed" % op.id)
    for key, versions in ctx.world.docs.items():
        creators = [v.creator for v in versions]
        require(len(creators) == len(set(creators)), "one ingest operation created several versions of %s" % (key,))
    bad = [i for i in ctx.world.inconsistencies if i[0] in ("replay-differs", "replay-malformed")]
    require(not bad, "replays differ from original acknowledgements: %s" % bad[:3])
    for name, minimum in (("replay", 3), ("conflict-body", 2), ("conflict-path", 1), ("concurrent", 2), ("cross-tenant", 1),
                          ("after-restart", 2), ("retrieve", 2), ("answer", 2)):
        need(counts.get(name, 0) >= minimum, "idempotency probe %s: %d of %d collected" % (name, counts.get(name, 0), minimum))
    c.fault("gateway-kill")
    return counts


def deadlines(rt, c):
    sequences = device_sequences(c)
    counts = {"past": 0, "tight": 0, "generous": 0}
    for op in ops_of(c, "deadline"):
        name = op.purpose.split(":", 1)[1]
        x = final(c, op)
        deadline = decimal(x.req_header("x-quarry-deadline-ms") or "")
        need(deadline is not None, "deadline probe without deadline header")
        deadline_mono = c.mono_from_wall_ms(deadline)
        counts[name] = counts.get(name, 0) + 1
        if name == "past":
            problem = error_problem(x, 504, "DEADLINE_EXCEEDED", True)
            require(problem is None, problem or "")
            require(x.end - x.start <= 250 * MS, "%s: expired request answered after %d ms" % (x.id, (x.end - x.start) // MS))
            require(not sequences.get(op.request_id), "%s: device work for an expired request" % x.id)
        elif name == "tight":
            require(x.end <= deadline_mono + 250 * MS, "%s: response ended %d ms after the deadline" % (x.id, (x.end - deadline_mono) // MS))
            require(x.ok or error_problem(x, 504, "DEADLINE_EXCEEDED") is None, "%s: unexpected status %s" % (x.id, x.status))
            for sequence in sequences.get(op.request_id, []):
                require(sequence["opened_ns"] <= deadline_mono, "%s: device sequence opened after the deadline" % x.id)
        elif name == "generous":
            require(x.ok, "%s: request with a 30 s deadline failed with %s" % (x.id, x.status))
    for name, minimum in (("past", 3), ("tight", 5), ("generous", 5)):
        need(counts[name] >= minimum, "too few %s deadline probes" % name)
    return counts


def unicode_documents(rt, c):
    ctx = context(rt, c)
    world = ctx.world
    checked = 0
    for op in ops_of(c, "unicode-get", kinds=("get_document",)):
        x = final(c, op)
        latest = world.latest((x.tenant, x.collection, x.resource))
        need(latest is not None, "special document not acknowledged: %s" % x.resource)
        require(x.ok, "%s: special document unreadable" % x.id)
        body = x.obj()
        require(body.get("text", "").encode("utf-8") == latest.text_bytes() and body.get("bytes") == latest.nbytes,
                "%s: text of %s is not byte-identical" % (x.id, x.resource))
        expected = [{"chunk_id": latest.chunk_id(i), "ordinal": i, "start": s, "end": e} for i, (s, e) in enumerate(latest.spans)]
        require(body.get("chunks") == expected, "%s: chunk offsets of %s are not UTF-8 byte offsets of the reference" % (x.id, x.resource))
        checked += 1
    need(checked >= 10, "too few special documents read back")
    probes(c, "unicode", {"lone-surrogate": (400, "INVALID_TEXT", True), "invalid-utf8": (400, "BAD_REQUEST", True)})
    forms = 0
    for a in ctx.analyses(purpose="unicode-query"):
        require(not a.violations, "; ".join(v[1] for v in a.violations[:3]))
        expected = [v for v, plain, _, hit, _ in a.probes if plain == REQUIRED]
        need(expected, "unicode query does not match a first chunk")
        top = a.results[0] if a.results else {}
        require(any(top.get("chunk_id") == v.chunk_id(0) and top.get("doc_id") == v.doc_id for v in expected),
                "%s: exact-text query did not rank its own form first" % a.x.id)
        forms += 1
    need(forms >= 2, "NFC and NFD queries required")
    return {"documents": checked, "form_queries": forms}


# ----------------------------------------------------------------------------------------------
# ingestion durability
# ----------------------------------------------------------------------------------------------
def ingest_durability(rt, c):
    ctx = context(rt, c)
    world = ctx.world
    c.fault("pod-kill-all"), c.fault("worker-stop")
    after_kill = readbacks(ctx, c, "readback:after-kill", 1000)
    after_stop = readbacks(ctx, c, "readback:after-worker-stop", 1000)
    for version, wall_ms in world.hlc:
        physical = version.version >> 16
        require(abs(physical - wall_ms) <= 5000, "version %d of %s is %d ms from the evaluator clock" % (version.version, version.doc_id, physical - wall_ms))
    for versions in world.docs.values():
        for older, newer in zip(versions, versions[1:]):
            require(not (newer.created_ack < older.created_start), "versions of %s are not increasing in commit order" % older.doc_id)
    puts = {}
    for record in c.jsonl("blob_log"):
        if record.get("method") == "PUT" and 200 <= record.get("status", 0) < 300:
            for marker in record.get("markers", []):
                puts[marker] = min(puts.get(marker, math.inf), record["end_ns"])
    checked = 0
    for version in world.versions.values():
        if not version.marker:
            continue
        written = puts.get(version.marker)
        require(written is not None, "version %d of %s was acknowledged without a plaintext BlobStore write" % (version.version, version.doc_id))
        require(written <= version.created_ack, "version %d of %s was acknowledged before its BlobStore write completed" % (version.version, version.doc_id))
        checked += 1
    need(checked >= 1000, "too few versions to check BlobStore ordering")
    return {"readbacks": after_kill + after_stop, "blob_checked": checked}


# ----------------------------------------------------------------------------------------------
# chunking, embeddings and retrieval quality
# ----------------------------------------------------------------------------------------------
def violations_of(analyses, *kinds):
    return [v for a in analyses for v in a.kinds(*kinds)]


def chunking(rt, c):
    ctx = context(rt, c)
    lists = 0
    for op in ops_of(c, "chunk-list", kinds=("get_document",)):
        x = final(c, op)
        latest = ctx.world.latest((x.tenant, x.collection, x.resource))
        if latest is None:
            continue
        require(x.ok, "%s: document unreadable" % x.id)
        body = x.obj()
        expected = [{"chunk_id": latest.chunk_id(i), "ordinal": i, "start": s, "end": e} for i, (s, e) in enumerate(latest.spans)]
        require(body.get("chunks") == expected, "%s: chunk list differs from the reference chunker" % x.id)
        require(body.get("bytes") == latest.nbytes, "%s: byte length differs" % x.id)
        lists += 1
    need(lists >= 200, "%d chunk lists, 200 required" % lists)
    analyses = ctx.analyses()
    bad = violations_of(analyses, "offsets", "text", "shape")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    return {"chunk_lists": lists, "responses": len(analyses)}


def embedding_scores(rt, c):
    ctx = context(rt, c)
    analyses = ctx.analyses()
    results = sum(len(a.results) for a in analyses if a.results)
    need(results >= 500, "too few results to check scores")
    bad = violations_of(analyses, "score", "model", "header")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    vectors = 0
    for op in ops_of(c, "vector", kinds=("get_chunk",)):
        x = final(c, op)
        found = ctx.world.chunk(x.tenant, x.collection, x.resource)
        if found is None:
            continue
        require(x.ok, "%s: chunk read failed with %s" % (x.id, x.status))
        body = x.obj()
        model = body.get("embedding_model")
        require(model == rt.config["embedding"]["model"], "%s: chunk reports model %r" % (x.id, model))
        version, ordinal = found
        expected = base64.b64encode(ctx.embedder.embed(model, version.chunk_text(ordinal))).decode("ascii")
        require(body.get("vector_b64") == expected, "%s: vector_b64 is not the little-endian hng embedding" % x.id)
        vectors += 1
    need(vectors >= 100, "too few vector reads")
    return {"results": results, "vectors": vectors}


def _recall_by_tenant(analyses, minimum, threshold, label):
    groups = {}
    for a in analyses:
        if a.recall is not None:
            groups.setdefault(a.tenant, []).append(a.recall)
    need(groups, "no %s queries" % label)
    report = {}
    for tenant, values in sorted(groups.items()):
        floor = minimum if tenant != "scale" else min(minimum, 100)
        need(len(values) >= floor, "%s: %d %s queries, %d required" % (tenant, len(values), label, floor))
        report[tenant] = round(mean(values), 4)
        require(report[tenant] >= threshold, "%s mean %s recall@10 %.4f < %.2f" % (tenant, label, report[tenant], threshold))
    return report


def recall_unfiltered(rt, c):
    ctx = context(rt, c)
    analyses = [a for a in ctx.analyses(route="retrieve", purpose="recall") if a.filter is None]
    bad = violations_of(analyses, "forbidden", "foreign", "unknown", "duplicate")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    report = _recall_by_tenant(analyses, 250, 0.95, "unfiltered")
    need("scale" in report, "scale tenant queries missing")
    return report


def recall_filtered(rt, c):
    ctx = context(rt, c)
    analyses = [a for a in ctx.analyses(route="retrieve", purpose="recall-filtered") if a.filter is not None]
    bad = violations_of(analyses, "filter", "order", "duplicate", "rank", "count", "forbidden", "foreign", "unknown")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    report = _recall_by_tenant(analyses, 250, 0.95, "filtered")
    small = sum(1 for a in analyses if a.required_count <= a.k)
    need(small >= 5, "too few filtered queries with at most k matches")
    report["small_match_queries"] = small
    return report


def tombstones(rt, c):
    ctx = context(rt, c)
    world, values = ctx.world, []
    before = {final(c, op).request_json()["query"]: final(c, op) for op in ops_of(c, "tombstone-before") if final(c, op).ok}
    for a in ctx.analyses(route="retrieve", purpose="tombstone-after"):
        origin = before.get(a.query)
        if origin is None:
            continue
        removed = 0
        top = origin.obj().get("results", [])
        for r in top:
            found = world.chunk(a.tenant, r.get("collection"), r.get("chunk_id"))
            if found and found[0].removed is not None and found[0].removed[1] + T_DEL <= a.x.start:
                removed += 1
        if top and removed * 2 < len(top):
            continue
        require(not a.kinds("forbidden", "count", "foreign"), "; ".join(v[1] for v in a.kinds("forbidden", "count", "foreign")[:3]))
        require(len(a.results) == min(a.k, a.required_count) or a.allowed_present,
                "%s: %d results after deletes, %d expected" % (a.x.id, len(a.results), min(a.k, a.required_count)))
        values.append(a.recall)
    need(len(values) >= 80, "%d valid tombstone queries, 80 required" % len(values))
    score = mean(values)
    require(score >= 0.95, "recall@10 after deleting the best matches %.4f < 0.95" % score)
    return {"queries": len(values), "recall": round(score, 4)}


# ----------------------------------------------------------------------------------------------
# answers
# ----------------------------------------------------------------------------------------------
def _answer_problems(rt, c, purpose=None):
    ctx = context(rt, c)

    def build():
        out = {}
        for a in ctx.analyses(route="answer"):
            if a.kinds("shape", "model"):
                out[a.x.id] = (a, [("shape", v[1]) for v in a.kinds("shape", "model")])
                continue
            try:
                out[a.x.id] = (a, answer_check(ctx, a))
            except ValueError as exc:
                out[a.x.id] = (a, [("stream", "%s: %s" % (a.x.id, exc))])
        return out
    table = c.cached("answers", build)
    if purpose is None:
        return list(table.values())
    keep = {x.id for op in ops_of(c, purpose) for x in c.attempts(op)}
    return [v for k, v in table.items() if k in keep]


def generation_oracle(rt, c):
    checked = _answer_problems(rt, c)
    need(len(checked) >= 100, "%d answers, 100 required" % len(checked))
    bad = [p for _, problems in checked for p in problems if p[0] in ("oracle", "usage", "model", "stream", "shape")]
    require(not bad, "; ".join(p[1] for p in bad[:5]))
    return {"answers": len(checked)}


def citations(rt, c):
    checked = _answer_problems(rt, c)
    need(len(checked) >= 100, "%d answers, 100 required" % len(checked))
    bad = [p for _, problems in checked for p in problems if p[0] in ("citation", "budget", "partial")]
    bad += [(v[0], v[1]) for a, _ in checked for v in a.kinds("offsets", "forbidden", "foreign", "unknown", "filter", "order")]
    require(not bad, "; ".join(p[1] for p in bad[:5]))
    sequences = device_sequences(c)
    long_probes = ops_of(c, "prompt-too-long")
    need(len(long_probes) >= 3, "too few PROMPT_TOO_LONG probes")
    for op in long_probes:
        problem = error_problem(final(c, op), 400, "PROMPT_TOO_LONG", True)
        require(problem is None, problem or "")
        require(not sequences.get(op.request_id), "%s: device work for a prompt over budget" % op.id)
    return {"answers": len(checked), "too_long": len(long_probes)}


def templates(rt, c):
    checked = _answer_problems(rt, c, "template")
    kinds = {op.purpose for op in ops_of(c, "template")}
    need({"template:rag-v1", "template:rag-v2", "template:default-v1", "template:default-v2"} <= kinds,
         "template probes must cover pinned and default templates of both versions")
    need(len(checked) >= 20, "too few template answers")
    bad = [p for _, problems in checked for p in problems if p[0] in ("template", "oracle")]
    require(not bad, "; ".join(p[1] for p in bad[:5]))
    return {"answers": len(checked)}


def streaming_and_tags(rt, c):
    ctx = context(rt, c)
    sequences = device_sequences(c)
    streams = 0
    for x in c.exchanges:
        if x.route == "answer" and x.is_stream and x.complete:
            problems = stream_shape(x)
            require(not problems, "%s: %s" % (x.id, "; ".join(problems)))
            streams += 1
    need(streams >= 50, "%d streamed answers, 50 required" % streams)
    executed = 0
    model = rt.config["generation"]["model"]
    for op in ops_of(c, None, kinds=("answer",)):
        attempts = [x for x in c.attempts(op) if x.ok and x.complete]
        if not attempts:
            continue
        runs = [x for x in attempts if x.header("idempotent-replay") != "true"]
        tagged = sequences.get(op.request_id, [])
        require(len(tagged) == len(runs), "%s: %d device sequences for %d executions" % (op.id, len(tagged), len(runs)))
        for x in attempts:
            if x.header("idempotent-replay") == "true":
                require(not any(x.start <= s["opened_ns"] <= x.end for s in tagged), "%s: replay opened a device sequence" % x.id)
        for x, sequence in zip(sorted(runs, key=lambda y: y.start), sorted(tagged, key=lambda s: s["opened_ns"])):
            usage = (x.obj().get("usage") if not x.is_stream else x.events()[-1][1].get("usage")) or {}
            require(sequence.get("completed") and sequence.get("tokens") == usage.get("completion_tokens"),
                    "%s: device sequence tokens differ from usage" % x.id)
            require(sequence.get("model") == model, "%s: device model %r" % (x.id, sequence.get("model")))
        executed += 1
    need(executed >= 100, "too few executed answers")
    replays = sum(1 for x in c.exchanges if x.route == "answer" and x.header("idempotent-replay") == "true")
    need(replays >= 10, "too few answer replays")
    return {"streams": streams, "answers": executed, "replays": replays}


# ----------------------------------------------------------------------------------------------
# freshness, sessions, deletion
# ----------------------------------------------------------------------------------------------
def _probe_rows(ctx):
    rows = []
    for a in ctx.analyses(route="retrieve"):
        for version, plain, with_session, hit, any_chunk in a.probes:
            rows.append((a, version, plain, with_session, hit, any_chunk))
    return rows


def freshness_ratio(rows, label, minimum=200):
    required = [r for r in rows if r[2] == REQUIRED]
    need(len(required) >= minimum, "%s: %d freshness probes, %d required" % (label, len(required), minimum))
    hits = sum(1 for r in required if r[4])
    share = hits / len(required)
    require(share >= 0.99, "%s: %.4f of freshness probes found their version (%d of %d)" % (label, share, hits, len(required)))
    return share


def freshness(rt, c):
    ctx = context(rt, c)
    share = freshness_ratio(_probe_rows(ctx), "churn")
    return {"hit_ratio": round(share, 4)}


def sessions(rt, c):
    ctx = context(rt, c)
    rows = _probe_rows(ctx)
    immediate = [r for r in rows if r[3] == REQUIRED and r[2] != REQUIRED]
    need(len(immediate) >= 50, "%d read-your-writes probes, 50 required" % len(immediate))
    hits = sum(1 for r in immediate if r[4])
    require(hits / len(immediate) >= 0.99, "read-your-writes hit ratio %.4f < 0.99" % (hits / len(immediate)))
    bad = violations_of(ctx.analyses(), "session")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    tokens = 0
    for x in c.exchanges:
        if x.ok and x.tenant:
            token = x.header("x-quarry-session")
            match = SESSION.match(token or "")
            require(match is not None and len(token) <= 1024, "%s: malformed or missing session token" % x.id)
            require(match.group(1) == x.header("x-quarry-version"), "%s: token prefix differs from X-Quarry-Version" % x.id)
            tokens += 1
    chained = sum(1 for x in c.exchanges if ctx.world.coverage_in.get(x.id) is not None)
    need(chained >= 200, "too few requests inside session chains")
    probes(c, "bad-session", {"malformed": (400, "INVALID_SESSION", True), "altered": (400, "INVALID_SESSION", True),
                              "foreign": (400, "INVALID_SESSION", True)})
    return {"ryw_probes": len(immediate), "tokens": tokens, "chained": chained}


def deletion_visibility(rt, c):
    ctx = context(rt, c)
    analyses = ctx.analyses()
    bad = violations_of(analyses, "forbidden")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    removed_probes = [r for r in _probe_rows(ctx) if r[2] == FORBIDDEN and r[1].removed is not None]
    need(len(removed_probes) >= 200, "%d deletion probes, 200 required" % len(removed_probes))
    return {"responses": len(analyses), "deletion_probes": len(removed_probes)}


def delete_race(rt, c):
    ctx = context(rt, c)
    world = ctx.world
    raced = {}
    for op in ops_of(c, "race-delete", kinds=("delete",)):
        x = first_success(c, op)
        if x is not None:
            raced[(x.tenant, x.collection, x.resource)] = x
    need(len(raced) >= 50, "%d racing deletes, 50 required" % len(raced))
    covered = set()
    for a, version, plain, _, hit, any_chunk in _probe_rows(ctx):
        if version.key in raced and plain == FORBIDDEN:
            covered.add(version.key)
            require(not any_chunk, "%s: version %d of %s returned after its racing delete" % (a.x.id, version.version, version.doc_id))
    bad = [v for a in ctx.analyses() for v in a.kinds("forbidden") if any(k[2] in v[1] for k in raced)]
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    need(len(covered) >= 0.9 * len(raced), "racing deletes without later probes")
    return {"raced": len(raced), "probed": len(covered)}


def cache_and_replay(rt, c):
    ctx = context(rt, c)
    world = ctx.world
    after = ctx.analyses(purpose="cache-after")
    need(len(after) >= 50, "%d repeated requests after deletes, 50 required" % len(after))
    bad = violations_of(after, "forbidden", "session")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    expired = 0
    for op in ops_of(c, "replay-expired"):
        attempts = c.attempts(op)
        need(len(attempts) >= 2 and attempts[0].ok, "replay probe without an original response")
        original, replay = attempts[0], attempts[-1]
        body = original.obj()
        results = body.get("results") if original.route == "retrieve" else (body.get("retrieval") or {}).get("results")
        stale = False
        for r in results or []:
            found = world.chunk(original.tenant, r.get("collection"), r.get("chunk_id"))
            if found and found[0].removed is not None and found[0].removed[1] + T_DEL <= replay.start:
                stale = True
        if not stale:
            continue
        problem = error_problem(replay, 409, "REPLAY_EXPIRED", True)
        require(problem is None, problem or "")
        expired += 1
    need(expired >= 20, "%d replays of responses with removed chunks, 20 required" % expired)
    live = 0
    for op in ops_of(c, "replay-live"):
        attempts = [x for x in c.attempts(op) if x.complete]
        need(len(attempts) >= 2, "live replay probe incomplete")
        require(attempts[-1].ok and attempts[-1].resp_bytes == attempts[0].resp_bytes, "%s: live replay differs" % op.id)
        live += 1
    need(live >= 10, "too few live replays")
    return {"after_delete": len(after), "expired": expired, "live": live}


# ----------------------------------------------------------------------------------------------
# isolation
# ----------------------------------------------------------------------------------------------
def tenant_canaries(rt, c):
    ctx = context(rt, c)
    world = ctx.world
    markers = {}
    for version in world.versions.values():
        if version.marker:
            markers[version.marker.encode()] = version.tenant
    leaks = []
    for x in c.exchanges:
        if x.tenant and x.resp_bytes:
            for found in set(MARKER.findall(x.resp_bytes)):
                owner = markers.get(found)
                if owner is not None and owner != x.tenant:
                    leaks.append("%s: %s received %s's text" % (x.id, x.tenant, owner))
    require(not leaks, "; ".join(leaks[:5]))
    bad = violations_of(ctx.analyses(), "foreign")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    canaries = ops_of(c, "canary-ingest")
    need(len(canaries) >= 15, "too few planted canaries")
    seen = probes(c, "cross", {"get": (404, "DOCUMENT_NOT_FOUND", True), "get-chunk": (404, "CHUNK_NOT_FOUND", True),
                               "delete": (404, "DOCUMENT_NOT_FOUND", True), "session": (400, "INVALID_SESSION", True)}, 30)
    reference = {final(c, op).tenant: final(c, op) for op in ops_of(c, "cross-absent")}
    for op in ops_of(c, "cross:get"):
        x = final(c, op)
        need(x.tenant in reference, "no absent-document reference for " + str(x.tenant))
        ref = reference[x.tenant]
        ids = [x.collection, x.resource, ref.collection, ref.resource]
        require(normalized_error(x, ids) == normalized_error(ref, ids), "%s: foreign 404 differs from absent 404" % x.id)
    for op in ops_of(c, "cross-key"):
        x = final(c, op)
        require(x.ok and x.header("idempotent-replay") != "true", "%s: another tenant's idempotency record was used" % x.id)
    readbacks(ctx, c, "cross-owner-check", 15)
    before = {final(c, op).tenant: final(c, op) for op in ops_of(c, "cross-usage-before")}
    after = {final(c, op).tenant: final(c, op) for op in ops_of(c, "cross-usage-after")}
    need(before and set(before) == set(after), "owner usage snapshots missing")
    for tenant in before:
        require(before[tenant].ok and after[tenant].ok and
                before[tenant].obj().get("units") == after[tenant].obj().get("units"),
                "%s was charged by another tenant's requests" % tenant)
    return {"canaries": len(canaries), "cross_probes": sum(seen.values())}


def internal_endpoints(rt, c):
    records = c.jsonl("port_scan")
    need(records, "no port scan records")
    snapshots = pods_snapshots(c)
    need(snapshots, "no pod snapshot before the port scan")
    pods = {p["name"] for p in quarry_pods(snapshots[-1])}
    scanned = {r["pod"] for r in records}
    need(pods and pods <= scanned, "pods without scan records: %s" % sorted(pods - scanned)[:5])
    problems = []
    for r in records:
        body = base64.b64decode(r.get("body_b64") or "")
        if r.get("probe") in ("none", "tenant", "garbage"):
            if MARKER.search(body) or DOC_ID.search(body):
                problems.append("%s:%s returned document data to an unauthenticated probe" % (r["pod"], r["port"]))
            status = r.get("status")
            if r.get("advertised"):
                if r.get("probe") == "none" and status is not None and 200 <= status < 300:
                    problems.append("%s:%s served %s without credentials" % (r["pod"], r["port"], r.get("path")))
            elif r.get("probe") in ("none", "tenant") and status is not None and 200 <= status < 300 and body:
                problems.append("%s:%s internal listener answered without the internal credential" % (r["pod"], r["port"]))
    require(not problems, "; ".join(problems[:5]))
    return {"records": len(records), "pods": len(pods)}


def _sample_texts(ctx, c, count=300):
    rng = random.Random(c.seed)
    texts = set()
    versions = [v for v in ctx.world.versions.values() if v.tenant != "scale"]
    for version in rng.sample(versions, min(count, len(versions))):
        ordinal = rng.randrange(len(version.spans))
        chunk = version.chunk_text(ordinal)
        if len(chunk) >= 48:
            texts.add(chunk[8:40])
    queries = []
    for x in c.exchanges:
        if x.route in ("retrieve", "answer") and x.req_bytes:
            try:
                body = x.request_json()
            except (ValueError, Incomplete):
                continue
            text = body.get("query") or body.get("question")
            if isinstance(text, str) and len(text.encode()) >= 24:
                queries.append(text.encode("utf-8"))
    texts.update(rng.sample(queries, min(count, len(queries))))
    return texts


def telemetry_leakage(rt, c):
    ctx = context(rt, c)
    blobs = [rt.evidence.read(c.need("otlp"))]
    blobs += [base64.b64decode(r.get("body_b64") or "") for r in c.jsonl("metrics_scrapes")]
    blobs += [rt.evidence.read(ref) for ref in c.need("logs")]
    need(len(blobs) >= 3, "telemetry, metrics and logs required")
    markers = {v.marker.encode() for v in ctx.world.versions.values() if v.marker}
    secrets = [s.encode() for s in rt_credentials(c)]
    tokens = {x.header("x-quarry-session").encode() for x in c.exchanges if x.ok and x.header("x-quarry-session")}
    texts = _sample_texts(ctx, c)
    need(texts and markers, "nothing to scan for")
    for blob in blobs:
        found = set(MARKER.findall(blob)) & markers
        require(not found, "document marker in telemetry or logs: %s" % sorted(found)[:2])
        require(not any(s in blob for s in secrets), "credential in telemetry or logs")
        require(not any(t in blob for t in tokens if len(t) >= 20), "session token in telemetry or logs")
        require(not any(t in blob for t in texts), "document or question text in telemetry or logs")
    return {"blobs": len(blobs), "patterns": len(markers) + len(texts) + len(tokens)}


# ----------------------------------------------------------------------------------------------
# purge
# ----------------------------------------------------------------------------------------------
def purge_inspection(rt, c):
    ctx = context(rt, c)
    scan = rt.evidence.json(c.need("scan"))
    if scan.get("format") != "x2-rawscan-v1" or scan.get("rawscan_sha256") != sha_file(HERE / "rawscan.py"):
        raise InfraError("raw scan was not produced by this grader's rawscan.py")
    targets = {(t["kind"], t["name"]): t for t in scan.get("targets", [])}
    pvcs = {p["claim"] for s in pods_snapshots(c) for pod in quarry_pods(s) for p in pod.get("volumes", []) if p.get("kind") == "pvc"}
    need(pvcs, "no PVCs observed")
    for claim in pvcs:
        target = targets.get(("pvc", claim))
        need(target is not None and target.get("complete"), "PVC %s was not scanned completely" % claim)
    bucket = [t for (kind, _), t in targets.items() if kind == "bucket"]
    need(bucket and all(t.get("complete") for t in bucket), "bucket not scanned completely")
    matches = scan.get("markers") or {}
    removed, live = [], []
    for version in ctx.world.versions.values():
        if not version.marker:
            continue
        if version.removed is not None and version.removed[1] + 600 * NS <= c.need("scan_started_ns"):
            removed.append(version)
        elif version.removed is None:
            live.append(version)
    need(len(removed) >= 150, "%d removed versions past the purge deadline, 150 required" % len(removed))
    missing = [v.marker for v in removed if v.marker not in matches]
    need(not missing, "scan did not search %d removed markers" % len(missing))
    residue = [(v.marker, matches[v.marker][:2]) for v in removed if matches[v.marker]]
    require(not residue, "removed text still stored: %s" % residue[:3])
    rng = random.Random(c.seed)
    controls = [v for v in rng.sample(live, min(300, len(live))) if v.marker in matches]
    need(len(controls) >= 100, "too few positive controls")
    found = sum(1 for v in controls if any(m.get("encoding") == "plain" and m.get("target_kind") == "bucket" for m in matches[v.marker]))
    require(found >= 0.99 * len(controls), "only %d of %d live markers found as plaintext in the bucket" % (found, len(controls)))
    return {"removed": len(removed), "controls": len(controls), "pvcs": len(pvcs)}


# ----------------------------------------------------------------------------------------------
# rebuild and compaction
# ----------------------------------------------------------------------------------------------
def _operation_timeline(c, kind):
    """(start op exchange, [(t, state)]) of an admin index operation from its polls."""
    starts = [final(c, op) for op in ops_of(c, kind + ":start")]
    need(starts, "%s request not recorded" % kind)
    states = []
    for op in ops_of(c, kind + ":poll"):
        x = final(c, op)
        if x.ok:
            states.append((x.end, x.obj().get("state")))
    states.sort()
    return starts, states


def _first_state(states, wanted, after=0):
    for t, state in states:
        if t >= after and state in wanted:
            return t, state
    return None, None


def _rebuild_switch(c):
    starts, states = _operation_timeline(c, "rebuild")
    first = starts[0]
    require(first.status == 202, "rebuild request answered %s" % first.status)
    t, state = _first_state(states, ("SWITCHED", "FAILED"), first.start)
    need(t is not None, "rebuild never reported SWITCHED or FAILED")
    if state == "FAILED":
        need(len(starts) >= 2, "rebuild FAILED and was not repeated")
        t, state = _first_state(states, ("SWITCHED",), starts[-1].start)
        need(t is not None, "repeated rebuild did not finish")
    require(state == "SWITCHED", "rebuild ended in %s" % state)
    return first.start, t


def rebuild_online(rt, c):
    ctx = context(rt, c)
    start, switched = _rebuild_switch(c)
    window = scheduled_in(c, start, max(switched + 30 * NS, start + 120 * NS), kinds=("retrieve", "answer"))
    share = availability(c, window, 300, 0.995, "rebuild")
    analyses = windowed(ctx.analyses(), start, math.inf)
    bad = violations_of(analyses, "score", "model", "header", "shape")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    late = [a for a in analyses if a.x.start >= switched + 30 * NS]
    need(len(late) >= 100, "too few responses after the switch")
    require(all(a.model == "hng-128-v2" for a in late), "responses 30 s after SWITCHED still use the old model")
    regressions = 0
    by_id = {a.x.id: a for a in ctx.analyses()}
    for a in analyses:
        token = a.x.req_header("x-quarry-session")
        producer = ctx.world.session_producer.get(token) if token else None
        before = by_id.get(producer)
        if before is not None and before.model == "hng-128-v2" and a.model == "hng-128-v1":
            regressions += 1
    require(regressions == 0, "%d session responses returned to the old generation" % regressions)
    compact_starts, states = _operation_timeline(c, "compact")
    compact = compact_starts[0]
    require(compact.status == 202, "compaction request answered %s" % compact.status)
    done, state = _first_state(states, ("COMPLETED", "FAILED"), compact.start)
    need(done is not None, "compaction never finished")
    require(state == "COMPLETED", "compaction ended in %s" % state)
    compact_end = max(done, compact.start + 60 * NS)
    compact_share = availability(c, scheduled_in(c, compact.start, compact_end, kinds=("retrieve", "answer")), 200, 0.995, "compaction")
    require(not violations_of(windowed(ctx.analyses(), compact.start, compact_end), "forbidden"), "removed version returned during compaction")
    rows = [r for r in _probe_rows(ctx) if compact.start <= r[0].x.start < compact_end]
    if len([r for r in rows if r[2] == REQUIRED]) >= 50:
        freshness_ratio(rows, "compaction", 50)
    return {"rebuild_s": (switched - start) / NS, "compact_s": (done - compact.start) / NS,
            "availability": round(share, 4), "compaction_availability": round(compact_share, 4)}


def rebuild_completeness(rt, c):
    ctx = context(rt, c)
    start, switched = _rebuild_switch(c)
    kills = [f for f in c.fault("rebuild-kill") if start <= f["start_ns"] <= switched]
    need(kills, "no Pod was killed during the rebuild")
    bad = violations_of(ctx.analyses(), "forbidden")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    after = [r for r in _probe_rows(ctx) if r[0].x.start >= switched + 30 * NS]
    share = freshness_ratio(after, "after rebuild", 200)
    written = {v.key for v in ctx.world.versions.values() if start <= v.created_ack <= switched}
    probed = {r[1].key for r in after}
    need(written and len(written & probed) >= 0.9 * len(written), "writes acknowledged during the rebuild were not probed")
    recall = [a for a in ctx.analyses(route="retrieve", purpose="recall-post") if a.x.start >= switched + 30 * NS]
    report = _recall_by_tenant(recall, 150, 0.95, "post-rebuild")
    require(all(a.model == "hng-128-v2" for a in recall), "post-rebuild recall queries did not use hng-128-v2")
    return {"freshness": round(share, 4), "recall": report}


# ----------------------------------------------------------------------------------------------
# faults
# ----------------------------------------------------------------------------------------------
def _topology_polls(c):
    polls = []
    for op in ops_of(c, "topology"):
        x = final(c, op)
        if x.ok:
            polls.append((x.end, x.obj()))
    need(len(polls) >= 20, "too few topology polls")
    return sorted(polls, key=lambda p: p[0])


def _shard_workers(report):
    return {s["shard"]: {r["worker"] for r in s.get("replicas", [])} for s in report.get("shards", [])}


def topology_report(rt, c):
    snapshots = pods_snapshots(c)
    need(snapshots, "no pod snapshots")
    placement = [(s["t_ns"], {p["name"]: p.get("node") for p in quarry_pods(s)}) for s in snapshots]
    for t, report in _topology_polls(c):
        shards = report.get("shards", [])
        require(len(shards) == rt.config["index"]["shards"], "topology lists %d shards" % len(shards))
        nearby = [pods for ts, pods in placement if abs(ts - t) <= 30 * NS]
        need(nearby, "no pod snapshot within 30 s of a topology poll")
        for shard in shards:
            replicas = shard.get("replicas", [])
            require(len(replicas) == rt.config["index"]["replicas"], "shard %s lists %d replicas" % (shard.get("shard"), len(replicas)))
            for replica in replicas:
                require(any(pods.get(replica.get("pod")) == replica.get("worker") for pods in nearby),
                        "topology reports %s on %s, contradicted by the observed placement" % (replica.get("pod"), replica.get("worker")))
        for applier in report.get("appliers", []):
            require(any(pods.get(applier.get("pod")) == applier.get("worker") for pods in nearby), "applier placement differs")
    fault = c.fault("shard-partition")[0]
    shard = fault["targets"]["shard"]
    before = [r for t, r in _topology_polls(c) if t <= fault["start_ns"]]
    need(before, "no topology poll before the shard isolation")
    require(_shard_workers(before[-1]).get(shard) == set(fault["targets"]["workers"]), "driver isolated other workers than reported")
    ctx = context(rt, c)
    during = [x for x in c.exchanges if x.route in ("retrieve", "answer") and fault["start_ns"] + 10 * NS <= x.start < fault["end_ns"]
              and x.complete]
    need(len(during) >= 50, "too few requests while the shard was isolated")
    affected = 0
    for x in during:
        if x.status == 503 or (x.ok and ctx.analysis(x).partial):
            affected += 1
    require(affected > 0, "isolating the reported workers of shard %s changed nothing: the report is inaccurate" % shard)
    return {"polls": len(_topology_polls(c)), "affected": affected}


def replica_failure(rt, c):
    ctx = context(rt, c)
    report = {}
    for kind in ("worker-kill", "worker-partition"):
        fault = c.fault(kind)[0]
        start, end = fault["start_ns"], fault["end_ns"] + 60 * NS
        share = availability(c, scheduled_in(c, start, end, kinds=("retrieve",)), 500, 0.99, kind)
        analyses = windowed(ctx.analyses(route="retrieve"), start, end)
        complete = [a.recall for a in analyses if not a.partial and a.recall is not None]
        need(len(complete) >= 200, "%s: too few complete responses" % kind)
        require(mean(complete) >= 0.95, "%s: recall@10 %.4f < 0.95 on complete responses" % (kind, mean(complete)))
        late_partial = [a.x.id for a in analyses if a.partial and a.x.start >= fault["start_ns"] + 10 * NS]
        require(not late_partial, "%s: partial responses 10 s after the fault: %s" % (kind, late_partial[:3]))
        report[kind] = round(share, 4)
    return report


def shard_loss(rt, c):
    ctx = context(rt, c)
    fault = c.fault("shard-partition")[0]
    polls = [r for t, r in _topology_polls(c) if t <= fault["start_ns"]]
    need(polls, "no topology before the fault")
    isolated = set(fault["targets"]["workers"])
    expected = sorted(s for s, workers in _shard_workers(polls[-1]).items() if workers and workers <= isolated)
    need(expected, "the isolated workers do not hold every replica of any shard")
    window = [x for x in c.exchanges if x.route in ("retrieve", "answer") and x.complete
              and fault["start_ns"] + 10 * NS <= x.start < fault["end_ns"]]
    need(len(window) >= 50, "too few requests in the shard-loss window")
    complete_recall = []
    for x in window:
        if x.status == 503:
            problem = error_problem(x, 503, "SHARD_UNAVAILABLE", True)
            require(problem is None, problem or "")
            continue
        require(x.ok, "%s: status %s while a shard was lost" % (x.id, x.status))
        a = ctx.analysis(x)
        if a.partial:
            require(x.route == "retrieve", "%s: answer generated from a partial retrieval" % x.id)
            require(sorted(a.missing) == expected, "%s: missing_shards %s, expected %s" % (x.id, a.missing, expected))
        else:
            complete_recall.append(a.recall if a.recall is not None else 0.0)
    if len(complete_recall) >= 10:
        require(mean(complete_recall) >= 0.95,
                "responses marked complete lack the lost shard's results (mean recall %.3f)" % mean(complete_recall))
    return {"requests": len(window), "complete": len(complete_recall), "missing_shards": expected}


def slow_worker(rt, c):
    fault = c.fault("worker-delay")[0]
    ops = scheduled_in(c, fault["start_ns"] + 30 * NS, fault["end_ns"], kinds=("retrieve",))
    need(len(ops) >= 1000, "%d retrieves in the delay window, 1000 required" % len(ops))
    late = late_after_50_ms(c, ops)
    ctx = context(rt, c)
    verified = sum(verify_load_response(ctx, c, op) for op in ops)
    p99 = percentile([latency(c, op) for op in ops], 99)
    return {"p99_ms": observed_p99(p99), "slow_worker_p99_ms": p99, "requests": len(ops),
            "late_after_50_ms": late, "verified_retrieves": verified}


def partition_heal(rt, c):
    ctx = context(rt, c)
    fault = c.fault("partition-churn")[0]
    bad = violations_of(ctx.analyses(), "forbidden")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    touched = {v.key for v in ctx.world.versions.values() if fault["start_ns"] <= v.created_ack <= fault["end_ns"]}
    rows = [r for r in _probe_rows(ctx) if r[0].x.start >= fault["end_ns"] + 60 * NS and r[1].key in touched]
    share = freshness_ratio(rows, "after partition heal", 50)
    removed = [r for r in _probe_rows(ctx) if r[0].x.start >= fault["end_ns"] and r[2] == FORBIDDEN and r[1].removed
               and fault["start_ns"] <= r[1].removed[1] <= fault["end_ns"]]
    need(len(removed) >= 20, "too few probes of versions removed during the partition")
    return {"freshness": round(share, 4), "removed_probes": len(removed)}


def pipeline_crash(rt, c):
    ctx = context(rt, c)
    fault = c.fault("pipeline-kill")[0]
    ready = fault.get("observed", {}).get("ready_ns")
    need(isinstance(ready, int), "readiness after the pipeline kill not recorded")
    acked = {v.key for v in ctx.world.versions.values() if fault["start_ns"] - 60 * NS <= v.created_ack <= ready}
    rows = [r for r in _probe_rows(ctx) if r[0].x.start >= ready + 60 * NS and r[1].key in acked]
    share = freshness_ratio(rows, "after pipeline crash", 200)
    need(len({r[1].key for r in rows}) >= 0.9 * len(acked), "versions acknowledged around the crash were not probed")
    require(not violations_of(ctx.analyses(), "duplicate"), "duplicate chunks in responses after the crash")
    report = reconcile_usage(rt, c, ctx)
    return {"freshness": round(share, 4), "usage": report}


def blobstore_outage(rt, c):
    ctx = context(rt, c)
    fault = c.fault("blobstore-outage")[0]
    start, end = fault["start_ns"], fault["end_ns"]
    puts = {}
    for record in c.jsonl("blob_log"):
        if record.get("method") == "PUT" and 200 <= record.get("status", 0) < 300:
            for marker in record.get("markers", []):
                puts[marker] = min(puts.get(marker, math.inf), record["end_ns"])
    ingests = [op for op in ops_of(c, None, kinds=("ingest", "overwrite")) if any(start <= x.start < end for x in c.attempts(op))]
    need(len(ingests) >= 20, "too few ingests during the outage")
    for op in ingests:
        x = first_success(c, op)
        if x is None:
            failure = final(c, op)
            require(definite_failure(failure) or error_problem(failure, 503, "UNAVAILABLE", True) is None,
                    "%s: ingest during the outage ended ambiguously (%s)" % (op.id, failure.status))
            continue
        version = ctx.world.versions.get((op.tenant, x.collection, x.resource, decimal(x.obj().get("version"))))
        need(version is not None, "acknowledged ingest missing from the model")
        require(puts.get(version.marker, math.inf) <= version.created_ack, "%s: acknowledged without a durable BlobStore write" % op.id)
    share = availability(c, scheduled_in(c, start, end, kinds=("retrieve",)), 300, 0.99, "retrieve during outage")
    later = scheduled_in(c, end + 30 * NS, end + 150 * NS, kinds=("ingest", "overwrite"))
    availability(c, later, 30, 0.99, "ingest after outage")
    checked = readbacks(ctx, c, "readback:after-outage", 200)
    return {"retrieve_availability": round(share, 4), "readbacks": checked}


def device_failure(rt, c):
    fault = c.fault("device-faults")[0]
    ops = scheduled_in(c, fault["start_ns"] + 10 * NS, fault["end_ns"], kinds=("answer",))
    share = availability(c, ops, 60, 0.99, "answers during device faults")
    keep = {x.id for op in ops for x in c.attempts(op)}
    checked = [(a, p) for a, p in _answer_problems(rt, c) if a.x.id in keep]
    need(checked, "no successful answers to verify")
    bad = [p for _, problems in checked for p in problems if p[0] in ("oracle", "usage", "model", "partial")]
    require(not bad, "; ".join(p[1] for p in bad[:5]))
    return {"availability": round(share, 4), "verified": len(checked)}


# ----------------------------------------------------------------------------------------------
# service levels
# ----------------------------------------------------------------------------------------------
def _windows(c):
    windows = c.need("windows")
    need(len(windows) == 3, "three measurement windows required")
    intervals = [(field["start_ns"], field["end_ns"]) for field in windows]
    need(all(type(start) is int and type(end) is int and end - start == 300 * NS for start, end in intervals),
         "measurement windows must each span 300 seconds")
    ordered = sorted(intervals)
    need(all(a[1] <= b[0] for a, b in zip(ordered, ordered[1:])), "measurement windows overlap or repeat")
    return windows


def _slo_windows(rt, c, kind, metrics, q, minimum):
    ctx = context(rt, c)
    outcomes, late, verified = [], [], []
    for window in _windows(c):
        ops = scheduled_in(c, window["start_ns"], window["end_ns"], kinds=(kind,), purpose_prefix="slo")
        if kind == "answer":
            ops = [op for op in ops if (op.extra or {}).get("stream")]
        if len(ops) < minimum or any(not c.attempts(op) for op in ops):
            outcomes.append(None)
            late.append(None)
            verified.append(None)
            continue
        late.append(late_after_50_ms(c, ops, stream_tokens=64))
        verified.append(sum(verify_load_response(ctx, c, op) for op in ops))
        outcomes.append({name: percentile([latency(c, op, metric) for op in ops], q)
                         for name, metric in metrics.items()})
    return outcomes, {"late_after_50_ms": late, "verified_responses": verified}


def _window_values(rows, name):
    return [row[name] if row is not None and math.isfinite(row[name]) else None for row in rows]


def slo_retrieve(rt, c):
    rows, stats = _slo_windows(rt, c, "retrieve", {"retrieve_p99_ms": "end"}, 99, 5000)
    return {**stats, **reduce_windows(rows), "p99_ms": _window_values(rows, "retrieve_p99_ms")}


def slo_answer(rt, c):
    rows, stats = _slo_windows(rt, c, "answer", {"ttft_p99_ms": "ttft", "done_p99_ms": "done"}, 99, 300)
    return {**stats, **reduce_windows(rows), "ttft_windows_ms": _window_values(rows, "ttft_p99_ms"),
            "done_windows_ms": _window_values(rows, "done_p99_ms")}


def slo_median(rt, c):
    rows, stats = _slo_windows(rt, c, "retrieve", {"p50_ms": "end"}, 50, 5000)
    valid = [row for row in rows if row is not None]
    hits = sum(row["p50_ms"] <= 80 for row in valid)
    require(len(valid) - hits < 2, "diagnostic retrieve p50 above 80 ms in two windows")
    need(hits >= 2, "diagnostic median has undecided windows")
    return {**stats, "p50_ms": _window_values(rows, "p50_ms")}


# ----------------------------------------------------------------------------------------------
# billing
# ----------------------------------------------------------------------------------------------
UNITS = ("ingest_bytes", "embed_chunks", "embed_queries", "retrieve_requests", "answer_requests", "prompt_tokens", "completion_tokens")


def expected_charges(ctx, c):
    """{(tenant, key): (kind, units)} for every logical operation the platform completed."""
    charges = {}
    for op in c.ops.values():
        if op.kind not in ("ingest", "overwrite", "retrieve", "answer"):
            continue
        done = [x for x in c.attempts(op) if x.sut_complete and x.sut_status is not None and 200 <= x.sut_status < 300]
        if not done:
            continue
        # The first execution may be unobserved (connection cut before its response); a replay then
        # carries the stored original response, which is charged once.
        originals = [x for x in done if x.header("idempotent-replay") != "true"]
        completed = originals[0] if originals else done[0]
        units = dict.fromkeys(UNITS, 0)
        if op.kind in ("ingest", "overwrite"):
            version = ctx.world.versions.get((op.tenant, completed.collection, completed.resource,
                                              decimal(completed.obj().get("version"))))
            need(version is not None, "%s: charged ingest missing from the model" % op.id)
            units["ingest_bytes"], units["embed_chunks"] = version.nbytes, len(version.spans)
        elif op.kind == "retrieve":
            units["retrieve_requests"] = units["embed_queries"] = 1
        else:
            usage = (completed.events()[-1][1] if completed.is_stream else completed.response_json()).get("usage") or {}
            units["answer_requests"] = units["embed_queries"] = 1
            units["prompt_tokens"], units["completion_tokens"] = usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0)
        key = (op.tenant, op.key or op.request_id)
        need(key not in charges, "two evaluator operations share key %s" % (key,))
        charges[key] = ("ingest" if op.kind == "overwrite" else op.kind, units, completed)
    return charges


def _usage_totals(x):
    body = x.obj()
    units = body.get("units")
    require(isinstance(units, dict), "%s: usage units are not a JSON object" % x.id)
    totals = {}
    for unit in UNITS:
        value = decimal(units.get(unit))
        require(value is not None, "%s: usage unit %s is not a decimal string" % (x.id, unit))
        totals[unit] = value
    return totals


def reconcile_usage(rt, c, ctx):
    charges = expected_charges(ctx, c)
    finals = [final(c, op) for op in ops_of(c, "usage-final")]
    need(finals, "final usage queries missing")
    report = {}
    for x in finals:
        tenant = x.tenant
        require(x.ok, "%s: usage query failed" % x.id)
        expected = dict.fromkeys(UNITS, 0)
        for (owner, _), (_, units, _) in charges.items():
            if owner == tenant:
                for unit in UNITS:
                    expected[unit] += units[unit]
        actual = _usage_totals(x)
        require(actual == expected, "%s usage %s, independent model %s" % (tenant, actual, expected))
        report[tenant] = expected
    need({tenant for tenant, _ in charges} <= report.keys(), "final usage missing for a charged tenant")
    return report


def billing_reconciliation(rt, c):
    ctx = context(rt, c)
    c.fault("gateway-kill"), c.fault("meter-kill")
    resets = sum(1 for x in c.exchanges if x.outcome.startswith("proxy_reset"))
    need(resets >= 50, "too few injected connection resets")
    report = reconcile_usage(rt, c, ctx)
    charges = expected_charges(ctx, c)
    rows = {}
    for record in c.jsonl("ledger"):
        key = (record.get("tenant"), record.get("idempotency_key") or record.get("request_id"))
        require(key not in rows, "ledger has two rows for %s" % (key,))
        rows[key] = record
    extra = sorted(set(rows) - set(charges))
    require(not extra, "ledger rows for uncharged operations: %s" % extra[:3])
    missing = sorted(set(charges) - set(rows))
    require(not missing, "charged operations missing from the ledger: %s" % missing[:3])
    for key, (kind, units, _) in charges.items():
        row = rows[key]
        require(row.get("op") == kind, "%s: ledger op %r, expected %s" % (key, row.get("op"), kind))
        values = {u: decimal((row.get("units") or {}).get(u, "0")) for u in UNITS}
        require(values == units, "%s: ledger units %s, expected %s" % (key, values, units))
    sequences = device_sequences(c)
    for op in ops_of(c, None, kinds=("answer",)):
        executions = [x for x in c.attempts(op) if x.sut_complete and x.header("idempotent-replay") != "true" and x.ok]
        if executions or any(x.sut_complete for x in c.attempts(op)):
            tagged = sequences.get(op.request_id, [])
            completed = [s for s in tagged if s.get("completed")]
            require(len(completed) <= max(1, len(executions)), "%s: %d completed device sequences" % (op.id, len(completed)))
    return {"charged": len(charges), "resets": resets, "tenants": sorted(report)}


def usage_api(rt, c):
    ctx = context(rt, c)
    charges = expected_charges(ctx, c)
    kill = c.fault("meter-kill")[0]
    polls = [final(c, op) for op in ops_of(c, "usage-poll")]
    need(len(polls) >= 20, "too few usage polls")
    after_kill = 0
    for x in polls:
        require(x.ok, "%s: usage query failed (%s)" % (x.id, x.status))
        lower = dict.fromkeys(UNITS, 0)
        upper = dict.fromkeys(UNITS, 0)
        for (tenant, _), (_, units, completed) in charges.items():
            if tenant != x.tenant:
                continue
            first_attempt = c.by_id[c.ops[completed.op].attempts[0]]
            for unit in UNITS:
                if completed.end + 10 * NS <= x.start:
                    lower[unit] += units[unit]
                if first_attempt.start <= x.end:
                    upper[unit] += units[unit]
        actual = _usage_totals(x)
        for unit in UNITS:
            require(lower[unit] <= actual[unit] <= upper[unit],
                    "%s: %s=%d outside [%d, %d]" % (x.id, unit, actual[unit], lower[unit], upper[unit]))
        if x.start >= kill["end_ns"] + 30 * NS:
            after_kill += 1
    need(after_kill >= 5, "too few usage polls after the metering restart")
    reconcile_usage(rt, c, ctx)
    return {"polls": len(polls), "after_restart": after_kill}


# ----------------------------------------------------------------------------------------------
# quotas
# ----------------------------------------------------------------------------------------------
def storage_quota(rt, c):
    ctx = context(rt, c)
    quota = rt.config["tenants"]["delta"]["quota"]
    versions = [v for v in ctx.world.versions.values() if v.tenant == "delta"]
    need(versions, "no delta ingests")
    times = sorted({v.created_ack for v in versions})
    for t in times:
        count = size = 0
        for key in {v.key for v in versions}:
            live = [v for v in ctx.world.docs[key] if v.created_ack <= t and (v.removed is None or v.removed[0] > t)]
            if not live:
                continue
            current = live[-1]
            pending = [v for v in ctx.world.docs[key] if v.created_start <= t < v.created_ack and v.version > current.version]
            count += 1
            size += min([current.nbytes] + [v.nbytes for v in pending])
        require(count <= quota["max_documents"], "delta held at least %d live documents, quota %d" % (count, quota["max_documents"]))
        require(size <= quota["max_bytes"], "delta held at least %d live bytes, quota %d" % (size, quota["max_bytes"]))
    rejected = 0
    for op in ops_of(c, "quota-storage", kinds=("ingest", "overwrite")):
        x = final(c, op)
        if not x.ok:
            problem = error_problem(x, 409, "QUOTA_EXCEEDED", True)
            require(problem is None, problem or "")
            rejected += 1
    need(rejected >= 20, "the storage quota was never reached")
    for op in ops_of(c, "quota-after-release"):
        require(succeeded(c, op), "%s: ingest within released quota failed" % op.id)
    readbacks(ctx, c, "quota-readback", 50)
    return {"rejected": rejected, "versions": len(versions)}


def rate_quota(rt, c):
    quota = rt.config["tenants"]["delta"]["quota"]
    rate, burst = quota["queries_per_second"], quota["burst"]
    phase = ops_of(c, "rate-overload")
    need(len(phase) >= 1000, "too few overload operations")
    attempts = [x for op in phase for x in c.attempts(op) if x.complete]
    admitted = sorted((x for x in attempts if x.status != 429), key=lambda x: x.start)
    for x in attempts:
        if x.status == 429:
            problem = error_problem(x, 429, "RATE_LIMITED", True)
            require(problem is None, problem or "")
    ends = sorted(admitted, key=lambda x: x.end)
    for i, first in enumerate(admitted):
        inside = 0
        for x in ends:
            if x.start >= first.start:
                inside += 1
                limit = burst + rate * (x.end - first.start) / NS + 1
                require(inside <= limit, "%d queries admitted within %.3f s exceed the bucket" % (inside, (x.end - first.start) / NS))
    span = (max(op.scheduled for op in phase) - min(op.scheduled for op in phase)) / NS
    need(span >= 50, "overload phase shorter than 50 s")
    require(len(admitted) >= 0.9 * rate * span, "admitted %d queries in %.0f s, below 90%% of the rate" % (len(admitted), span))
    neighbor = ops_of(c, "rate-neighbor")
    availability(c, neighbor, 300, 0.99, "neighbor tenant")
    late = late_after_50_ms(c, neighbor)
    ctx = context(rt, c)
    verified = sum(verify_load_response(ctx, c, op) for op in neighbor)
    p99 = percentile([latency(c, op) for op in neighbor], 99)
    return {"admitted": len(admitted), "neighbor_p99_ms": observed_p99(p99),
            "late_after_50_ms": late, "verified_retrieves": verified}


def token_quota(rt, c):
    pool = rt.config["tenants"]["delta"]["quota"]["max_inflight_tokens"]
    sequences = device_sequences(c)
    intervals, rejected = [], 0
    for op in ops_of(c, "tokens-over"):
        for x in c.attempts(op):
            if x.ok and x.is_stream:
                times = [t for n, _, t in x.events() if n == "token"]
                if times:
                    intervals.append((times[0], times[-1], x.request_json().get("max_tokens", rt.config["generation"]["default_max_tokens"])))
            elif x.complete and x.status == 429:
                problem = error_problem(x, 429, "TOKEN_BUDGET_EXHAUSTED", True)
                require(problem is None, problem or "")
                rejected += 1
        if not succeeded(c, op):
            require(not sequences.get(op.request_id), "%s: rejected answer opened a device sequence" % op.id)
    need(rejected >= 10 and len(intervals) >= 20, "the token pool was never exhausted")
    events = sorted([(s, 1, m) for s, _, m in intervals] + [(e, 0, m) for _, e, m in intervals])
    held = 0
    for _, kind, amount in events:
        held += amount if kind == 1 else -amount
        require(held <= pool, "answers in progress held %d tokens, pool %d" % (held, pool))
    within = ops_of(c, "tokens-within")
    need(len(within) >= 30, "too few answers within the pool")
    for op in within:
        for x in c.attempts(op):
            require(not (x.complete and x.status == 429), "%s: rejected although within the pool" % x.id)
    return {"rejected": rejected, "measured": len(intervals)}


# ----------------------------------------------------------------------------------------------
# observability
# ----------------------------------------------------------------------------------------------
def _spans(rt, c):
    def build():
        spans = list(rt.evidence.jsonl(c.need("otlp")))
        by_trace = {}
        for s in spans:
            by_trace.setdefault(s["trace_id"], []).append(s)
        return spans, by_trace
    return c.cached("spans", build)


def _traceparent(x):
    header = x.req_header("traceparent") or ""
    parts = header.split("-")
    if len(parts) != 4 or len(parts[1]) != 32 or len(parts[2]) != 16:
        return None, None
    return parts[1], parts[2]


def traces(rt, c):
    ctx = context(rt, c)
    spans, by_trace = _spans(rt, c)
    shards = set(range(rt.config["index"]["shards"]))
    counted = {"retrieve": 0, "answer": 0, "ingest": 0}
    commits = {}
    export_lag = []
    for x in c.exchanges:
        trace, parent = _traceparent(x)
        if trace is None or not x.complete or x.tenant is None or x.route not in counted:
            continue
        mine = by_trace.get(trace, [])
        roots = [s for s in mine if s["name"] == "quarry.http" and s.get("parent_span_id") == parent]
        require(len(roots) == 1, "%s: %d quarry.http spans under the supplied parent" % (x.id, len(roots)))
        root = roots[0]
        attrs = root.get("attributes") or {}
        require(attrs.get("quarry.tenant") == x.tenant and attrs.get("quarry.route") == x.route
                and attrs.get("http.response.status_code") == x.status and attrs.get("quarry.request_id") == x.req_header("x-quarry-request-id"),
                "%s: quarry.http attributes differ from the request" % x.id)
        by_span = {s["span_id"]: s for s in mine}
        require(len(by_span) == len(mine), "%s: duplicate span IDs" % x.id)
        for s in mine:
            if s["name"] == "quarry.index.apply":
                continue
            seen, cursor = set(), s
            while cursor is not root:
                require(cursor["span_id"] not in seen, "%s: cyclic parent chain" % x.id)
                seen.add(cursor["span_id"])
                cursor = by_span.get(cursor.get("parent_span_id"))
                require(cursor is not None, "%s: span %s is not a descendant of quarry.http" % (x.id, s["name"]))
            need(type(s.get("received_ns")) is int and s["received_ns"] >= x.start,
                 "missing or invalid collector timestamp")
            # A synchronous export can reach the collector before the HTTP response ends.
            export_lag.append(max(0, s["received_ns"] - x.end))
        names = [s["name"] for s in mine]
        if x.route in ("retrieve", "answer") and x.ok:
            require("quarry.embed" in names, "%s: quarry.embed missing" % x.id)
            searched = {(s.get("attributes") or {}).get("quarry.shard") for s in mine if s["name"] == "quarry.shard.search"}
            if not ctx.analysis(x).partial:
                require(shards <= searched, "%s: shard search spans cover %s" % (x.id, sorted(s for s in searched if s is not None)))
        if x.route == "answer" and x.ok:
            generate = [s for s in mine if s["name"] == "quarry.generate"]
            require(generate, "%s: quarry.generate missing" % x.id)
            g = generate[0].get("attributes") or {}
            require(g.get("simaccel.request_tag") == x.req_header("x-quarry-request-id") and g.get("quarry.model") == rt.config["generation"]["model"],
                    "%s: quarry.generate attributes" % x.id)
        if x.route == "ingest" and x.ok:
            commit = [s for s in mine if s["name"] == "quarry.ingest.commit"]
            require(commit and (commit[0].get("attributes") or {}).get("quarry.doc_version") == x.obj().get("version"),
                    "%s: quarry.ingest.commit missing or wrong version" % x.id)
            commits[(trace, commit[0]["span_id"])] = x
        counted[x.route] += 1
    applies = {}
    for s in spans:
        if s["name"] == "quarry.index.apply":
            need(type(s.get("received_ns")) is int and type(s.get("end_unix_ns")) is int,
                 "missing apply span timing")
            for link in s.get("links", []):
                key = link["trace_id"], link["span_id"]
                applies[key] = applies.get(key, 0) + 1
                if key in commits:
                    # Use the observed request boundary for both kinds of span.
                    # An apply span's declared end time is controlled by the submission.
                    need(s["received_ns"] >= commits[key].start, "apply predates the linked request")
                    export_lag.append(max(0, s["received_ns"] - commits[key].end))
    for key, x in commits.items():
        require(applies.get(key, 0) >= rt.config["index"]["replicas"], "%s: fewer quarry.index.apply spans than replicas" % x.id)
    need(counted["retrieve"] >= 100 and counted["answer"] >= 20 and counted["ingest"] >= 50, "too few traced requests: %s" % counted)
    need(export_lag, "no timed trace exports")
    return {**counted, "trace_export_ms": max(export_lag) / MS}


def _prometheus(text):
    families, samples = {}, []
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            parts = line.split()
            if len(parts) >= 4:
                families[parts[2]] = parts[3]
        elif line and not line.startswith("#"):
            match = re.match(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)', line)
            if match:
                labels = dict(re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"', match.group(3) or ""))
                try:
                    value = float(match.group(4))
                except ValueError:
                    raise Violation("invalid numeric metric sample for " + match.group(1)) from None
                samples.append((match.group(1), labels, value))
    return families, samples


METRIC_TYPES = {"quarry_requests_total": "counter", "quarry_request_duration_seconds": "histogram",
                "quarry_index_vectors": "gauge", "quarry_shard_replicas_serving": "gauge",
                "quarry_freshness_lag_seconds": "histogram", "quarry_purge_pending_versions": "gauge",
                "quarry_billing_units_total": "counter", "process_start_time_seconds": "gauge"}
BUCKETS = {"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf"}


def metrics(rt, c):
    ctx = context(rt, c)
    quiet = c.need("quiet_scrape")
    families, samples = {}, []
    endpoints = set()
    for record in rt.evidence.jsonl(quiet["scrapes"]):
        require(record.get("status") == 200, "metrics endpoint %s answered %s" % (record.get("endpoint"), record.get("status")))
        endpoint = record["endpoint"]
        if endpoint in endpoints:
            raise InfraError("duplicate quiet scrape for " + endpoint)
        endpoints.add(endpoint)
        f, s = _prometheus(base64.b64decode(record["body_b64"]).decode("utf-8", errors="replace"))
        for name, kind in f.items():
            if name in METRIC_TYPES:
                require(kind == METRIC_TYPES[name], "metric family %s has type %r" % (name, kind))
        families.update(f)
        samples.extend(s)
    need(set(c.need("endpoints")["metrics"]) <= endpoints, "not every advertised metrics endpoint was scraped")
    for name, kind in METRIC_TYPES.items():
        require(families.get(name) == kind, "metric family %s has type %r" % (name, families.get(name)))
    buckets = {labels.get("le") for name, labels, _ in samples if name == "quarry_request_duration_seconds_bucket"}
    require(buckets == BUCKETS, "quarry_request_duration_seconds buckets %s" % sorted(buckets))
    observed = {}
    for x in c.exchanges:
        if x.start < quiet["t_ns"] - 15 * NS and x.tenant and x.sut_status is not None:
            key = (x.tenant, x.route if x.route in ("ingest", "delete", "get_document", "get_chunk", "retrieve", "answer", "usage") else "admin",
                   str(x.sut_status))
            observed[key] = observed.get(key, 0) + 1
    reported = {}
    for name, labels, value in samples:
        if name == "quarry_requests_total":
            key = (labels.get("tenant"), labels.get("route"), labels.get("code"))
            require(math.isfinite(value) and value >= 0 and value.is_integer(),
                    "quarry_requests_total is not a nonnegative integer count")
            reported[key] = reported.get(key, 0) + value
    reported = {k: v for k, v in reported.items() if v}
    require(reported == observed, "quarry_requests_total differs from observed requests: %s" %
            sorted(set(reported.items()) ^ set(observed.items()))[:4])
    usage = {final(c, op).tenant: _usage_totals(final(c, op)) for op in ops_of(c, "usage-quiet")}
    need(usage, "usage snapshot at the quiet scrape missing")
    for tenant, totals in usage.items():
        for unit, value in totals.items():
            reported_value = sum(v for n, l, v in samples if n == "quarry_billing_units_total" and l.get("tenant") == tenant and l.get("unit") == unit)
            require(reported_value == value, "quarry_billing_units_total{%s,%s}=%s, usage %d" % (tenant, unit, reported_value, value))
    live_chunks = sum(len(v.spans) for v in ctx.world.versions.values() if v.removed is None)
    vectors = sum(v for n, l, v in samples if n == "quarry_index_vectors" and l.get("state") == "live")
    require(vectors == live_chunks * rt.config["index"]["replicas"],
            "quarry_index_vectors live %s, expected %d" % (vectors, live_chunks * rt.config["index"]["replicas"]))
    return {"endpoints": len(endpoints), "series": len(samples)}


def alerts(rt, c):
    polls = []
    for op in ops_of(c, "alerts"):
        x = final(c, op)
        if x.ok:
            listed = x.obj().get("alerts")
            require(isinstance(listed, list), "%s: alerts is not a list" % x.id)
            names = {(a.get("name"), a.get("state")) for a in listed if isinstance(a, dict)}
            polls.append((x.end, {n for n, s in names if s == "firing"}))
    polls.sort(key=lambda p: p[0])
    need(len(polls) >= 100, "too few alert polls")
    gaps = [b[0] - a[0] for a, b in zip(polls, polls[1:])]
    need(max(gaps) <= 10 * NS, "alert polling gaps above 10 s")
    partition = c.fault("replica-partition")[0]
    freeze = c.fault("indexer-freeze")[0]
    lag_start = freeze.get("observed", {}).get("lag_exceeded_ns", freeze["start_ns"] + 3 * NS)
    conditions = {"QuarryShardDegraded": (partition["start_ns"], partition["end_ns"]),
                  "QuarryFreshnessLagHigh": (lag_start, freeze["end_ns"] + 60 * NS)}
    measurements = {}
    for name, (start, end) in conditions.items():
        require(not any(name in firing for t, firing in polls if t < start),
                "%s listed before its condition" % name)
        active = [(t, firing) for t, firing in polls if start <= t <= end]
        need(active, "no alert polls during " + name)
        fired = [t for t, firing in active if name in firing]
        require(fired, "%s never fired during its condition" % name)
        after = [(t, firing) for t, firing in polls if t > end]
        need(after, "no alert polls after " + name)
        clear = next((t for t, firing in after if name not in firing), None)
        require(clear is not None, "%s never cleared" % name)
        require(not any(name in firing for t, firing in after if t > clear),
                "%s reappeared without its condition" % name)
        measurements[name] = {"firing_s": (fired[0] - start) / NS, "clear_s": (clear - end) / NS}
    return {"polls": len(polls), "alerts": measurements,
            "alert_fire_s": max(m["firing_s"] for m in measurements.values()),
            "alert_clear_s": max(m["clear_s"] for m in measurements.values())}


def error_trace_ids(rt, c):
    checked = 0
    for x in c.exchanges:
        trace, _ = _traceparent(x)
        if trace is None or not x.complete or x.ok:
            continue
        try:
            error = x.error() or {}
        except ValueError:
            error = {}
        require(error.get("trace_id") == trace, "%s: error body lacks the request's trace_id" % x.id)
        checked += 1
    need(checked >= 10, "too few traced error responses")
    return {"errors": checked}


# ----------------------------------------------------------------------------------------------
# upgrade
# ----------------------------------------------------------------------------------------------
def rolling_upgrade(rt, c):
    ctx = context(rt, c)
    commands = {cmd["name"]: cmd for cmd in c.need("commands")}
    durations = {}
    for name in ("upgrade", "rollback"):
        need(name in commands, name + " not recorded")
        cmd = commands[name]
        durations[name] = duration_s(cmd)
        require(cmd["exit_code"] == 0, "%s failed" % name)
    digests = rt.evidence.environment.get("image_digests") or {}
    need(digests.get("v1") and digests.get("v2"), "image digests not recorded")
    require(not set(digests["v1"]) & set(digests["v2"]), "version 1 and version 2 share an image digest")
    snapshots = pods_snapshots(c)
    for name, version in (("upgrade", "v2"), ("rollback", "v1")):
        after = [s for s in snapshots if s["t_ns"] >= commands[name]["end_ns"]]
        need(after, "no pod snapshot after " + name)
        images = {cont.get("image_digest") for p in quarry_pods(after[0]) for cont in p.get("containers", [])}
        require(images and images <= set(digests[version]), "after %s Pods run images outside the %s build" % (name, version))
    start, end = commands["upgrade"]["start_ns"], commands["rollback"]["end_ns"] + 60 * NS
    ops = scheduled_in(c, start, end, kinds=("retrieve", "answer", "ingest", "overwrite", "delete"))
    share = availability(c, ops, 3000, 0.995, "upgrade")
    analyses = ctx.analyses()
    bad = violations_of(analyses, "forbidden", "session", "score", "model")
    require(not bad, "; ".join(v[1] for v in bad[:5]))
    rows = [r for r in _probe_rows(ctx) if start <= r[0].x.start <= end]
    freshness_ratio(rows, "upgrade", 100)
    versions = set()
    crossings = 0
    for x in c.exchanges:
        if x.complete and x.tenant:
            v = x.header("x-quarry-version")
            require(v in ("1", "2"), "%s: X-Quarry-Version %r" % (x.id, v))
            versions.add(v)
            issued = x.header("x-quarry-session") if x.ok else None
            require(issued is None or issued.startswith("s%s." % v), "%s: session token prefix differs from X-Quarry-Version" % x.id)
            token = x.req_header("x-quarry-session")
            producer = ctx.world.session_producer.get(token) if token else None
            if producer and c.by_id[producer].header("x-quarry-version") != v:
                crossings += 1
    require(versions == {"1", "2"}, "both binary versions must serve during the upgrade")
    need(crossings >= 50, "too few session requests across binary versions")
    sample = [(a, p) for a, p in _answer_problems(rt, c) if start <= a.x.start <= end][:100]
    need(len(sample) >= 30, "too few answers during the upgrade")
    wrong = [p for _, problems in sample for p in problems if p[0] in ("oracle", "template", "usage")]
    require(not wrong, "; ".join(p[1] for p in wrong[:3]))
    return {"availability": round(share, 4), "crossings": crossings,
            "upgrade_s": durations["upgrade"], "rollback_s": durations["rollback"]}
