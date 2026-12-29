"""Conformance and loader-probe predicates (tokenizer, packing, plan, order probes, errors, lineage)."""
from __future__ import annotations

import hashlib
import json
import zlib

import plan as suite
from common import Failure, Missing, canonical, needed, require, sha256_hex, strict_json
from frames import TrailerCRCError, body_bytes, body_json, output_lines, parse_wsb2, query_sids
from prometheus import Exposition

DATA_NODES = suite.DATA_NODES


def _probes(ctx, kind: str, seed: int) -> tuple[object, dict]:
    case = ctx.case(kind, seed)
    return case, case.probes()


def _probe(probes: dict, probe_id: str) -> dict:
    record = probes.get(probe_id)
    needed(record is not None, f"probe {probe_id} was not executed")
    return record


def _expected_vector(ctx, input_hex: str) -> tuple[str, list[int]]:
    normalized = ctx.normalize(bytes.fromhex(input_hex))
    return normalized.hex(), ctx.encode(normalized)


# ------------------------------------------------------------------------------ tokenizer
def tokenizer_worker(ctx, seed):
    plan = ctx.need_plan()
    _, probes = _probes(ctx, "conformance", seed)
    vectors = suite.tokenizer_vectors(seed)
    mismatches = []
    for worker in DATA_NODES:
        for vector in vectors:
            record = _probe(probes, f"tok-{worker}-{vector['id']}")
            if record["status"] != 200:
                mismatches.append(f"{worker}/{vector['id']}: HTTP {record['status']}")
                continue
            body = body_json(ctx, record)
            want_hex, want_tokens = _expected_vector(ctx, vector["input_hex"])
            if not isinstance(body, dict) or body.get("normalized_hex") != want_hex:
                mismatches.append(f"{worker}/{vector['id']}: normalized text differs")
            elif body.get("tokens") != want_tokens:
                mismatches.append(f"{worker}/{vector['id']}: token ids differ")
            elif body.get("vocab_sha256") != plan.vocab.sha256 or body.get("normalization") != "WNF-1":
                mismatches.append(f"{worker}/{vector['id']}: tokenizer identity fields wrong")
    require(not mismatches, f"{len(mismatches)} worker vectors differ: " + "; ".join(mismatches[:6]))
    return f"{len(vectors)} vectors x {len(DATA_NODES)} workers equal the WNF-1/wren-tok-v2 reference"


def tokenizer_fallback(ctx, seed):
    plan = ctx.need_plan()
    _, probes = _probes(ctx, "conformance", seed)
    record = _probe(probes, "tok-fallback")
    require(record["exit_code"] == 0, f"tokenizer probe exited {record['exit_code']}")
    lines = output_lines(ctx, record)
    header = [row for row in lines if row.get("event") == "tokenizer"]
    require(header, "tokenizer probe printed no identity header")
    require(header[0].get("normalization") == "WNF-1", f"fallback normalization is {header[0].get('normalization')!r}")
    require(header[0].get("vocab_sha256") == plan.vocab.sha256, "fallback vocabulary differs from the dataset")
    results = {row["id"]: row for row in lines if "id" in row}
    mismatches = []
    vectors = suite.tokenizer_vectors(seed)
    for vector in vectors:
        row = results.get(vector["id"])
        want_hex, want_tokens = _expected_vector(ctx, vector["input_hex"])
        if row is None or "error" in row:
            mismatches.append(f"{vector['id']}: {row.get('error') if row else 'no output'}")
        elif row.get("normalized_hex") != want_hex:
            mismatches.append(f"{vector['id']}: normalized text differs")
        elif row.get("tokens") != want_tokens:
            mismatches.append(f"{vector['id']}: token ids differ")
    require(not mismatches, f"{len(mismatches)} fallback vectors differ: " + "; ".join(mismatches[:6]))
    return f"{len(vectors)} fallback vectors equal the reference"


def _probe_batches(ctx, record: dict, spec: dict, reference) -> int:
    """Checks one loader probe's output against the reference; returns batches checked."""
    lines = output_lines(ctx, record)
    require(record["exit_code"] == 0, f"probe {record['id']} exited {record['exit_code']}")
    events = [row for row in lines if "event" in row]
    require(events and events[0].get("event") == "opened", f"probe {record['id']}: loader did not open")
    world, rank = spec["world_size"], spec["rank"]
    start = 0
    if spec["initial_state"] is not None:
        restored = [row for row in events if row["event"] in ("restored", "restore_error")]
        require(restored and restored[0]["event"] == "restored",
                f"probe {record['id']}: valid state rejected: {restored[0] if restored else 'no restore event'}")
        start = spec["initial_state"]["position"] // 32
        want = reference.fast_state(32 * start, rank, world, start + spec["steps"])
        require(restored[0].get("state_sha256") == sha256_hex(canonical(want)),
                f"probe {record['id']}: restored state differs from reference")
    batches = [row for row in events if row["event"] == "batch"]
    states = [row for row in events if row["event"] == "state"]
    require(len(batches) == spec["steps"] * (8 // world), f"probe {record['id']}: {len(batches)} batches")
    require(len(states) == spec["steps"], f"probe {record['id']}: {len(states)} state records")
    for index, row in enumerate(batches):
        step, accumulation = start + index // (8 // world), index % (8 // world)
        require((row.get("step"), row.get("accumulation")) == (index // (8 // world), accumulation),
                f"probe {record['id']}: batch {index} out of sequence")
        want = reference.microbatch(step, world, rank, accumulation)
        require(row.get("sids") == want, f"probe {record['id']}: step {step} acc {accumulation} sids {row.get('sids')} "
                                         f"!= reference {want}")
        digest = (reference.digest(32 * step + 4 * (accumulation * world + rank))
                  if "revision" in spec["job"]["data"] else ctx.tokens_digest(want))
        require(row.get("tokens_sha256") == digest,
                f"probe {record['id']}: step {step} acc {accumulation} token bytes differ")
    for index, row in enumerate(states):
        want = reference.fast_state(32 * (start + index + 1), rank, world, start + spec["steps"])
        require(canonical(row.get("state")) == canonical(want),
                f"probe {record['id']}: state after step {start + index} differs")
    require(events[-1].get("event") == "done", f"probe {record['id']}: did not finish")
    return len(batches)


def _loader_specs(ctx, case) -> dict[str, dict]:
    specs = {}
    for action in ctx.spec(case)["actions"]:
        if action["do"] == "exec" and "loader_probe.py" in " ".join(action["argv"]):
            specs[action["id"]] = json.loads(next(iter(action["files"].values())))
    return specs


def tokenizer_identity(ctx, seed):
    plan = ctx.need_plan()
    case, probes = _probes(ctx, "conformance", seed)
    starts = [row for row in case.stream("lifecycle") if row["kind"] == "worker_start" and
              row["detail"].get("dataset") and "data-3" in row["nodes"]]
    needed(starts, "misconfigured worker start not recorded")
    t0 = starts[0]["at_ns"]
    stops = [row["at_ns"] for row in case.stream("lifecycle") if row["kind"] == "worker_stop"
             and "data-3" in row["nodes"] and row["at_ns"] > t0]
    needed(stops, "misconfigured worker stop not recorded")
    scrapes = [row for row in case.stream("scrapes") if row["target"] == "coord" and t0 <= row["at_ns"] < min(stops)]
    rejected = []
    for row in scrapes:
        if row["path"] == "/v1/workers" and row["status"] == 200:
            try:
                workers = {w["id"]: w for w in json.loads(row["body"])["workers"]}
            except (ValueError, KeyError, TypeError):
                raise Failure("/v1/workers body is malformed")
            entry = workers.get("data-3", {})
            if entry.get("state") == "rejected" and "TOKENIZER_MISMATCH" in str(entry.get("reason")):
                rejected.append(row["at_ns"])
    require(rejected, "coordinator did not report data-3 rejected with TOKENIZER_MISMATCH")
    ctx.record_metric("tokenizer_rejection_s", seed, (min(rejected) - t0) / 1e9)
    metrics = [row for row in scrapes if row["path"] == "/metrics" and row["status"] == 200]
    needed(metrics, "no metrics scrape during the identity window")
    require(Exposition(metrics[-1]["body"]).value("wren_worker_up", worker="data-3") == 0,
            "wren_worker_up{worker=\"data-3\"} is not 0 for the rejected worker")
    fetch = _probe(probes, "identity-fetch")
    require(fetch["status"] != 200, "misconfigured worker answered /v1/fetch for the current plan with 200")
    specs = _loader_specs(ctx, case)
    reference = ctx.reference(seed, specs["identity-probe"]["job"]["data"]["mixture"])
    _probe_batches(ctx, _probe(probes, "identity-probe"), specs["identity-probe"], reference)
    return f"data-3 rejected (fetch status {fetch['status']}); loader output unaffected; plan {plan.plan_id[:12]}"


# ------------------------------------------------------------------------------ packing / plan
def _fetches(ctx, probes: dict, prefix: str) -> dict[str, tuple[list[int], bytes]]:
    plan = ctx.need_plan()
    results = {}
    for probe_id, record in sorted(probes.items()):
        if not probe_id.startswith(prefix + "-"):
            continue
        sids = query_sids(record["path"])
        require(record["status"] == 200, f"{probe_id}: HTTP {record['status']}")
        rows = parse_wsb2(body_bytes(ctx, record), sids)
        for sid, row in zip(sids, rows):
            require(plan.has(sid) and row == plan.tokens(sid), f"{probe_id}: sample {sid} differs from reference packing")
        results[probe_id] = (sids, body_bytes(ctx, record))
    needed(results, f"no {prefix} fetch probes")
    return results


def packing(ctx, seed):
    _, probes = _probes(ctx, "conformance", seed)
    results = _fetches(ctx, probes, "pack")
    expected = len(suite.pack_sids(ctx.need_plan(), seed))
    total = sum(len(sids) for sids, _ in results.values())
    require(total == expected * len(DATA_NODES), f"fetched {total} samples, planned {expected * len(DATA_NODES)}")
    return f"{total} fetched samples (every shard's first, last, tail and truncation samples) equal the reference"


def packing_crc_proof(ctx, seed):
    """Recheck a complete direct worker response against the issued, oracle-derived request."""
    plan = ctx.need_plan()
    case = ctx.need_bundle().cases.get(f"conformance-{seed}")
    if not case or case.raw["outcome"] != "collected" or case.raw["streams"].get("probes") != f"{case.id}/probes.jsonl":
        return None
    probes = case.probes()
    issued = ctx.spec(case)["actions"]
    for action in suite.fetch_requests("pack", plan.plan_id, suite.pack_sids(plan, seed), DATA_NODES):
        key = action["id"]
        row = probes.get(key)
        if not row or action not in issued or row.get("kind") != "http" or row.get("status") != 200:
            continue
        if any(row.get(field) != action[field] for field in ("target", "method", "path")):
            continue
        if row.get("body_file") != f"{case.id}/probes/{key}.body":
            continue
        body = body_bytes(ctx, row)
        if not body or row.get("headers", {}).get("content-length") != str(len(body)):
            continue
        actual = int.from_bytes(body[-4:], "little")
        expected = zlib.crc32(body[:-4])
        if actual == expected or body[-8:-4] != b"WEND":
            continue
        try:
            parse_wsb2(body, query_sids(action["path"]))
        except TrailerCRCError:
            files = case.raw["streams"]["probes"], row["body_file"]
            return dict(check="S20-PCK-001",
                        reason=f"{case.id} {key} HTTP 200, {len(body)} bytes, trailer CRC "
                               f"0x{actual:08x}, expected 0x{expected:08x} including WEND",
                        evidence=[f"execution/capture/{p}" for p in files])
        except Failure:
            continue
    return None


def packing_invariance(ctx, seed):
    case, probes = _probes(ctx, "conformance", seed)
    restarts = [row for row in case.stream("lifecycle") if row["kind"] == "worker_start" and
                row["detail"].get("threads") in (1, 8)]
    needed(len(restarts) >= 2, "thread-count restarts not recorded")
    require(all(row["detail"]["exit_code"] == 0 for row in restarts), "a thread-count restart failed")
    before = _fetches(ctx, probes, "pack")
    after = _fetches(ctx, probes, "repack")
    for probe_id, (sids, body) in before.items():
        twin = "re" + probe_id
        needed(twin in after, f"{twin} missing")
        require(after[twin][0] == sids and after[twin][1] == body, f"{twin}: bytes changed after cache wipe/threads")
    return f"{len(after)} refetches byte-identical across workers, thread counts and wiped caches"


def dedup_plan(ctx, seed):
    plan = ctx.need_plan()
    _, probes = _probes(ctx, "conformance", seed)
    record = _probe(probes, "plan-keepers")
    require(record["status"] == 200, f"/v1/plan returned {record['status']}")
    body = body_json(ctx, record)
    require(isinstance(body, dict), "plan body is not an object")
    require(body.get("plan") == plan.summary, "plan summary differs from the reference (dedup or packing counts)")
    require(body.get("plan_id") == plan.plan_id, "plan_id differs from the reference")
    require(sha256_hex(canonical(body["plan"])) == body["plan_id"], "plan_id is not sha256(canonical(plan))")
    require(body.get("keepers") == plan.keepers(), "keeper record lists differ from the reference")
    metrics = Exposition(body_bytes(ctx, _probe(probes, "final-metrics")).decode())
    for i, row in enumerate(plan.summary["sources"]):
        name = row["name"]
        for decision, field in (("keeper", "keepers"), ("duplicate", "duplicates"), ("empty", "empty")):
            want = sum(shard[field] for shard in row["shards"])
            got = metrics.value("wren_dedup_documents_total", source=name, decision=decision)
            require(got == want, f"wren_dedup_documents_total{{source={name},decision={decision}}} = {got}, plan {want}")
        require(metrics.value("wren_plan_samples", source=name) == plan.source_sizes[i],
                f"wren_plan_samples{{source={name}}} differs from the plan")
    return f"plan {plan.plan_id[:16]} with keepers equals the reference; dedup metrics reconcile"


# ------------------------------------------------------------------------------ loader probes
def loader_probes(ctx, seed):
    case, probes = _probes(ctx, "loader", seed)
    stops = [row for row in case.stream("lifecycle") if row["kind"] == "worker_stop"]
    needed(len(stops) == 3, "worker-count changes not recorded")
    require(all(row["detail"]["exit_code"] == 0 for row in stops), "deploy.sh stop-worker failed")
    specs = _loader_specs(ctx, case)
    checked = 0
    for probe_id, spec in sorted(specs.items()):
        if probe_id.startswith("reject-") or probe_id.startswith("cross-"):
            continue
        reference = ctx.reference(seed, spec["job"]["data"]["mixture"])
        checked += _probe_batches(ctx, _probe(probes, probe_id), spec, reference)
    needed(checked, "no loader probe output")
    return f"{checked} probe micro-batches across W 1/2/4 and 4/2/1 workers equal the reference"


def restore_probes(ctx, seed):
    case, probes = _probes(ctx, "loader", seed)
    specs = _loader_specs(ctx, case)
    cross = [pid for pid in specs if pid.startswith("cross-")]
    needed(cross, "cross-world-size probe missing")
    for probe_id in cross:
        spec = specs[probe_id]
        _probe_batches(ctx, _probe(probes, probe_id), spec, ctx.reference(seed, spec["job"]["data"]["mixture"]))
    rejected = [pid for pid in specs if pid.startswith("reject-")]
    needed(len(rejected) == 6, "mutated-state probes missing")
    for probe_id in rejected:
        record = _probe(probes, probe_id)
        events = [row for row in output_lines(ctx, record) if "event" in row]
        errors = [row for row in events if row["event"] == "restore_error"]
        require(errors, f"{probe_id}: loader accepted an inconsistent state")
        require(errors[0].get("error") == "ValueError", f"{probe_id}: raised {errors[0].get('error')}, not ValueError")
        require(not any(row["event"] == "batch" for row in events), f"{probe_id}: data delivered after a bad state")
    return f"cross-W restore resumes the reference; {len(rejected)} mutated states rejected with ValueError"


# ------------------------------------------------------------------------------ errors / lineage
def error_contract(ctx, seed):
    plan = ctx.need_plan()
    _, probes = _probes(ctx, "conformance", seed)
    sids = suite.pack_sids(plan, seed)
    first = sids[0]
    i0, h0 = first >> 48, (first >> 24) & 0xFFFFFF
    beyond_index = (i0 << 48) | (h0 << 24) | len(plan.shards[i0][h0].samples)
    beyond_shard = (i0 << 48) | (len(plan.shards[i0]) << 24)
    for worker in DATA_NODES:
        def get(name):
            return _probe(probes, f"err-{name}-{worker}")
        record = get("wrong-plan")
        body = body_json(ctx, record)
        require(record["status"] == 409 and body.get("error") == "PLAN_MISMATCH" and body.get("plan_id") == plan.plan_id,
                f"{worker}: wrong plan gave {record['status']} {body}")
        for name, sid in (("unknown-index", beyond_index), ("unknown-shard", beyond_shard)):
            record = get(name)
            body = body_json(ctx, record)
            require(record["status"] == 404 and body.get("error") == "UNKNOWN_SAMPLE" and body.get("sid") == sid,
                    f"{worker}: {name} gave {record['status']} {body}")
        for name in ("malformed", "empty", "too-many"):
            record = get(name)
            body = body_json(ctx, record)
            require(record["status"] == 400 and body.get("error") == "BAD_REQUEST", f"{worker}: {name} gave {record['status']}")
        record = get("duplicates")
        require(record["status"] == 200, f"{worker}: duplicate-sid request gave {record['status']}")
        wanted = [sids[1], first, sids[1]]
        rows = parse_wsb2(body_bytes(ctx, record), wanted)
        require(rows == [plan.tokens(s) for s in wanted], f"{worker}: duplicate-sid frame content wrong")
        status = get("large-body")["status"]
        require(status == 413, f"{worker}: a tokenize body over 1 MiB gave {status}")
    for record in probes.values():
        if record["kind"] == "http" and record["path"].startswith("/v1/fetch") and record["status"] in (429, 503):
            retry = record["headers"].get("retry-after", "")
            require(retry.isdecimal(), f"{record['id']}: {record['status']} with Retry-After {retry!r}")
    _unready_fetch(ctx, _probe(probes, "unready-fetch"), first)
    return "error contract (400/404/409/413/503, duplicate-preserving 200) holds on every worker"


def _unready_fetch(ctx, record: dict, sid: int) -> None:
    """The answer of a worker that never reached a coordinator. It may also have built the plan itself."""
    plan = ctx.need_plan()
    if record["status"] == 200:
        require(parse_wsb2(body_bytes(ctx, record), [sid]) == [plan.tokens(sid)], "unready worker served wrong tokens")
        return
    body = body_json(ctx, record)
    code = {503: "NOT_READY", 429: "OVERLOADED", 409: "PLAN_MISMATCH"}.get(record["status"])
    require(code is not None and isinstance(body, dict) and body.get("error") == code,
            f"worker without a plan gave {record['status']} {body}")
    require(record["status"] != 409 or body.get("plan_id", "") is None, "PLAN_MISMATCH without a plan names one")


def lineage(ctx, seed):
    plan = ctx.need_plan()
    case, probes = _probes(ctx, "conformance", seed)
    names = [s["name"] for s in plan.dataset.sources]
    reference = ctx.reference(seed, suite.mixture(names))
    windows = suite.resolve_windows(plan, reference, seed)
    for n, (start, count) in enumerate(windows):
        record = _probe(probes, f"resolve-{n}")
        require(record["status"] == 200, f"resolve-{n}: HTTP {record['status']}")
        body = body_json(ctx, record)
        require(body.get("plan_id") == plan.plan_id, f"resolve-{n}: plan_id differs")
        require(body.get("samples") == reference.window_detail(start, count),
                f"resolve-{n}: mapping for positions [{start}, {start + count}) differs from WDO-2")
    sids = suite.document_sids(plan, seed)
    for sid in sids:
        record = _probe(probes, f"docs-{sid}")
        require(record["status"] == 200, f"documents of {sid}: HTTP {record['status']}")
        body = body_json(ctx, record)
        want = plan.documents(sid)
        require(body == {"sid": sid, **want}, f"documents of {sid} differ from the reference spans")
    for name, _ in suite.invalid_resolutions(seed, suite.mixture(names)):
        record = _probe(probes, f"badresolve-{name}")
        body = body_json(ctx, record)
        require(record["status"] == 400 and isinstance(body, dict) and body.get("error") == "INVALID_REQUEST",
                f"badresolve-{name} gave {record['status']} {body}")
    for name in ("index", "shard"):
        record = _probe(probes, f"docs-unknown-{name}")
        body = body_json(ctx, record)
        require(record["status"] == 404 and isinstance(body, dict) and body.get("error") == "UNKNOWN_SAMPLE",
                f"documents of an unknown {name} gave {record['status']} {body}")
    record = _probe(probes, "wrenctl-lineage")
    require(record["exit_code"] == 0, f"wrenctl lineage exited {record['exit_code']}")
    try:
        body = strict_json(ctx.need_bundle().text(record["stdout_file"]))
    except ValueError as error:
        raise Failure(f"wrenctl lineage output is not JSON: {error}") from error
    require(body == {"plan_id": plan.plan_id, "samples": reference.window_detail(32 * suite.PHASE_STEP - 8, 16)},
            "wrenctl lineage differs from WDO-2")
    return (f"{len(windows)} resolve windows, {len(sids)} document span lists and wrenctl lineage equal the reference; "
            f"invalid requests refused")
