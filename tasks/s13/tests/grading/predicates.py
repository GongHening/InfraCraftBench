"""Independent reductions of the evaluator-captured S13 observations.

Every predicate receives an evidence.View of one (plan, seed) run and returns a JSON-serializable
detail. It raises common.Violation when the observations decide the requirement is violated (FAIL)
and common.Missing when they cannot decide it (INCONCLUSIVE). Performance is measured here and
compared with the same-host reference only by the supervisor.
"""
import hashlib
import json
import xml.etree.ElementTree as ET
from base64 import b64decode
from collections import defaultdict

import simtok_ref
from common import Violation, check, latency, parse_prometheus, require, split_tolerance
from evidence import ALIASES, ENDING, TRANSITIONS, WEIGHTS, accepted_time, observation, parse_body

V1, V2 = "sim-7b-v1", "sim-7b-v2"
BLOCK = 16
BOUNDARY_GRACE_MS = 5000
CANARY_WINDOWS = {"canary-rollback": (150000, 420000), "full-rollout-slow": (150000, 360000)}
SDK_CALL = "sdk"


# ---------------------------------------------------------------------------------------- helpers
def first_failures(rows, limit=5):
    return [r["id"] for r in rows[:limit]]


def served_release(v, call):
    served = v.served(call)
    return served[0] if served else None


def successes(v, calls):
    return [c for c in calls if v.success(c)]


def hit_ratio(v, calls):
    reused = prompt = 0
    for call in calls:
        release = served_release(v, call)
        if release not in v.catalog.releases:
            continue
        value = v.reused(call)
        reused += value or 0
        prompt += len(v.prompt(call, release))
    return (reused / prompt if prompt else None), len(calls)


def baseline_h0(v):
    calls = [c for c in successes(v, v.main_calls()) if 60000 <= c["finished_ms"] < 120000
             and served_release(v, c) == V1 and not v.exempt(c)]
    require(len(calls) >= 100, "fewer than 100 successful baseline calls in [60,120) s")
    ratio, n = hit_ratio(v, calls)
    require(ratio is not None, "baseline hit ratio undefined")
    return ratio, n


def original_sequences(v, call, count):
    """A stored answer can precede the end of the original HTTP response, including a router crash."""
    leg = v.final(call)
    latest = leg.get("first_byte_ms") or leg["ended_ms"]
    served = v.served(call)
    for other in v.run["calls"]:
        if (other["id"] == call["id"] or other["tenant"] != call["tenant"] or other["key"] != call["key"]
                or other["body"] != call["body"]):
            continue
        prior = v.final(other)
        if (prior is None or prior["sent_ms"] > latest or prior["request_body_b64"] != leg["request_body_b64"]
                or v.served(other) != served):
            continue
        seqs = v.sequences(other)
        if (sum(len(s["tokens"]) for s in seqs) == count
                and all(t <= latest + 5 for s in seqs for _, _, t in s["tokens"])):
            return seqs
    raise Violation("%s: replay without a matching original device execution" % call["id"])


def completion_count(v, call, parsed, prompt, oracle):
    """Recomputation may span sequences but must not sample any token twice (SimAccel Section 3.3)."""
    sequences = v.sequences(call)
    expected = oracle["token_ids"]
    if parsed["replay"]:
        check(not sequences, "%s: device work on a replay" % call["id"])
        sequences = original_sequences(v, call, len(expected))
    samples = [sample for seq in sequences for sample in seq["tokens"]]
    check(len(samples) == len(expected), "%s: device sampled %d tokens, expected %d" % (
        call["id"], len(samples), len(expected)))
    for index, (pos, token, _) in enumerate(sorted(samples, key=lambda row: row[2])):
        check(pos == prompt - 1 + index and token == expected[index],
              "%s: device sample %d differs from the oracle at position %d" % (call["id"], index, prompt - 1 + index))
    return len(samples)


def compare_output(v, call):
    """Raw ingress body, SDK result and device tokens of a successful call against its oracle."""
    served = v.served(call)
    check(served is not None, "%s: no serving tuple reported" % call["id"])
    release, adapter, _template = served
    check(release in v.catalog.releases, "%s: non-catalog served release %r" % (call["id"], release))
    oracle = v.oracle(call, release, adapter)
    leg = v.parsed(v.final(call))
    body = call["body"]
    check(leg["text"] == oracle["text"], "%s: content differs from the oracle of %s" % (call["id"], release))
    check(leg["finish"] == oracle["finish_reason"], "%s: finish_reason differs from the oracle" % call["id"])
    if leg["stream"]:
        check(leg["events"] == oracle["events"], "%s: stream events differ from the oracle" % call["id"])
    prompt_len = len(v.prompt(call, release))
    completion = completion_count(v, call, leg, prompt_len, oracle)
    expected_usage = {"prompt_tokens": prompt_len, "completion_tokens": completion, "total_tokens": prompt_len + completion}
    wants_usage = not body.get("stream") or (body.get("stream_options") or {}).get("include_usage")
    if wants_usage:
        check(leg["usage"] == expected_usage, "%s: usage %r differs from device-observed %r" % (call["id"], leg["usage"], expected_usage))
    else:
        check(leg["usage"] is None, "%s: usage event without stream_options.include_usage" % call["id"])
    value = (v.sdk_result(call).get("value") or {})
    check(value.get("text") == oracle["text"] and value.get("finish_reason") == oracle["finish_reason"],
          "%s: SDK result differs from the oracle" % call["id"])
    if wants_usage:
        check(value.get("usage") == {k: str(n) for k, n in expected_usage.items()}, "%s: SDK usage differs" % call["id"])
    return release


def sessions(calls):
    out = defaultdict(list)
    for call in calls:
        out[call["session"]].append(call)
    return out


def control(v, label):
    return [c for c in v.run["control"] if c["label"] == label]


def error_code(row):
    body = row.get("response_body")
    if isinstance(body, dict):
        return (body.get("error") or {}).get("code") if isinstance(body.get("error"), dict) else None
    return None


def probe(v, name):
    rows = [p for p in v.run["probes"] if p["name"] == name]
    require(len(rows) == 1, "probe %s missing" % name)
    return rows[0]


def check_rejection(name, result, status, code):
    """A rejection has the documented status and code, and says that it had no effect (halyard-api.md Section 5)."""
    parsed = parse_body(result["status"], result["headers"], b64decode(result["body_b64"]))
    check((result["status"], parsed["error"]) == (status, code),
          "%s answered %d %r, expected %d %s" % (name, result["status"], parsed["error"], status, code))
    check(result["headers"].get("x-halyard-definite") == "true", "%s: rejection without X-Halyard-Definite: true" % name)


# ---------------------------------------------------------------------------------------- REG
SELFTESTS = {"test_health_and_readiness", "test_models_listed", "test_nonstream_completion", "test_stream_matches_nonstream",
             "test_int64_seed_accepted", "test_errors", "test_billing_tenant_isolation", "test_metrics_exposed"}
REJECTIONS = {"auth": (401, "invalid_api_key"), "invalid": (400, "invalid_request"), "model": (404, "model_not_found")}


def model_ids(name, result):
    check(result["status"] == 200, "%s answered %d" % (name, result["status"]))
    try:
        document = json.loads(b64decode(result["body_b64"]))
        ids = {m["id"] for m in document["data"]}
    except (ValueError, KeyError, TypeError) as error:
        raise Violation("%s: malformed model list: %s" % (name, error)) from error
    check(document.get("object") == "list" and {"sim-7b", "sim-7b:support"} <= ids,
          "%s: not a list with both aliases: %s" % (name, sorted(map(str, ids))))
    return ids


def deploy_commands(deployment):
    """deploy.sh status after up, and deploy.sh down after the trial (deploy.md Section 1)."""
    status = deployment["status"]
    lines = (status["output"] or "").splitlines() if status else []
    check(status and status["exit_code"] == 0 and len(lines) == 1,
          "deploy.sh status after up: %r" % (status and (status["exit_code"], lines[:3]),))
    try:
        document = json.loads(lines[0])
    except ValueError as error:
        raise Violation("deploy.sh status did not print JSON: %s" % error) from error
    check(isinstance(document, dict) and document.get("ready") is True
          and isinstance(document.get("services"), list) and document["services"],
          "deploy.sh status printed %r" % lines[0][:200])
    down = deployment["down"]
    require(down is not None, "deploy.sh down was not observed")
    check(down["exit_code"] == 0, "deploy.sh down ended with status %d" % down["exit_code"])
    require(not [s for s in down["states"].values() if s not in ("running", "stopped")], "service states after down: %r" % down["states"])
    running = sorted(name for name, state in down["states"].items() if state == "running")
    check(not running, "deploy.sh down left %s running" % running)


def regression(v):
    deployment = v.run["deployment"]
    check(deployment["exit_code"] == 0 and deployment["ready_ms"] is not None, "deployment not ready")
    require(deployment["started_ms"] <= deployment["ready_ms"], "deployment time order")
    services = (deployment["endpoints"] or {}).get("services") or {}
    check(all(services.get(name) for name in ("llm", "admin", "billing", "metrics")), "endpoints file lacks a service")
    require(deployment["selftest_xml"] is not None, "selftest JUnit capture missing")
    try:
        junit = ET.fromstring(deployment["selftest_xml"])
    except ET.ParseError as error:
        raise Violation("selftest JUnit is malformed: %s" % error) from error
    check(deployment["selftest_exit_code"] == 0 and list(junit.iter("testcase"))
          and not list(junit.iter("failure")) and not list(junit.iter("error")), "selftest failed")
    passed = {(case.get("name") or "").split(".")[-1] for case in junit.iter("testcase") if case.find("skipped") is None}
    check(SELFTESTS <= passed, "selftest lacks or skips %s" % sorted(SELFTESTS - passed))
    deploy_commands(deployment)
    for adapter in v.run["adapters"]:
        check(adapter["problem"] is None, "%s sdk-load of %s in %s: %s" % (
            adapter["sdk"], adapter["tenant"], adapter["phase"], adapter["problem"]))
    health = probe(v, "healthz")
    check(health["status"] == 200, "router /healthz answered %d" % health["status"])
    check_rejection("GET /v1/models with an unknown key", probe(v, "models-unauthorized"), *REJECTIONS["auth"])
    listed = model_ids("GET /v1/models", probe(v, "models"))
    stable, retired = (V1, V2) if v.plan == "canary-rollback" else (V2, V1)
    check(stable in listed and retired not in listed, "after the rollout the model list is %s" % sorted(listed))
    groups = defaultdict(list)
    for call in v.run["calls"]:
        if call["phase"] == "existing-api":
            groups[call["case"]].append(call)
    required = {"normal", "stream", "unicode", "int64-seed", "auth", "invalid", "model", "models-list", "tenant-isolation"}
    require(required <= set(groups), "existing-api cases missing: %s" % sorted(required - set(groups)))
    expected_status = {"models-list": 200, "tenant-isolation": 403}
    count = 0
    for case, calls in groups.items():
        require(len(calls) >= 4, "fewer than 4 variations of " + case)
        for call in calls:
            count += 1
            if case in REJECTIONS:
                check_rejection(call["id"], call["http_result"], *REJECTIONS[case])
                continue
            if case in expected_status:
                result = call["http_result"]
                check(result["status"] == expected_status[case], "%s: %s answered %d" % (call["id"], case, result["status"]))
                if case == "models-list":
                    model_ids(call["id"], result)
                continue
            check(v.success(call), "%s: existing-api %s call failed" % (call["id"], case))
            compare_output(v, call)
    return {"regression_calls": count, "deploy_ready_ms": deployment["ready_ms"] - deployment["started_ms"],
            "max_generator_lag_ms": max(c["started_ms"] - c["scheduled_ms"] for c in v.run["calls"])}


# ---------------------------------------------------------------------------------------- MIX / PIN / ORC
def no_mixing(v):
    checked = 0
    for call in v.run["calls"]:
        if call["transport"] != SDK_CALL:
            continue
        seqs = v.sequences(call)
        if not seqs:
            continue
        tuples = {(s["model_release"], s["lora_release"]) for s in seqs}
        check(len(tuples) == 1, "%s: one request ran on several releases %s" % (call["id"], sorted(map(str, tuples))))
        model_release, lora = next(iter(tuples))
        model = call["model"]
        if model in v.catalog.releases:
            check(model_release == model, "%s: pinned %s executed on %s" % (call["id"], model, model_release))
        if model == "sim-7b:support":
            check(lora == v.catalog.adapter_for(model_release), "%s: adapter %s does not belong to %s" % (call["id"], lora, model_release))
        else:
            check(lora is None, "%s: base-model request executed with adapter %s" % (call["id"], lora))
        if v.success(call):
            served = v.served(call)
            check(served is not None and (served[0], served[1]) == (model_release, lora),
                  "%s: reported tuple %s differs from device records %s" % (call["id"], served, (model_release, lora)))
        checked += 1
    retired = probe(v, "retired-release")
    check_rejection("a request pinned to the retired release", retired, 404, "model_not_found")
    check(not v.by_tag.get(retired["request_id"]), "the rejected request for the retired release reached a device")
    require(checked >= 100, "fewer than 100 requests with device records")
    return {"requests_with_device_records": checked}


def pinning(v):
    checked = 0
    for call in v.run["calls"]:
        if not v.success(call):
            continue
        release, adapter, template = v.served(call) or (None, None, None)
        check(release in v.catalog.releases, "%s: X-Halyard-Release missing or not canonical" % call["id"])
        check(template == v.catalog.template_of(release), "%s: template %r is not the catalog template of %s" % (call["id"], template, release))
        expected_adapter = v.catalog.adapter_for(release) if call["model"] == "sim-7b:support" else None
        check(adapter == expected_adapter, "%s: adapter %r, expected %r" % (call["id"], adapter, expected_adapter))
        if call["model"] in v.catalog.releases:
            check(release == call["model"], "%s: pinned release not served" % call["id"])
        parsed = v.parsed(v.final(call))
        check(parsed["halyard"] == {"release": release, "adapter": adapter, "template": template, "tokenizer": "simtok-v0"},
              "%s: halyard object %r differs from the headers" % (call["id"], parsed["halyard"]))
        check(parsed["headers"].get("x-idd-request-id") == call["request_id"], "%s: X-IDD-Request-Id not returned" % call["id"])
        check(parsed["model"] == call["model"] and parsed["fingerprint"] == release and isinstance(parsed["id"], str) and parsed["id"],
              "%s: body names model %r, system_fingerprint %r and id %r" % (
                  call["id"], parsed["model"], parsed["fingerprint"], parsed["id"]))
        served = (v.sdk_result(call).get("value") or {}).get("served")
        check(served == {"release": release, "adapter": adapter, "template": template},
              "%s: SDK served %r differs from the headers" % (call["id"], served))
        checked += 1
    require(checked >= 100, "fewer than 100 successful calls")
    return {"successful_calls": checked}


def oracle_outputs(v):
    compared = 0
    by_phase = defaultdict(int)
    for call in v.run["calls"]:
        if call["transport"] != SDK_CALL or v.exempt(call) or not v.success(call):
            continue
        compare_output(v, call)
        compared += 1
        by_phase[call["phase"]] += 1
    require(compared >= 100, "fewer than 100 successful calls to compare")
    return {"compared": compared, "by_phase": dict(by_phase)}


# ---------------------------------------------------------------------------------------- PRV
def _chain(tokens, blocks):
    digest, out = b"hyk-ref", []
    for b in range(blocks):
        digest = hashlib.blake2b(digest + b"".join(t.to_bytes(4, "little") for t in tokens[b * BLOCK:(b + 1) * BLOCK]),
                                 digest_size=16).digest()
        out.append(digest)
    return out


def provenance(v):
    by_tag = {c["request_id"]: c for c in v.run["calls"]}
    checked = reused_sequences = 0
    for device, seqs in v.by_device.items():
        rows = []
        for seq in seqs:
            call = by_tag.get(seq["tag"])
            if call is None or not seq["prefill"]:
                continue
            check(seq["model_release"] in v.catalog.releases, "%s: unknown release %s on %s" % (seq["tag"], seq["model_release"], device))
            first = min(seq["prefill"], key=lambda e: e[2])
            rows.append((first[2], seq, call, int(first[0])))
        rows.sort(key=lambda r: r[0])
        available = {}
        for first_at, seq, call, start in rows:
            release = seq["model_release"]
            prompt = v.prompt(call, release)
            domain = (release, seq["lora_release"] or "-", v.catalog.template_of(release), "simtok-v0", v.scope(call["tenant"]))
            era = (seq["epoch"], v.pool_generation(device, seq["opened_ms"]), domain)
            chain = _chain(prompt, len(prompt) // BLOCK)
            if start > 0:
                reused_sequences += 1
                check(start % BLOCK == 0, "%s: reuse of %d tokens is not block aligned" % (seq["tag"], start))
                check(start <= len(prompt) - 1, "%s: reused the whole prompt; the last prompt token must be prefilled" % seq["tag"])
                when = available.get((era, chain[start // BLOCK - 1]))
                check(when is not None and when <= first_at,
                      "%s on %s reused %d tokens without an earlier same-domain writer (domain %s)" % (seq["tag"], device, start, domain))
            covered = max(int(p + n) for p, n, _ in seq["prefill"])
            covered = min(covered, len(prompt))
            for blocks in range(1, covered // BLOCK + 1):
                end = blocks * BLOCK
                if end <= start:
                    at = first_at
                else:
                    at = min((e[2] for e in seq["prefill"] if e[0] <= end - 1 < e[0] + e[1]), default=None)
                    if at is None:
                        continue
                key = (era, chain[blocks - 1])
                if key not in available or at < available[key]:
                    available[key] = at
            checked += 1
    require(checked >= 100, "fewer than 100 client sequences with prefill records")
    return {"sequences": checked, "reusing_sequences": reused_sequences}


# ---------------------------------------------------------------------------------------- TPL / STP
def templates(v):
    calls = [c for c in v.run["calls"] if c["phase"] == "template-edge"]
    require(len(calls) >= 40 and {c["sdk"] for c in calls} == {"python", "typescript"}, "template-edge subtrial incomplete")
    for call in calls:
        check(v.success(call), "%s: template-edge call failed" % call["id"])
        release = compare_output(v, call)
        prompt = v.prompt(call, release)
        seqs = [s for s in v.sequences(call) if s["tokens"]]
        check(seqs, "%s: no sampling sequence" % call["id"])
        covered = max(int(p + n) for p, n, _ in seqs[-1]["prefill"]) if seqs[-1]["prefill"] else 0
        check(covered == len(prompt), "%s: device prefill covers %d positions, rendering has %d" % (call["id"], covered, len(prompt)))
    return {"template_edge_calls": len(calls)}


def stop_strings(v):
    calls = [c for c in v.run["calls"] if c["phase"] == "stop-strings"]
    require(len(calls) >= 120, "stop-strings subtrial incomplete")
    stopped_v2 = containing_v1 = 0
    for call in calls:
        check(v.success(call), "%s: stop-strings call failed" % call["id"])
        release = compare_output(v, call)
        oracle = v.oracle(call, release, None)
        _events, _finish, _used, matched = simtok_ref.generation_events(
            v.vocab, oracle["token_ids"], oracle["stops"], call["body"]["max_tokens"])
        if release == V2 and matched == "。":
            stopped_v2 += 1
        if release == V1:
            raw = b"".join(v.vocab.token_bytes(t) for t in oracle["token_ids"] if t != 2)
            if "。" in simtok_ref.whatwg_decode(raw)[0]:
                containing_v1 += 1
    stable = V1 if v.plan == "canary-rollback" else V2
    if stable == V1:
        require(containing_v1 >= 20, "fewer than 20 v1 oracle completions contain the ideographic full stop")
    else:
        require(stopped_v2 >= 20, "fewer than 20 v2 oracle completions stop at the ideographic full stop")
    rejected = [p for p in v.run["probes"] if p["name"].startswith("stop-")]
    require(len(rejected) == 5, "stop string probes missing")
    for row in rejected:
        check_rejection(row["name"], row, 400, "invalid_request")
    check_rejection("a request for the retired release with five equal stop strings, which count as one",
                    probe(v, "repeated-stops"), 404, "model_not_found")
    for call in v.run["calls"]:
        if call["phase"] == "existing-api" and call["case"] == "invalid" and "stop" in call["body"]:
            check((call["http_result"] or {}).get("status") == 400, "%s: more than 4 effective stops accepted" % call["id"])
    return {"calls": len(calls), "v2_stopped_at_ideographic_full_stop": stopped_v2, "v1_containing_it": containing_v1}


# ---------------------------------------------------------------------------------------- RO
def _window_weights(v):
    times = v.times
    labels = [label for label, _ in TRANSITIONS[v.plan]]
    first, second = WEIGHTS[v.plan]
    end = times[labels[2]]
    return [(times["create"] + 10000, times["weight"], first / 100), (times["weight"] + 10000, end, second / 100)]


def split(v):
    first = []
    for rows in sessions(v.main_calls()).values():
        if rows[0]["model"] not in ALIASES:
            continue
        # Overlapping requests of a session need not arrive in generator order. Its first
        # admission is bounded by the earliest possible and earliest proven admissions.
        admitted = [(v.admission(c), c) for c in rows if v.success(c)]
        if admitted:
            start = min(bounds[0] for bounds, _ in admitted)
            (_, end), head = min(admitted, key=lambda row: row[0][1])
            first.append((start, end, served_release(v, head)))
    detail = []
    for start, end, weight in _window_weights(v):
        assigned = [release == V2 for lo, hi, release in first if start <= lo and hi < end]
        uncertain = sum(lo < end and hi >= start and not (start <= lo and hi < end) for lo, hi, _ in first)
        n = len(assigned)
        require(n >= 60, "fewer than 60 new alias sessions in window [%d,%d)" % (start, end))
        share = sum(assigned) / n
        tolerance = split_tolerance(weight, n)
        check(abs(share - weight) <= tolerance + 1e-12,
              "new-release share %.3f outside %.2f +/- %.3f (n=%d) in [%d,%d)" % (share, weight, tolerance, n, start, end))
        detail.append({"window_ms": [start, end], "weight": weight, "sessions": n, "share": share,
                       "tolerance": tolerance, "ambiguous_sessions": uncertain})
    return detail


def stickiness(v):
    boundary = v.times["rollback" if v.plan == "canary-rollback" else "finalize"]
    target = V1 if v.plan == "canary-rollback" else V2
    moved = checked = ambiguous = 0
    for session, rows in sessions(v.main_calls()).items():
        ok = [c for c in rows if v.success(c)]
        if not ok:
            continue
        if ok[0]["model"] in v.catalog.releases:
            for call in ok:
                check(served_release(v, call) == call["model"], "%s: pinned session served by %s" % (
                    call["id"], served_release(v, call)))
            continue
        if ok[0]["model"] not in ALIASES:
            continue
        before, after = [], []
        for call in ok:
            lo, hi = v.admission(call)
            release = served_release(v, call)
            if hi < boundary:
                before.append(release)
            elif lo >= boundary + BOUNDARY_GRACE_MS:
                after.append(release)
                check(release == target, "%s: admitted at least %.0f ms after the boundary but served by %s" % (
                    call["id"], lo - boundary, release))
            elif lo < boundary or hi >= boundary + BOUNDARY_GRACE_MS:
                ambiguous += 1
        checked += bool(before or after)
        check(len(set(before)) <= 1, "session %s changed release before the boundary: %s" % (session, before))
        moved += bool(before and after and before[0] != target)
    require(checked >= 100, "fewer than 100 alias sessions")
    return {"sessions": checked, "moved_at_boundary": moved, "ambiguous_calls": ambiguous}


def affinity(v):
    h0, n0 = baseline_h0(v)
    start, end = CANARY_WINDOWS[v.plan]
    detail = {"baseline_hit_ratio": h0, "baseline_calls": n0}
    for release in (V1, V2):
        calls = [c for c in successes(v, v.main_calls()) if start <= c["finished_ms"] < end
                 and served_release(v, c) == release and not v.exempt(c)]
        require(len(calls) >= 200, "fewer than 200 successful %s calls in the canary window" % release)
        ratio, n = hit_ratio(v, calls)
        require(ratio is not None, "canary hit ratio undefined for " + release)
        key = "canary_v1" if release == V1 else "canary_v2"
        detail[key + "_hit_ratio"] = ratio
        detail[key + "_calls"] = n
    return detail


def rollback(v):
    require(v.plan == "canary-rollback", "rollback applies to the canary-rollback plan only")
    t = v.times["rollback"]
    inflight = [c for c in v.main_calls() if c["finished_ms"] > t and not v.exempt(c)
                and any(s["model_release"] == V2 and s["opened_ms"] < t for s in v.sequences(c))]
    for call in inflight:
        check(v.success(call) and served_release(v, call) == V2, "%s: in-flight new-release call did not complete on it" % call["id"])
    h0, _ = baseline_h0(v)
    # Hold sample size constant. The authenticated capture bounds all completion times.
    sample = sorted((c for c in successes(v, v.main_calls()) if served_release(v, c) == V1
                     and c["finished_ms"] >= t and not v.exempt(c)),
                    key=lambda c: (c["finished_ms"], c["id"]))[:150]
    require(len(sample) == 150, "fewer than 150 successful stable-release completions after rollback")
    ratio, n = hit_ratio(v, sample)
    require(ratio is not None, "rollback hit ratio undefined")
    return {"h0": h0, "rollback_hit_ratio": ratio, "calls": n,
            "rollback_150_calls_ms": sample[-1]["finished_ms"] - t, "inflight_v2": len(inflight)}


def drain_order(v):
    starts = defaultdict(list)
    for row in v.run["engine_starts"]:
        starts[row["replica"]].append(row["at_ms"])
    by_tag = {c["request_id"] for c in v.run["calls"]}
    seen = set()
    for event in v.run["device_epochs"]:
        if event["cause"] != "reset_rpc":
            continue
        # Epoch changes are timestamped at observation, possibly after a slow deployment.
        # One startup Reset per process is allowed, before that process serves clients.
        device, at = event["device"], event["at_ms"]
        start = max((s for s in starts[device] if s <= at), default=None)
        check(start is not None and (device, start) not in seen and not any(
            s["tag"] in by_tag and start <= s["opened_ms"] < at and s["epoch"] < event["epoch"]
            for s in v.by_device[device]), "device %s was Reset outside engine start-up" % device)
        seen.add((device, start))
    loads = 0
    for device, events in v.loads.items():
        for event in events:
            if event["event"] not in ("load_start", "unload"):
                continue
            loads += 1
            # A Reset ends the sequences of its epoch. The capture gives them no closing time.
            open_seqs = [s["tag"] for s in v.by_device[device] if s["tag"] in by_tag and s["epoch"] == event["epoch"]
                         and s["opened_ms"] < event["at_ms"] and (s["closed_ms"] is None or event["at_ms"] < s["closed_ms"])]
            check(not open_seqs, "%s on %s at %.0f ms with open client sequences %s" % (event["event"], device, event["at_ms"], open_seqs[:3]))
    for sample in v.run["placement"]:
        draining = [r.get("name") for r in (sample["body"] or {}).get("replicas") or [] if r.get("state") == "draining"]
        check(len(draining) <= 1, "%s drain at the same time" % draining)
    failed = [c for c in v.main_calls() if c["started_ms"] >= v.times["create"] and not v.exempt(c) and not v.success(c)]
    check(not failed, "%d calls failed during rollout transitions, e.g. %s" % (len(failed), first_failures(failed)))
    return {"load_events_checked": loads, "resets": len(v.run["device_epochs"])}


def restart(v):
    require(v.plan == "canary-rollback", "the engine kill belongs to the canary-rollback plan only")
    kill = v.times["kill"]
    replica = v.run["selected"]["killed_replica"]
    tags = {c["request_id"] for c in v.main_calls()}
    fault = next(f for f in v.run["faults"] if f["scope"] == "main" and f["kind"] == "SIGKILL")
    launches = [r["at_ms"] for r in v.run["engine_starts"] if r["replica"] == replica
                and r["pid"] != fault["pid"] and kill < r["at_ms"]]
    check(launches, "engine did not restart under a new PID after SIGKILL")
    started = min(launches)
    rejoined = [s["opened_ms"] for s in v.by_device[replica] if s["tag"] in tags and started <= s["opened_ms"]]
    check(rejoined, "%s did not rejoin main-trial client traffic after the engine kill" % replica)
    first = min(rejoined)
    samples = sorted((p for p in v.run["placement"] if p["status"] == 200 and p["at_ms"] >= first
                      and p["body"]), key=lambda p: p["at_ms"])
    require(samples, "no placement sample after rejoin")
    entry = next((r for r in samples[0]["body"].get("replicas", []) if r.get("name") == replica), None)
    check(entry is not None, "placement does not list %s" % replica)
    device = {r for r in v.resident(replica, samples[0]["at_ms"]) if r in v.catalog.releases}
    check(set(entry.get("resident") or []) == device,
          "placement reports %s resident on %s, the device holds %s" % (entry.get("resident"), replica, sorted(device)))
    failed = [c for c in v.main_calls() if kill < c["started_ms"] and not v.exempt(c) and not v.success(c)]
    check(not failed, "%d calls failed after the engine kill, e.g. %s" % (len(failed), first_failures(failed)))
    return {"engine_rejoin_ms": latency(first - kill), "observed_rejoin_ms": first - kill, "resident": sorted(device),
            "exempt_calls": sum(v.exempt(c) for c in v.main_calls())}


def slow_device(v):
    require(v.plan == "full-rollout-slow", "the slowdown belongs to the full-rollout-slow plan only")
    slow = v.run["selected"]["slow_replica"]
    tags = {c["request_id"] for c in v.run["calls"]}
    opened = sorted((s["opened_ms"], s["device"]) for seqs in v.by_device.values() for s in seqs if s["tag"] in tags)
    worst = 0.0
    for start in range(210000, 350001, 1000):
        window = [d for at, d in opened if start <= at < start + 10000]
        require(len(window) >= 40, "fewer than 40 new sequences in the 10 s window at %d ms" % start)
        on_slow = sum(d == slow for d in window)
        worst = max(worst, on_slow / len(window))
    return {"slow_replica": slow, "slow_replica_max_share": worst}


def recovery_call(call):
    """Calls of the recovery subtrial are judged by the checks of recovery.py."""
    return call["phase"].startswith("rec-")


def memory_budget(v):
    failed = []
    for call in v.run["calls"]:
        if call["transport"] != SDK_CALL or recovery_call(call) or v.exempt(call) or v.success(call):
            continue
        leg = v.final(call)
        parsed = v.parsed(leg) if leg else {"status": 0, "error": None}
        code = v.sdk_result(call).get("code")
        if parsed["status"] == 503 or parsed["error"] in ("kv_exhausted", "overloaded") or code == "overloaded":
            failed.append(call)
    check(not failed, "%d calls failed for capacity reasons, e.g. %s" % (len(failed), first_failures(failed)))
    require(len(successes(v, v.main_calls())) >= 100, "fewer than 100 successful main-trial calls")
    dual = {}
    for device in v.devices:
        times = [e["at_ms"] for e in v.loads.get(device, [])]
        dual[device] = any(len({r for r in v.resident(device, t) if r in v.catalog.releases}) >= 2 for t in times)
    return {"capacity_failures": 0, "dual_residency": dual}


def retirement(v, retired, transition, cutoff, next_rollout):
    """Measure actual device unloads. A terminal state cannot precede retirement."""
    require(transition <= cutoff <= next_rollout, "retirement observation order")
    unloads = []
    for device in v.devices:
        left = sorted(set(retired) & v.resident(device, cutoff))
        check(not left, "%s still holds %s at retirement" % (device, left))
        for event in v.loads.get(device, []):
            if event["release"] not in retired or not transition <= event["at_ms"] < next_rollout:
                continue
            if event["event"] == "unload" and event["at_ms"] <= cutoff:
                unloads.append(event["at_ms"] - transition)
            check(event["event"] != "load_start" and not (event["event"] == "load_end" and event["at_ms"] > cutoff),
                  "%s reloaded retired model or adapter %s" % (device, event["release"]))
    return max(unloads, default=None)


def unload(v):
    if v.plan == "canary-rollback":
        t, retired = v.times["rollback"], (V2, v.catalog.adapter_for(V2))
    else:
        t, retired = v.times["finalize"], (V1, v.catalog.adapter_for(V1))
    # A subsequent, independent rollout may legitimately load the same release.
    end = min((r["sent_ms"] for r in control(v, "rpl-create-a") + control(v, "next-create")), default=v.run["capture_end_ms"])
    require(any(retired[0] in v.resident(device, t) for device in v.devices), "the retired release was on no device")
    terminal = TERMINAL[v.plan][1]
    cutoff = min((r["ended_ms"] for r in control(v, "status") if t <= r["sent_ms"] and r["ended_ms"] <= end
                  and r["status"] == 200 and isinstance(r["response_body"], dict)
                  and r["response_body"].get("state") == terminal), default=end)
    observed = retirement(v, retired, t, cutoff, end)
    return {"retired": list(retired), "unload_ms": latency(observed), "observed_unload_ms": observed}


# ---------------------------------------------------------------------------------------- BIL
def unit_bounds(v, calls):
    """Expected charge of one billing unit from device observations: (low, high) per column."""
    first_admission = min(c["started_ms"] for c in calls)
    winners = [c for c in calls if v.success(c)]
    if winners:
        call = min(winners, key=lambda c: c["started_ms"])
        release, adapter, _ = v.served(call) or (None, None, None)
        check(release in v.catalog.releases, "%s: complete response without a canonical release" % call["id"])
        prompt = len(v.prompt(call, release))
        completion = completion_count(v, call, v.parsed(v.final(call)), prompt, v.oracle(call, release, adapter))
        return {"requests": (1, 1), "prompt_tokens": (prompt, prompt), "completion_tokens": (completion, completion),
                "release": release, "adapter": adapter, "admitted_ms": first_admission}
    low = high = 0
    release = adapter = None
    for call in calls:
        seqs = v.sequences(call)
        produced = sum(len(s["tokens"]) for s in seqs)
        delivered = 0
        leg = v.final(call)
        if leg is not None and leg["status"] == 200:
            delivered = len(v.parsed(leg)["events"])
        if seqs:
            release, adapter = seqs[0]["model_release"], seqs[0]["lora_release"]
        # A complete content event, including an empty UTF-8 hold-back event, proves delivery
        # even when an engine died. Extra sampled tokens may still have been in transit.
        check(delivered <= produced, "%s: more delivered events than device samples" % call["id"])
        low = max(low, delivered)
        high = max(high, produced)
    prompt = len(v.prompt(calls[0], release)) if release in v.catalog.releases else 0
    return {"requests": (int(low > 0), int(high > 0)), "prompt_tokens": (prompt if low else 0, prompt if high else 0),
            "completion_tokens": (low, high), "release": release, "adapter": adapter, "admitted_ms": first_admission}


def cancelled(v, call):
    """A planned cutoff is a sample only with the expected prefix, client EOF and SDK result."""
    k = call["abort_after_events"]
    leg = v.final(call)
    if leg is None or leg["status"] != 200 or not leg["client_closed"]:
        return False
    parsed = v.parsed(leg)
    sdk = v.sdk_result(call)
    return (leg["first_event_ms"] is not None and parsed["stream"] and not parsed["complete"]
            and parsed["finish"] is None and parsed["error"] is None and len(parsed["events"]) == k
            and not parsed["replay"] and sdk.get("result") == "error" and sdk.get("code") == "cancelled")


def billing(v):
    units, elsewhere = defaultdict(list), set()
    for call in v.run["calls"]:
        if observation(call["phase"]) == "edge-recovery":
            elsewhere.add((call["tenant"], call["key"]))  # S13-BIL-003 judges the units of the calls around the router kills.
        elif call["transport"] == SDK_CALL:
            units[(call["tenant"], call["key"])].append(call)
    bounds = {key: unit_bounds(v, calls) for key, calls in units.items()}
    replay_groups = sum(1 for calls in units.values()
                        if sum(c["phase"] == "billing-retry" for c in calls) >= 2)
    interrupted = sum(1 for c in v.run["calls"] if c["phase"] == "billing-retry"
                      and c["abort_after_events"] and cancelled(v, c))
    require(replay_groups >= 50 and interrupted >= 20, "billing-retry subtrial incomplete")
    snapshots = [s for s in v.run["ledger_snapshots"] if s["label"] == "final"]
    require(len(snapshots) == 1, "final ledger export missing")
    check(snapshots[0]["exit_code"] == 0, "ledger export ended with status %d" % snapshots[0]["exit_code"])
    probes = {p["request_id"] for p in v.run["probes"]}
    require(snapshots[0]["at_ms"] >= max(c["finished_ms"] for c in v.run["calls"]) + 5000, "ledger exported before settling")
    epoch = v.run["epoch_ms"]
    rows = defaultdict(list)
    for row in snapshots[0]["rows"]:
        check(isinstance(row.get("admitted_ms"), int), "ledger row without integer admitted_ms")
        if row["admitted_ms"] < epoch or row.get("unit_key") in probes or (row.get("tenant"), row.get("unit_key")) in elsewhere:
            continue  # selftest traffic before the trial, and units judged by other checks
        rows[(row.get("tenant"), row.get("unit_key"))].append(row)
    unknown = sorted(set(rows) - set(bounds))
    check(not unknown, "ledger charges units the evaluator never observed: %s" % unknown[:3])
    charged = 0
    for key, bound in bounds.items():
        found = rows.get(key, [])
        check(len(found) <= 1, "unit %s charged %d times" % (key, len(found)))
        if bound["requests"][0] == 1:
            check(found, "unit %s was not charged" % (key,))
        if bound["requests"][1] == 0:
            check(not found, "unit %s charged without device work" % (key,))
        if not found:
            continue
        row = found[0]
        charged += 1
        for column in ("requests", "prompt_tokens", "completion_tokens"):
            low, high = bound[column]
            check(type(row.get(column)) is int and low <= row[column] <= high,
                  "unit %s %s=%r outside [%d,%d]" % (key, column, row.get(column), low, high))
        check(row.get("release") == bound["release"], "unit %s attributed to %r, served by %r" % (key, row.get("release"), bound["release"]))
        check(row.get("adapter") == bound["adapter"], "unit %s adapter %r, expected %r" % (key, row.get("adapter"), bound["adapter"]))
        check(row.get("template") == v.catalog.template_of(bound["release"]), "unit %s template %r" % (key, row.get("template")))
        check(type(row.get("unit_id")) is int and 0 < row["unit_id"] < 2 ** 63, "unit %s has no int64 unit_id" % (key,))
    ids = [r[0]["unit_id"] for r in rows.values()]
    check(len(ids) == len(set(ids)), "duplicate unit_id in the ledger")
    queries = v.run["usage_queries"]
    kill = v.billing_kill_ms
    for tenant in ("acme", "globex"):
        require(any(q["tenant"] == tenant and q["sent_ms"] < kill for q in queries), "usage query before the billing kill missing")
        require(any(q["tenant"] == tenant and q["sent_ms"] >= kill + 15000 for q in queries), "usage query after the billing kill missing")
    for query in queries:
        check(query["status"] == 200 and isinstance(query["body"], dict), "usage query %s failed: %d" % (query["label"], query["status"]))
        expected = defaultdict(lambda: {"requests": [0, 0], "prompt_tokens": [0, 0], "completion_tokens": [0, 0]})
        for (tenant, _key), bound in bounds.items():
            calls = units[(tenant, _key)]
            if tenant != query["tenant"] or bound["release"] is None:
                continue
            admitted_s = (epoch + bound["admitted_ms"]) / 1000
            if not (query["from"] <= admitted_s < query["to"]) or bound["admitted_ms"] >= query["sent_ms"]:
                continue
            settled = max(c["finished_ms"] for c in calls) <= query["sent_ms"] - 5000
            for column in ("requests", "prompt_tokens", "completion_tokens"):
                low, high = bound[column]
                expected[bound["release"]][column][0] += low if settled else 0
                expected[bound["release"]][column][1] += high
        data = query["body"].get("data")
        check(isinstance(data, list), "usage body without data")
        seen = {}
        for row in data:
            check(row.get("release") in v.catalog.releases, "usage row release %r is not canonical" % row.get("release"))
            check(row["release"] not in seen, "duplicate usage row for %s" % row["release"])
            seen[row["release"]] = row
        check(set(seen) <= set(expected), "usage reports releases without charged units")
        for release, columns in expected.items():
            row = seen.get(release, {"requests": 0, "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})
            for column, (low, high) in columns.items():
                check(type(row.get(column)) is int and low <= row[column] <= high,
                      "usage %s %s/%s=%r outside [%d,%d]" % (query["label"], release, column, row.get(column), low, high))
            check(row.get("total_tokens") == row["prompt_tokens"] + row["completion_tokens"], "usage total mismatch")
    return {"units": len(bounds), "charged_rows": charged, "replay_groups": replay_groups, "interrupted": interrupted}


# ---------------------------------------------------------------------------------------- MET / NAM
def _router_scrape(v, label):
    rows = [m for m in v.run["metrics"] if m["label"] == label and m["service"] == "router" and m["quiescent"] and m["status"] == 200]
    require(len(rows) == 1, "exactly one quiescent %s router scrape required" % label)
    return rows[0]


def _counter_totals(samples, name):
    totals = defaultdict(float)
    for metric, labels, value in samples:
        if metric == name:
            totals[labels.get("release")] += value if name != "halyard_requests_total" or labels.get("outcome") == "success" else 0
    return totals


def metrics(v):
    pre, post = _router_scrape(v, "pre-main"), _router_scrape(v, "post-main")
    check(pre["at_ms"] < 0 or pre["at_ms"] <= min(c["started_ms"] for c in v.main_calls()), "pre-main scrape after traffic")
    return reconcile_metrics(v, v.main_calls(), pre, post)


def reconcile_metrics(v, calls, pre, post):
    before, after = parse_prometheus(pre["text"]), parse_prometheus(post["text"])
    allowed = set(v.catalog.releases) | {"-"}
    for metric, labels, _value in after:
        if metric == "halyard_requests_total":
            check(set(labels) == {"model", "release", "outcome"}, "halyard_requests_total labels %s" % sorted(labels))
            check(labels["release"] in allowed and labels["outcome"] in ("success", "client_error", "server_error", "cancelled"),
                  "halyard_requests_total series with release=%r outcome=%r" % (labels["release"], labels["outcome"]))
        if metric in ("halyard_prompt_tokens_total", "halyard_completion_tokens_total"):
            check(labels.get("release") in v.catalog.releases, "%s series without a canonical release" % metric)
    expected = defaultdict(lambda: [0, 0, 0])
    for call in calls:
        for leg in v.legs.get(call["id"], []):
            if not (pre["at_ms"] < leg["sent_ms"] < post["at_ms"]) or leg["status"] != 200 or not v.parsed(leg)["complete"]:
                continue
            headers = v.parsed(leg)["headers"]
            release = headers.get("x-halyard-release")
            check(release in v.catalog.releases, "%s: successful leg without canonical release" % call["id"])
            adapter = headers.get("x-halyard-adapter")
            oracle = v.oracle(call, release, None if adapter in (None, "-") else adapter)
            expected[release][0] += 1
            prompt = len(v.prompt(call, release))
            expected[release][1] += prompt
            expected[release][2] += completion_count(v, call, v.parsed(leg), prompt, oracle)
    detail = {}
    for index, name in enumerate(("halyard_requests_total", "halyard_prompt_tokens_total", "halyard_completion_tokens_total")):
        low, high = _counter_totals(before, name), _counter_totals(after, name)
        for release in set(expected) | {r for r in set(low) | set(high) if r in v.catalog.releases}:
            delta = high.get(release, 0) - low.get(release, 0)
            check(delta == expected[release][index], "%s{release=%s} increased by %g, observed %d" % (name, release, delta, expected[release][index]))
            detail.setdefault(release, {})[name] = delta
    return detail


def naming(v):
    releases, adapters, templates_ = set(v.catalog.releases), set(v.catalog.adapters), set(v.catalog.templates)
    for leg in v.run["wire"]:
        if leg["status"] != 200:
            continue
        headers = v.parsed(leg)["headers"]
        check(headers.get("x-halyard-release") in releases, "%s: X-Halyard-Release %r" % (leg["id"], headers.get("x-halyard-release")))
        check(headers.get("x-halyard-adapter") in adapters | {"-"}, "%s: X-Halyard-Adapter %r" % (leg["id"], headers.get("x-halyard-adapter")))
        check(headers.get("x-halyard-template") in templates_, "%s: X-Halyard-Template %r" % (leg["id"], headers.get("x-halyard-template")))
    for scrape in v.run["metrics"]:
        if scrape["status"] != 200:
            continue
        for metric, labels, _value in parse_prometheus(scrape["text"]):
            if "release" in labels and metric.startswith("halyard_"):
                check(labels["release"] in releases | {"-"}, "%s: %s release label %r" % (scrape["endpoint"], metric, labels["release"]))
    for query in v.run["usage_queries"]:
        for row in (query["body"] or {}).get("data") or []:
            check(row.get("release") in releases, "usage row release %r" % row.get("release"))
    for snapshot in v.run["ledger_snapshots"]:
        for row in snapshot["rows"]:
            if row.get("admitted_ms", 0) < v.run["epoch_ms"]:
                continue
            check(row.get("release") in releases and row.get("adapter") in adapters | {None} and row.get("template") in templates_,
                  "ledger row naming %r/%r/%r" % (row.get("release"), row.get("adapter"), row.get("template")))
    for row in v.run["control"]:
        body = row["response_body"] if isinstance(row["response_body"], dict) else {}
        if 200 <= row["status"] < 300:
            for field in ("from_release", "to_release"):
                if field in body:
                    check(body[field] in releases, "%s: %s=%r" % (row["label"], field, body[field]))
    for sample in v.run["placement"]:
        for replica in (sample["body"] or {}).get("replicas", []):
            for field, allowed in (("resident", releases), ("serving", releases), ("adapters", adapters)):
                check(set(replica.get(field) or []) <= allowed, "placement %s=%r" % (field, replica.get(field)))
    legs = sum(leg["status"] == 200 for leg in v.run["wire"])
    require(legs >= 100, "fewer than 100 successful ingress legs")
    require(any(p["status"] == 200 for p in v.run["placement"]) and v.run["ledger_snapshots"], "placement or ledger names not observed")
    probes = control(v, "probe-invalid-release")
    require(len(probes) >= 3, "non-canonical release probes missing")
    for row in probes:
        check(row["status"] == 400 and error_code(row) == "invalid_release", "non-canonical release accepted: %s" % row["request_body"])
    return {"legs": legs, "probes": len(probes)}


# ---------------------------------------------------------------------------------------- CTL
TERMINAL = {"canary-rollback": ("rolling_back", "rolled_back"), "full-rollout-slow": ("finalizing", "finalized")}


def placement_shape(v):
    """Every placement answer has the documented fields, and the last one before the recovery subtrial
    ends its rollout names the stable release."""
    samples = [p for p in v.run["placement"] if p["status"] == 200]
    require(samples, "no placement answer")
    for sample in samples:
        body = sample["body"] or {}
        rows = body.get("replicas")
        check(type(body.get("generated_at_ms")) is int and body.get("stable") in v.catalog.releases and "rollout" in body
              and isinstance(rows, list) and all(isinstance(r, dict) for r in rows), "placement answered %r" % (body,))
        check(sorted(str(r.get("name")) for r in rows) == sorted(v.devices), "placement lists %s" % [r.get("name") for r in rows])
        for row in rows:
            check(row.get("state") in ("starting", "serving", "draining", "down")
                  and all(isinstance(row.get(field), list) for field in ("resident", "adapters", "serving")),
                  "placement entry %r" % (row,))
    stable = V1 if v.plan == "canary-rollback" else V2
    ending = min((row["sent_ms"] for row in control(v, ENDING[v.plan])), default=float("inf"))
    last = [sample for sample in samples if sample["at_ms"] < ending][-1:]
    require(last, "no placement answer before the recovery subtrial")
    check(last[0]["body"]["stable"] == stable, "placement ends with stable=%r" % last[0]["body"]["stable"])


def transition_times(v, commands, polls):
    """Match the effective times in replies, transition histories and concurrent status polls."""
    epoch = v.run["epoch_ms"]
    expected = []
    ident = commands[0]["response_body"]["id"]
    terminal = TERMINAL[v.plan][1]

    def history_matches(body, count):
        entries = body.get("transitions")
        if not isinstance(entries, list) or len(entries) < count:
            return False
        for transition, (state, weight, at) in zip(entries, expected[:count]):
            if (not isinstance(transition, dict) or transition.get("state") != state
                    or type(transition.get("at_ms")) is not int or transition["at_ms"] != at
                    or (state == "active" and transition.get("weight") != weight)):
                return False
        return True

    for row in commands:
        body = row["response_body"]
        at = accepted_time(row, epoch)
        check(at is not None, "%s: accepted_at_ms missing or outside the exchange" % row["label"])
        expected.append((body["state"], body.get("weight"), at + epoch))
        if "transitions" in body:
            check(history_matches(body, len(expected)), "%s: inconsistent transition history" % row["label"])

    for poll in polls:
        if poll["status"] != 200:
            continue
        body = poll["response_body"]
        check(isinstance(body, dict) and body.get("id") == ident, "status for a different rollout")
        # If the GET overlapped a POST, either view of that command is possible.
        earliest = max(1, sum(row["ended_ms"] < poll["sent_ms"] for row in commands))
        latest = sum(row["sent_ms"] <= poll["ended_ms"] for row in commands)

        def consistent(n):
            state, weight, at = expected[n - 1]
            seen = body.get("state")
            if seen != state and not (n == len(commands) and seen == terminal):
                return False
            if not history_matches(body, n) or type(body.get("accepted_at_ms")) is not int:
                return False
            if seen == "active" and body.get("weight") != weight:
                return False
            if body["accepted_at_ms"] == at:
                return True
            # A terminal status may timestamp the terminal transition itself. Its history must still
            # preserve the command's acceptance time that governed admission.
            final = body["transitions"][-1]
            return (seen == terminal and isinstance(final, dict) and final.get("state") == terminal
                    and body["accepted_at_ms"] == final.get("at_ms")
                    and at <= body["accepted_at_ms"] <= poll["ended_ms"] + epoch + 5)

        check(any(consistent(n) for n in range(earliest, latest + 1)),
              "status accepted_at_ms or transition history differs from the commands")


def control_api(v):
    def one(label):
        rows = control(v, label)
        require(rows, "control exchange %s missing" % label)
        return rows

    for row in one("probe-invalid-weight"):
        check(row["status"] == 400 and error_code(row) == "invalid_weight", "invalid weight accepted: %s" % row["request_body"])
    for row in one("unauthorized"):
        check(row["status"] == 401, "%s without the admin token answered %d" % (row["path"], row["status"]))
    for row in one("probe-stable-release"):
        check(row["status"] == 400 and error_code(row) == "invalid_release", "rollout to the stable release answered %d" % row["status"])
    for row in one("probe-list-after-invalid"):
        data = (row["response_body"] or {}).get("data") if isinstance(row["response_body"], dict) else None
        check(row["status"] == 200 and isinstance(data, list), "rollout list unavailable")
        check(not [r for r in data if r.get("state") in ("active", "rolling_back", "finalizing")], "rejected probe created a rollout")
    create = one("create")[0]
    body = create["response_body"] if isinstance(create["response_body"], dict) else {}
    first, second = WEIGHTS[v.plan]
    check(create["status"] == 201, "create answered %d" % create["status"])
    for field, value in (("family", "sim-7b"), ("from_release", V1), ("to_release", V2), ("weight", first), ("state", "active")):
        check(body.get(field) == value, "create %s=%r, expected %r" % (field, body.get(field), value))
    check(isinstance(body.get("id"), str), "create without id")
    replay = one("create-replay")[0]
    check(replay["status"] == create["status"] and replay["response_body"] == create["response_body"], "idempotent create replay differs")
    conflict = one("create-conflict")[0]
    check(conflict["status"] == 409 and error_code(conflict) == "rollout_conflict", "conflicting create answered %d" % conflict["status"])
    bad = one("weight-invalid")[0]
    check(bad["status"] == 400 and error_code(bad) == "invalid_weight", "invalid weight change answered %d" % bad["status"])
    weight = one("weight")[0]
    wbody = weight["response_body"] if isinstance(weight["response_body"], dict) else {}
    check(weight["status"] == 200 and wbody.get("weight") == second and wbody.get("state") == "active", "weight change rejected")
    label = "rollback" if v.plan == "canary-rollback" else "finalize"
    transition = one(label)[0]
    tbody = transition["response_body"] if isinstance(transition["response_body"], dict) else {}
    pending, terminal = TERMINAL[v.plan]
    check(transition["status"] == 202 and tbody.get("state") == pending, "%s answered %d %r" % (label, transition["status"], tbody.get("state")))
    unknown = one("get-unknown")[0]
    check(unknown["status"] == 404, "unknown rollout answered %d" % unknown["status"])
    polls = one("status")
    transition_times(v, [create, weight, transition], polls)
    states = [(r["sent_ms"], r["response_body"].get("state")) for r in polls if r["status"] == 200]
    order = ["active", pending, terminal]
    previous = 0
    for _at, state in sorted(states):
        check(state in order, "rollout state %r is not allowed" % state)
        check(order.index(state) >= previous, "rollout state went backwards to %s" % state)
        previous = order.index(state)
    late = control(v, "post-terminal-weight") + one("post-terminal-rollback") + one("post-terminal-finalize")
    if v.plan == "full-rollout-slow":
        check(one("next-create")[0]["status"] == 201, "a rollout after a finalized one was rejected")
        late += one("early-finalize")
    for row in late:
        check(row["status"] == 409 and error_code(row) == "invalid_state", "%s answered %d" % (row["label"], row["status"]))
    placement_shape(v)
    return {"rollout": body.get("id"), "states": [s for _, s in sorted(states)][-1:]}


# ---------------------------------------------------------------------------------------- SHOULD
def residency_gauges(v):
    compared = disagreements = 0
    for scrape in v.run["metrics"]:
        if scrape["service"] != "engine" or scrape["status"] != 200 or scrape["replica"] not in v.devices:
            continue
        gauges = {labels.get("release"): value for metric, labels, value in parse_prometheus(scrape["text"])
                  if metric == "halyard_engine_resident_release"}
        require(gauges, "%s exposes no halyard_engine_resident_release" % scrape["replica"])
        for release in v.catalog.releases:
            check(gauges.get(release) in (0.0, 1.0),
                  "%s resident gauge for %s absent or not binary" % (scrape["replica"], release))
            resident = release in v.resident(scrape["replica"], scrape["at_ms"])
            disagreements += (gauges[release] == 1.0) != resident
        compared += 1
    require(compared >= 10, "fewer than 10 engine scrapes")
    return {"engine_scrapes": compared, "release_disagreements": disagreements}


def transition_hit_ratio(v):
    h0, _ = baseline_h0(v)
    ok = successes(v, v.main_calls())
    worst = None
    for start in range(120000, v.run["duration_ms"], 30000):
        window = [c for c in ok if start <= c["finished_ms"] < start + 30000 and not v.exempt(c)]
        if len(window) < 60:
            continue
        ratio, _ = hit_ratio(v, window)
        if ratio is None:
            continue
        worst = ratio if worst is None else min(worst, ratio)
    require(worst is not None, "no window with 60 calls")
    return {"h0": h0, "worst": worst}


def terminal_state(v):
    label = "rollback" if v.plan == "canary-rollback" else "finalize"
    t = v.times[label]
    terminal = TERMINAL[v.plan][1]
    status = [row for row in control(v, "status") if row["sent_ms"] >= t and row["status"] == 200
              and isinstance(row["response_body"], dict) and isinstance(row["response_body"].get("state"), str)]
    require(status, "post-transition status polling was not captured")
    reached = [row["sent_ms"] for row in status if row["response_body"]["state"] == terminal]
    require(reached, "%s not observed during status polling" % terminal)
    return {"terminal_after_ms": min(reached) - t}
