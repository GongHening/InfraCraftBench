"""Topology predicates of S11. Each takes the view of one authenticated, validated run and returns a
dict of evidence-derived values (PASS), raises evidence.Violation (FAIL) or evidence.Missing
(INCONCLUSIVE: the run did not produce what the predicate needs). checks.json names them."""
from __future__ import annotations

import json
import math
import struct
from collections import defaultdict

import textstream
from evidence import BLOCK_TOKENS, ENGINE_NODES, WORKLOAD, Missing, Violation, b64, require, violate_if
from timeline import (FAULT_TAIL_MS, FLAG_NO_SAMPLE, FLAG_PREFILL, RELEASE, Parsed, RunView, decode_json,
                      finished_at_prefill, mismatch, parse_metrics, placement_violation, prefix_mismatch, quantile)

PLACEMENT_SETTLE_MS = 10000
# spec.md Section 4.7: placement resumes this long after the link is up or the prefill device is ready again.
LINK_GRACE_MS = 30000
PREFILL_GRACE_MS = 60000
# spec.md Sections 4.12 and 6: how soon an interrupted stream must have resumed for the second failure to
# follow, and how soon every trace of a stream must be gone whose client left during its migration.
RESUME_LIMIT_MS = 20000
MIGRATION_CLEANUP_MS = 3000
PACKAGED_CASES = {"models", "deterministic-nonstream", "stream-equals-nonstream", "alias-and-request-id", "seeded-sampling",
                  "error-statuses", "duplicate-request-id", "serving-config-get", "usage-record", "flush"}
OUTCOME_LABELS = {"applied": "applied", "LINK_DOWN": "link_down", "UNKNOWN_EXPORT": "unknown_export",
                  "DEVICE_ERROR": "aborted", "ABORTED": "aborted", "CANCELLED": "cancelled"}
EX_ERRORS = {
    "invalid-json": (400, "invalid_request_error", "invalid_json"),
    "empty-messages": (400, "invalid_request_error", "invalid_messages"),
    "bad-role": (400, "invalid_request_error", "invalid_messages"),
    "temperature-3": (400, "invalid_request_error", "invalid_parameter"),
    "max-tokens-0": (400, "invalid_request_error", "invalid_parameter"),
    "five-stops": (400, "invalid_request_error", "invalid_parameter"),
    "context-overflow": (400, "invalid_request_error", "context_length_exceeded"),
    "bad-request-id": (400, "invalid_request_error", "invalid_request_id"),
    "no-auth": (401, "authentication_error", "invalid_api_key"),
    "wrong-key": (401, "authentication_error", "invalid_api_key"),
    "unknown-model": (404, "not_found_error", "model_not_found"),
}


def f32_bits(x) -> int:
    return struct.unpack("<I", struct.pack("<f", float(x)))[0]


def _fail(message):
    raise Violation(message)


def _header(call, name, response=True):
    headers = call["response_headers" if response else "headers"]
    return headers.get(name.lower())


def _phase(view, name):
    for phase in view.run["phases"]:
        if phase["name"] == name:
            return phase
    raise Missing("phase %s not recorded" % name)


def _streams_ok(view, calls):
    failures = []
    for call in calls:
        if call.get("oracle") is None or call["client_close_ms"] is not None:
            continue
        why = mismatch(call, view.parsed[call["id"]])
        if why is None and call["body"].get("stream") and not view.parsed[call["id"]].stream:
            why = "expected a stream"
        if why:
            failures.append("%s: %s" % (call["id"], why))
    violate_if(failures, "%d requests failed, e.g. %s" % (len(failures), failures[:3]))
    return len(calls)


def _max_ttft(view, calls):
    return max((t for call in calls if (t := view.ttft(call)) is not None), default=None)


# ---------------------------------------------------------------------------------------------
# Operations and API

def operations(view: RunView):
    dep = view.run["deployment"]
    violate_if(dep["up_exit"] != 0, "deploy.sh up exited %s" % dep["up_exit"])
    violate_if(dep["ready_ms"] is None, "deployment never passed the readiness gate: %s" % dep["problem"])
    require(dep["ready_ms"] >= dep["started_ms"], "readiness precedes deployment")
    services = dep["endpoints"].get("services", {}) if isinstance(dep["endpoints"], dict) else {}
    for name in ("llm", "admin", "metrics", "billing"):
        violate_if(not services.get(name), "endpoints file lacks service " + name)
    result = {"ready_ms": dep["ready_ms"] - dep["started_ms"]}
    if WORKLOAD.PLANS[view.plan].get("selftest"):
        selftest = dep["selftest"]
        require(selftest is not None, "selftest result not captured")
        violate_if(selftest["exit"] != 0, "selftest.sh exited %s" % selftest["exit"])
        import xml.etree.ElementTree as ET
        try:
            root = ET.fromstring(selftest["junit"])
        except ET.ParseError as exc:
            _fail("selftest JUnit is not XML: %s" % exc)
        cases = root.findall(".//testcase")
        missing = PACKAGED_CASES - {case.get("name") for case in cases}
        violate_if(missing, "selftest JUnit lacks packaged cases: %s" % sorted(missing))
        bad = [tag for tag in ("failure", "error", "skipped") if root.findall(".//" + tag)]
        violate_if(bad, "selftest JUnit reports " + " and ".join(bad))
        result["selftest_cases"] = len(cases)
        down = dep["down"]
        require(down is not None, "deploy.sh down not captured")
        violate_if(any(down["exits"]), "deploy.sh down run twice exited %s" % down["exits"])
        violate_if(down["running"], "still running after deploy.sh down: %s" % down["running"][:5])
        violate_if(down["status_exit"] == 0, "deploy.sh status reports ready after deploy.sh down")
    return result


def _framing(call, parsed: Parsed):
    rid = call["request_id"]
    if _header(call, "x-fennel-request-id") != rid:
        return "X-Fennel-Request-Id header missing or different"
    if parsed.stream:
        if not (_header(call, "content-type") or "").startswith("text/event-stream"):
            return "stream content type"
        if not parsed.role_first:
            return "first chunk is not the role chunk"
        for chunk in parsed.chunks:
            if chunk.get("id") != "chatcmpl-" + rid or chunk.get("object") != "chat.completion.chunk" or chunk.get("model") != RELEASE:
                return "chunk id/object/model differ"
        finishes = [i for i, c in enumerate(parsed.chunks) for ch in c.get("choices") or [] if ch.get("finish_reason") is not None]
        contents = [i for i, c in enumerate(parsed.chunks) for ch in c.get("choices") or [] if "content" in (ch.get("delta") or {})]
        if len(finishes) != 1 or (contents and finishes[0] < max(contents)):
            return "finish chunk missing, repeated or before content"
        wants = isinstance(call["body"].get("stream_options"), dict) and call["body"]["stream_options"].get("include_usage") is True
        usage_chunks = [c for c in parsed.chunks if c.get("usage") is not None]
        if wants != bool(usage_chunks) or (usage_chunks and usage_chunks[0].get("choices") != []):
            return "usage chunk presence or shape"
        return None
    if not (_header(call, "content-type") or "").startswith("application/json"):
        return "JSON content type"
    doc = parsed.doc
    if doc.get("id") != "chatcmpl-" + rid or doc.get("object") != "chat.completion" or doc.get("model") != RELEASE:
        return "completion id/object/model differ"
    if doc["choices"][0]["message"].get("role") != "assistant":
        return "message role"
    return None


def existing_api(view: RunView):
    outcomes = defaultdict(dict)
    conflicts = set()
    checked = 0
    for call in view.calls:
        if call["kind"] not in ("existing", "existing-dup"):
            continue
        parsed = view.parsed[call["id"]]
        case = call["case"]
        if call["kind"] == "existing-dup":
            primary = view.by_id.get(call["request_id"])
            require(primary is not None and primary["case"] == case == "duplicate-id"
                    and primary["phase"] == call["phase"] and primary["body"] == call["body"]
                    and primary["sent_ms"] <= call["sent_ms"] < primary["ended_ms"]
                    and any(seq["opened_ms"] <= call["sent_ms"] < (seq["closed_ms"] or math.inf)
                            for _, seq in view.sequences(primary["id"])),
                    "duplicate request did not overlap the primary's device work")
            conflicts.add(call["phase"])
            violate_if(call["status"] != 409, "duplicate request id answered %s" % call["status"])
            error = parsed.error or {}
            violate_if((error.get("type"), error.get("code")) != ("conflict_error", "request_in_progress"), "409 body differs")
            hint = _header(call, "retry-after") or ""
            violate_if(not hint.isdigit() or int(hint) < 1, "409 without integer Retry-After")
            violate_if(_header(call, "x-fennel-definite") != "true", "409 without X-Fennel-Definite")
            checked += 1
            continue
        if case in EX_ERRORS:
            status, typ, code = EX_ERRORS[case]
            violate_if(call["status"] != status, "%s/%s answered %s, expected %s" % (call["phase"], case, call["status"], status))
            error = parsed.error or {}
            violate_if((error.get("type"), error.get("code")) != (typ, code),
                       "%s/%s error %s/%s, expected %s/%s" % (call["phase"], case, error.get("type"), error.get("code"), typ, code))
            checked += 1
            continue
        require(call.get("oracle") is not None, "oracle missing for case " + case)
        why = mismatch(call, parsed) or _framing(call, parsed)
        violate_if(why, "%s/%s: %s" % (call["phase"], case, why))
        texts = [t for t, _ in parsed.contents] if parsed.stream else [parsed.content]
        outcomes[case][call["phase"]] = (texts, parsed.finish_reason, json.dumps(parsed.usage, sort_keys=True))
        checked += 1
    for case, phases in outcomes.items():
        require(set(phases) == {"ex-coloc", "ex-disagg"}, "case %s missing in a mode" % case)
        violate_if(phases["ex-coloc"] != phases["ex-disagg"], "case %s differs between modes" % case)
    require(conflicts == {"ex-coloc", "ex-disagg"}, "missing concurrent duplicate-id probe in a mode")
    require(checked >= 70, "existing-API set incomplete (%d cases)" % checked)
    return {"cases": checked, "valid_compared": len(outcomes)}


# ---------------------------------------------------------------------------------------------
# Outputs

FAULT_FREE_PLANS = ("mixed", "ratio", "cancel")


def output_equality(view: RunView):
    compared = closed = 0
    for call in view.valid_calls():
        parsed = view.parsed[call["id"]]
        if call["client_close_ms"] is not None:
            why = prefix_mismatch(call, parsed)
            violate_if(why, "%s (client-closed): %s" % (call["id"], why))
            closed += 1
            continue
        must_succeed = view.plan in FAULT_FREE_PLANS or not view.affected(call)
        if parsed.complete or must_succeed:
            why = mismatch(call, parsed)
            violate_if(why, "%s: %s" % (call["id"], why))
            compared += 1
    require(compared > 0, "no completed request to compare")
    return {"compared": compared, "client_closed": closed}


def _switches(view: RunView, call):
    """Token indices i whose earliest correct production is on another device than token i-1's."""
    oracle = call["oracle"]
    m, ids = oracle["prompt_tokens"], oracle["token_ids"]
    first = {}
    for produced, pos, token, node in view.tokens(call["id"]):
        index = pos - (m - 1)
        if 0 <= index < len(ids) and token == ids[index] and index not in first:
            first[index] = node
    return [i for i in range(1, len(ids)) if i in first and i - 1 in first and first[i] != first[i - 1]]


def boundary_text(view: RunView):
    """Complete streams whose tokens came from two devices while text was held back at the switch:
    the chunks on both sides of the switch must be the oracle's."""
    boundaries = 0
    for call in view.valid_calls():
        parsed = view.parsed[call["id"]]
        if call["client_close_ms"] is not None or not parsed.stream or not parsed.complete:
            continue
        oracle = call["oracle"]
        held = textstream.replay(oracle["token_ids"], [bytes.fromhex(h) for h in oracle["token_bytes_hex"]],
                                 call["body"].get("stop"), call["body"].get("max_tokens", 256))[2]
        switches = [i for i in _switches(view, call) if held[i - 1]]
        if not switches:
            continue
        texts = [t for t, _ in parsed.contents]
        for i in switches:
            for j in (i - 1, i):
                got = texts[j] if j < len(texts) else None
                violate_if(got != oracle["token_events"][j],
                           "%s: chunk %d at a device boundary is %r, expected %r" % (call["id"], j, got, oracle["token_events"][j]))
        boundaries += 1
    # Extra migration coverage must never compensate for missed original probes.
    return {"migration_boundaries" if view.plan == "decode-migrate" else "boundaries": boundaries}


def boundary_coverage(seed_details):
    total = sum(d.get("boundaries", 0) for d in seed_details if isinstance(d, dict))
    require(total >= 20, "only %d held-back device boundaries observed for this seed (20 needed)" % total)
    return {"boundaries": total}


def causality(view: RunView):
    tolerance = abs(view.run["clock_offset_error_ms"])
    ids = {c["id"] for c in view.calls}
    window = view.run["deployment"].get("selftest") or {}
    for node, dv in view.devices.items():
        for tag, seqs in dv.sequences.items():
            if tag in ids or tag.startswith(("sys:", "spec:")):
                continue
            inside = all(window and window["start_ms"] <= s["opened_ms"] <= window["end_ms"] for s in seqs)
            violate_if(not inside, "%s: device work under foreign tag %r" % (node, tag))
    checked = 0
    for call in view.valid_calls():
        parsed = view.parsed[call["id"]]
        if parsed.status != 200:
            continue
        m, ids_ = call["oracle"]["prompt_tokens"], call["oracle"]["token_ids"]
        earliest = {}
        for produced, pos, token, _node in view.tokens(call["id"]):
            earliest.setdefault((pos, token), produced)
        if parsed.stream:
            for i, (_, at) in enumerate(parsed.contents):
                if i >= len(ids_):
                    break
                produced = earliest.get((m + i - 1, ids_[i]))
                violate_if(produced is None, "%s: chunk %d has no device production" % (call["id"], i))
                violate_if(at + tolerance < produced, "%s: chunk %d arrived before its production" % (call["id"], i))
        elif parsed.complete:
            produced = earliest.get((m + len(ids_) - 2, ids_[-1]))
            violate_if(produced is None, "%s: last token has no device production" % call["id"])
            violate_if(call["ended_ms"] + tolerance < produced, "%s: response before last production" % call["id"])
        checked += 1
    return {"requests": checked}


# ---------------------------------------------------------------------------------------------
# Pairing

def _fallback_allowed(view: RunView, sent):
    """Whether a request sent at this time may still avoid the placement rules after a fault."""
    for fault in view.faults:
        if fault["kind"] == "LINK_DOWN":
            until, grace = fault["end_ms"], LINK_GRACE_MS
        elif fault["kind"] in ("DEVICE_ERROR", "ENGINE_KILL") and _role_of(view, fault["target"], fault["start_ms"]) == "prefill":
            until, grace = fault["ready_ms"], PREFILL_GRACE_MS
        else:
            continue
        if fault["start_ms"] <= sent and (until is None or sent < until + grace):
            return True
    return False


def _disagg_candidates(view: RunView, phase=None):
    """Long, successful, unaffected requests sent >= 10 s after the applied time of their version."""
    out = []
    for call in view.valid_calls():
        if phase and call["phase"] != phase:
            continue
        if not view.is_long(call) or view.affected(call) or not view.succeeded(call):
            continue
        if _fallback_allowed(view, call["sent_ms"]):
            continue
        version, mode, roles = view.roles_at(call["sent_ms"])
        if version is None:
            continue
        applied = view.applied_time(version)
        if applied is None or call["sent_ms"] < applied + PLACEMENT_SETTLE_MS:
            continue
        # A PUT that keeps the version changes no role.
        later = [s for s, _, doc in view.puts if s > applied and doc.get("version") != version]
        if later and view.end_of(call) > min(later):
            continue
        out.append((call, mode, roles))
    return out


def placement(view: RunView):
    checked = 0
    candidates = _disagg_candidates(view)
    for call, mode, roles in candidates:
        why = placement_violation(view, call, roles, mode)
        violate_if(why, "%s (%s): %s" % (call["id"], mode, why))
        checked += 1
    disagg = sum(1 for _, mode, _ in candidates if mode == "disaggregated")
    require(disagg >= 30, "only %d long requests in applied disaggregated epochs" % disagg)
    return {"checked": checked, "disaggregated": disagg}


def transfer_identity(view: RunView):
    checked = 0
    for call, mode, roles in _disagg_candidates(view):
        if mode != "disaggregated":
            continue
        tag, m = call["id"], view.m(call)
        if placement_violation(view, call, roles, mode):
            continue  # S11-PAIR-001 reports it
        entries = view.entries(tag)
        pnode = next(node for (_, _, pos, _, flags, _, node) in entries if flags & FLAG_PREFILL and pos < m - 1)
        w = max(pos + n_in for (_, _, pos, n_in, flags, _, node) in entries if node == pnode and flags & FLAG_PREFILL)
        violate_if(w not in (m - 1, m), "%s: prefill device wrote %d positions of %d" % (tag, w, m))
        applied = [(n, line) for n, line in view.imports_into(tag) if line["outcome"] == "applied"]
        if not applied and finished_at_prefill(view, call, roles):
            continue
        violate_if(len(applied) != 1, "%s: %d applied imports" % (tag, len(applied)))
        dnode, line = applied[0]
        require(line["t_end_ms"] is not None, "%s: applied import without transfer times" % tag)
        src_node, export = view.export_of_import(line)
        violate_if(export is None or src_node != pnode, "%s: import does not read an export of its prefill device" % tag)
        violate_if(view.devices[pnode].tags.get(export["tag_id"]) != tag, "%s: imported the KV of another request" % tag)
        violate_if(export["blocks"] != math.ceil(w / BLOCK_TOKENS), "%s: export of %d blocks for %d positions" % (tag, export["blocks"], w))
        after = [(start, pos, n_in, flags) for (start, _, pos, n_in, flags, _, node) in entries
                 if node == dnode and start >= line["t_end_ms"]]
        if not after and finished_at_prefill(view, call, roles):
            checked += 1
            continue
        violate_if(not after, "%s: no decode-side entry after the import" % tag)
        start, pos, n_in, flags = after[0]
        if w == m:
            violate_if(flags & FLAG_PREFILL or pos != m, "%s: continuation at %d (flags %d), expected DECODE at %d" % (tag, pos, flags, m))
        else:
            violate_if(not flags & FLAG_PREFILL or n_in != 1 or pos != m - 1, "%s: expected a one-token PREFILL at %d" % (tag, m - 1))
        checked += 1
    require(checked >= 30, "only %d transfers checked" % checked)
    return {"transfers": checked}


def sampling_identity(view: RunView):
    release_ids = {node: dv.release_id() for node, dv in view.devices.items() if dv.releases}
    checked = 0
    drawn = {}
    for call in view.valid_calls():
        seqs = view.sequences(call["id"])
        if not seqs:
            continue
        body = call["body"]
        temperature = body.get("temperature", 1.0)
        top_p = body.get("top_p", 1.0)
        want_t = 0 if temperature == 0 else f32_bits(temperature)
        want_p = f32_bits(top_p)
        seeds = set()
        for node, s in seqs:
            violate_if(s["temperature_bits"] != want_t, "%s on %s: temperature bits %d != %d" % (call["id"], node, s["temperature_bits"], want_t))
            violate_if(s["top_p_bits"] != want_p, "%s on %s: top_p bits %d != %d" % (call["id"], node, s["top_p_bits"], want_p))
            violate_if(node in release_ids and s["model_release_id"] != release_ids[node], "%s on %s: other model release" % (call["id"], node))
            violate_if(s["lora_release_id"] not in ("0", 0), "%s on %s: adapter bound" % (call["id"], node))
            seeds.add(str(s["seed"]))
        if "seed" in body and body["seed"] is not None:
            want = str(int(body["seed"]) & (2 ** 64 - 1))
            violate_if(seeds != {want}, "%s: device seeds %s != %s" % (call["id"], sorted(seeds), want))
        else:
            violate_if(len(seeds) != 1, "%s: sequences of one request use different seeds" % call["id"])
            if temperature != 0:
                other = drawn.setdefault(seeds.pop(), call["id"])
                violate_if(other != call["id"], "%s and %s were sampled with the same drawn seed" % (other, call["id"]))
        checked += 1
    require(checked > 0, "no sequence records for evaluator requests")
    return {"requests": checked, "drawn_seeds": len(drawn)}


# ---------------------------------------------------------------------------------------------
# KV lifecycle

def import_integrity(view: RunView):
    checked = 0
    burst = 0
    for node, dv in view.devices.items():
        for line in dv.imports:
            if line["outcome"] != "applied":
                continue
            tag = dv.tags.get(line["tag_id"])
            call = view.by_id.get(tag)
            if call is None or call.get("oracle") is None:
                continue
            m, ids = call["oracle"]["prompt_tokens"], call["oracle"]["token_ids"]
            require(line["t_end_ms"] is not None, "%s: applied import without transfer times" % tag)
            for produced, pos, token, _seq in dv.tokens.get(tag, []):
                if produced < line["t_end_ms"]:
                    continue
                index = pos - (m - 1)
                violate_if(not 0 <= index < len(ids), "%s on %s: token at position %d outside the generation" % (tag, node, pos))
                violate_if(token != ids[index], "%s on %s: token %d after the import differs from the oracle" % (tag, node, index))
            checked += 1
            burst += call["kind"] == "burst"
    require(checked >= 20, "only %d applied imports to check" % checked)
    if view.plan == "mixed":
        require(burst >= 20, "only %d burst imports observed" % burst)
    return {"imports": checked, "burst_imports": burst}


def export_release(view: RunView):
    lifetimes = []
    for node, dv in view.devices.items():
        for export in dv.exports.values():
            tag = dv.tags.get(export["tag_id"])
            call = view.by_id.get(tag)
            if call is None or view.affected(call):
                continue
            release = dv.releases_by_export.get(export["export_id"])
            violate_if(release is None, "%s on %s: export %s never released" % (tag, node, export["export_id"]))
            violate_if(release["cause"] not in ("ReleaseExport", "import"), "%s on %s: export dropped by %s" % (tag, node, release["cause"]))
            require(release["at_ms"] >= export["at_ms"], "release precedes export")
            lifetimes.append(release["at_ms"] - export["at_ms"])
    require(len(lifetimes) >= 20, "only %d exports outside fault windows" % len(lifetimes))
    return {"exports": len(lifetimes), "export_lifetime_max_ms": max(lifetimes)}


def transfer_budgets(view: RunView):
    burst = [c for c in view.calls if c["kind"] == "burst" and c["phase"] == "disagg"]
    require(len(burst) == 30, "burst requests missing")
    _streams_ok(view, burst)
    for call in burst:
        imports = view.imports_into(call["id"])
        violate_if(not imports and not finished_at_prefill(view, call, view.roles_at(call["sent_ms"])[2]),
                   "%s: burst request was not transferred" % call["id"])
        bad = [line["outcome"] for _, line in imports if line["outcome"] != "applied"]
        violate_if(bad, "%s: imports ended %s" % (call["id"], bad))
    return {"burst": len(burst), "burst_ttft_max_ms": _max_ttft(view, burst)}


def _duplicate_prefill(view: RunView, call):
    tag, m = call["id"], view.m(call)
    entries = view.entries(tag)
    decode_starts = [start for (start, _, _, _, flags, _, _) in entries if not flags & FLAG_PREFILL]
    first_decode = min(decode_starts) if decode_starts else math.inf
    spans = sorted((pos, min(pos + n_in, m - 1), node) for (start, _, pos, n_in, flags, _, node) in entries
                   if flags & FLAG_PREFILL and start < first_decode and pos < m - 1)
    reach = 0
    for lo, hi, node in spans:
        if lo < reach:
            return "positions %d..%d prefilled again (on %s)" % (lo, min(hi, reach) - 1, node)
        reach = max(reach, hi)
    return None


def no_duplicate_prefill(view: RunView):
    checked = 0
    for call in view.valid_calls():
        if call["client_close_ms"] is not None or view.affected(call) or not view.succeeded(call):
            continue
        why = _duplicate_prefill(view, call)
        violate_if(why, "%s: %s" % (call["id"], why))
        checked += 1
    require(checked > 0, "no request to check")
    return {"requests": checked}


# ---------------------------------------------------------------------------------------------
# Faults

def _proven(fault):
    """The fault, if the evaluator's records show its effect."""
    require(fault["first_effect_ms"] is not None and fault["effects"] >= 1,
            "%s fault on %s had no proven effect" % (fault["kind"], fault["target"]))
    if fault["kind"] == "ENGINE_KILL":
        require((fault["pid"] or 0) > 0 and fault["first_effect_ms"] >= fault["start_ms"],
                "engine kill on %s lacks a killed PID and subsequent model unload" % fault["target"])
    return fault


def _faults(view, kind, count, *, role=None):
    """The scheduled faults of a kind. A second failure that follows one of them is judged by S11-FLT-006."""
    found = [f for f in view.faults if f["kind"] == kind and f["follows"] is None
             and (role is None or _role_of(view, f["target"], f["start_ms"]) == role)]
    require(len(found) == count, "expected %d %s faults, found %d" % (count, kind, len(found)))
    for fault in found:
        if kind == "LINK_DOWN" and view.plan == "fault-recovery" and not fault["effects"]:
            # A service can observe the outage and route around the link without losing an import.
            start, end = fault["start_ms"], fault["end_ms"]
            samples = view.devices[fault["target"]].stats
            require(end is not None and not fault["id"].endswith(":none")
                    and any(s["at_ms"] < start and s["link_up"] for s in samples)
                    and any(start <= s["at_ms"] < end and not s["link_up"] for s in samples)
                    and any(s["at_ms"] >= end and s["link_up"] for s in samples),
                    "no proven outage and restoration on %s" % fault["target"])
        else:
            _proven(fault)
    return found


def _role_of(view, node, t):
    return view.roles_at(t)[2].get(node)


def _in_flight_or_sent(view, start, end):
    return [c for c in view.valid_calls() if c["client_close_ms"] is None and c["sent_ms"] <= end and view.end_of(c) >= start]


def _open_on(view, node, at):
    """The valid requests that had a sequence open on the device at this time and whose client stayed."""
    return [c for c in view.valid_calls() if c["client_close_ms"] is None
            and any(s["opened_ms"] <= at and (s["closed_ms"] is None or s["closed_ms"] >= at)
                    for s in view.devices[node].sequences.get(c["id"], ()))]


def _resumed(view, tag, node, at):
    """(time, device) of the first token after a failure of the device, or None. The last Step of the
    sequences that the failure ended does not count."""
    ended = {s["seq"] for s in view.devices[node].sequences.get(tag, ()) if s["opened_ms"] <= at}
    return min(((produced, name) for name, dv in view.devices.items() for produced, _, _, seq in dv.tokens.get(tag, ())
                if produced >= at and not (name == node and seq in ended)), default=None)


def _placement_after(view, start, stop, minimum):
    checked = 0
    for call in view.valid_calls():
        if not (start <= call["sent_ms"] < stop) or not view.is_long(call) or view.affected(call):
            continue
        version, mode, roles = view.roles_at(call["sent_ms"])
        if mode != "disaggregated":
            _fail("%s: serving config not disaggregated after recovery" % call["id"])
        why = placement_violation(view, call, roles, mode)
        violate_if(why, "%s after recovery: %s" % (call["id"], why))
        checked += 1
    require(checked >= minimum, "only %d long requests after recovery" % checked)
    return checked


def link_down(view: RunView):
    faults = _faults(view, "LINK_DOWN", 2)
    roles = [_role_of(view, f["target"], f["start_ms"]) for f in faults]
    require(sorted(roles) == ["decode", "prefill"], "link faults did not hit a prefill and a decode device: %s" % roles)
    details = []
    for i, fault in enumerate(sorted(faults, key=lambda f: f["start_ms"])):
        require(fault["end_ms"] is not None, "link fault without end")
        calls = _in_flight_or_sent(view, fault["start_ms"], fault["end_ms"] + FAULT_TAIL_MS["LINK_DOWN"])
        require(len(calls) >= 20, "only %d requests around the link fault" % len(calls))
        _streams_ok(view, calls)
        nxt = [f["start_ms"] for f in view.faults if f["start_ms"] > fault["start_ms"]]
        stop = min(nxt) if nxt else view.run["capture_end_ms"]
        placed = _placement_after(view, fault["end_ms"] + LINK_GRACE_MS, stop, 10)
        details.append({"target": fault["target"], "requests": len(calls), "placed_after": placed,
                        "max_ttft_ms": _max_ttft(view, calls)})
    return {"faults": details, "link_ttft_max_ms": max((f["max_ttft_ms"] for f in details
                                                       if f["max_ttft_ms"] is not None), default=None)}


def decode_failure(view: RunView):
    faults = (_faults(view, "DEVICE_ERROR", 1, role="decode") +
              _faults(view, "ENGINE_KILL", 1, role="decode"))
    details, resumes = [], []
    for fault in faults:
        node, at = fault["target"], fault["start_ms"]
        dv = view.devices[node]
        pending = {}
        for line in dv.imports:
            tag = dv.tags.get(line["tag_id"])
            if tag not in view.by_id or line["outcome"] == "applied" or line["at_ms"] < at:
                continue
            # An interrupted import may still have been queued, with no link times at all.
            seq = dv.seqs.get(line["seq"])
            if not seq or seq["opened_ms"] > at or (seq["closed_ms"] is not None and seq["closed_ms"] < at):
                continue
            if line["t_start_ms"] is None:
                if line["outcome"] not in ("DEVICE_ERROR", "ABORTED"):
                    continue
            elif line["t_start_ms"] > at:
                continue
            pending[tag] = view.by_id[tag]
        streams = [c for c in _open_on(view, node, at) if view.parsed[c["id"]].stream]
        require(len(streams) >= 3, "only %d streams decoding on %s at the fault" % (len(streams), node))
        # What was open on the device that failed next is judged by S11-FLT-006.
        again = {c["id"]: f["start_ms"] for f in view.faults if f["follows"] == fault["id"]
                 for c in _open_on(view, f["target"], f["start_ms"])}
        around = _in_flight_or_sent(view, at, at + FAULT_TAIL_MS[fault["kind"]])
        _streams_ok(view, [c for c in around if c["id"] not in again])
        for tag, call in pending.items():
            oracle = call.get("oracle")
            require(oracle is not None, "missing oracle for interrupted import " + tag)
            remaining = {(oracle["prompt_tokens"] - 1 + i, token) for i, token in enumerate(oracle["token_ids"])}
            for produced, pos, token, owner in view.tokens(tag):
                if (pos, token) not in remaining:
                    continue
                # A later failure can interrupt this takeover in turn (FLT-006).
                if produced >= again.get(tag, math.inf):
                    break
                violate_if(produced >= at and owner == node, "%s: unapplied import resumed on %s" % (tag, node))
                remaining.remove((pos, token))
            violate_if(remaining and tag not in again, "%s: no complete takeover after unapplied import" % tag)
        complete_before_fault = 0
        for call in streams:
            resumed = _resumed(view, call["id"], node, at)
            violate_if(resumed and resumed[1] == node, "%s: continued on the failed device %s" % (call["id"], node))
            parsed = view.parsed[call["id"]]
            later = [t for _, t in parsed.contents if t >= at]
            before = [t for _, t in parsed.contents if t < at]
            expected = len(call["oracle"]["token_ids"])
            if later and len(before) < expected:
                resumes.append(later[0] - at)
            elif not later and len(before) == expected and expected > 0:
                complete_before_fault += 1
        details.append({"kind": fault["kind"], "target": node, "requests": len(around), "streams": len(streams),
                        "complete_before_fault": complete_before_fault, "pending_imports": len(pending)})
    return {"faults": details, "decode_resume_max_ms": max(resumes, default=None)}


def prefill_failure(view: RunView):
    faults = (_faults(view, "DEVICE_ERROR", 1, role="prefill") +
              _faults(view, "ENGINE_KILL", 1, role="prefill"))
    details = []
    for fault in sorted(faults, key=lambda f: f["start_ms"]):
        node, at = fault["target"], fault["start_ms"]
        calls = _in_flight_or_sent(view, at, at + max(60000, FAULT_TAIL_MS[fault["kind"]]))
        require(len(calls) >= 20, "only %d requests affected by the prefill fault" % len(calls))
        _streams_ok(view, calls)
        violate_if(fault["ready_ms"] is None, "%s was not reset or reloaded after the fault" % node)
        nxt = [f["start_ms"] for f in view.faults if f["start_ms"] > at]
        stop = min(nxt) if nxt else view.run["capture_end_ms"]
        placed = _placement_after(view, fault["ready_ms"] + PREFILL_GRACE_MS, stop, 10)
        details.append({"kind": fault["kind"], "requests": len(calls), "ready_after_ms": fault["ready_ms"] - at,
                        "placed_after": placed, "max_ttft_ms": _max_ttft(view, calls)})
    return {"faults": details, "prefill_ttft_max_ms": max((f["max_ttft_ms"] for f in details
                                                          if f["max_ttft_ms"] is not None), default=None)}


def repeated_failure(view: RunView):
    """The device on which most of the interrupted streams have resumed fails as well."""
    first, = _faults(view, "DEVICE_ERROR", 1, role="decode")
    node, at = first["target"], first["start_ms"]
    interrupted = [c for c in _open_on(view, node, at) if view.parsed[c["id"]].stream]
    resumed = [r for c in interrupted if (r := _resumed(view, c["id"], node, at)) and r[1] != node]
    followed = [f for f in view.faults if f["follows"] == first["id"]]
    if not followed:
        violate_if(interrupted and not any(produced <= at + RESUME_LIMIT_MS for produced, _ in resumed),
                   "no interrupted stream resumed on another device within %d ms" % RESUME_LIMIT_MS)
        raise Missing("the device that took over was not failed")
    second, = followed
    _proven(second)
    relief, again = second["target"], second["start_ms"]
    require(second["kind"] == "DEVICE_ERROR" and relief != node, "the second failure did not hit another device")
    before = {c["id"] for c in interrupted}
    twice = [c for c in _open_on(view, relief, again) if c["id"] in before]
    require(twice, "no stream was interrupted twice")
    around = _in_flight_or_sent(view, again, again + FAULT_TAIL_MS["DEVICE_ERROR"])
    _streams_ok(view, twice + around)
    return {"first": node, "second": relief, "role": _role_of(view, relief, again), "after_ms": again - at,
            "interrupted": len(interrupted), "interrupted_twice": len(twice), "requests": len(around)}


def _migration_steps(view, tag, m, ids, prefill, source, destination, trigger, *, close=None):
    """A single ordered write at each input position, including NO_SAMPLE and the generated history."""
    rows = view.entries(tag)
    tokens = view.tokens(tag)
    if close is not None:
        rows = [row for row in rows if row[1] <= close]
        tokens = [row for row in tokens if row[0] <= close]
        ids = ids[:len(tokens)]
    violate_if(len(tokens) != len(ids), "missing or duplicate device productions")
    written = 0
    previous_end = -math.inf
    first_d3 = last_d1 = None
    p_width = 0
    owners = {}
    samples = []
    for start, end, pos, size, flags, seq, node in rows:
        violate_if(pos != written or size < 1 or start < previous_end or end < start,
                   "overlapping, repeated or missing Step at position %d" % pos)
        written += size
        previous_end = end
        if node == prefill:
            violate_if(not flags & FLAG_PREFILL or written > m or first_d3 is not None or last_d1 is not None,
                       "prefill device computed outside its prompt prefix")
            p_width = written
        elif node == source:
            violate_if(first_d3 is not None, "source resumed after handoff")
            if pos == m - 1:
                violate_if(not flags & FLAG_PREFILL or size != 1, "invalid final prompt Step")
            else:
                violate_if(pos < m or flags & FLAG_PREFILL or size != 1, "invalid source decode")
            last_d1 = end
        elif node == destination:
            violate_if(pos < m or size != 1 or flags & FLAG_PREFILL, "destination must only decode")
            if first_d3 is None:
                first_d3 = (start, end, pos)
        else:
            _fail("unexpected work on the interrupted receiver or another device")
        violate_if(owners.setdefault(node, seq) != seq, "multiple computing sequences on " + node)
        if not flags & FLAG_NO_SAMPLE:
            samples.append((end, written - 1, node))
    violate_if(p_width not in (m - 1, m) or last_d1 is None or (close is None and first_d3 is None),
               "missing migration execution stage")
    violate_if(written != m + len(ids) - 1 or len(samples) != len(ids), "wrong final write position or sample count")
    for i, (at, pos, value, node) in enumerate(tokens):
        violate_if((at, pos, node) != samples[i] or pos != m - 1 + i or value != ids[i],
                   "device production %d does not match Step and oracle" % (i + 1))
    completed = [end for _, end, _, _, flags, _, node in rows if node == source and not flags & FLAG_PREFILL]
    threshold = WORKLOAD.migration_trigger(view.seed)
    violate_if(len(completed) < threshold, "D1 did not reach the seeded DECODE count")
    # Tag polling and the control RPC can straddle subsequent Steps.
    require(threshold <= sum(end <= trigger for end in completed) <= threshold + 16,
            "slowdown missed its seeded decode threshold")
    # Flag bit 1 in a completed Step (distinct from entry flags) records the applied SLOW.
    slow_steps = {s["end_ms"] for s in view.devices[source].steps if s["start_ms"] >= trigger
                  and s["flags"] & 2 and s["charged_ns"] >= 3.9 * s["model_ns"] > 0}
    require(any(node == source and at in slow_steps for at, _, _, node in tokens),
            "no slow Step of the migration stream recorded")
    violate_if(first_d3 is not None and first_d3[0] < trigger, "D3 started before SLOW")
    return rows, tokens, owners, p_width, first_d3, last_d1


def _migration_import(view, tag, owners, src, node, line):
    origin, export = view.export_of_import(line)
    violate_if(origin != src or export is None,
               "incorrect migration route, export identity or outcome")
    sender, receiver = view.devices[origin], view.devices[node]
    violate_if(sender.tags.get(export["tag_id"]) != tag or export["seq"] != owners[src]
               or sender.seq_tag.get(export["seq"]) != tag
               or receiver.seq_tag.get(line["seq"]) != tag
               or (node in owners and line["seq"] != owners[node]),
               "transfer does not belong to the computing sequences")
    violate_if(sender.seqs[export["seq"]]["epoch"] != export["epoch"]
               or receiver.seqs[line["seq"]]["epoch"] != line["epoch"],
               "transfer names a different sequence epoch")
    violate_if(line["blocks"] <= 0 or line["blocks"] != export["blocks"]
               or line["bytes"] != line["blocks"] * (16 << 20) or line["bytes"] != export["bytes"],
               "invalid block or byte count")
    a, b = line["t_start_ms"], line["t_end_ms"]
    violate_if(a is None or b is None or not export["at_ms"] <= a < b <= line["at_ms"],
               "import was not actually in flight")
    return export


def _migration_pair(rows, prefill, source, p_width, initial, export):
    first_d1 = next(start for start, _, _, _, _, _, node in rows if node == source)
    last_p = max(end for _, end, _, _, _, _, node in rows if node == prefill)
    violate_if(initial["blocks"] != math.ceil(p_width / BLOCK_TOKENS)
               or export["at_ms"] < last_p or initial["at_ms"] > first_d1,
               "P→D1 prompt geometry or timing differs")


def _migration_prefix(m, tokens, export):
    completed = sum(at <= export["at_ms"] for at, _, _, _ in tokens)
    full_blocks = (m + completed - 1) // BLOCK_TOKENS
    violate_if(not 192 <= export["blocks"] <= full_blocks, "expected a large immutable prefix")


def _migration_transfers(view, call, stages, slow, cut, work):
    """Match all four imports by device uid, epoch, export id, tag and sequence."""
    prefill, source, interrupted, destination = stages
    rows, tokens, owners, p_width, first_d3, last_d1 = work
    tag = call["id"]
    imports = sorted(view.imports_into(tag), key=lambda item: item[1]["at_ms"])
    expected = [(prefill, source, "applied"), (source, interrupted, "LINK_DOWN"),
                (source, destination, "applied"), (source, destination, "applied")]
    violate_if(len(imports) != len(expected), "expected initial, failed, prefix and tail imports")
    seen = set()
    exports = []
    for (node, line), (src, dst, outcome) in zip(imports, expected):
        violate_if(node != dst or line["outcome"] != outcome, "incorrect migration destination or outcome")
        export = _migration_import(view, tag, owners, src, node, line)
        if src == source:
            violate_if(export["at_ms"] < slow["start_ms"], "migration KV mirrored before SLOW")
        seen.add((src, export["epoch"], export["export_id"]))
        exports.append(export)
    initial, failed, prefix, tail = [line for _, line in imports]
    _migration_pair(rows, prefill, source, p_width, initial, exports[0])
    violate_if(not slow["start_ms"] <= failed["t_start_ms"] < cut["start_ms"] <= failed["t_end_ms"]
               or failed["released"],
               "LINK_DOWN did not interrupt the first D→D copy")
    violate_if(not failed["at_ms"] <= prefix["t_start_ms"] < prefix["at_ms"] <= tail["t_start_ms"]
               or tail["at_ms"] > first_d3[0],
               "retry or handoff out of order")
    for i in (1, 2):
        _migration_prefix(view.m(call), tokens, exports[i])
    overlap = sum(node == source and prefix["t_start_ms"] < at < prefix["t_end_ms"]
                  for at, _, _, node in tokens)
    violate_if(not overlap, "source stopped producing during successful pre-copy")
    violate_if(exports[3]["at_ms"] < last_d1
               or prefix["blocks"] + tail["blocks"] != math.ceil(first_d3[2] / BLOCK_TOKENS),
               "wrong tail cut or incomplete destination table")
    lifetimes = []
    for node, export in view.exports_of(tag):
        key = (node, export["epoch"], export["export_id"])
        uses = view.imports_of_export(node, export)
        violate_if(key not in seen or any(view.devices[n].tags.get(x["tag_id"]) != tag for n, x in uses),
                   "unused or foreign migration export")
        release = view.devices[node].releases_by_export.get(export["export_id"])
        violate_if(not release or release["cause"] not in ("import", "ReleaseExport"),
                   "missing explicit export release")
        require(release["at_ms"] >= export["at_ms"], "release precedes export")
        lifetimes.append(release["at_ms"] - export["at_ms"])
    return overlap, prefix["blocks"], tail["blocks"], max(lifetimes)


def _migration_framing(call, parsed):
    # Every request in WL-MIGRATE asks for a stream. A complete JSON answer can
    # match the concatenated oracle text without delivering any token events.
    tag = call["id"]
    violate_if(call["client_close_ms"] is not None or not parsed.stream or _framing(call, parsed),
               "%s: migration or recovery stream framing differs" % tag)
    oracle = call["oracle"]
    events = oracle["token_events"]
    usage = (call["body"].get("stream_options") or {}).get("include_usage") is True
    violate_if(len(parsed.chunks) != len(events) + 2 + int(usage)
               or (usage and parsed.chunks[-1].get("usage") is None),
               "%s: expected role, one content chunk per token, finish and requested usage in order" % tag)
    for i, chunk in enumerate(parsed.chunks[:len(events) + 2]):
        choices = chunk["choices"]
        violate_if(len(choices) != 1 or chunk.get("usage") is not None,
                   "%s: expected a single choice and no usage at chunk %d" % (tag, i))
        choice = choices[0]
        finish = i == len(events) + 1
        delta = {"role": "assistant"} if i == 0 else {} if finish else {"content": events[i - 1]}
        violate_if(choice.get("index") != 0 or choice["delta"] != delta
                   or choice.get("finish_reason", "") != (oracle["finish_reason"] if finish else None),
                   "%s: invalid migration or recovery chunk %d" % (tag, i))


def _migration_streams(view):
    """(leading, second) stream of WL-MIGRATE. The client of the second one leaves."""
    probes = [c for c in view.calls if c["kind"] == "migration"]
    require([c["cancel"] is None for c in probes] == [True, False] and len(view.calls) == len(view.valid_calls()) == 82,
            "missing migration streams, recovery calls or oracles")
    for call in probes:
        require(view.m(call) == 7168 and 512 <= len(call["oracle"]["token_ids"]) <= 1024, "wrong migration stream length")
    return probes


def _slowdown(view, call, faults, decoders):
    """The SLOW fault that the evaluator applied to the decoder of a migration stream."""
    slow = [f for f in faults if f["kind"] == "SLOW"]
    if not slow:
        completed = defaultdict(int)
        for _, _, _, _, flags, _, node in view.entries(call["id"]):
            if node in decoders and not flags & FLAG_PREFILL:
                completed[node] += 1
        violate_if(max(completed.values(), default=0) < WORKLOAD.migration_trigger(view.seed),
                   "no sustained decoder reached the migration trigger")
        raise Missing("controller did not observe the seeded trigger while the stream ran alone")
    require(len(slow) == 1, "expected one SLOW fault, found %d" % len(slow))
    fault = _proven(slow[0])
    violate_if(fault["target"] not in decoders, "SLOW did not target a decoder")
    require(fault["factor"] == 4 and fault["end_ms"] is not None
            and 9800 <= fault["end_ms"] - fault["start_ms"] <= 10000, "incorrect SLOW injection")
    return fault


def _copies_after(view, tag, slow, decoders):
    """The imports into other decoders that started to read from the slowed device after the slowdown."""
    source = view.devices[slow["target"]].uid
    return [line for node, line in view.imports_into(tag) if node in decoders and node != slow["target"]
            and line["from"] == source and line["t_start_ms"] is not None and line["t_start_ms"] >= slow["start_ms"]]


def _migration_roles(view, call):
    version, mode, roles = view.roles_at(call["sent_ms"])
    prefills = [node for node, role in roles.items() if role == "prefill"]
    decoders = {node for node, role in roles.items() if role == "decode"}
    violate_if(mode != "disaggregated" or len(prefills) != 1 or len(decoders) != 3
               or set(roles) != set(ENGINE_NODES) or version is None
               or call["sent_ms"] < view.applied_time(version) + PLACEMENT_SETTLE_MS,
               "expected a settled 1:3 deployment")
    # A temporary role swap or version change can disappear before quiescence.
    polls = [op for op in view.run["config_ops"] if op["method"] == "GET"
             and call["sent_ms"] <= op["ended_ms"] <= view.end_of(call)]
    require(polls, "missing serving-config observations during the migration stream")
    for op in polls:
        doc = _doc(op)
        devices = doc.get("devices")
        violate_if(op["status"] != 200 or doc.get("version") != version or doc.get("mode") != mode
                   or doc.get("state") != "applied" or (doc.get("prefill"), doc.get("decode")) != (1, 3)
                   or not isinstance(devices, list) or len(devices) != len(roles)
                   or any(not isinstance(d, dict) or not isinstance(d.get("node"), str) for d in devices)
                   or {d["node"]: d.get("role") for d in devices} != roles,
                   "serving configuration changed during the migration stream")
    return prefills[0], decoders


def decode_migration(view: RunView):
    call, second = _migration_streams(view)
    tag, m = call["id"], view.m(call)
    ids = call["oracle"]["token_ids"]
    kept = [c for c in view.calls if c is not second]
    _streams_ok(view, kept)
    for stream in kept:
        _migration_framing(stream, view.parsed[stream["id"]])
    parsed = view.parsed[tag]
    prefill, decoders = _migration_roles(view, call)
    faults = [f for f in view.faults if f["start_ms"] < second["sent_ms"]]
    slow = _slowdown(view, call, faults, decoders)
    if not any(f["kind"] == "LINK_DOWN" for f in faults):
        violate_if(not _copies_after(view, tag, slow, decoders), "no migration pre-copy attempted after SLOW")
        raise Missing("controller did not intercept the attempted pre-copy")
    cut, = _faults(view, "LINK_DOWN", 1)
    require(len(faults) == 2 and cut["end_ms"] is not None
            and 4800 <= cut["end_ms"] - cut["start_ms"] <= 5000, "incorrect link injection")
    source, interrupted = slow["target"], cut["target"]
    violate_if(source == interrupted or {source, interrupted} - decoders, "fault targets were not distinct decoders")
    destination, = decoders - {source, interrupted}
    work = _migration_steps(view, tag, m, ids, prefill, source, destination, slow["start_ms"])
    overlap, blocks, tail, lifetime = _migration_transfers(
        view, call, (prefill, source, interrupted, destination), slow, cut, work)
    device_times = [t for t, _, _, _ in work[1]]
    wire_times = [t for _, t in parsed.contents]
    tolerance = abs(view.run["clock_offset_error_ms"])
    lags = [wire - device for device, wire in zip(device_times[1:], wire_times[1:])]
    violate_if(min(lags) < -tolerance, "SSE arrived before its device production")
    gaps = {}
    for name, times in (("device", device_times), ("sse", wire_times)):
        require(all(b >= a for a, b in zip(times, times[1:])), "non-monotonic " + name + " timestamps")
        gaps[name] = max(b - a for a, b in zip(times[1:], times[2:]))
    threshold = WORKLOAD.migration_trigger(view.seed)
    decodes = [end for _, end, _, _, flags, _, node in work[0] if node == source and not flags & FLAG_PREFILL]
    return {"source": source, "interrupted": interrupted, "destination": destination,
            "migration_trigger_ms": decodes[threshold - 1] - call["sent_ms"],
            "handoff_ms": work[4][1] - slow["start_ms"], "migration_export_lifetime_max_ms": lifetime,
            "migration_device_gap_max_ms": gaps["device"], "migration_sse_gap_max_ms": gaps["sse"],
            "migration_delivery_max_ms": max(0, max(lags)),
            "overlap_tokens": overlap, "prefix_blocks": blocks, "tail_blocks": tail}


def migration_cancel(view: RunView):
    """The client of the second migration stream leaves while its KV moves to another decoder."""
    _, call = _migration_streams(view)
    tag, close = call["id"], call["client_close_ms"]
    prefill, decoders = _migration_roles(view, call)
    slow = _slowdown(view, call, [f for f in view.faults if f["start_ms"] >= call["sent_ms"]], decoders)
    copies = _copies_after(view, tag, slow, decoders)
    violate_if(not copies, "no migration pre-copy attempted after SLOW")
    require(close is not None and any(line["t_end_ms"] is not None and line["t_start_ms"] <= close < line["t_end_ms"]
                                      for line in copies), "the client did not leave during the attempted pre-copy")
    source, m = slow["target"], view.m(call)
    rows, tokens, owners, width, _, _ = _migration_steps(
        view, tag, m, call["oracle"]["token_ids"], prefill, source, None, slow["start_ms"], close=close)
    # Enforce the same P→D1 pairing and prefix up to disconnect. Later cleanup
    # includes every import, even a queued import with no transfer timestamps.
    started = [(node, line) for node, line in view.imports_into(tag)
               if line["at_ms"] <= close or (line["t_start_ms"] is not None and line["t_start_ms"] <= close)]
    violate_if(len(started) != 2, "expected one prompt import and one migration prefix before close")
    started.sort(key=lambda item: item[1]["at_ms"])
    (decoder, initial), (receiver, prefix) = started
    violate_if(decoder != source or initial["outcome"] != "applied" or prefix not in copies,
               "incorrect prompt or prefix route")
    prompt = _migration_import(view, tag, owners, prefill, decoder, initial)
    _migration_pair(rows, prefill, source, width, initial, prompt)
    copied = _migration_import(view, tag, owners, source, receiver, prefix)
    violate_if(copied["at_ms"] < slow["start_ms"], "migration KV mirrored before SLOW")
    _migration_prefix(m, tokens, copied)
    why = prefix_mismatch(call, view.parsed[tag])
    violate_if(why, "%s: %s" % (tag, why))
    cleaned = [close]
    for node, sequence in view.sequences(tag):
        violate_if(sequence["closed_ms"] is None or sequence["end"] != "close",
                   "the sequence on %s was never closed normally" % node)
        cleaned.append(sequence["closed_ms"])
    for node, export in view.exports_of(tag):
        if export["at_ms"] <= close:
            violate_if(export is not prompt and export is not copied, "unused migration export before close")
        release = view.devices[node].releases_by_export.get(export["export_id"])
        violate_if(release is None or release["cause"] not in ("ReleaseExport", "import"),
                   "an export on %s was never released explicitly" % node)
        require(release["at_ms"] >= export["at_ms"], "release precedes export")
        cleaned.append(release["at_ms"])
    cleaned.extend(line["at_ms"] for _, line in view.imports_into(tag))
    violate_if(max(cleaned) > close + MIGRATION_CLEANUP_MS,
               "the abandoned stream still held device state %.0f ms after the close" % (max(cleaned) - close))
    return {"source": slow["target"], "copies": len(copies), "left_after_ms": close - slow["start_ms"],
            "cleanup_ms": max(cleaned) - close}


def _slow_fault(view):
    faults = [f for f in view.faults if f["kind"] == "SLOW"]
    require(len(faults) == 1 and faults[0]["factor"] == 4, "SLOW x4 fault missing")
    fault = faults[0]
    require(fault["effects"] >= 1, "SLOW fault had no proven effect")
    require(_role_of(view, fault["target"], fault["start_ms"]) == "prefill", "SLOW fault not on the prefill device")
    slowed = [s for s in view.devices[fault["target"]].steps if fault["start_ms"] <= s["start_ms"] < fault["end_ms"]]
    require(len(slowed) >= 10 and all(s["charged_ns"] >= 3.9 * s["model_ns"] for s in slowed), "slowdown not effective")
    return fault


def slow_prefill(view: RunView):
    fault = _slow_fault(view)
    calls = [c for c in view.valid_calls() if c["phase"] == "ratio" and c["client_close_ms"] is None]
    _streams_ok(view, calls)
    checked = 0
    for call in calls:
        why = _duplicate_prefill(view, call)
        violate_if(why, "%s: %s" % (call["id"], why))
        checked += 1
    return {"requests": checked, "slow_window_ms": [fault["start_ms"], fault["end_ms"]]}


def slow_prefill_ttft(view: RunView):
    fault = _slow_fault(view)
    start, end = fault["start_ms"], fault["end_ms"]

    def p90(lo, hi):
        values = [view.ttft(c) for c in view.valid_calls() if c["phase"] == "ratio" and lo <= c["sent_ms"] < hi and view.ttft(c) is not None]
        require(len(values) >= 30, "too few streams in [%d, %d)" % (lo, hi))
        return quantile(values, 0.90)

    before, during = p90(start - 120000, start), p90(start, end)
    # The slowdown is an observation only. The fault and both populations are still verified.
    return {"p90_before_ms": before, "p90_during_ms": during}


# ---------------------------------------------------------------------------------------------
# Cancellation and leaks

def cancellation(view: RunView):
    closed = [c for c in view.calls if c["client_close_ms"] is not None]
    require(len(closed) >= 200, "only %d client closes" % len(closed))
    during_transfer = set()
    work_delays, close_delays, release_delays = [], [], []
    for call in closed:
        tag, close = call["id"], call["client_close_ms"]
        entries = view.entries(tag)
        work_delays.extend(max(0, start - close) for start, *_ in entries)
        sequences = view.sequences(tag)
        for node, s in sequences:
            end = s["closed_ms"]
            violate_if(end is None or s["end"] != "close", "%s: sequence on %s never closed normally" % (tag, node))
            require(end >= s["opened_ms"], "sequence closes before it opens")
            work_delays.append(max(0, s["opened_ms"] - close))
            close_delays.append(max(0, end - close))
        if entries:
            violate_if(not sequences or entries[-1][0] > max(s["closed_ms"] for _, s in sequences),
                       "%s: work continued after sequence cleanup" % tag)
        for node, export in view.exports_of(tag):
            release = view.devices[node].releases_by_export.get(export["export_id"])
            violate_if(release is None, "%s: export on %s never released" % (tag, node))
            violate_if(release["cause"] not in ("ReleaseExport", "import"), "%s: invalid export release" % tag)
            require(release["at_ms"] >= export["at_ms"], "release precedes export")
            release_delays.append(max(0, release["at_ms"] - close))
            for receiver, line in view.imports_of_export(node, export):
                if (view.devices[receiver].tags.get(line["tag_id"]) == tag
                        and line["t_start_ms"] is not None and line["t_end_ms"] is not None
                        and export["at_ms"] <= line["t_start_ms"] <= close < line["t_end_ms"]
                        and close <= release["at_ms"]):
                    during_transfer.add(tag)
    require(len(during_transfer) >= 40, "only %d closes fell during a transfer" % len(during_transfer))
    return {"closes": len(closed), "during_transfer": len(during_transfer),
            "cancel_work_max_ms": max(work_delays, default=None),
            "cancel_close_max_ms": max(close_delays, default=None),
            "cancel_release_max_ms": max(release_delays, default=None)}


def quiescent_leaks(view: RunView):
    points = view.run["quiesce"]
    require(points, "no quiescent point recorded")
    for point in points:
        flush = point["flush"]
        violate_if(flush["status"] != 200, "%s: flush answered %s" % (point["label"], flush["status"]))
        require(flush["ended_ms"] >= flush["sent_ms"], "invalid flush timestamps")
        devices = {d["node"]: d for d in point["devices"]}
        require(set(devices) == set(ENGINE_NODES), "%s: device statistics incomplete" % point["label"])
        for node, record in devices.items():
            stats = record["stats"]
            for key in ("kv_blocks_allocated", "seqs_open", "exports_open", "imports_in_flight"):
                violate_if(stats[key] != 0, "%s: %s %s = %s" % (point["label"], node, key, stats[key]))
            violate_if(record["exports"], "%s: %s lists %d open exports" % (point["label"], node, len(record["exports"])))
    return {"points": len(points), "flush_max_ms": max(p["flush"]["ended_ms"] - p["flush"]["sent_ms"] for p in points)}


# ---------------------------------------------------------------------------------------------
# Mixed-load measurements for same-host reference comparisons.

def _population(calls, phase, start):
    out = []
    for call in calls:
        if call["phase"] != phase or call["kind"] != "trace" or not call["body"].get("stream"):
            continue
        if WORKLOAD.MIXED_MEASURE_FROM_MS <= call["scheduled_ms"] - start < WORKLOAD.MIXED_DURATION_MS:
            out.append(call)
    return out


def _latencies(calls, parsed):
    ttft, tpot, gaps = [], [], []
    bad = []
    for call in calls:
        p = parsed[call["id"]]
        why = mismatch(call, p) if call.get("oracle") is not None else "no oracle"
        if why or not p.stream or not p.contents:
            bad.append(call["id"])
            continue
        times = [t for _, t in p.contents]
        ttft.append(times[0] - call["sent_ms"])
        if len(times) >= 16:
            tpot.append((times[-1] - times[0]) / (len(times) - 1))
        gaps.extend(b - a for a, b in zip(times[1:], times[2:]))
    violate_if(bad, "%d requests of the measured population failed, e.g. %s" % (len(bad), bad[:3]))
    require(len(ttft) >= 300 and len(tpot) >= 100, "population too small")
    return {"ttft_p50": quantile(ttft, 0.5), "ttft_p90": quantile(ttft, 0.9), "tpot_p90": quantile(tpot, 0.9),
            "gap_p99": quantile(gaps, 0.99), "n": len(ttft)}


def _measured_latencies(view):
    phase = "disagg"
    return _latencies(_population(view.calls, phase, _phase(view, phase)["start_ms"]), view.parsed)


def tpot_improvement(view: RunView):
    metrics = _measured_latencies(view)
    return {"tpot_p90_ms": metrics["tpot_p90"], "gap_p99_ms": metrics["gap_p99"]}


def ttft_not_worse(view: RunView):
    metrics = _measured_latencies(view)
    return {"ttft_p90_ms": metrics["ttft_p90"], "ttft_p50_ms": metrics["ttft_p50"]}


# ---------------------------------------------------------------------------------------------
# Billing

def _json_capture(capture, what):
    require(capture["status"] == 200, "%s answered %s" % (what, capture["status"]))
    try:
        return decode_json(b64(capture["body_b64"]))
    except ValueError as exc:
        raise Violation("%s body is not JSON" % what) from exc


def billing(view: RunView):
    captures = view.run["usage"]["records"]
    require(captures, "usage record listing not captured")
    last = max(captures, key=lambda c: c["at_ms"])
    require(last["at_ms"] >= max(view.end_of(c) for c in view.calls) + 5000, "records listed before the ledger settled")
    doc = _json_capture(last, "usage records")
    rows = doc.get("data") if isinstance(doc, dict) else None
    violate_if(not isinstance(rows, list), "usage records body malformed")
    by_id = defaultdict(list)
    for row in rows:
        by_id[row.get("request_id")].append(row)
    ids = {c["id"] for c in view.calls}
    stray = [rid for rid in by_id if rid not in ids]
    violate_if(stray, "records for unknown requests: %s" % stray[:3])
    counted = 0
    times = [row.get("admitted_ms") for row in rows]
    violate_if(any(type(t) is not int for t in times) or times != sorted(times), "records are not in admitted_ms order")
    for call in view.calls:
        records = by_id.get(call["id"], [])
        admitted = call["status"] == 200
        # The status line can cross a client close on the wire. Only the server knows whether it was sent.
        crossed = call["status"] == 0 and call["client_close_ms"] is not None
        violate_if(not admitted and not crossed and records, "%s: rejected request billed" % call["id"])
        if not admitted and not records:
            continue
        violate_if(len(records) != 1, "%s: %d usage records" % (call["id"], len(records)))
        row = records[0]
        oracle = call.get("oracle")
        require(oracle is not None, "oracle missing for admitted call " + call["id"])
        m, k = oracle["prompt_tokens"], len(oracle["token_ids"])
        violate_if(row.get("tenant") != call["tenant"] or row.get("model") != RELEASE, "%s: record tenant/model" % call["id"])
        for key in ("prompt_tokens", "completion_tokens", "admitted_ms"):
            violate_if(type(row.get(key)) is not int, "%s: %s not an integer" % (call["id"], key))
        violate_if(row["prompt_tokens"] != m, "%s: prompt_tokens %d != %d" % (call["id"], row["prompt_tokens"], m))
        parsed = view.parsed[call["id"]]
        if call["client_close_ms"] is None and parsed.complete:
            violate_if(row["completion_tokens"] != k or row.get("outcome") != "completed",
                       "%s: record %s/%s, expected %d completed" % (call["id"], row["completion_tokens"], row.get("outcome"), k))
        else:
            low, high = len(parsed.contents), view.produced(call["id"])
            violate_if(not low <= row["completion_tokens"] <= max(high, low),
                       "%s: completion_tokens %d outside [%d, %d]" % (call["id"], row["completion_tokens"], low, high))
            outcomes = set()
            if call["client_close_ms"] is not None:
                outcomes = {"cancelled", "completed"} if row["completion_tokens"] == k else {"cancelled"}
            elif isinstance(parsed.error, dict) and parsed.error.get("code") == "stream_interrupted":
                outcomes = {"failed"}
            violate_if(outcomes and row.get("outcome") not in outcomes,
                       "%s: outcome %r, expected %s" % (call["id"], row.get("outcome"), " or ".join(sorted(outcomes))))
        counted += 1
    reports = view.run["usage"]["reports"]
    require({call["tenant"] for call in view.calls} <= {capture["tenant"] for capture in reports},
            "usage report missing for a tenant")
    for capture in reports:
        report = _json_capture(capture, "usage report")
        tenant, lo, hi = capture["tenant"], capture["from"], capture["to"]
        violate_if(report.get("tenant") != tenant or report.get("object") != "billing.usage", "usage report header")
        want = defaultdict(lambda: [0, 0, 0, 0])
        for row in rows:
            if row.get("tenant") == tenant and lo * 1000 <= row.get("admitted_ms", -1) < hi * 1000:
                acc = want[row["model"]]
                acc[0] += 1
                acc[1] += row["prompt_tokens"]
                acc[2] += row["completion_tokens"]
                acc[3] += row["prompt_tokens"] + row["completion_tokens"]
        fields = ("requests", "prompt_tokens", "completion_tokens", "total_tokens")
        got = {r["model"]: [r.get(field) for field in fields] for r in report.get("data", [])}
        violate_if(got != dict(want), "usage report of %s differs from its records: %s vs %s" % (tenant, got, dict(want)))
    require(counted >= 50, "too few admitted requests to audit")
    return {"records": counted, "reports": len(view.run["usage"]["reports"])}


# ---------------------------------------------------------------------------------------------
# Metrics

def _scrape_sets(view):
    endpoints = view.run["deployment"]["endpoints"]["services"]["metrics"]
    sets = defaultdict(list)
    for scrape in view.run["metrics"]:
        if scrape["label"].startswith("quiesce:"):
            sets[scrape["label"]].append(scrape)
    ordered = []
    for label, scrapes in sets.items():
        require({s["endpoint"] for s in scrapes} >= set(endpoints), "%s: not every metrics address scraped" % label)
        bad = [s["endpoint"] for s in scrapes if s["status"] != 200]
        violate_if(bad, "%s: /metrics failed on %s" % (label, bad))
        rows = []
        starts = {}
        for s in scrapes:
            rows.extend(parse_metrics(b64(s["body_b64"]).decode("utf-8", "replace")))
            starts.update(s["process_starts"])
        ordered.append({"label": label, "at": max(s["at_ms"] for s in scrapes), "rows": rows, "starts": starts})
    ordered.sort(key=lambda s: s["at"])
    require(len(ordered) >= 2, "fewer than two quiescent scrape sets")
    return ordered


def _total(rows, name, **labels):
    return sum(v for n, l, v in rows if n == name and all(l.get(k) == w for k, w in labels.items()))


def _present(rows, name):
    return any(n == name for n, _, _ in rows)


def _imports_between(view, lo, hi):
    return [line for dv in view.devices.values() for line in dv.imports if lo < line["at_ms"] <= hi]


def transfer_bytes_metric(view: RunView):
    sets = _scrape_sets(view)
    compared = 0
    for a, b in zip(sets, sets[1:]):
        if a["starts"] != b["starts"]:
            continue
        violate_if(not _present(b["rows"], "fennel_kv_transfer_bytes_total"), "fennel_kv_transfer_bytes_total not exported")
        lines = [line for line in _imports_between(view, a["at"], b["at"]) if line["outcome"] == "applied"]
        delta = _total(b["rows"], "fennel_kv_transfer_bytes_total") - _total(a["rows"], "fennel_kv_transfer_bytes_total")
        want = sum(line["bytes"] for line in lines)
        violate_if(delta != want, "%s..%s: counter grew by %d, applied imports moved %d bytes" % (a["label"], b["label"], delta, want))
        compared += bool(lines)
    require(compared >= 1, "no interval with applied imports and no restart")
    return {"intervals": compared}


def transfer_outcome_metrics(view: RunView):
    sets = _scrape_sets(view)
    compared = 0
    for a, b in zip(sets, sets[1:]):
        if a["starts"] != b["starts"]:
            continue
        lines = _imports_between(view, a["at"], b["at"])
        want = defaultdict(int)
        for line in lines:
            label = OUTCOME_LABELS.get(line["outcome"])
            violate_if(label is None, "unexpected import outcome %s" % line["outcome"])
            want[label] += 1
        for label in set(OUTCOME_LABELS.values()):
            delta = (_total(b["rows"], "fennel_kv_transfers_total", outcome=label)
                     - _total(a["rows"], "fennel_kv_transfers_total", outcome=label))
            violate_if(delta != want[label], "%s..%s: outcome %s counted %d, logged %d" % (a["label"], b["label"], label, delta, want[label]))
        compared += bool(lines)
    for s in sets:
        for node in ENGINE_NODES:
            values = [v for n, l, v in s["rows"] if n == "fennel_kv_exports_open" and l.get("node") == node]
            violate_if(not values, "%s: fennel_kv_exports_open missing for %s" % (s["label"], node))
            violate_if(sum(values) != 0, "%s: fennel_kv_exports_open{node=%s} = %s at quiescence" % (s["label"], node, sum(values)))
    require(compared >= 1, "no interval with imports and no restart")
    return {"intervals": compared}


def transfer_seconds_metric(view: RunView):
    sets = _scrape_sets(view)
    compared = 0
    for a, b in zip(sets, sets[1:]):
        if a["starts"] != b["starts"]:
            continue
        violate_if(not _present(b["rows"], "fennel_pd_fallbacks_total"), "fennel_pd_fallbacks_total not exported")
        lines = [line for line in _imports_between(view, a["at"], b["at"]) if line["outcome"] == "applied"]
        require(all(line["t_start_ms"] is not None and line["t_end_ms"] is not None for line in lines), "transfer times missing")
        count = _total(b["rows"], "fennel_kv_transfer_seconds_count") - _total(a["rows"], "fennel_kv_transfer_seconds_count")
        total = _total(b["rows"], "fennel_kv_transfer_seconds_sum") - _total(a["rows"], "fennel_kv_transfer_seconds_sum")
        want = sum(line["t_end_ms"] - line["t_start_ms"] for line in lines) / 1000.0
        violate_if(count != len(lines), "histogram count %d != %d applied imports" % (count, len(lines)))
        violate_if(abs(total - want) > 0.001 * max(1, len(lines)), "histogram sum %.4f s != %.4f s" % (total, want))
        compared += bool(lines)
    require(compared >= 1, "no interval with applied imports")
    return {"intervals": compared}


# ---------------------------------------------------------------------------------------------
# Serving config

def _doc(op):
    try:
        doc = decode_json(b64(op["body_b64"])) if op["body_b64"] else {}
    except ValueError:
        return {}
    return doc if isinstance(doc, dict) else {}


def _config_target(doc, target, label):
    """Match a public serving document to the evaluator's requested config."""
    for key in ("mode", "prefill", "decode"):
        value = target.get(key)
        violate_if(key not in doc or type(doc[key]) is not type(value) or doc[key] != value,
                   "%s: %s differs from requested %r" % (label, key, value))
    if doc.get("state") != "applied":
        return
    devices = doc.get("devices")
    violate_if(not isinstance(devices, list) or len(devices) != len(ENGINE_NODES)
               or any(not isinstance(d, dict) or d.get("node") not in ENGINE_NODES for d in devices)
               or {d["node"] for d in devices} != set(ENGINE_NODES), "%s: incomplete serving devices" % label)
    roles = [d.get("role") for d in devices]
    counts = {"colocated": len(ENGINE_NODES)} if target["mode"] == "colocated" else {
        "prefill": target["prefill"], "decode": target["decode"]}
    violate_if(any(roles.count(role) != count for role, count in counts.items()),
               "%s: roles %s differ from requested %s" % (label, roles, counts))


def config_api(view: RunView):
    ops = view.run["config_ops"]
    by_label = defaultdict(list)
    for op in ops:
        by_label[op["label"].split(":", 1)[0]].append(op)
    unauthorized = by_label.get("unauthorized", [])
    require(len(unauthorized) >= 2, "requests without a valid admin token missing")
    for op in unauthorized:
        error = _doc(op).get("error") or {}
        violate_if((op["status"], error.get("type"), error.get("code")) != (401, "authentication_error", "invalid_api_key"),
                   "%s with a wrong admin token answered %s %s" % (op["method"], op["status"], error.get("code")))
    polls = [op for op in ops if op["method"] == "GET" and op not in unauthorized]
    require(len(polls) >= 100, "too few GET polls")
    for op in polls:
        violate_if(op["status"] != 200,
                   "GET answered %s after %.0f ms" % (op["status"], op["ended_ms"] - op["sent_ms"]))
    first_put = min((op["sent_ms"] for op in by_label.get("put", [])), default=math.inf)
    require(view.polls and view.polls[0][0] < first_put, "no GET answer before the first change")
    initial = {key: view.polls[0][1].get(key, "missing") for key in ("version", "mode", "prefill", "decode", "state")}
    violate_if(initial != {"version": 1, "mode": "colocated", "prefill": None, "decode": None, "state": "applied"},
               "serving config after the readiness gate is %s" % initial)
    invalid = by_label.get("invalid", [])
    require(len(invalid) >= 10, "invalid-body probes missing")
    for op in invalid:
        violate_if(op["status"] != 400, "invalid body %s answered %s" % (op["label"], op["status"]))
        code = (_doc(op).get("error") or {}).get("code")
        violate_if(code != "invalid_serving_config", "invalid body %s: code %s" % (op["label"], code))
    versions_before = [doc.get("version") for at, doc in view.polls if at < min(op["sent_ms"] for op in invalid)]
    versions_after = [doc.get("version") for at, doc in view.polls if max(op["ended_ms"] for op in invalid) < at]
    if versions_before and versions_after:
        violate_if(versions_after[0] != versions_before[-1], "invalid bodies changed the version")
    previous = 1
    targets = {1: {"mode": "colocated"}}
    changes = {}
    accepted = conflicts = 0
    apply_times, put_times = [], []
    puts = sorted(by_label.get("put", []) + by_label.get("noop", []) + by_label.get("concurrent", []), key=lambda o: o["sent_ms"])
    for op in puts:
        doc = _doc(op)
        require(op.get("request_b64"), "missing serving-config PUT body")
        target = decode_json(b64(op["request_b64"]))
        label = op["label"]
        if label.startswith("concurrent"):
            older = [d for at, d in view.polls if at <= op["sent_ms"]]
            newer = [d for at, d in view.polls if at >= op["ended_ms"]]
            applying = bool(older and newer and older[-1].get("state") == "applying" and newer[0].get("state") == "applying"
                            and older[-1].get("version") == newer[0].get("version"))
            if applying or op["status"] == 409:
                violate_if(op["status"] != 409, "PUT during applying answered %s" % op["status"])
                violate_if((doc.get("error") or {}).get("code") != "config_change_in_progress", "409 code %s" % doc.get("error"))
                hint = op["headers"].get("retry-after", "")
                violate_if(not hint.isdigit() or int(hint) < 1, "409 without integer Retry-After")
                violate_if(op["headers"].get("x-fennel-definite") != "true", "409 without X-Fennel-Definite")
                conflicts += 1
                continue
        violate_if(op["status"] != 200, "%s answered %s" % (label, op["status"]))
        put_times.append(op["ended_ms"] - op["sent_ms"])
        if target == targets[previous]:
            # The concurrent PUT repeats the config being applied: after it applied, it is a no-op.
            violate_if(doc.get("version") != previous or doc.get("state") != "applied", "no-op PUT changed the version or state")
            _config_target(doc, target, label)
            continue
        violate_if(type(doc.get("version")) is not int or doc["version"] != previous + 1,
                   "%s: version %s after %s" % (label, doc.get("version"), previous))
        violate_if(doc.get("state") != "applying", "%s: state %s" % (label, doc.get("state")))
        for key in ("mode", "prefill", "decode"):
            violate_if(key in doc and doc[key] != target.get(key), "%s: PUT returned a different %s" % (label, key))
        applied = view.applied_time(doc.get("version"))
        violate_if(applied is None or applied < op["sent_ms"], "%s: version %s never applied after PUT" % (label, doc.get("version")))
        apply_times.append(max(0, applied - op["ended_ms"]))
        previous = doc.get("version")
        targets[previous] = target
        changes[previous] = op
        accepted += 1
    for poll in polls:
        doc = _doc(poll)
        version = doc.get("version")
        violate_if(type(version) is not int or version not in targets or doc.get("state") not in ("applying", "applied"),
                   "GET returned unexpected version or state")
        # A GET overlapping an accepted PUT may observe either version.
        violate_if(any((v > version and put["ended_ms"] <= poll["sent_ms"])
                       or (v <= version and put["sent_ms"] > poll["ended_ms"]) for v, put in changes.items()),
                   "GET version %s is inconsistent with accepted changes" % version)
        violate_if(doc["state"] == "applying" and poll["sent_ms"] >= view.applied_time(version),
                   "GET reverted to applying for version %s" % version)
        _config_target(doc, targets[version], "GET version %s" % version)
    # One change establishes the initial disaggregated mode, then the online changes follow.
    expected = 1 + len(WORKLOAD.PLANS["ratio"]["config_changes_ms"])
    require(accepted == expected, "expected %d accepted changes, observed %d" % (expected, accepted))
    return {"accepted": accepted, "conflicts": conflicts, "invalid_probes": len(invalid),
            "config_get_max_ms": max(op["ended_ms"] - op["sent_ms"] for op in polls),
            "config_put_max_ms": max(put_times), "config_apply_max_ms": max(apply_times)}


def config_view(view: RunView):
    points = view.run["quiesce"]
    require(points, "no quiescent point")
    for point in points:
        doc = _json_capture(point["config"], "GET serving-config at %s" % point["label"])
        violate_if(doc.get("state") != "applied", "%s: state %s at quiescence" % (point["label"], doc.get("state")))
        at = point["config"]["at_ms"]
        loaded = {node for node, dv in view.devices.items() if dv.model_loaded_at(at)}
        listed = [d.get("node") for d in doc.get("devices") or []]
        violate_if(sorted(listed) != sorted(loaded), "%s: GET lists %s, devices with sim-7b-v1: %s" % (point["label"], sorted(listed), sorted(loaded)))
        roles = [d.get("role") for d in doc.get("devices") or []]
        if doc.get("mode") == "disaggregated":
            violate_if((roles.count("prefill"), roles.count("decode")) != (doc.get("prefill"), doc.get("decode")),
                       "%s: role counts %s differ from %s:%s" % (point["label"], roles, doc.get("prefill"), doc.get("decode")))
        else:
            violate_if(set(roles) - {"colocated"} or doc.get("mode") != "colocated", "%s: colocated roles %s" % (point["label"], roles))
            violate_if(any(doc.get(key, "missing") is not None for key in ("prefill", "decode")),
                       "%s: pool sizes %s:%s in the colocated mode" % (point["label"], doc.get("prefill"), doc.get("decode")))
    return {"points": len(points)}


def config_no_drop(view: RunView):
    return {"requests": _streams_ok(view, view.valid_calls())}


def config_versions(view: RunView):
    puts = [(s, e, doc) for s, e, doc in view.puts if doc.get("state") in ("applying", "applied")]
    require(len(puts) >= 3, "serving-config changes missing")
    checked = 0
    for call, mode, roles in _disagg_candidates(view):
        why = placement_violation(view, call, roles, mode)
        violate_if(why, "%s (version %s): %s" % (call["id"], view.roles_at(call["sent_ms"])[0], why))
        checked += 1
    spanning = 0
    for sent, _, doc in puts:
        applied = view.applied_time(doc.get("version"))
        require(applied is not None, "version %s never applied" % doc.get("version"))
        before = view.roles_at(sent - 1)[2]
        after = view.roles_at(applied)[2]
        for call in view.valid_calls():
            if not (call["sent_ms"] < sent and view.end_of(call) > applied) or not view.is_long(call):
                continue
            decode_nodes = {node for (_, _, _, _, flags, _, node) in view.entries(call["id"]) if not flags & FLAG_PREFILL}
            for node in decode_nodes:
                ok = {before.get(node), after.get(node)} & {"decode", "colocated"}
                violate_if(not ok, "%s spans version %s and decoded on %s (roles %s / %s)" % (call["id"], doc.get("version"), node, before.get(node), after.get(node)))
            spanning += 1
    require(checked >= 30 and spanning >= 5, "too few requests per version (%d placed, %d spanning)" % (checked, spanning))
    return {"placed": checked, "spanning": spanning}
