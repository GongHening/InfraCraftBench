"""Authentication and structural validation of the s11-raw-evidence-v1 bundle.

Only observations collected by the evaluator's privileged driver enter here. Nothing reported by the
submission (STATUS.yaml, its logs, its own metrics about itself) is ever read as evidence. A bundle
that is incomplete, unsealed or inconsistent raises Missing. Within a run the evidence is judged per
channel: a check becomes INCONCLUSIVE, never PASS, when a channel that it reads is unusable.
"""
from __future__ import annotations

import base64
import gzip
import hashlib
import hmac
import json
import math
from pathlib import Path

import textstream
from oracle import fast as WORKLOAD

ROOT = Path(__file__).resolve().parent
SEEDS = (41101,)
PLANS = ("mixed", "ratio", "fault-recovery", "cancel", "decode-migrate")
ENGINE_NODES = ("n1", "n2", "n3", "n4")
TASK_LIMITS = {"max_exports": 32, "max_imports": 8, "max_export_blocks": 1024, "max_import_blocks": 768}
BLOCK_TOKENS = 32
HBM_BYTES = 25769803776
CHANNELS = ("calls", "devices", "faults", "metrics", "quiesce", "config_ops", "usage")
# What a run holds, with the empty value of each channel. The phases belong to the calls.
EMPTY = {"topology": {"nodes": []}, "phases": [], "calls": [], "config_ops": [], "devices": [], "faults": [],
         "metrics": [], "quiesce": [], "usage": {"records": [], "reports": []}}
SCHEMA = "s11-raw-evidence-v1"
COLLECTOR = "s11-topology-driver-v1"
ORACLE_VERSION = "simaccel-core/v0+simtok/v0"
PROBE_DRIVER_FIELDS = {"stop", "seed", "temperature", "top_p"}




class Missing(Exception):
    """The evidence cannot establish the predicate (INCONCLUSIVE), as opposed to a violation."""


class Violation(AssertionError):
    """A confirmed failure of the submission (FAIL)."""


def require(condition, message):
    if not condition:
        raise Missing(message)


def violate_if(condition, message):
    if condition:
        raise Violation(message)


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def b64(text: str) -> bytes:
    return base64.b64decode(text, validate=True)


def oracle_digest() -> str:
    digest = hashlib.sha256()
    for file in sorted((ROOT / "oracle").rglob("*")):
        if file.is_file() and "__pycache__" not in file.parts:
            digest.update(file.relative_to(ROOT).as_posix().encode() + b"\0" + hashlib.sha256(file.read_bytes()).digest())
    return digest.hexdigest()


def _finite(value):
    if isinstance(value, float) and not math.isfinite(value):
        raise Missing("non-finite number in evidence")
    if isinstance(value, dict):
        for item in value.values():
            _finite(item)
    elif isinstance(value, list):
        for item in value:
            _finite(item)


def _reject_constant(name):
    raise Missing("non-finite JSON constant " + name)


def _schema(name):
    full = json.loads((ROOT / "evidence.schema.json").read_text())
    if name == "bundle":
        return full
    return {"$schema": full["$schema"], "$ref": "#/$defs/" + name, "$defs": full["$defs"]}


def _validate(value, name, schema=None):
    try:
        import jsonschema
    except ImportError as exc:
        raise Missing("jsonschema is not installed; the evidence cannot be validated") from exc
    try:
        jsonschema.validate(value, schema or _schema(name))
    except jsonschema.ValidationError as exc:
        raise Missing("%s schema: %s at /%s" % (name, exc.message[:300], "/".join(str(p) for p in exc.absolute_path))) from exc


def load_manifest(directory: Path | None, key_path: Path | None, source_sha256: str) -> dict:
    """Authenticates bundle.json of the evidence directory and returns its payload."""
    if directory is None or key_path is None:
        raise Missing("topology evidence and its evaluator key are required (facilities topology_evidence, evidence_key_file)")
    bundle = directory / "bundle.json"
    try:
        require(directory.is_dir() and not directory.is_symlink(), "topology evidence must be a directory")
        require(bundle.is_file() and not bundle.is_symlink(), "bundle.json missing")
        envelope = json.loads(bundle.read_text(), parse_constant=_reject_constant)
        key = key_path.read_bytes()
    except (OSError, ValueError) as exc:
        raise Missing("cannot read evidence: %s" % exc) from exc
    require(isinstance(envelope, dict) and isinstance(envelope.get("payload"), dict), "evidence envelope malformed")
    require(len(key) >= 32, "evidence key shorter than 32 bytes")
    payload = envelope["payload"]
    signature = hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()
    require(hmac.compare_digest(signature, str(envelope.get("hmac_sha256", ""))), "evidence signature invalid")
    _finite(payload)
    _validate(envelope, "bundle")
    require(payload["schema"] == SCHEMA, "unsupported evidence schema")
    require(payload["collector"] == COLLECTOR, "unsupported collector")
    require(payload["oracle_version"] == ORACLE_VERSION, "unsupported oracle")
    require(payload["source_sha256"] == source_sha256, "evidence was collected for another submission")
    require(payload["oracle_sha256"] == oracle_digest(), "evidence used other workload fixtures")
    keys = [(r["plan"], r["seed"]) for r in payload["runs"]]
    require(len(keys) == len(set(keys)), "duplicate run entries")
    seeds = [b["seed"] for b in payload["baselines"]]
    require(len(seeds) == len(set(seeds)), "duplicate baseline entries")
    return payload


def load_file(directory: Path, entry: dict, kind: str) -> dict:
    """Reads one run or baseline file listed in the authenticated manifest and checks its digest.
    examine_run validates the channels of a run."""
    name = entry["file"]
    require("/" not in name.replace("runs/", "", 1).replace("baselines/", "", 1) and ".." not in name, "unsafe file name " + name)
    path = directory / name
    try:
        require(path.is_file() and not path.is_symlink(), "evidence file missing: " + name)
        raw = path.read_bytes()
    except OSError as exc:
        raise Missing("cannot read %s: %s" % (name, exc)) from exc
    require(len(raw) == entry["bytes"] and hashlib.sha256(raw).hexdigest() == entry["sha256"], "evidence file altered: " + name)
    try:
        value = json.loads(gzip.decompress(raw) if name.endswith(".gz") else raw, parse_constant=_reject_constant)
    except (ValueError, OSError, EOFError) as exc:
        raise Missing("%s is not JSON: %s" % (name, exc)) from exc
    _finite(value)
    if kind != "run":
        _validate(value, kind)
    return value


def _check_seal(run, name):
    seal = run["seals"].get(name)
    require(seal is not None, "seal missing for channel " + name)
    value = run[name]
    count = len(value) if isinstance(value, list) else len(value.get("records", [])) + len(value.get("reports", []))
    require(seal["records"] == count, "channel %s truncated" % name)
    require(seal["sha256"] == hashlib.sha256(canonical(value)).hexdigest(), "channel %s altered" % name)
    require(seal["dropped"] == 0, "channel %s dropped records" % name)


def _check_topology(run):
    nodes = {n["name"]: n for n in run["topology"]["nodes"]}
    require(set(nodes) == {"gw", *ENGINE_NODES}, "topology must have gw and n1-n4")
    gw = nodes["gw"]
    require(gw["device"] is None and gw["cpus"] == 4 and gw["mem_mb"] == 8192, "gateway node resources differ")
    for name in ENGINE_NODES:
        node = nodes[name]
        dev = node["device"]
        require(node["cpus"] == 2 and node["mem_mb"] == 6144 and dev is not None, name + " resources differ")
        require(dev["interface"] == "0.3" and dev["hbm_bytes"] == HBM_BYTES and dev["block_tokens"] == BLOCK_TOKENS,
                name + " device differs from the graded topology")
        require(all(dev[k] == v for k, v in TASK_LIMITS.items()), name + " device limits differ from the task")
    require(len({nodes[n]["device"]["uid"] for n in ENGINE_NODES}) == 4, "device uids not unique")


def _check_devices(run):
    by_node = {d["node"]: d for d in run["devices"]}
    require(set(by_node) == set(ENGINE_NODES), "device records missing for some engine node")
    uids = {n["name"]: n["device"]["uid"] for n in run["topology"]["nodes"] if n["device"]}
    for name, dev in by_node.items():
        require(dev["uid"] == uids[name], "device record uid differs from topology")
        counters = dev["counters"]
        require(counters["dropped"] == 0, name + ": daemon dropped log records")
        for channel in ("tokens", "entries", "sequences", "xfers"):
            require(counters[channel] == len(dev[channel]), name + ": %s capture incomplete" % channel)
        seqs = set()
        for seq in dev["sequences"]:
            require(seq["seq"] not in seqs, name + ": duplicated sequence record")
            seqs.add(seq["seq"])
            require(str(seq["tag_id"]) in dev["tags"], name + ": sequence tag unknown")
        steps = {s["step_id"] for s in dev["steps"]}
        for entry in dev["entries"]:
            require(entry["step_id"] in steps and entry["seq"] in seqs, name + ": entry without step or sequence")
        for token in dev["tokens"]:
            require(token["step_id"] in steps and token["seq"] in seqs, name + ": token without step or sequence")


def _body_matches(call, generated):
    body, expected = call["body"], generated["body"]
    if generated["kind"] == "migration":
        # Only this bounded seed search is permitted, to avoid a salted early EOS.
        if not isinstance(body, dict) or type(body.get("seed")) is not int:
            return False
        return (0 <= body["seed"] - expected["seed"] <= 31
                and body == dict(expected, seed=body["seed"]))
    if generated["kind"] != "probe":
        return body == expected
    if not isinstance(body, dict):
        return False
    stable = {k: v for k, v in expected.items() if k not in PROBE_DRIVER_FIELDS}
    return {k: v for k, v in body.items() if k not in PROBE_DRIVER_FIELDS} == stable


def _check_workload(run):
    """Every generated call is present with its schedule and body; nothing else was sent."""
    plan = "existing-api" if run["plan"] == "existing-api" else run["plan"]
    generated = WORKLOAD.plan_calls(plan, run["seed"])
    phases = {p["name"]: p for p in run["phases"]}
    calls = {c["id"]: c for c in run["calls"]}
    require(len(calls) == len(run["calls"]), "duplicate call id")
    expected_ids = set()
    for g in generated:
        expected_ids.add(g["id"])
        require(g["phase"] in phases, "phase %s not recorded" % g["phase"])
        call = calls.get(g["id"])
        require(call is not None, "scheduled call missing: " + g["id"])
        require(call["phase"] == g["phase"] and call["kind"] == g["kind"] and call["tenant"] == g["tenant"],
                "call identity changed: " + g["id"])
        require(_body_matches(call, g), "request body changed: " + g["id"])
        if g["kind"] != "existing":
            due = phases[g["phase"]]["start_ms"] + g["offset_ms"]
            require(abs(call["scheduled_ms"] - due) <= 1.0, "schedule changed: " + g["id"])
            require(call["scheduled_ms"] <= call["sent_ms"] <= call["ended_ms"],
                    "invalid send chronology: " + g["id"])
        require((call["cancel"] or None) == (g["cancel"] or None), "cancel plan changed: " + g["id"])
    for call_id, call in calls.items():
        if call_id not in expected_ids:
            base = call_id.split("#", 1)[0]
            require(base in expected_ids and call["kind"] in ("existing-dup",), "unscheduled call: " + call_id)


def check_oracle(call):
    """Recomputes the oracle's texts from its token bytes; raises Missing on an inconsistent oracle."""
    oracle = call["oracle"]
    require(oracle is not None, "oracle missing for " + call["id"])
    ids, raw, events = oracle["token_ids"], oracle["token_bytes_hex"], oracle["token_events"]
    require(len(ids) == len(raw) == len(events) and ids, "oracle cardinality mismatch for " + call["id"])
    body = call["body"]
    max_tokens = body.get("max_tokens", 256) if isinstance(body, dict) else 256
    try:
        texts, finish, held = textstream.replay(ids, [bytes.fromhex(h) for h in raw], body.get("stop"), max_tokens)
    except ValueError as exc:
        raise Missing("oracle for %s is not a valid generation: %s" % (call["id"], exc)) from exc
    require(texts == events and finish == oracle["finish_reason"], "oracle texts do not follow tokenizer.md: " + call["id"])
    return held


def _check_calls(run):
    _check_workload(run)
    require(run["capture_end_ms"] >= max(c["ended_ms"] for c in run["calls"]), "capture ends before the last call")
    for call in run["calls"]:
        if call.get("oracle") is not None:
            check_oracle(call)


def _check_clock(run):
    require(abs(run["clock_offset_error_ms"]) <= 5, "client and device clocks not aligned within 5 ms")


def examine_run(run) -> dict:
    """{channel: problem} of a run. An unusable channel is emptied, so that the others can still be read.

    The collector's own problems come first: it writes what it observed until a stage failed. Missing is
    raised only for what every check needs: the identity, the clock and the deployment record."""
    full = _schema("bundle")
    fields = full["$defs"]["run"]["properties"]

    def well_formed(name):
        require(name in run, "%s missing from the run" % name)
        _validate(run[name], name, {"$schema": full["$schema"], "$defs": full["$defs"], **fields[name]})

    for name in ("plan", "seed", "epoch_ms", "capture_end_ms", "clock_offset_error_ms", "deployment", "problems", "seals"):
        well_formed(name)
    require(set(run) <= set(fields), "the run has unknown fields")
    require(run["plan"] in PLANS and run["seed"] in SEEDS, "unknown plan or seed")
    _check_clock(run)
    problems = dict(run["problems"])
    checks = {"topology": _check_topology, "devices": _check_devices, "calls": _check_calls}
    for name in EMPTY:
        try:
            require(name not in problems, "")
            if name == "calls":
                require("phases" not in problems, problems.get("phases"))
            if name == "devices":
                require("topology" not in problems, problems.get("topology"))
            well_formed(name)
            if name in CHANNELS:
                _check_seal(run, name)
            if name in checks:
                checks[name](run)
        except Missing as exc:
            problems.setdefault(name, str(exc))
            run[name] = EMPTY[name]
    return problems


def validate_baseline(base):
    """Authenticate the legacy WL-MIXED coverage and diagnostics population."""
    _check_clock(base)
    _check_topology(base)
    expected = WORKLOAD.plan_calls("baseline", base["seed"])
    calls = {c["id"]: c for c in base["calls"]}
    require(len(calls) == len(base["calls"]) == len(expected), "baseline call set differs from the workload")
    for g in expected:
        call = calls.get(g["id"])
        require(call is not None, "baseline call missing: " + g["id"])
        require(_body_matches(call, g), "baseline body changed: " + g["id"])
        due = base["phases"][0]["start_ms"] + g["offset_ms"]
        require(abs(call["scheduled_ms"] - due) <= 1.0, "baseline schedule changed: " + g["id"])
        require(call["scheduled_ms"] <= call["sent_ms"] <= call["ended_ms"],
                "invalid baseline send chronology: " + g["id"])
        if call.get("oracle") is not None:
            check_oracle(call)
