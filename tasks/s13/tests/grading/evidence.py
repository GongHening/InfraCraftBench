"""Authentication, structural validation and indexing of s13-raw-evidence-v1.

Only evaluator-captured observations enter this module. Nothing the submission reports
about itself (STATUS.yaml, its metrics as claims, its logs) is read here as a decision.
"""
import base64
import gzip
import hashlib
import hmac
import importlib.util
import json
from bisect import bisect_right
from collections import defaultdict
from pathlib import Path

import simtok_ref
from common import ROOT, Missing, Violation, canonical, evaluator_digest, finite, require

CHANNELS = ("calls", "wire", "sequences", "device_loads", "device_epochs", "device_stats", "faults",
            "fault_samples", "control", "placement", "metrics", "usage_queries", "ledger_snapshots",
            "engine_starts", "record_queries", "router_restarts", "probes", "adapters")
DURATION = {"canary-rollback": 720000, "full-rollout-slow": 600000}
TRANSITIONS = {"canary-rollback": (("create", 120000), ("weight", 240000), ("rollback", 420000)),
               "full-rollout-slow": (("create", 120000), ("weight", 240000), ("finalize", 360000))}
WEIGHTS = {"canary-rollback": (20, 50), "full-rollout-slow": (25, 100)}
# The transition that ends the rollout of the recovery subtrial.
ENDING = {"canary-rollback": "rec-finalize", "full-rollout-slow": "rec-rollback"}
HBM_BYTES = 51539607552
SLOW_PROBES = range(165000, 375001, 5000)
PHASES = ("main", "existing-api", "template-edge", "tenant-scope", "stop-strings", "billing-retry")
CONTROL_PHASES = ("rec-transition", "rec-final")  # The other rec-* phases belong to edge-recovery.
# The observations each check depends on. A gap in any other observation leaves the check unaffected.
NEEDS = {
    "S13-REG-001": ("existing-api", "device", "oracle", "probes"),
    "S13-MIX-001": (*PHASES, "device", "probes"),
    "S13-ORC-001": (*PHASES, "engine-kill", "slowdown", "device", "oracle"),
    "S13-PRV-001": (*PHASES, "device"),
    "S13-TPL-001": ("template-edge", "device", "oracle"),
    "S13-STP-001": ("existing-api", "stop-strings", "device", "oracle", "probes"),
    "S13-PIN-001": PHASES,
    "S13-SPL-001": ("main", "rollout", "device", "create-time", "weight-time", "boundary-time"),
    "S13-STK-001": ("main", "rollout", "device", "boundary-time"),
    "S13-AFF-001": ("main", "engine-kill", "device"),
    "S13-RBK-001": ("main", "rollout", "engine-kill", "device", "boundary-time"),
    "S13-DRN-001": ("main", "rollout", "engine-kill", "polls", "device", "starts", "create-time"),
    "S13-RST-001": ("main", "rollout", "engine-kill", "polls", "device", "starts"),
    "S13-SLW-001": ("main", "slowdown", "device"),
    "S13-MEM-001": (*PHASES, "engine-kill", "device"),
    "S13-UNL-001": ("rollout", "polls", "device", "boundary-time"),
    "S13-BIL-001": (*PHASES, "control-recovery", "engine-kill", "billing-fault", "device", "oracle", "ledger"),
    "S13-MET-001": ("main", "oracle", "device"),
    "S13-NAM-001": ("main", "rollout", "polls", "billing-retry", "ledger"),
    "S13-CTL-001": ("rollout", "polls", "probes"),
    "S13-RPL-001": ("replay", "device", "oracle", "ledger"),
    "S13-RTR-001": ("edge-recovery", "device"),
    "S13-BIL-003": ("edge-recovery", "device", "oracle", "ledger"),
    "S13-CTL-002": ("control-recovery", "device", "starts"),
    "S13-MET-002": ("polls", "device"),
    "S13-DIAG-001": ("main", "engine-kill", "device"),
    "S13-DIAG-002": ("rollout", "polls", "boundary-time"),
}
ALIASES = ("sim-7b", "sim-7b:support")
# Cache scope per tenant (inventory config written by the evaluator: hooli has cache_group "hooli").
TENANT_SCOPE = {"acme": "acme", "globex": "globex", "hooli": "hooli"}

_spec = importlib.util.spec_from_file_location("s13_workload", ROOT / "oracle" / "workload.py")
WORKLOAD = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(WORKLOAD)


def accepted_time(row, epoch):
    """An accepted command takes effect within its own exchange, allowing the 5 ms clock error."""
    body = row["response_body"]
    if isinstance(body, dict) and 200 <= row["status"] < 300 and type(body.get("accepted_at_ms")) is int:
        at = body["accepted_at_ms"] - epoch
        if row["sent_ms"] - 5 <= at <= row["ended_ms"] + 5:
            return at
    return None


def observation(phase):
    """The name under which NEEDS lists a phase of the workload."""
    if phase.startswith("rpl-"):
        return "replay"
    if phase.startswith("rec-"):
        return "control-recovery" if phase in CONTROL_PHASES else "edge-recovery"
    return phase


def abort_limit(plan, call, oracle):
    """Shorten a planned cancellation only when the expected release would finish first."""
    desired = call.get("abort_after_events")
    if not desired:
        return None
    stable = WORKLOAD.PLANS[plan]["after_stable"]
    release = stable if call["phase"] == "billing-retry" else next(
        name for name in ("sim-7b-v1", "sim-7b-v2") if name != stable)
    entries = [row for row in oracle.values() if row["release"] == release]
    require(len(entries) == 1, "missing cancellation oracle for " + call["id"])
    return WORKLOAD.cancellation_limit(desired, len(entries[0]["token_ids"]))


def oracle_applicable(call, release):
    # These alias bodies are deliberately outside the old template's context.
    # No SimAccel generation is defined for that candidate.
    return not (call["phase"].startswith("rpl-") and release == "sim-7b-v1"
                and call["case"] in ("write-s", "retired-s", "replay-s", "too-long"))


def _reject_constant(name):
    raise Missing("non-finite JSON constant in evidence: " + name)


def load(path, key_path, source_hash):
    """Authenticates the envelope and returns {(plan, seed): run, or Missing for a malformed run}."""
    require(path is not None and key_path is not None, "signed topology evidence and evaluator key are required")
    key = Path(key_path).read_bytes()
    require(len(key) >= 32, "evidence key shorter than 32 bytes")
    try:
        envelope = json.loads(Path(path).read_text(), parse_constant=_reject_constant)
    except ValueError as error:
        raise Missing("evidence is not JSON: " + str(error)) from error
    require(isinstance(envelope, dict) and isinstance(envelope.get("payload"), dict), "malformed evidence envelope")
    mac = hmac.new(key, canonical(envelope["payload"]), hashlib.sha256).hexdigest()
    require(hmac.compare_digest(mac, str(envelope.get("hmac_sha256", ""))), "invalid evidence signature")
    try:
        import jsonschema
    except ImportError as error:
        raise Missing("jsonschema is not installed; schema-validated evidence cannot be used") from error
    schema = json.loads((ROOT / "evidence.schema.json").read_text())

    def validate(document, part):
        error = next(jsonschema.Draft202012Validator(part).iter_errors(document), None)
        require(error is None, "raw evidence schema: %s at %s" % (getattr(error, "message", ""), list(getattr(error, "path", []))))

    payload = envelope["payload"]
    observed = payload.get("runs")
    validate(dict(envelope, payload=dict(payload, runs=[])), schema)
    require(payload["source_sha256"] == source_hash, "evidence is for another submission")
    require(payload["evaluator_sha256"] == evaluator_digest(), "evidence was collected with other evaluator inputs")
    runs = {}
    for run in observed:
        ident = (run["plan"], run["seed"])
        require(ident not in runs, "duplicate plan/seed run")
        try:
            validate(run, {"$ref": "#/$defs/run", "$defs": schema["$defs"]})
            finite(run)
            runs[ident] = run
        except Missing as error:
            runs[ident] = error  # The other runs keep their evidence.
    return runs


def gunzip_b64(text):
    try:
        return gzip.decompress(base64.b64decode(text, validate=True))
    except (EOFError, ValueError, OSError) as error:
        raise Missing("undecodable captured body: " + str(error)) from error


def parse_body(status, headers, raw):
    """Parses one captured response body; never trusts SDK-side parsing."""
    out = {"status": status, "complete": False, "stream": False, "text": None, "events": [], "finish": None,
           "usage": None, "halyard": None, "error": None, "json": None,
           "model": None, "fingerprint": None, "id": None, "replay": headers.get("x-halyard-replay") == "true"}
    if status != 200:
        try:
            out["json"] = json.loads(raw)
            error = out["json"].get("error") if isinstance(out["json"], dict) else None
            out["error"] = error.get("code") if isinstance(error, dict) else None
        except ValueError:
            pass
        return out
    if "text/event-stream" not in headers.get("content-type", ""):
        try:
            obj = json.loads(raw)
            choice = obj["choices"][0]
            text, finish = choice["message"]["content"], choice["finish_reason"]
            if not isinstance(text, str) or finish not in ("stop", "length"):
                raise ValueError("invalid completion fields")
            out.update(json=obj, text=text, finish=finish, usage=obj.get("usage"), halyard=obj.get("halyard"),
                       model=obj.get("model"), fingerprint=obj.get("system_fingerprint"), id=obj.get("id"), complete=True)
        except (ValueError, KeyError, IndexError, TypeError):
            out["error"] = "malformed_json_body"
        return out
    out["stream"] = True
    blocks = raw.replace(b"\r\n", b"\n").split(b"\n\n")
    tail = blocks.pop()
    done, first = False, True
    for block in blocks:
        data = b"\n".join(line[5:].lstrip(b" ") for line in block.split(b"\n") if line.startswith(b"data:"))
        if not data:
            continue
        if done:
            out["error"] = "event_after_done"
            return out
        if data == b"[DONE]":
            done = True
            continue
        try:
            obj = json.loads(data)
        except ValueError:
            out["error"] = "malformed_event"
            return out
        if not isinstance(obj, dict):
            out["error"] = "malformed_event"
            return out
        if first:
            out["halyard"] = obj.get("halyard")
            first = False
        # halyard-api.md leaves open which events of a stream repeat these fields.
        for name, field in (("model", "model"), ("fingerprint", "system_fingerprint"), ("id", "id")):
            out[name] = out[name] or obj.get(field)
        if "error" in obj:
            error = obj["error"]
            out["error"] = (error.get("code") or "stream_error") if isinstance(error, dict) else "stream_error"
        if obj.get("usage"):
            out["usage"] = obj["usage"]
        choices = obj.get("choices", [])
        if not isinstance(choices, list):
            out["error"] = "malformed_event"
            return out
        for choice in choices:
            if not isinstance(choice, dict):
                out["error"] = "malformed_event"
                return out
            delta = choice.get("delta")
            if delta is None:
                delta = {}
            if (not isinstance(delta, dict)
                    or ("content" in delta and not isinstance(delta["content"], str))
                    or choice.get("finish_reason") not in (None, "stop", "length")):
                out["error"] = "malformed_event"
                return out
            finish = choice.get("finish_reason")
            if finish:
                if out["finish"] is not None or delta.get("content", "") != "":
                    out["error"] = "malformed_event"
                    return out
                out["finish"] = finish
            elif "content" in delta and "role" not in delta:
                if out["finish"] is not None:
                    out["error"] = "malformed_event"
                    return out
                out["events"].append(delta["content"])
    out["text"] = "".join(out["events"])
    out["complete"] = done and out["finish"] is not None and out["error"] is None and not tail.strip()
    return out


class View:
    """Indexed, validated observations of one (plan, seed) run."""

    def __init__(self, run, vocab, catalog):
        self.run, self.vocab, self.catalog = run, vocab, catalog
        self.plan, self.seed = run["plan"], run["seed"]
        self.gaps = dict(run["gaps"])  # observation: reason
        self._validate_channels()
        self.calls = {c["id"]: c for c in run["calls"]}
        require(len(self.calls) == len(run["calls"]), "duplicate call id")
        self.legs = defaultdict(list)
        wire_ids = {leg["id"] for leg in run["wire"]}
        require(len(wire_ids) == len(run["wire"]), "duplicate wire leg id")
        for leg in run["wire"]:
            if leg["call_id"] not in self.calls:
                continue  # A request that no planned call made.
            require(leg["sent_ms"] <= leg["ended_ms"], "wire leg time order")
            if leg["first_event_ms"] is not None:
                require(leg["first_byte_ms"] is not None and
                        leg["sent_ms"] <= leg["first_byte_ms"] <= leg["first_event_ms"] <= leg["ended_ms"],
                        "wire first event time order")
            self.legs[leg["call_id"]].append(leg)
        for rows in self.legs.values():
            rows.sort(key=lambda leg: (leg["attempt"], leg["sent_ms"]))
        self.devices = {}
        for node in run["topology"]:
            if node["device"] is not None:
                self.devices[node["name"]] = node
        self.by_tag = defaultdict(list)
        self.by_device = defaultdict(list)
        seen = set()
        for seq in run["sequences"]:
            ident = (seq["device"], seq["incarnation"], seq["epoch"], seq["seq"])
            if ident in seen or seq["device"] not in self.devices:
                self.gaps.setdefault("device", "duplicate sequence or unknown device")
            seen.add(ident)
            times = [t[2] for t in seq["tokens"]]
            if times != sorted(times):
                self.gaps.setdefault("device", "token times out of order")
            self.by_tag[seq["tag"]].append(seq)
            self.by_device[seq["device"]].append(seq)
        for rows in list(self.by_tag.values()) + list(self.by_device.values()):
            rows.sort(key=lambda s: s["opened_ms"])
        self.loads = defaultdict(list)
        for event in sorted(run["device_loads"], key=lambda e: e["at_ms"]):
            self.loads[event["device"]].append(event)
        self._parsed = {}
        self._prompts = {}
        self._validate_topology()
        self._observe("device", self._validate_counters)
        self._validate_workload()
        self._observe("engine-kill" if self.plan == "canary-rollback" else "slowdown", self._validate_main_fault)
        self._observe("billing-fault", self._validate_billing_fault)
        self._observe("replay", self._validate_replay_fault)
        self._observe("edge-recovery", self._validate_edge_faults)
        self._observe("control-recovery", self._validate_control_faults)
        self.times = {}
        self._observe("rollout", self._transitions)
        self.times["kill"] = next((f["started_ms"] for f in run["faults"] if f["scope"] == "main" and f["kind"] == "SIGKILL"), None)

    def _observe(self, observation, validate, *args):
        try:
            validate(*args)
        except (Missing, KeyError, TypeError, ValueError, IndexError) as error:
            self.gaps.setdefault(observation, "%s: %s" % (type(error).__name__, error))

    def missing(self, identifier):
        """Why the check cannot be decided from this run, or None."""
        return "; ".join("%s: %s" % (name, self.gaps[name]) for name in NEEDS[identifier] if name in self.gaps) or None

    # ------------------------------------------------------------------ validation
    def _validate_channels(self):
        run = self.run
        require(run["duration_ms"] == DURATION[run["plan"]], "trial duration differs from the plan")
        require(abs(run["clock_offset_error_ms"]) <= 5, "clock offset error above 5 ms")
        require(run["capture_begin_ms"] <= 0 and run["capture_end_ms"] >= run["duration_ms"], "capture does not cover the trial")
        for name in CHANNELS:
            seal = run["channel_seals"][name]
            rows = run[name]
            require(seal["records"] == len(rows), "channel %s truncated" % name)
            require(seal["sha256"] == hashlib.sha256(canonical(rows)).hexdigest(), "channel %s altered" % name)
            require(seal["dropped"] == 0, "channel %s dropped records" % name)

    def _validate_topology(self):
        nodes = {n["name"]: n for n in self.run["topology"]}
        require(len(nodes) == len(self.run["topology"]), "duplicate topology node")
        require(set(nodes) == {"edge", "r1", "r2", "r3", "r4"}, "graded topology node names differ")
        require(nodes["edge"]["device"] is None and nodes["edge"]["cpus"] == 4 and nodes["edge"]["mem_mb"] == 8192,
                "edge node resources differ")
        for name in ("r1", "r2", "r3", "r4"):
            node = nodes[name]
            device = node["device"] or {}
            require(node["cpus"] == 2 and node["mem_mb"] == 6144, "replica resources differ")
            require(device.get("hbm_bytes") == HBM_BYTES and device.get("block_tokens") == 16
                    and device.get("lora_slots") == 8 and device.get("kv_transfer") is False
                    and device.get("simaccel_version") == "0.3", "replica device differs from the topology")

    def _validate_counters(self):
        counters = {c["device"]: c for c in self.run["device_counters"]}
        require(len(counters) == len(self.run["device_counters"]), "duplicate device counter")
        require(set(counters) == set(self.devices), "device counters incomplete")
        for device, counter in counters.items():
            rows = self.by_device[device]
            require(counter["log_dropped"] == 0, "daemon dropped audit records on " + device)
            require(counter["opened_end"] - counter["opened_start"] == len(rows), "sequence capture incomplete on " + device)
            require(counter["sampled_end"] - counter["sampled_start"] == sum(len(s["tokens"]) for s in rows),
                    "token capture incomplete on " + device)

    def _validate_workload(self):
        planned = defaultdict(dict)
        for call in (*WORKLOAD.main_trial(self.seed, self.plan), *WORKLOAD.subtrials(self.seed, self.plan)):
            planned[call["phase"]][call["id"]] = call
        observed = defaultdict(set)
        for call in self.run["calls"]:
            observed[call["phase"]].add(call["id"])
        require(set(observed) <= set(planned), "calls of an unknown phase")
        for phase, calls in planned.items():
            self._observe(observation(phase), self._validate_phase, phase, calls, observed[phase])

    def _validate_phase(self, phase, planned, observed):
        require(set(planned) == observed, "missing or substituted workload calls")
        starts = self.run["subtrial_starts_ms"]
        for ident, expected in planned.items():
            call = self.calls[ident]
            if "scheduled_ms" in expected:
                at = expected["scheduled_ms"]
            else:
                require(phase in starts, "subtrial start missing: " + phase)
                require(starts[phase] >= self.run["duration_ms"], "subtrial overlaps the main trial")
                at = starts[phase] + expected["offset_ms"]
            require(abs(call["scheduled_ms"] - at) <= 0.01, "changed schedule: " + ident)
            require(call["scheduled_ms"] <= call["started_ms"], "call started before its schedule: " + ident)
            require(call["started_ms"] <= call["finished_ms"] <= self.run["capture_end_ms"], "call time order: " + ident)
            if WORKLOAD.drain_probe(expected):
                variant = call["extra"].get("drain_variant")
                require(type(variant) is int and 0 <= variant < WORKLOAD.DRAIN_VARIANTS,
                        "invalid drain variant: " + ident)
                expected = dict(expected, body=WORKLOAD.drain_body(expected["body"], variant))
                require(any(r["release"] == "sim-7b-v1" and len(r["token_ids"]) == WORKLOAD.DRAIN_TOKENS
                            for r in call["oracle"].values()), "drain oracle stopped early: " + ident)
            for name in ("phase", "case", "session", "tenant", "sdk", "model", "key", "request_id", "body"):
                require(call[name] == expected[name], "changed workload field %s: %s" % (name, ident))
            require(call["transport"] == expected.get("transport", "sdk"), "changed transport: " + ident)
            require(call["abort_after_events"] == abort_limit(self.plan, expected, call["oracle"]),
                    "changed abort rule: " + ident)
            # An SDK call without a result is a failed call. The evaluator makes the direct calls itself.
            require(call["transport"] == "sdk" or call["http_result"] is not None, "direct HTTP result missing: " + ident)
            for candidate in self.candidates(call):
                if candidate not in call["oracle"]:
                    self.gaps.setdefault("oracle", "oracle candidate missing for %s: %s" % (ident, candidate))

    def _validate_main_fault(self):
        selected = self.run["selected"]
        faults = self.run["faults"]
        main = [f for f in faults if f["scope"] == "main"]
        if self.plan == "canary-rollback":
            require(selected["killed_replica"] == "r%d" % (1 + self.seed % 4), "killed replica not seed-selected")
            kills = [f for f in main if f["kind"] == "SIGKILL"]
            require(len(kills) == 1 and kills[0]["target"] == selected["killed_replica"] and kills[0]["signal"] == 9
                    and 300000 - 5 <= kills[0]["started_ms"] < 420000, "engine SIGKILL fault absent or outside rollout")
            fault = kills[0]
            launches = [r for r in self.run["engine_starts"] if r["replica"] == fault["target"]
                        and r["at_ms"] <= fault["started_ms"]]
            if not launches or max(launches, key=lambda r: r["at_ms"])["pid"] != fault["pid"]:
                self.gaps.setdefault("starts", "engine SIGKILL PID does not match the running engine")
        else:
            require(selected["slow_replica"] == "r%d" % (1 + (self.seed // 7) % 4), "slow replica not seed-selected")
            slows = [f for f in main if f["kind"] == "SLOW"]
            require(len(slows) == 1 and slows[0]["target"] == selected["slow_replica"] and slows[0]["factor"] == 4
                    and 180000 <= slows[0]["started_ms"] <= 210000 and (slows[0]["ended_ms"] or 0) >= 360000,
                    "SLOW fault absent or does not cover the measurement windows")
            begin = slows[0]["started_ms"]
            samples = sorted((s["scheduled_ms"], s["at_ms"], s["slow_factor"]) for s in self.run["fault_samples"]
                             if s["device"] == selected["slow_replica"])
            require(any(at < begin for _, at, _ in samples) and any(scheduled > 360000 for scheduled, _, _ in samples),
                    "slowdown not observed before and after its window")
            # The scored windows need coverage. A delayed collector wake-up or one lost sample does not matter.
            for scheduled, at, factor in samples:
                require(at >= scheduled, "early or reordered slowdown probe")
                # The RPC may straddle an installation or removal boundary.
                if scheduled in (180000, 360000) or (scheduled < 180000 < at) or (scheduled < 360000 < at):
                    require(factor in (1, 4), "invalid slowdown at a transition")
                else:
                    require(factor == (4 if 180000 < scheduled < 360000 else 1),
                            "unexpected slowdown state at %d" % at)
            for start in range(210000, 350001, 1000):
                require(any(start <= at < start + 10000 and factor == 4 for _, at, factor in samples),
                        "slowdown not observed in window at %d" % start)

    def _validate_billing_fault(self):
        billing = [f for f in self.run["faults"] if f["scope"] == "billing-retry" and f["kind"] == "SIGKILL" and f["target"] == "billing"]
        require(len(billing) == 1 and billing[0]["signal"] == 9, "billing SIGKILL fault absent")
        self.billing_kill_ms = billing[0]["started_ms"]

    def scoped(self, channel, scope):
        return [row for row in self.run[channel] if row["scope"] == scope]

    def _validate_replay_fault(self):
        router = self.scoped("faults", "durable-replay")
        restarts = self.scoped("router_restarts", "durable-replay")
        if self.plan == "canary-rollback":
            require(len(router) == 1 and router[0]["kind"] == "SIGKILL" and router[0]["target"] == "router"
                    and router[0]["signal"] == 9 and router[0]["pid"] and router[0]["pid"] > 0,
                    "router SIGKILL evidence absent")
            require(len(restarts) == 1, "router recovery observation missing")
        else:
            require(not router and not restarts, "unexpected durable-replay observations in full-rollout-slow")

    def _validate_edge_faults(self):
        faults = self.scoped("faults", "edge-recovery")
        # A router that does not get ready again is not killed a second time.
        require([f["target"] for f in faults] in (["billing", "router"], ["billing", "router", "router"])
                and all(f["kind"] == "SIGKILL" and f["signal"] == 9 for f in faults),
                "SIGKILL evidence of billing or of the router absent")
        outage, *kills = faults
        require(outage["ended_ms"] is not None
                and all(outage["started_ms"] < f["started_ms"] < outage["ended_ms"] for f in kills),
                "the router was not killed during the billing outage")
        require(len(self.scoped("router_restarts", "edge-recovery")) == len(kills), "router recovery observation missing")

    def _validate_control_faults(self):
        rows = [c for c in self.run["control"] if c["label"] == ENDING[self.plan]]
        require(len(rows) == 1, "control exchange %s missing" % ENDING[self.plan])
        if rows[0]["status"] != 202:
            return  # S13-CTL-002 judges the refusal. The evaluator then kills nothing.
        faults = self.scoped("faults", "control-recovery")
        targets = [f["target"] for f in faults]
        # No engine is killed when no replica gives up the retired release.
        require(targets[:1] == ["controller"] and len(targets) <= 2 and set(targets[1:]) <= set(self.devices)
                and all(f["kind"] == "SIGKILL" and f["signal"] == 9 and f["started_ms"] > rows[0]["sent_ms"] for f in faults),
                "SIGKILL evidence of the controller absent")

    # ------------------------------------------------------------------ timeline
    def _transitions(self):
        """Only measured acceptance times can define a window. CTL-001 judges invalid replies."""
        times = self.times
        epoch = self.run["epoch_ms"]
        previous = 0
        for label, planned in TRANSITIONS[self.plan]:
            rows = [c for c in self.run["control"] if c["label"] == label]
            require(len(rows) == 1, "control exchange %s missing" % label)
            row = rows[0]
            require(row["sent_ms"] <= row["ended_ms"], "control exchange time order: " + label)
            require(max(planned, previous) <= row["sent_ms"] <= self.run["duration_ms"],
                    "control %s early, out of order or outside the main trial" % label)
            previous = row["ended_ms"]
            times[label] = accepted_time(row, epoch)
            if times[label] is None:
                name = label if label in ("create", "weight") else "boundary"
                self.gaps[name + "-time"] = "invalid or absent accepted_at_ms for " + label

    # ------------------------------------------------------------------ calls
    def candidates(self, call):
        model = call["model"]
        if call["transport"] != "sdk" or model is None:
            return []
        releases = sorted(self.catalog.releases) if model in ALIASES else [model] if model in self.catalog.releases else []
        out = []
        for release in releases:
            if not oracle_applicable(call, release):
                continue
            adapter = self.catalog.adapter_for(release) if model.endswith(":support") else None
            out.append(release + "|" + (adapter or "-"))
        return out

    def parsed(self, leg):
        value = self._parsed.get(leg["id"])
        if value is None:
            headers = {k.lower(): v for k, v in leg["response_headers"].items()}
            value = parse_body(leg["status"], headers, gunzip_b64(leg["body_gzip_b64"]))
            value["headers"] = headers
            self._parsed[leg["id"]] = value
        return value

    def final(self, call):
        legs = self.legs.get(call["id"], [])
        return legs[-1] if legs else None

    def admission(self, call):
        """Bound admission by the last forwarded attempt and the first device or response evidence."""
        leg = self.final(call)
        require(leg is not None, "%s: no forwarded attempt" % call["id"])
        sent = leg["sent_ms"]
        # The SDK retries only definite refusals, so the last attempt is the one that took effect.
        first = leg.get("first_byte_ms")
        end = leg["ended_ms"] if first is None else first
        opened = [s["opened_ms"] for s in self.sequences(call) if s["opened_ms"] >= sent]
        require(sent <= end <= leg["ended_ms"], "%s: response precedes forwarding" % call["id"])
        return sent, min([end, *opened])

    def sdk_result(self, call):
        try:
            return json.loads(call["sdk_result"]) if call["sdk_result"] else {}
        except ValueError:
            return {}

    def success(self, call):
        leg = self.final(call)
        if call["transport"] != "sdk" or leg is None:
            return False
        return self.parsed(leg)["complete"] and self.sdk_result(call).get("result") == "ok"

    def served(self, call):
        """(release, adapter or None, template) reported by the final successful leg."""
        leg = self.final(call)
        if leg is None or leg["status"] != 200:
            return None
        headers = self.parsed(leg)["headers"]
        release = headers.get("x-halyard-release")
        if release is None:
            return None
        adapter = headers.get("x-halyard-adapter")
        return release, (None if adapter in (None, "-", "") else adapter), headers.get("x-halyard-template")

    def oracle(self, call, release, adapter):
        if not oracle_applicable(call, release):
            raise Violation("%s: successful response outside the served context" % call["id"])
        entry = call["oracle"].get(release + "|" + (adapter or "-"))
        require(entry is not None, "no oracle entry for the served tuple of " + call["id"])
        prompt = self.prompt(call, release)
        require(entry["prompt_tokens"] == len(prompt) and entry["prompt_sha256"] == simtok_ref.prompt_digest(prompt),
                "driver oracle used another rendering for " + call["id"])
        require(entry["stops"] == self.catalog.effective_stops(release, call["body"].get("stop")),
                "driver oracle used other stop strings for " + call["id"])
        events, finish, used, _ = simtok_ref.generation_events(
            self.vocab, entry["token_ids"], entry["stops"], call["body"].get("max_tokens", 64))
        require(used == len(entry["token_ids"]) and finish == entry["finish_reason"], "inconsistent oracle entry for " + call["id"])
        return dict(entry, events=events, text="".join(events))

    def prompt(self, call, release):
        key = (call["id"], release)
        if key not in self._prompts:
            self._prompts[key] = simtok_ref.render(self.vocab, self.catalog, release, call["body"]["messages"])
        return self._prompts[key]

    def sequences(self, call):
        return [s for s in self.by_tag.get(call["request_id"], []) if not s["tag"].startswith(("sys:", "spec:"))]

    def reused(self, call):
        seqs = self.sequences(call)
        if not seqs or not seqs[0]["prefill"]:
            return None
        return int(min(seqs[0]["prefill"], key=lambda e: e[2])[0])

    def exempt(self, call):
        """The evaluator interrupted the call, or the call was running on an engine when that was killed."""
        if call["abort_after_events"]:
            return True
        return any(f["kind"] == "SIGKILL" and f["target"] in self.devices
                   and call["started_ms"] < f["started_ms"] <= call["finished_ms"] and self._ran_on(call, f["target"], f["started_ms"])
                   for f in self.run["faults"])

    def _ran_on(self, call, device, at_ms):
        rows = self.sequences(call)
        if rows:
            return any(s["device"] == device and s["opened_ms"] < at_ms for s in rows)
        # The engine can end between the dispatch and the first device work. The answer then does not claim to be definite.
        leg = self.final(call)
        return leg is None or self.parsed(leg)["headers"].get("x-halyard-definite") != "true"

    def main_calls(self):
        return [c for c in self.run["calls"] if c["phase"] == "main"]

    # ------------------------------------------------------------------ device state
    def resident(self, device, at_ms):
        """Releases loaded on a device at a time, from the daemon's load log."""
        present = set()
        for event in self.loads.get(device, []):
            if event["at_ms"] > at_ms:
                break
            if event["event"] == "load_end":
                present.add(event["release"])
            elif event["event"] == "unload":
                present.discard(event["release"])
        return present

    def pool_generation(self, device, at_ms):
        """Every model load/unload rebuilds the shared KV pool. Adapter changes leave it intact."""
        changes = [e["at_ms"] for e in self.loads.get(device, [])
                   if e["kind"] == "model" and e["event"] in ("load_end", "unload")]
        return bisect_right(changes, at_ms)

    @staticmethod
    def scope(tenant):
        return TENANT_SCOPE.get(tenant, tenant)


def views(runs, vocab, catalog):
    """Builds a View per run; invalid runs map to the Missing reason."""
    out = {}
    for ident, run in runs.items():
        if isinstance(run, Missing):
            out[ident] = run
            continue
        try:
            out[ident] = View(run, vocab, catalog)
        except (Missing, KeyError, TypeError, ValueError, IndexError) as error:
            out[ident] = Missing("invalid run evidence: %s: %s" % (type(error).__name__, error))
    return out
