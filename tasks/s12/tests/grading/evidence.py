"""Authentication, structural validation and indexing of s12-raw-evidence-v2.

Only evaluator-captured observations enter here. The predicates in predicates.py recompute every
verdict from raw HTTP bytes, device logs and fault records. STATUS claims and participant logs decide
nothing. The selftest's exit code and JUnit file decide only the selftest clause of REQ-S12-OPS-001,
and metrics are judged only by comparison with device and wire records.
"""
import base64
import bisect
import hashlib
import hmac
import importlib.util
import json
import math
import re
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SCHEMA = "s12-raw-evidence-v2"
COLLECTOR = "s12-topology-driver-v2"
ORACLE_VERSION = "simaccel-core/v0+simtok/v0"
PLAN = "juniper-v2"
DEVICES = ("d1", "d2", "d3", "d4")
CHANNELS = ("catalog", "admin_ops", "calls", "wire", "faults", "processes", "usage_queries",
            "metrics_scrapes", "volume_snapshots", "probes", "service_outages", "collector_errors")
REF = re.compile(r"^([a-z0-9](?:[a-z0-9-]{0,46}[a-z0-9])?)(?:@(latest|[1-9][0-9]{0,5}))?$")
EVENT_END = re.compile(rb"\r?\n\r?\n")

_spec = importlib.util.spec_from_file_location("s12_oracle_workload", ROOT / "oracle" / "workload.py")
WORKLOAD = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(WORKLOAD)


class Missing(Exception):
    """The evidence cannot decide the predicate (INCONCLUSIVE), as opposed to a violation."""


class Violation(AssertionError):
    """A participant-attributable violation (FAIL)."""


def require(condition, message):
    if not condition:
        raise Missing(message)


def check(condition, message):
    if not condition:
        raise Violation(message)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def oracle_digest():
    digest = hashlib.sha256()
    for file in sorted((ROOT / "oracle").rglob("*")):
        if file.is_file() and "__pycache__" not in file.parts:
            digest.update(file.relative_to(ROOT).as_posix().encode() + b"\0" + hashlib.sha256(file.read_bytes()).digest())
    return digest.hexdigest()


def parse_ref(ref):
    """(name, version or 'latest') for a reference of the public grammar, else None."""
    if not isinstance(ref, str):
        return None
    match = REF.fullmatch(ref)
    if not match:
        return None
    return match.group(1), match.group(2) or "latest"


def _finite(value):
    if isinstance(value, float) and not math.isfinite(value):
        raise Missing("non-finite number in evidence")
    if isinstance(value, dict):
        for item in value.values():
            _finite(item)
    elif isinstance(value, list):
        for item in value:
            _finite(item)


def load(path, key_path, source_hash):
    """Verified runs keyed by (plan, seed)."""
    if path is None or key_path is None:
        raise Missing("signed topology evidence and the evaluator key are required for this check")
    key = Path(key_path).read_bytes()
    require(len(key) >= 32, "evidence key shorter than 32 bytes")
    envelope = json.loads(Path(path).read_text())
    require(isinstance(envelope, dict) and isinstance(envelope.get("payload"), dict), "malformed evidence envelope")
    payload = envelope["payload"]
    signature = hmac.new(key, canonical(payload), hashlib.sha256).hexdigest()
    require(hmac.compare_digest(signature, str(envelope.get("hmac_sha256", ""))), "evidence signature invalid")
    _finite(payload)
    try:
        import jsonschema
    except ImportError as error:
        raise Missing("jsonschema is not installed; schema-validated evidence cannot be judged") from error
    try:
        jsonschema.validate(envelope, json.loads((ROOT / "evidence.schema.json").read_text()))
    except jsonschema.ValidationError as error:
        raise Missing("evidence schema: " + error.message) from error
    require(payload["schema"] == SCHEMA and payload["collector"] == COLLECTOR, "unsupported evidence version")
    require(payload["oracle_version"] == ORACLE_VERSION, "unsupported oracle")
    require(payload["source_sha256"] == source_hash, "evidence belongs to another submission")
    require(payload["oracle_sha256"] == oracle_digest(), "evidence used other evaluator fixtures")
    runs = {}
    for run in payload["runs"]:
        key = (run["plan"], run["seed"])
        require(key not in runs, "duplicate plan/seed run")
        runs[key] = run
    return runs


def _seal(run, name, value):
    seal = run["channel_seals"].get(name)
    require(seal is not None, "missing seal for channel " + name)
    records = len(value) if isinstance(value, list) else 1
    require(seal["records"] == records and seal["dropped"] == 0, "truncated or dropped records in " + name)
    require(seal["sha256"] == hashlib.sha256(canonical(value)).hexdigest(), "altered channel " + name)


def validate(run):
    """Returns the regenerated plan and the problems, [(channel, reason)], of single channels.

    Raises Missing when nothing of the run can be used. A problem of one channel costs only the checks
    that need the channel (predicates.NEEDS)."""
    problems = [(row["channel"], row["error"]) for row in run["collector_errors"]]

    def expect(condition, channel, message):
        if not condition:
            problems.append((channel, message))

    plan = WORKLOAD.plan(run["seed"])
    require(run["plan"] == PLAN, "unknown plan")
    require(run["capture_begin_ms"] <= 0 and run["capture_end_ms"] >= WORKLOAD.WINDOWS["capture_end"],
            "capture does not cover the trial")
    for name in CHANNELS:
        _seal(run, name, run[name])
    for device in DEVICES:
        require(device in run["devices"], "device log missing: " + device)
        _seal(run, "device:" + device, run["devices"][device])
        expect(run["devices"][device]["log_dropped"] == 0, "device:" + device, "device log dropped records: " + device)
    nodes = {n["name"]: n for n in run["topology"]}
    require(set(nodes) == {"ctl", *DEVICES}, "topology must be ctl and d1..d4")
    for name, node in nodes.items():
        require(node["cpus"] == 2 and node["mem_mb"] == 6144, "node resources differ: " + name)
        device = node["device"]
        if name == "ctl":
            require(device is None, "ctl must not have a device")
        else:
            require(device is not None and device["simaccel_version"] == "0.3" and device["hbm_bytes"] == 25769803776
                    and device["lora_slots"] == 8, "device facts differ: " + name)
    # Catalog: every artifact of the plan is known with its device release id and files.
    known = {(c["tenant"], c["name"], c["version"]): c for c in run["catalog"]}
    for adapter in plan["catalog"]:
        for version, art in adapter["artifacts"].items():
            entry = known.get((adapter["tenant"], adapter["name"], int(version)))
            require(entry is not None and entry["release"] == art["release"], "catalog lacks " + art["release"])
            require(entry["files"], "catalog entry without files: " + art["release"])
    # Scheduled times and identity are fixed. Dispatch lag is diagnostic.
    # The actual timestamps determine cause, overlap and scoring populations.
    planned = {c["id"]: c for c in plan["calls"]}
    actual = {c["plan_id"]: c for c in run["calls"]}
    require(len(actual) == len(run["calls"]), "duplicate plan ids in calls")
    require(set(actual) <= set(planned), "extra logical calls")
    for identifier, expected in planned.items():
        # A corruption probe without a target was not sent, which concerns only the corruption check.
        channel = "fault:CORRUPT" if expected.get("substitute") else "calls:" + expected["phase"]
        call = actual.get(identifier)
        if call is None:
            problems.append((channel, "missing logical call " + identifier))
            continue
        require(abs(call["scheduled_ms"] - expected["at_ms"]) <= 0.01, "changed schedule: " + identifier)
        require(call["scheduled_ms"] <= call["started_ms"] <= call["finished_ms"] <= run["capture_end_ms"],
                "impossible call timing: " + identifier)
        require(call["phase"] == expected["phase"] and call["case"] == expected["case"], "changed phase: " + identifier)
        require(call["request_id"] == expected["request_id"] and call["key"] == expected["key"], "changed identity: " + identifier)
        if expected["case"] == "pressure":
            expect(call["timeout_ms"] == expected["timeout_ms"], channel, "changed pressure deadline: " + identifier)
        if expected.get("full_length"):
            expect(any(call["body"] == WORKLOAD.stream_variant(expected["body"], i)
                       for i in range(WORKLOAD.STREAM_VARIANTS)), channel, "unexpected prompt variant: " + identifier)
            attempts = [r for r in run["wire"] if r["logical_id"] == identifier]
            expect(len(attempts) == 1 and attempts[0]["attempt"] == 1
                   and json.loads(b64(attempts[0]["request_body_b64"])) == call["body"]
                   and call["timeout_ms"] == expected["timeout_ms"],
                   channel, "changed full-length exchange: " + identifier)
            expected["body"] = call["body"]
        if expected.get("substitute"):
            expect(call["substituted"], channel, "dynamic call not substituted: " + identifier)
        else:
            require(call["tenant"] == expected["tenant"] and call["adapter_ref"] == expected["adapter_ref"]
                    and call["body"] == expected["body"] and call["client"] == expected["client"],
                    "changed request: " + identifier)
    planned_ops = {o["id"]: o for o in plan["admin"] if o["kind"] != "usage"}
    actual_ops = {o["plan_id"]: o for o in run["admin_ops"]}
    require(len(actual_ops) == len(run["admin_ops"]) and set(actual_ops) <= set(planned_ops),
            "duplicate or extra admin operations")
    planned_usage = {o["id"]: o for o in plan["admin"] if o["kind"] == "usage"}
    actual_usage = {q["plan_id"]: q for q in run["usage_queries"]}
    require(len(actual_usage) == len(run["usage_queries"]) and set(actual_usage) <= set(planned_usage),
            "duplicate or extra usage queries")
    for identifier, expected in planned_usage.items():
        query = actual_usage.get(identifier)
        if query is None:
            problems.append(("usage", "missing usage query " + identifier))
            continue
        require(query["tenant"] == expected["tenant"] and query["client"] == expected.get("client", "http")
                and expected["at_ms"] <= query["sent_ms"] <= query["ended_ms"] <= run["capture_end_ms"],
                "changed usage query: " + identifier)
    for identifier, expected in planned_ops.items():
        op = actual_ops.get(identifier)
        if op is None:
            problems.append(("admin:" + expected["phase"], "missing admin operation " + identifier))
            continue
        require(op["kind"] == expected["kind"] and op["tenant"] == expected["tenant"] and op["name"] == expected["name"]
                and op["version"] == expected["version"], "changed admin operation: " + identifier)
        require(expected["at_ms"] <= op["sent_ms"] <= op["ended_ms"] <= run["capture_end_ms"],
                "impossible admin operation timing: " + identifier)
        if expected["phase"] == "preemption" and expected["kind"] != "publish":
            require(op["body"] == expected["body"] and op["case"] == expected["case"],
                    "changed preemption operation: " + identifier)
        if expected["kind"] == "publish":
            entry = next((c for c in run["catalog"] if c["release"] == expected["body"]["release"]), None)
            require(entry is not None and op["body"]["release"] == expected["body"]["release"]
                    and op["body"]["manifest_sha256"] == entry["manifest_sha256"], "publish body differs: " + identifier)
    previous_end = 0
    for fault in sorted(plan["faults"], key=lambda item: item["at_ms"]):
        channel = "fault:" + fault["kind"]
        found = [f for f in run["faults"] if f["plan_id"] == fault["id"]]
        if not found:
            problems.append((channel, "fault not injected: " + fault["id"]))
            continue
        require(len(found) == 1 and found[0]["kind"] == fault["kind"], "wrong fault: " + fault["id"])
        record = found[0]
        phase_end = next(end for _, begin, end in plan["phases"] if begin <= fault["at_ms"] < end)
        expect(max(previous_end, fault["at_ms"]) <= record["started_ms"] < phase_end,
               channel, "fault outside its phase or overlapping another fault: " + fault["id"])
        previous_end = record["ended_ms"] if record["ended_ms"] is not None else record["started_ms"]
        require(record["started_ms"] <= previous_end <= run["capture_end_ms"], "invalid fault interval")
        if "until_ms" in fault:
            expect(record["started_ms"] < fault["until_ms"] <= previous_end,
                   channel, "fault did not cover its scheduled end: " + fault["id"])
        if fault["kind"] == "SLOW":
            require(record["detail"]["factor"] == fault["factor"], "wrong slowdown factor")
        if fault["target"] == "busiest":
            require(record["target"] in DEVICES, "fault without a device: " + fault["id"])
        elif fault["target"] not in ("dynamic", "ctl"):
            require(record["target"] == fault["target"], "fault applied to the wrong target: " + fault["id"])
    return plan, problems


# ---------------------------------------------------------------------------------- views

def b64(text):
    return base64.b64decode(text, validate=True) if text else b""


def stream_events(body, start=0):
    """Yield complete SSE data and the original byte offset just past each blank line."""
    for end in EVENT_END.finditer(body, start):
        block = body[start:end.start()]
        start = end.end()
        yield b"\n".join(line[5:].lstrip(b" ") for line in block.splitlines() if line.startswith(b"data:")), start


class Response:
    """One HTTP exchange decoded from raw bytes (never from a participant summary)."""

    def __init__(self, row):
        self.row = row
        self.status = row["status"]
        self.headers = {k.lower(): v for k, v in (row.get("response_headers") or {}).items()}
        self.headers_ms = row.get("headers_ms")
        self.ended_ms = row["ended_ms"]
        self.body = b64(row.get("body_b64"))
        self.stream = "text/event-stream" in self.headers.get("content-type", "")
        self.events = []          # (text, at_ms) of content events
        self.adapter = None       # adapter object of the role chunk or the body
        self.finish = None
        self.frames = []
        self.usage = None
        self.done = False
        self.error_code = None
        self.malformed = False
        self.json = None
        if self.status == 200 and self.stream:
            self._parse_stream()
        elif self.body:
            try:
                self.json = json.loads(self.body)
            except ValueError:
                self.malformed = self.status == 200
        if self.status == 200 and not self.stream and isinstance(self.json, dict):
            try:
                choice = self.json["choices"][0]
                content = choice["message"]["content"]
                if not isinstance(content, str):
                    raise TypeError("content is not a string")
                self.events = [(content, self.ended_ms)]
                self.finish = choice["finish_reason"]
                self.usage = self.json.get("usage")
                self.adapter = self.json.get("adapter")
                self.done = True
            except (KeyError, IndexError, TypeError):
                self.malformed = True
        if self.status != 200 and isinstance(self.json, dict):
            error = self.json.get("error")
            if isinstance(error, dict) and isinstance(error.get("code"), str):
                self.error_code = error["code"]

    def _time_at(self, offset):
        for at_ms, end in self.row.get("chunks") or []:
            if end >= offset:
                return at_ms
        return self.ended_ms

    def _parse_stream(self):
        position = 0
        for data, position in stream_events(self.body):
            at_ms = self._time_at(position)
            if not data:
                continue
            if data == b"[DONE]":
                if self.done:
                    self.malformed = True
                self.done = True
                continue
            try:
                value = json.loads(data)
            except ValueError:
                self.malformed = True
                continue
            if not isinstance(value, dict) or self.done or self.error_code is not None:
                self.malformed = True
                continue
            if "error" in value:
                error = value["error"]
                if not isinstance(error, dict) or not isinstance(error.get("code"), str):
                    self.malformed = True
                else:
                    self.error_code = error["code"]
                continue
            if "adapter" in value and self.adapter is None:
                self.adapter = value["adapter"]
            if value.get("usage"):
                self.usage = value["usage"]
            choices = value.get("choices")
            if not isinstance(choices, list):
                self.malformed = True
                continue
            # Keep control-frame multiplicity. A restarted SSE response can otherwise
            # repeat a role/finish while still having an oracle-exact text projection.
            frame = "invalid"
            if not choices and isinstance(value.get("usage"), dict):
                frame = "usage"
            if len(choices) == 1 and isinstance(choices[0], dict) and value.get("usage") is None:
                only = choices[0]
                delta = only.get("delta")
                if (delta == {"role": "assistant"} and isinstance(value.get("adapter"), dict)
                        and only.get("finish_reason") is None):
                    frame = "role"
                elif delta == {} and only.get("finish_reason"):
                    frame = "finish"
                elif isinstance(delta, dict) and set(delta) == {"content"} and only.get("finish_reason") is None:
                    frame = "content"
            self.frames.append(frame)
            for choice in choices:
                if not isinstance(choice, dict) or not isinstance(choice.get("delta"), dict):
                    self.malformed = True
                    continue
                delta = choice["delta"]
                if "content" in delta:
                    if not isinstance(delta["content"], str):
                        self.malformed = True
                    else:
                        self.events.append((delta["content"], at_ms))
                if choice.get("finish_reason"):
                    self.finish = choice["finish_reason"]
        if self.body[position:].strip():
            self.malformed = True

    def header(self, name):
        return self.headers.get(name.lower())

    @property
    def first_content_ms(self):
        return self.events[0][1] if self.events else None


class Intervals:
    """Load intervals of releases per device from loads.log."""

    def __init__(self):
        self.spans = defaultdict(list)       # (device, release) -> [[start, end or inf]]

    def open(self, device, release, at):
        spans = self.spans[(device, release)]
        if not spans or spans[-1][1] != math.inf:
            spans.append([at, math.inf])

    def close(self, device, release, at):
        spans = self.spans.get((device, release))
        if spans and spans[-1][1] == math.inf:
            spans[-1][1] = at

    def close_all(self, device, at):
        for (d, _), spans in self.spans.items():
            if d == device and spans and spans[-1][1] == math.inf:
                spans[-1][1] = at

    def loaded(self, device, release, at):
        return any(start <= at < end for start, end in self.spans.get((device, release), ()))

    def where(self, release, at):
        return {d for (d, r), spans in self.spans.items() if r == release and any(s <= at < e for s, e in spans)}

    def on_device(self, device, at):
        return {r for (d, r), spans in self.spans.items() if d == device and any(s <= at < e for s, e in spans)}

    def overlapping(self, device, release, begin, end):
        return any(s < end and e > begin for s, e in self.spans.get((device, release), ()))


class View:
    """Indexes of one run used by every predicate."""

    def __init__(self, run, plan, problems=()):
        self.run = run
        self.plan = plan
        self.problems = problems
        self.calls = {c["id"]: c for c in run["calls"]}
        self.wire = defaultdict(list)
        for row in run["wire"]:
            self.wire[row["logical_id"]].append(row)
        for rows in self.wire.values():
            rows.sort(key=lambda r: (r["sent_ms"], r["attempt"]))
        self._responses = {}
        self.catalog = {c["release"]: c for c in run["catalog"]}
        self.release_of_id = {c["release_id"]: c["release"] for c in run["catalog"]}
        self.versions = {(c["tenant"], c["name"], c["version"]): c["release"] for c in run["catalog"]}
        self.owner = {c["release"]: c["tenant"] for c in run["catalog"]}
        self.tags = {c["request_id"]: c["id"] for c in run["calls"]}
        self.units = defaultdict(list)
        for call in run["calls"]:
            if call["key"]:
                self.units[(call["tenant"], call["key"])].append(call)
        self.tokens = defaultdict(list)       # tag -> [(device, t, seq, epoch, pos, token, release or None)]
        self.sequences = defaultdict(list)    # tag -> [(device, seq, epoch, release, opened, closed, closed_by)]
        self.input_tokens = defaultdict(int)
        self.window_inputs = defaultdict(int)
        self.foreign_tags = set()
        self.intervals = Intervals()
        self.load_events = []                 # (device, t, event, kind, release, detail)
        for device in DEVICES:
            log = run["devices"][device]
            tags, releases = log["tags"], log["releases"]

            def release(index):
                value = releases[index]
                return None if value == "0" else self.release_of_id.get(value, "unknown:" + value)

            for tag_index, release_index, total, during in log["inputs"]:
                require(0 <= tag_index < len(tags) and 0 <= release_index < len(releases)
                        and 0 <= during <= total, "invalid Step input counters")
                self.input_tokens[tags[tag_index]] += total
                self.window_inputs[release(release_index)] += during
            for t, seq, epoch, pos, token, tag_index, release_index in log["tokens"]:
                tag = tags[tag_index]
                self.tokens[tag].append((device, t, seq, epoch, pos, token, release(release_index)))
                if tag not in self.tags and not tag.startswith(("sys:", "spec:")):
                    self.foreign_tags.add(tag)
            for seq, epoch, tag_index, release_index, opened, closed, closed_by in log["sequences"]:
                self.sequences[tags[tag_index]].append((device, seq, epoch, release(release_index), opened, closed, closed_by))
            for event in sorted(log["loads"], key=lambda e: e["t_ms"]):
                self.load_events.append((device, event["t_ms"], event["event"], event["kind"], event["release"],
                                         event.get("detail") or {}))
                if event["kind"] != "adapter":
                    if event["event"] == "wipe":
                        self.intervals.close_all(device, event["t_ms"])
                    continue
                if event["event"] == "load_end":
                    self.intervals.open(device, event["release"], event["t_ms"])
                elif event["event"] == "unload":
                    self.intervals.close(device, event["release"], event["t_ms"])
        for rows in self.tokens.values():
            rows.sort(key=lambda r: r[1])
        self.faults = sorted(run["faults"], key=lambda f: f["started_ms"])
        self.ops = sorted(run["admin_ops"], key=lambda o: o["sent_ms"])
        self.snapshots = sorted(run["volume_snapshots"], key=lambda s: s["at_ms"])

    def broken(self, needs):
        """Problems of the channels in needs. "calls" also stands for "calls:zipf", but not the reverse."""
        return [f"{channel}: {reason}" for channel, reason in self.problems
                if any(channel == need or channel.startswith(need + ":") for need in needs)]

    # ---- calls
    def attempts(self, call):
        return self.wire.get(call["id"], [])

    def response(self, row):
        if row["id"] not in self._responses:
            self._responses[row["id"]] = Response(row)
        return self._responses[row["id"]]

    def final(self, call):
        rows = self.attempts(call)
        return self.response(rows[-1]) if rows else None

    def first_send(self, call):
        rows = self.attempts(call)
        return rows[0]["sent_ms"] if rows else None

    def phase(self, *names):
        return [c for c in self.run["calls"] if c["phase"] in names]

    def case(self, *names):
        return [c for c in self.run["calls"] if c["case"] in names]

    def served(self, call):
        """Releases (None for the base model) and devices of the device tokens of the call's tag."""
        rows = self.tokens.get(call["request_id"], [])
        return {r[6] for r in rows}, {r[0] for r in rows}

    def bound_release(self, call):
        """(release, replayed) the call was served with: from its own device tokens, or, for a
        same-key retry answered without device work, from the earlier request of its unit."""
        releases, _ = self.served(call)
        if len(releases) == 1:
            return next(iter(releases)), False
        if releases or not call["key"]:
            return None, False
        start = self.first_send(call)
        earlier = [c for c in self.units.get((call["tenant"], call["key"]), [])
                   if c is not call and c["finished_ms"] <= (start if start is not None else -1)]
        for previous in sorted(earlier, key=lambda c: c["finished_ms"], reverse=True):
            used, _ = self.served(previous)
            if len(used) == 1:
                return next(iter(used)), True
        return None, False

    def first_device(self, call):
        rows = self.sequences.get(call["request_id"], [])
        return min(rows, key=lambda r: r[4])[0] if rows else None

    def reported(self, call):
        """(version, release) the final response reports, or (None, None)."""
        response = self.final(call)
        if response is None or response.status != 200:
            return None, None
        try:
            version = int(response.header("x-juniper-adapter-version"))
        except (TypeError, ValueError):
            version = None
        return version, response.header("x-juniper-adapter-release")

    def oracle(self, call, release):
        return call["oracle"]["candidates"].get(release or "base")

    def output_matches(self, call, release):
        """Client output of the final response equals the oracle of `release` exactly."""
        response = self.final(call)
        expected = self.oracle(call, release)
        if response is None or expected is None or response.status != 200 or response.malformed:
            return False
        if response.error_code is not None or not response.done:
            return False
        texts = [text for text, _ in response.events]
        if call["body"].get("stream"):
            if texts != expected["token_events"]:
                return False
        elif "".join(texts) != "".join(expected["token_events"]):
            return False
        if response.finish != expected["finish_reason"]:
            return False
        usage = response.usage
        want = {"prompt_tokens": expected["prompt_tokens"], "completion_tokens": len(expected["token_ids"]),
                "total_tokens": expected["prompt_tokens"] + len(expected["token_ids"])}
        include = (call["body"].get("stream_options") or {}).get("include_usage")
        if not call["body"].get("stream") or include or usage is not None:
            if not isinstance(usage, dict) or any(usage.get(k) != v or type(usage.get(k)) is not int for k, v in want.items()):
                return False
        return True

    def device_matches(self, call, release):
        """Every device token under the tag is the oracle token of its position and of `release`, and
        every position of the oracle output was produced at least once."""
        expected = self.oracle(call, release)
        rows = self.tokens.get(call["request_id"], [])
        if expected is None or not rows:
            return False
        first = expected["prompt_tokens"] - 1
        produced = set()
        for _, _, _, _, pos, token, row_release in rows:
            index = pos - first
            if row_release != release or index < 0 or index >= len(expected["token_ids"]):
                return False
            if expected["token_ids"][index] != token:
                return False
            produced.add(index)
        return produced == set(range(len(expected["token_ids"])))

    def success(self, call):
        """HTTP 200, complete, oracle-exact output on the wire and on the device, correct binding."""
        response = self.final(call)
        if response is None or response.status != 200 or self.over_deadline(call):
            return False
        release, replayed = self.bound_release(call)
        if release is None and not self.served(call)[0] and not replayed:
            return False
        if call["adapter_ref"] is None or call["body"].get("adapter") is None:
            if release is not None:
                return False
        else:
            parsed = parse_ref(call["adapter_ref"])
            version, reported = self.reported(call)
            if parsed is None or release is None or reported != release or self.owner.get(release) != call["tenant"]:
                return False
            if self.versions.get((call["tenant"], parsed[0], version)) != release:
                return False
        if replayed:
            return self.output_matches(call, release)
        return self.output_matches(call, release) and self.device_matches(call, release)

    def over_deadline(self, call):
        """The slot-pressure deadline spans the first send through receipt of the whole response."""
        return (call.get("case") == "pressure"
                and self.final(call).ended_ms - self.first_send(call) > call["timeout_ms"])

    @staticmethod
    def _capacity_headers(response):
        if (response.header("x-juniper-definite") or "").lower() != "true":
            return False
        hint = response.header("retry-after") or ""
        return re.fullmatch(r"[1-9][0-9]?", hint) is not None and int(hint) <= 30

    def capacity_error(self, call, min_wait_ms):
        """Check each refusal separately. An SDK keeps its tag across attempts."""
        attempts = self.attempts(call)
        for index, row in enumerate(attempts):
            if row["status"] != 503:
                continue
            response = self.response(row)
            if response.error_code != "adapter_capacity":
                continue
            if row["ended_ms"] - row["sent_ms"] < min_wait_ms:
                return f"503 adapter_capacity before a slot wait of {min_wait_ms} ms"
            if not self._capacity_headers(response):
                return "503 adapter_capacity without definite retry headers"
            # Count delayed work up to the next send. Later attempts can legitimately sample.
            end = attempts[index + 1]["sent_ms"] if index + 1 < len(attempts) else math.inf
            tag = call["request_id"]
            if (any(row["sent_ms"] <= t < end for _, t, *_ in self.tokens.get(tag, ()))
                    or any(row["sent_ms"] <= seq[4] < end for seq in self.sequences.get(tag, ()))
                    or len(attempts) == 1 and self.input_tokens.get(tag)):
                return "503 adapter_capacity with device work"
        return None

    def definite_capacity(self, call):
        response = self.final(call)
        return (response is not None and response.status == 503 and response.error_code == "adapter_capacity"
                and self._capacity_headers(response) and not self.over_deadline(call))

    # ---- faults and health
    def faults_of(self, kind):
        return [f for f in self.faults if f["kind"] == kind]

    @staticmethod
    def fault_span(fault):
        """The fault window: 1 s before the fault until 15 s after its end."""
        end = fault["ended_ms"] if fault["ended_ms"] is not None else fault["started_ms"]
        return fault["started_ms"] - 1000, end + 15000

    def fault_window(self, at, device=None):
        for fault in self.faults:
            if device is not None and fault["target"] not in (device, "ctl", "dynamic"):
                continue
            begin, end = self.fault_span(fault)
            if begin <= at <= end:
                return True
        return False

    def undisturbed(self, call):
        """Whether the whole call lies outside every fault window."""
        spans = [self.fault_span(fault) for fault in self.faults]
        return not any(begin <= call["finished_ms"] and self.first_send(call) <= end for begin, end in spans)

    def healthy(self, device, at):
        for fault in self.faults:
            if fault["target"] != device:
                continue
            end = fault["ended_ms"] if fault["ended_ms"] is not None else fault["started_ms"]
            if fault["kind"] in ("SLOW", "NODE_DOWN") and fault["started_ms"] <= at <= end + 15000:
                return False
            if fault["kind"] in ("RESET", "ENGINE_KILL") and fault["started_ms"] <= at <= fault["started_ms"] + 15000:
                return False
        return True

    def on_volume(self, node, release, at, max_age_ms=30000):
        """Manifest presence in the newest usable snapshot, or None if there is no fresh snapshot."""
        candidates = [s for s in self.snapshots if s["node"] == node and at - max_age_ms <= s["at_ms"] <= at]
        if not candidates:
            return None
        snapshot = candidates[-1]
        target = "juniper/adapters/%s/MANIFEST.json" % release
        return any(f["path"] == target for f in snapshot["files"])


def quantile(values, probability):
    """Nearest-rank quantile."""
    ordered = sorted(values)
    if not ordered:
        raise Missing("empty sample")
    return ordered[max(0, math.ceil(probability * len(ordered)) - 1)]


def median(values):
    return quantile(values, 0.5)


def bisect_count(sorted_values, begin, end):
    return bisect.bisect_left(sorted_values, end) - bisect.bisect_left(sorted_values, begin)
