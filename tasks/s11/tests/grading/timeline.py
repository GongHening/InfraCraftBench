"""Views over one authenticated run: raw HTTP decoded independently, device records joined by tag,
fault windows and serving-config epochs. Nothing here decides a check; predicates.py does."""
from __future__ import annotations

import bisect
import json
import math
import re
from collections import defaultdict

from evidence import BLOCK_TOKENS, Missing, b64

FLAG_PREFILL = 1
FLAG_NO_SAMPLE = 2
FAULT_TAIL_MS = {"LINK_DOWN": 10000, "DEVICE_ERROR": 30000, "ENGINE_KILL": 90000}
RELEASE = "sim-7b-v1"
MODELS = ("sim-7b-v1", "sim-7b")
LONG_PROMPT = 1024


def quantile(values, p):
    if not values:
        raise Missing("empty population for a quantile")
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


# ---------------------------------------------------------------------------------------------
# HTTP responses

class Parsed:
    """A response decoded from the captured bytes only."""

    def __init__(self):
        self.status = 0
        self.stream = False
        self.complete = False
        self.malformed: list[str] = []
        self.chunks: list[dict] = []
        self.contents: list[tuple[str, float]] = []
        self.finish_reason = None
        self.usage = None
        self.error = None
        self.content = None
        self.doc = None
        self.role_first = False
        self.done_at = None


def sse_events(chunks):
    """(data, arrival_ms) of every dispatched event, and whether trailing bytes were left over."""
    buf = bytearray()
    ends, times = [], []
    for chunk in chunks:
        buf += b64(chunk["data_b64"])
        ends.append(len(buf))
        times.append(chunk["at_ms"])

    def time_at(offset):
        index = bisect.bisect_left(ends, offset + 1)
        return times[min(index, len(times) - 1)]

    events, data, i, n = [], [], 0, len(buf)
    while i < n:
        j = i
        while j < n and buf[j] not in (0x0A, 0x0D):
            j += 1
        if j >= n:
            break
        line = bytes(buf[i:j])
        k = j + 2 if buf[j] == 0x0D and j + 1 < n and buf[j + 1] == 0x0A else j + 1
        if not line:
            if data:
                events.append(("\n".join(data), time_at(k - 1)))
                data = []
        elif not line.startswith(b":"):
            name, _, value = line.partition(b":")
            if value.startswith(b" "):
                value = value[1:]
            if name == b"data":
                data.append(value.decode("utf-8", "replace"))
        i = k
    return events, bool(data) or i < n


def decode_json(raw):
    """json.loads for bytes of the service: a document nested beyond the parser's depth is malformed too."""
    try:
        return json.loads(raw)
    except RecursionError as exc:
        raise ValueError("JSON nested too deeply") from exc


def parse_call(call) -> Parsed:
    p = Parsed()
    p.status = call["status"]
    if p.status != 200:
        if p.status:
            try:
                doc = decode_json(b64(call["body_b64"]))
                p.error = doc.get("error") if isinstance(doc, dict) else None
            except ValueError:
                p.malformed.append("error body is not JSON")
        return p
    content_type = call["response_headers"].get("content-type", "")
    if content_type.startswith("text/event-stream"):
        p.stream = True
        events, leftover = sse_events(call["chunks"])
        if leftover:
            p.malformed.append("bytes after the last complete event")
        for index, (data, at) in enumerate(events):
            if data == "[DONE]":
                if p.done_at is not None:
                    p.malformed.append("second [DONE]")
                p.done_at = at
                continue
            if p.done_at is not None:
                p.malformed.append("event after [DONE]")
            try:
                obj = decode_json(data)
            except ValueError:
                p.malformed.append("event %d is not JSON" % index)
                continue
            if not isinstance(obj, dict):
                p.malformed.append("event %d is not an object" % index)
                continue
            if "error" in obj:
                p.error = obj["error"]
                continue
            p.chunks.append(obj)
            if obj.get("usage") is not None:
                p.usage = obj["usage"]
            choices = obj.get("choices")
            if not isinstance(choices, list):
                p.malformed.append("event %d choices are not an array" % index)
                continue
            for choice in choices:
                delta = choice.get("delta") if isinstance(choice, dict) else None
                if not isinstance(delta, dict):
                    p.malformed.append("event %d choice delta is not an object" % index)
                    continue
                if index == 0 and delta.get("role") == "assistant":
                    p.role_first = True
                if "content" in delta:
                    if not isinstance(delta["content"], str):
                        p.malformed.append("event %d choice content is not a string" % index)
                    else:
                        p.contents.append((delta["content"], at))
                if choice.get("finish_reason") is not None:
                    p.finish_reason = choice["finish_reason"]
        p.complete = p.done_at is not None and p.error is None and not p.malformed
    else:
        try:
            doc = decode_json(b64(call["body_b64"]))
            p.doc = doc
            choice = doc["choices"][0]
            p.content = choice["message"]["content"]
            p.finish_reason = choice["finish_reason"]
            p.usage = doc.get("usage")
            p.complete = True
        except (ValueError, KeyError, IndexError, TypeError):
            p.malformed.append("JSON completion malformed")
    return p


def usage_of(oracle):
    m, k = oracle["prompt_tokens"], len(oracle["token_ids"])
    return {"prompt_tokens": m, "completion_tokens": k, "total_tokens": m + k}


def exact_usage(found, oracle):
    want = usage_of(oracle)
    return isinstance(found, dict) and all(type(found.get(k)) is int and found[k] == v for k, v in want.items())


def mismatch(call, parsed: Parsed):
    """None when a complete response equals the oracle, else the first difference."""
    oracle = call["oracle"]
    if not parsed.complete:
        return "response incomplete (status %s, %s)" % (parsed.status, ", ".join(parsed.malformed) or parsed.error)
    if parsed.finish_reason != oracle["finish_reason"]:
        return "finish_reason %r != %r" % (parsed.finish_reason, oracle["finish_reason"])
    events = oracle["token_events"]
    body = call["body"]
    if parsed.stream:
        texts = [t for t, _ in parsed.contents]
        if len(texts) != len(events):
            return "%d content chunks for %d tokens" % (len(texts), len(events))
        for i, (got, want) in enumerate(zip(texts, events)):
            if got != want:
                return "chunk %d text %r != %r" % (i, got, want)
        wants_usage = isinstance(body.get("stream_options"), dict) and body["stream_options"].get("include_usage") is True
        if wants_usage and not exact_usage(parsed.usage, oracle):
            return "usage %r != %r" % (parsed.usage, usage_of(oracle))
    else:
        if parsed.content != "".join(events):
            return "content differs from the oracle"
        if not exact_usage(parsed.usage, oracle):
            return "usage %r != %r" % (parsed.usage, usage_of(oracle))
    return None


def prefix_mismatch(call, parsed: Parsed):
    """For client-closed streams: the chunks received must be a prefix of the oracle's."""
    events = call["oracle"]["token_events"]
    texts = [t for t, _ in parsed.contents]
    if len(texts) > len(events):
        return "more chunks than tokens"
    for i, got in enumerate(texts):
        if got != events[i]:
            return "chunk %d text differs" % i
    return None


# ---------------------------------------------------------------------------------------------
# Device records

class DeviceView:
    def __init__(self, record):
        self.node = record["node"]
        self.uid = record["uid"]
        self.tags = {int(k): v for k, v in record["tags"].items()}
        self.releases = {str(k): v for k, v in record.get("releases", {}).items()}
        self.seqs = {s["seq"]: s for s in record["sequences"]}
        self.seq_tag = {seq: self.tags[s["tag_id"]] for seq, s in self.seqs.items()}
        steps = {s["step_id"]: s for s in record["steps"]}
        self.steps = record["steps"]
        self.entries = defaultdict(list)
        for e in record["entries"]:
            step = steps[e["step_id"]]
            self.entries[self.seq_tag[e["seq"]]].append((step["start_ms"], step["end_ms"], e["pos"], e["n_in"], e["flags"], e["seq"]))
        for rows in self.entries.values():
            rows.sort()
        self.tokens = defaultdict(list)
        for t in record["tokens"]:
            self.tokens[self.seq_tag[t["seq"]]].append((t["produced_ms"], t["pos_last"], t["token"], t["seq"]))
        for rows in self.tokens.values():
            rows.sort()
        self.sequences = defaultdict(list)
        for s in record["sequences"]:
            self.sequences[self.tags[s["tag_id"]]].append(s)
        self.exports, self.exports_by_tag = {}, defaultdict(list)
        self.imports_by_tag, self.imports = defaultdict(list), []
        self.releases_by_export = {}
        for line in record["xfers"]:
            if line["event"] == "export":
                self.exports[line["export_id"]] = line
                self.exports_by_tag[self.tags.get(line["tag_id"], "?")].append(line)
            elif line["event"] == "import":
                self.imports.append(line)
                self.imports_by_tag[self.tags.get(line["tag_id"], "?")].append(line)
            elif line["event"] == "release":
                self.releases_by_export.setdefault(line["export_id"], line)
        self.stats = sorted(record["stats"], key=lambda s: s["at_ms"])
        self.loaded = record["loaded"]

    def release_id(self):
        ids = [k for k, v in self.releases.items() if v == RELEASE]
        if len(ids) != 1:
            raise Missing(self.node + ": release id of sim-7b-v1 unknown")
        return ids[0]

    def model_loaded_at(self, t):
        return any(item["release"] == RELEASE and item["load_end_ms"] is not None and item["load_end_ms"] <= t
                   and (item["unload_ms"] is None or item["unload_ms"] > t) for item in self.loaded)


# ---------------------------------------------------------------------------------------------
# Run

class RunView:
    def __init__(self, run):
        self.run = run
        self.plan, self.seed = run["plan"], run["seed"]
        self.calls = run["calls"]
        self.by_id = {c["id"]: c for c in self.calls}
        self.parsed = {c["id"]: parse_call(c) for c in self.calls}
        self.devices = {d["node"]: DeviceView(d) for d in run["devices"]}
        self.uid_node = {dv.uid: node for node, dv in self.devices.items()}
        self.faults = run["faults"]
        self.windows = [(f["start_ms"], f["start_ms"] + FAULT_TAIL_MS[f["kind"]] if f["kind"] != "LINK_DOWN"
                         else (f["end_ms"] or run["capture_end_ms"]) + FAULT_TAIL_MS["LINK_DOWN"], f)
                        for f in self.faults if f["kind"] in FAULT_TAIL_MS]
        self.polls, self.puts = [], []
        for op in run["config_ops"]:
            try:
                doc = decode_json(b64(op["body_b64"])) if op["body_b64"] else None
            except ValueError:
                doc = None
            if op["method"] == "GET" and op["status"] == 200 and isinstance(doc, dict):
                self.polls.append((op["ended_ms"], doc))
            if op["method"] == "PUT" and op["status"] == 200 and isinstance(doc, dict):
                self.puts.append((op["sent_ms"], op["ended_ms"], doc))
        self.polls.sort(key=lambda p: p[0])
        self.puts.sort(key=lambda p: p[0])
        self.poll_times = [p[0] for p in self.polls]

    # -- calls ------------------------------------------------------------------------------
    def valid_calls(self):
        return [c for c in self.calls if c.get("oracle") is not None]

    def end_of(self, call):
        return call["client_close_ms"] if call["client_close_ms"] is not None else call["ended_ms"]

    def affected(self, call):
        lo, hi = call["sent_ms"], self.end_of(call)
        return any(start <= hi and lo <= end for start, end, _ in self.windows)

    def m(self, call):
        return call["oracle"]["prompt_tokens"]

    def is_long(self, call):
        return (call.get("oracle") is not None and isinstance(call["body"], dict)
                and call["body"].get("model") in MODELS and self.m(call) >= LONG_PROMPT)

    def succeeded(self, call):
        return call["client_close_ms"] is None and mismatch(call, self.parsed[call["id"]]) is None

    def ttft(self, call):
        p = self.parsed[call["id"]]
        if not p.stream or not p.contents:
            return None
        return p.contents[0][1] - call["sent_ms"]

    # -- device joins -----------------------------------------------------------------------
    def entries(self, tag):
        rows = [(start, end, pos, n_in, flags, seq, node) for node, dv in self.devices.items()
                for (start, end, pos, n_in, flags, seq) in dv.entries.get(tag, [])]
        rows.sort()
        return rows

    def tokens(self, tag):
        rows = [(produced, pos_last, token, node) for node, dv in self.devices.items()
                for (produced, pos_last, token, _seq) in dv.tokens.get(tag, [])]
        rows.sort()
        return rows

    def sequences(self, tag):
        return [(node, s) for node, dv in self.devices.items() for s in dv.sequences.get(tag, [])]

    def exports_of(self, tag):
        return [(node, line) for node, dv in self.devices.items() for line in dv.exports_by_tag.get(tag, [])]

    def imports_into(self, tag):
        return [(node, line) for node, dv in self.devices.items() for line in dv.imports_by_tag.get(tag, [])]

    def imports_of_export(self, node, export):
        uid = self.devices[node].uid
        return [(n, line) for n, dv in self.devices.items() for line in dv.imports
                if line["from"] == uid and line["export_id"] == export["export_id"] and line["from_epoch"] == export["epoch"]]

    def export_of_import(self, line):
        node = self.uid_node.get(line["from"])
        if node is None:
            return None, None
        export = self.devices[node].exports.get(line["export_id"])
        if export is None or export["epoch"] != line["from_epoch"]:
            return node, None
        return node, export

    def produced(self, tag):
        """Distinct positions with a device production for the tag."""
        return len({pos for _, pos, _, _ in self.tokens(tag)})

    # -- serving config ---------------------------------------------------------------------
    def roles_at(self, t):
        """(version, mode, {node: role}) of the latest applied GET answer at or before t."""
        index = bisect.bisect_right(self.poll_times, t)
        for at, doc in reversed(self.polls[:index]):
            if doc.get("state") == "applied":
                roles = {d.get("node"): d.get("role") for d in doc.get("devices") or [] if isinstance(d, dict)}
                return doc.get("version"), doc.get("mode"), roles
        return None, None, {}

    def applied_time(self, version):
        for at, doc in self.polls:
            if doc.get("version") == version and doc.get("state") == "applied":
                return at
        return None


def finished_at_prefill(view: RunView, call, roles):
    """Only a terminal first token sampled with the entire prompt leaves no work to hand off."""
    ids = call["oracle"]["token_ids"]
    if len(ids) != 1:
        return False
    tag, m = call["id"], view.m(call)
    tokens = view.tokens(tag)
    if len(tokens) != 1 or tokens[0][1:3] != (m - 1, ids[0]) or roles.get(tokens[0][3]) != "prefill":
        return False
    entries = view.entries(tag)
    if not entries or any(node != tokens[0][3] or not flags & FLAG_PREFILL for _, _, _, _, flags, _, node in entries):
        return False
    _, end, pos, size, flags, _, _ = entries[-1]
    return end == tokens[0][0] and pos + size == m and not flags & FLAG_NO_SAMPLE


def placement_violation(view: RunView, call, roles: dict, mode: str):
    """None when a long request's device work follows the roles of serving-config.md Section 4."""
    tag, m = call["id"], view.m(call)
    entries = view.entries(tag)
    if not entries:
        return "no device work recorded for the tag"
    prefill_nodes = {node for (_, _, pos, n_in, flags, _, node) in entries if flags & FLAG_PREFILL and pos < m - 1}
    decode_nodes = {node for (_, _, _, _, flags, _, node) in entries if not flags & FLAG_PREFILL}
    imports = [(n, line) for n, line in view.imports_into(tag) if line["outcome"] == "applied"]
    exports = view.exports_of(tag)
    if mode == "colocated":
        nodes = {node for (*_, node) in entries}
        if len(nodes) != 1:
            return "colocated request ran on %s" % sorted(nodes)
        if imports or exports:
            return "colocated request made exports or imports"
        return None
    if len(prefill_nodes) != 1 or roles.get(next(iter(prefill_nodes))) != "prefill":
        return "prompt prefilled on %s (roles %s)" % (sorted(prefill_nodes), roles)
    if decode_nodes and (len(decode_nodes) != 1 or roles.get(next(iter(decode_nodes))) != "decode"):
        return "decode entries on %s (roles %s)" % (sorted(decode_nodes), roles)
    k = len(call["oracle"]["token_ids"])
    if k == 1:
        if not imports and finished_at_prefill(view, call, roles):
            return None
        if len(imports) != 1 or roles.get(imports[0][0]) != "decode":
            return "expected one applied import unless generation finished on the prefill device"
    if k >= 2:
        if len(decode_nodes) != 1:
            return "no decode device"
        dnode = next(iter(decode_nodes))
        second = [produced for produced, pos, _, node in view.tokens(tag) if pos == m]
        cutoff = min(second) if second else math.inf
        local = sum(n_in for (start, _, _, n_in, flags, _, node) in entries
                    if node == dnode and flags & FLAG_PREFILL and start < cutoff)
        if local > BLOCK_TOKENS:
            return "decode device prefilled %d prompt positions" % local
        if len([1 for n, _ in imports if n == dnode]) != 1:
            return "%d applied imports into the decode device" % len(imports)
    return None


METRIC_LINE = re.compile(r"^([A-Za-z_:][A-Za-z0-9_:]*)(\{(.*)\})?\s+(\S+)(\s+\S+)?$")
LABEL = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"')


def parse_metrics(text):
    """[(name, labels, value)] of a Prometheus text exposition."""
    rows = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = METRIC_LINE.match(line.strip())
        if not match:
            continue
        labels = {k: v for k, v in LABEL.findall(match.group(3) or "")}
        try:
            value = float(match.group(4))
        except ValueError:
            continue
        rows.append((match.group(1), labels, value))
    return rows
