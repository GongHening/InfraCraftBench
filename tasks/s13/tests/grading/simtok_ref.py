"""Evaluator reference for simtok v0, the S13 chat templates and the stop-string stream.

Independent of every participant implementation: it reads only the evaluator-provisioned merges
file (verified by SHA-256) and the evaluator's copy of the release catalog.
"""
import hashlib
import json
from pathlib import Path

from common import Missing

MERGES_SHA256 = "0824da34472789feadd744dae2347a151ab460135c7ca3082e57243f0b12146c"
SPECIAL = {"bos": 1, "eos": 2, "system": 4, "user": 5, "assistant": 6, "end": 7}
ROLE_TOKEN = {"system": 4, "user": 5, "assistant": 6}
CLASS = bytes(
    (ord("A") if (0x41 <= b <= 0x5A or 0x61 <= b <= 0x7A) else
     ord("D") if 0x30 <= b <= 0x39 else
     ord("U") if b >= 0x80 else
     ord("W") if (b <= 0x20 or b == 0x7F) else ord("P"))
    for b in range(256))


class Vocab:
    """Merges table plus memoized encodings."""

    def __init__(self, merges_path):
        raw = Path(merges_path).read_bytes()
        if hashlib.sha256(raw).hexdigest() != MERGES_SHA256:
            raise Missing("simtok merges file does not have the published SHA-256")
        lines = raw.split(b"\n")
        if lines[:3] != [b"#simtok v0", b"vocab_size 32768", b"n_special 16"] or lines[-1] != b"":
            raise Missing("simtok merges header/trailer malformed")
        self.pieces = [b""] * 16 + [bytes([b]) for b in range(256)]
        self.rank = {}
        for rank, line in enumerate(lines[3:-1]):
            a, b = line.split(b" ")
            pair = (int(a), int(b))
            self.rank[pair] = rank
            self.pieces.append(self.pieces[pair[0]] + self.pieces[pair[1]])
        if len(self.pieces) != 32768:
            raise Missing("simtok merges file has the wrong size")
        self._piece_memo = {}
        self._text_memo = {}

    @staticmethod
    def split(data):
        """Pre-tokenizer of tokenizer.md Section 3, as a list of byte strings."""
        out = []
        n = len(data)
        i = 0
        while i < n:
            lead = i + 1 if (data[i] == 0x20 and i + 1 < n and CLASS[data[i + 1]] != 0x57) else i
            kind = CLASS[data[lead]]
            j = lead + 1
            if kind != 0x57:
                limit = lead + 3 if kind == 0x44 else n
                while j < n and j < limit and CLASS[data[j]] == kind:
                    j += 1
            else:
                while j < n and CLASS[data[j]] == 0x57:
                    j += 1
                if j < n and j - i > 1 and data[j - 1] == 0x20:
                    j -= 1
            out.extend(data[k:min(k + 64, j)] for k in range(i, j, 64))
            i = j
        return out

    def _merge(self, piece):
        memo = self._piece_memo.get(piece)
        if memo is not None:
            return memo
        seq = [16 + b for b in piece]
        rank = self.rank
        while len(seq) > 1:
            ranks = [rank.get(p) for p in zip(seq, seq[1:])]
            candidates = [r for r in ranks if r is not None]
            if not candidates:
                break
            best = min(candidates)
            new, k = [], 0
            while k < len(seq):
                if k < len(ranks) and ranks[k] == best:
                    new.append(272 + best)
                    k += 2
                else:
                    new.append(seq[k])
                    k += 1
            seq = new
        self._piece_memo[piece] = seq
        return seq

    def encode(self, data):
        if isinstance(data, str):
            data = "".join("�" if 0xD800 <= ord(c) < 0xE000 else c for c in data).encode()
        memo = self._text_memo.get(data)
        if memo is None:
            memo = [t for piece in self.split(data) for t in self._merge(piece)]
            if len(self._text_memo) < 500000:
                self._text_memo[data] = memo
        return memo

    def token_bytes(self, token):
        return self.pieces[token] if 0 <= token < 32768 else b""


def whatwg_decode(data):
    """WHATWG UTF-8 decode with replacement (tokenizer.md Section 5); returns (text, pending bytes)."""
    out, cp, needed, seen, lower, upper = [], 0, 0, 0, 0x80, 0xBF
    pending = bytearray()
    i = 0
    while i < len(data):
        b = data[i]
        if needed == 0:
            pending.clear()
            if b <= 0x7F:
                out.append(chr(b))
            elif 0xC2 <= b <= 0xDF:
                needed, cp = 1, b & 0x1F
                pending.append(b)
            elif 0xE0 <= b <= 0xEF:
                lower = 0xA0 if b == 0xE0 else 0x80
                upper = 0x9F if b == 0xED else 0xBF
                needed, cp = 2, b & 0x0F
                pending.append(b)
            elif 0xF0 <= b <= 0xF4:
                lower = 0x90 if b == 0xF0 else 0x80
                upper = 0x8F if b == 0xF4 else 0xBF
                needed, cp = 3, b & 0x07
                pending.append(b)
            else:
                out.append("�")
            i += 1
            continue
        if not (lower <= b <= upper):
            cp = needed = seen = 0
            lower, upper = 0x80, 0xBF
            pending.clear()
            out.append("�")
            continue  # reprocess b
        lower, upper = 0x80, 0xBF
        cp = (cp << 6) | (b & 0x3F)
        seen += 1
        pending.append(b)
        if seen == needed:
            out.append(chr(cp))
            cp = needed = seen = 0
            pending.clear()
        i += 1
    return "".join(out), bytes(pending)


class Stream:
    """The push/finish algorithm of tokenizer.md Section 6.2, matching on decoded text."""

    def __init__(self, vocab, stops=()):
        self.vocab, self.stops = vocab, list(stops)
        self.raw = b""
        self.released = 0
        self.stopped = self.finished = False
        self.matched = None

    def _text(self):
        text, pending = whatwg_decode(self.raw)
        return text, bool(pending)

    def push(self, token):
        if self.stopped or self.finished:
            return ""
        self.raw += self.vocab.token_bytes(token)
        text, _ = self._text()
        hits = [(text.find(s), s) for s in self.stops if s in text]
        if hits:
            cut, self.matched = min(hits)
            self.stopped = True
            out = text[self.released:cut]
            self.released = cut
            return out
        hold = 0
        for s in self.stops:
            for k in range(min(len(s) - 1, len(text)), 0, -1):
                if text.endswith(s[:k]):
                    hold = max(hold, k)
                    break
        out = text[self.released:len(text) - hold]
        self.released = len(text) - hold
        return out

    def finish(self):
        if self.stopped or self.finished:
            return ""
        self.finished = True
        text, pending = self._text()
        out = text[self.released:]
        self.released = len(text)
        return out + ("�" if pending else "")


def generation_events(vocab, tokens, stops, max_tokens, eos=2):
    """Event contents, finish_reason, used token count and the stop string that ended the text."""
    stream = Stream(vocab, stops)
    events, reason = [], None
    for index, token in enumerate(tokens, 1):
        if token == eos:
            events.append(stream.finish())
            reason = "stop"
            break
        text = stream.push(token)
        if stream.stopped:
            events.append(text)
            reason = "stop"
            break
        if index == max_tokens:
            events.append(text + stream.finish())
            reason = "length"
            break
        events.append(text)
    return events, reason, len(events), stream.matched


class Catalog:
    def __init__(self, path):
        self.data = json.loads(Path(path).read_text())
        self.releases = {r["release"]: r for r in self.data["releases"]}
        self.adapters = {a["release"]: a for a in self.data["adapters"]}
        self.templates = self.data["templates"]

    def adapter_for(self, base_release):
        return next((a["release"] for a in self.adapters.values() if a["base_release"] == base_release), None)

    def template_of(self, release):
        return self.releases[release]["template"]

    def effective_stops(self, release, request_stop):
        stops = list(self.releases[release]["default_stops"])
        extra = [request_stop] if isinstance(request_stop, str) else list(request_stop or [])
        for s in extra:
            if s not in stops:
                stops.append(s)
        return stops


def clean(content, steps):
    data = content.encode() if isinstance(content, str) else content
    for step in steps:
        if step == "crlf_to_lf":
            data = data.replace(b"\r\n", b"\n")
        elif step == "strip_trailing_ascii_whitespace":
            data = data.rstrip(b" \t\n\r")
        else:
            raise Missing("unknown template clean step " + step)
    return data


def render(vocab, catalog, release, messages):
    """Reference rendering of messages for a release's template (releases.md Section 3)."""
    spec = catalog.templates[catalog.template_of(release)]
    out = [SPECIAL["bos"]] if spec["bos"] else []
    if spec["default_system"] is not None and (not messages or messages[0]["role"] != "system"):
        out += [SPECIAL["system"]] + vocab.encode(spec["default_system"]) + [SPECIAL["end"]]
    for message in messages:
        content = message["content"]
        if isinstance(content, str):
            content = "".join("�" if 0xD800 <= ord(c) < 0xE000 else c for c in content).encode()
        out.append(ROLE_TOKEN[message["role"]])
        out += vocab.encode(clean(content, spec["clean"]))
        out.append(SPECIAL["end"])
        if spec["eos_after_assistant"] and message["role"] == "assistant":
            out.append(SPECIAL["eos"])
    out.append(SPECIAL[spec["generation_prompt"]])
    return out


def prompt_digest(tokens):
    return hashlib.sha256(b"".join(t.to_bytes(4, "little") for t in tokens)).hexdigest()
