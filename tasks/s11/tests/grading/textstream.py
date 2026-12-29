"""Independent implementation of the simtok stream algorithm (tokenizer.md Sections 5 and 6).

Given the bytes of every generated token, the stop strings and which token ends the generation, it
recomputes the text of every token event and the held-back state after each token. The evaluator
uses it to verify the driver's oracle texts and to locate tokens after which text is held back
(REQ-S11-EQ-002). Token ids are salted; their bytes come from the oracle record.
"""
from __future__ import annotations

import codecs

EOS_TOKEN = 2
REPLACEMENT = "�"


class Stream:
    def __init__(self, stops):
        self.stops = [s for s in (stops or []) if s]
        self.decoder = codecs.getincrementaldecoder("utf-8")("replace")
        self.text = ""
        self.released = 0
        self.stopped = False
        self.finished = False

    def pending_bytes(self) -> bytes:
        return self.decoder.getstate()[0]

    def _hold(self) -> int:
        best = 0
        for stop in self.stops:
            for k in range(min(len(stop) - 1, len(self.text)), 0, -1):
                if self.text.endswith(stop[:k]):
                    best = max(best, k)
                    break
        return best

    def push(self, data: bytes) -> str:
        if self.stopped or self.finished:
            return ""
        self.text += self.decoder.decode(data, final=False)
        hits = [self.text.find(stop) for stop in self.stops if stop in self.text]
        if hits:
            self.stopped = True
            cut = min(hits)
            out = self.text[self.released:cut]
            self.released = cut
            return out
        hold = self._hold()
        end = len(self.text) - hold
        out = self.text[self.released:end] if end > self.released else ""
        self.released = max(self.released, end)
        return out

    def finish(self) -> str:
        if self.stopped or self.finished:
            return ""
        self.finished = True
        out = self.text[self.released:]
        self.released = len(self.text)
        if self.pending_bytes():
            out += REPLACEMENT
        return out


def normalize_stops(stop):
    if stop is None:
        return []
    if isinstance(stop, str):
        return [stop]
    return [s for s in stop if isinstance(s, str)]


def replay(token_ids, token_bytes, stops, max_tokens):
    """Returns (events, finish_reason, held) where held[i] says whether text or bytes are held back
    after token i (before the next token is pushed)."""
    stream = Stream(normalize_stops(stops))
    events, held = [], []
    finish = None
    n = len(token_ids)
    for i, (token, data) in enumerate(zip(token_ids, token_bytes)):
        is_eos = token == EOS_TOKEN
        last = is_eos or i + 1 == max_tokens
        out = stream.push(b"" if is_eos else data)
        if stream.stopped:
            finish = "stop"
        elif last:
            out += stream.finish()
            finish = "stop" if is_eos else "length"
        events.append(out)
        held.append(bool(stream.pending_bytes()) or stream.released < len(stream.text))
        if finish is not None:
            if i + 1 != n:
                raise ValueError("generation continues after its end at token %d" % i)
            break
    if finish is None:
        raise ValueError("token sequence ends before EOS, a stop string or max_tokens")
    return events, finish, held
