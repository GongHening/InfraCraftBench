"""The canary request of the daemon's start-up proof, computed by the oracle: the file the daemon reads with --canary-expect-file.

The daemon proves its salt before it serves: it runs a fixed request on scratch devices and compares the 50 tokens with the
output of the grader's oracle under the same run salt (a wrong, missing or public salt gives other tokens). The request is
"simaccel-canary/v0": model sim-1b-v1, two sequences, one greedy and one with temperature 0.7, top_p 0.9, seed 1234; each has a
prompt of 48 tokens (token j of sequence q is 16 + next() mod (vocab_size - 16) with a SplitMix64 generator of state
0xCA11AB1E00000000 + q), and the first 25 tokens the device samples for each are the output, those of sequence 0 first. The
daemon does not end a sequence at EOS, so neither does this (Oracle.device_tokens); the daemon batches the two sequences and
prefills in two chunks, the oracle runs them one after the other in one chunk, which the device's batch and chunk invariance
make the same.

    from simaccel_oracle import canary
    expectation = canary.canary(salt_bytes)              # {"canary": ..., "digest": "%016x", "tokens": [50 ints]}
    print(canary.to_json(expectation))                  # the bytes of `simaccel-daemon canary`

`simaccel-oracle --canary [--salt-fd N]` prints the same line.

With an adapter (interface 0.2) the same request runs with both sequences bound to it: `canary.canary(salt, lora="lora-alpha",
lora_version="v1")`, `simaccel-oracle --canary --lora lora-alpha --lora-version v1`, and the daemon's
`simaccel-daemon canary --lora lora-alpha --lora-version v1`. Its id is "simaccel-canary/v0-lora" and the line names the adapter:
{"canary":"simaccel-canary/v0-lora","lora":"lora-alpha","lora_version":"v1","digest":"..","tokens":[..]}. The canary without an
adapter is unchanged, byte for byte.
"""
from __future__ import annotations

import hashlib
import json

from .errors import BadInputError
from .oracle import Oracle, check_lora

CANARY_ID = "simaccel-canary/v0"
CANARY_ID_LORA = "simaccel-canary/v0-lora"               # the same request with both sequences bound to an adapter release
MODEL = "sim-1b-v1"
PROMPT_TOKENS = 48
SAMPLED_TOKENS = 25                                      # the one after the prefill and 24 decodes, per sequence
SAMPLING = ({}, {"temperature": "0.7", "top_p": "0.9", "seed": 1234})      # sequence 0 greedy, sequence 1 sampled
M64 = (1 << 64) - 1


def prompts(vocab_size: int) -> list:
    """The two prompts of 48 tokens."""
    out = []
    for q in range(2):
        state, prompt = (0xCA11AB1E00000000 + q) & M64, []
        for _ in range(PROMPT_TOKENS):
            state = (state + 0x9E3779B97F4A7C15) & M64
            z = state
            z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & M64
            z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & M64
            prompt.append(16 + (z ^ (z >> 31)) % (vocab_size - 16))
        out.append(prompt)
    return out


def digest(tokens) -> str:
    """The first 8 bytes of the SHA-256 of the tokens as little-endian 32-bit words, read as a little-endian 64-bit number, in
    16 lower-case hexadecimal digits."""
    h = hashlib.sha256(b"".join(int(t).to_bytes(4, "little") for t in tokens)).digest()
    return "%016x" % int.from_bytes(h[:8], "little")


def canary(salt=None, *, oracle: Oracle | None = None, vocab_path=None, lib_path=None, lora=None, lora_version=None) -> dict:
    """The expectation for a salt: None is the public dev salt, else 16 bytes. A running `oracle` for sim-1b-v1 under that salt can
    be given; else one is made for the call and closed. `lora` and `lora_version` (both or neither) bind both sequences to that
    adapter release; a running `oracle` must be bound to the same one."""
    adapter = check_lora(lora, lora_version)
    if oracle is not None:
        if oracle.model != MODEL:
            raise BadInputError(f"the canary runs on {MODEL}, not on {oracle.model}")
        if (oracle.lora, oracle.lora_version) != (adapter or (None, None)):
            raise BadInputError("the oracle is bound to another adapter than the canary asks for")
        return _canary(oracle)
    with Oracle(MODEL, salt, prewarm=False, vocab_path=vocab_path, lib_path=lib_path, lora=lora, lora_version=lora_version) as o:
        return _canary(o)


def _canary(o: Oracle) -> dict:
    tokens = []
    for prompt, sampling in zip(prompts(o.vocab_size), SAMPLING):
        tokens += o.device_tokens(prompt_tokens=prompt, count=SAMPLED_TOKENS, **sampling)
    if o.lora is None:
        return {"canary": CANARY_ID, "digest": digest(tokens), "tokens": tokens}
    return {"canary": CANARY_ID_LORA, "lora": o.lora, "lora_version": o.lora_version, "digest": digest(tokens), "tokens": tokens}


def to_json(expectation: dict) -> str:
    """One line without spaces and with the keys in the order of the daemon's output: byte for byte what `simaccel-daemon canary`
    prints (without the line end)."""
    return json.dumps(expectation, separators=(",", ":"))
