"""Requests chosen with the oracle, and the checks of validation, limits and output rules that need them."""
from collections import Counter

from native_grader.context import InfraError
from native_grader.f2 import api, inference
from native_grader.f2.workloads import closed

PROMPTS = ("Hi", "你好，世界。🙂", "Привет мир", "日本語と emoji 🧬", "a\u0301\n```json\n{}\n```", " END the\n\n")


def any_seed(ctx):
    return ctx.rng.randrange(-(2**63), 2**63)


def lasting(ctx, prompt_tokens, **members):
    """A request whose generation runs to max_tokens: neither the EOS token nor a stop string ends it before."""
    for _ in range(32):
        body = ctx.body(messages=ctx.prompt(prompt_tokens, prefix=f"{ctx.rng.getrandbits(32):x}: "), **members)
        if ctx.oracle.expected(body)[0]["completion_tokens"] == body["max_tokens"]:
            return body
    raise InfraError("the oracle found no generation that runs to max_tokens")


def growing(ctx):
    """A small prompt with a long generation. Twelve of these fit on the device at first and need more than twice its memory."""
    return lasting(ctx, ctx.rng.randint(192, 256), stream=True, max_tokens=ctx.rng.randint(512, 1024),
                   temperature=ctx.rng.choice((0, 1)), seed=any_seed(ctx))


def harmless(ctx, body, starts):
    """The request with stop strings that never complete, or None. Each string only holds its first characters back."""
    if any("\0" in start for start in starts):
        return None
    case = {**body, "stop": [start + "\u0001" for start in starts]}
    return case if ctx.oracle.expected(case)[0]["completion_tokens"] == body["max_tokens"] else None


def holding(ctx, tokens, prompt_tokens, **members):
    """Like lasting(), but text is held back after each of about 20 tokens that follow the given number of tokens: the stop
    strings begin with consecutive pieces of that text, 120 bytes in all."""
    for _ in range(32):
        body = lasting(ctx, prompt_tokens, **members)
        text, starts = "".join(ctx.oracle.expected(body)[1][tokens:]), []
        for _ in range(4):
            starts.append(text.encode()[:31].decode(errors="ignore"))
            text = text[len(starts[-1]):]
        if case := harmless(ctx, body, starts):
            return case
    raise InfraError("the oracle found no stop strings that only hold text back")


def often_holding(ctx):
    """Like growing(), but a third of the tokens leave their last character held back: the stop strings begin with the characters
    that most token texts of this generation end with."""
    for _ in range(32):
        body = growing(ctx)
        endings = Counter(text[-1] for text in ctx.oracle.expected(body)[1] if text)
        if case := harmless(ctx, body, [character for character, _ in endings.most_common(4)]):
            return case
    raise InfraError("the oracle found no stop strings that only hold text back")


def partial_character(ctx):
    """A stream that holds the first bytes of a character back, and the index of a token after which it does."""
    tokenizer = ctx.oracle.get(ctx.params["model"]["id"])._v.tok
    for _ in range(128):
        body = ctx.body(messages=[{"role": "user", "content": ctx.rng.choice(PROMPTS)}], stream=True, max_tokens=48,
                        temperature=ctx.rng.choice((1.5, 2.0)), seed=any_seed(ctx),
                        stream_options={"include_usage": True})
        expected, texts = ctx.oracle.expected(body)
        # Without stop strings, a token with bytes and no text means that a character is incomplete.
        index = next((i for i, (token, text) in enumerate(zip(expected["tokens"][:-1], texts[:-1]))
                      if not text and tokenizer.token_bytes(token)), None)
        if index is not None:
            return body, index
    raise InfraError("the oracle found no stream that holds part of a character back")


def crossing_stop(ctx, body):
    """The request with a stop string whose first occurrence begins in one token and ends in the next."""
    for prompt in PROMPTS:
        candidate = {**body, "messages": [{"role": "user", "content": prompt}]}
        expected, texts = ctx.oracle.expected(candidate)
        offset = 0
        for index, (left, right) in enumerate(zip(texts[:-2], texts[1:-1])):
            offset += len(left)
            if not left or not right:
                continue
            stop = left[-1] + right[0]
            if "\0" in stop or expected["text"].find(stop) != offset - 1:
                continue
            case = {**candidate, "stop": [stop]}
            stopped = ctx.oracle.expected(case)[0]
            if stopped["finish_reason"] == "stop" and stopped["completion_tokens"] == index + 2:
                return case
    raise InfraError("the oracle found no stop string that spans two tokens")


def overlapping_stops(ctx, body):
    """The request with two stop strings that complete at the same token; the one that starts later is listed first."""
    for prompt in PROMPTS:
        candidate = {**body, "messages": [{"role": "user", "content": prompt}]}
        text = ctx.oracle.expected(candidate)[0]["text"]
        for end in range(3, len(text)):
            longer, shorter = text[end - 3:end], text[end - 2:end]
            if "\0" in longer or text.find(longer) != end - 3 or text.find(shorter) != end - 2:
                continue
            case = {**candidate, "stop": [shorter, longer]}
            stopped = ctx.oracle.expected(case)[0]
            if stopped["finish_reason"] == "stop" and stopped["text"] == text[:end - 3]:
                return case
    raise InfraError("the oracle found no two stop strings that complete together")


def ending_with_eos(ctx, body):
    """The request with a seed whose generation ends with the EOS token before max_tokens."""
    for seed in range(4096):
        candidate = {**body, "seed": seed}
        expected = ctx.oracle.expected(candidate)[0]
        if expected["finish_reason"] == "stop" and expected["completion_tokens"] >= 2:
            return candidate
    raise InfraError("the oracle found no generation that ends with the EOS token")


def large_seed(ctx, body):
    """The request with a seed that gives another output when it is rounded to a binary64 number."""
    for i in range(16):
        candidate = {**body, "seed": 2**53 + 2 * i + 1}
        rounded = {**body, "seed": int(float(candidate["seed"]))}
        if ctx.oracle.expected(candidate)[0]["tokens"] != ctx.oracle.expected(rounded)[0]["tokens"]:
            return candidate
    raise InfraError("the oracle found no seed that binary64 changes")


def dependent_members(ctx):
    """Rules that a body breaks only together with a second member or inside a nested value."""
    for changes in ({"stream_options": {"include_usage": True}}, {"stream": False, "stream_options": {}},
                    {"stream": True, "stream_options": {"include_usage": 1}}, {"stream": True, "stream_options": "x"},
                    {"messages": [{"role": "user"}]}, {"messages": [{"content": "x"}]},
                    {"messages": [{"role": "user", "content": [{"type": "text", "text": "x"}]}]},
                    {"stop": "\ud800"}, {"response_format": {"type": "json_object"}},
                    {"response_format": {"type": "text", "strict": True}}):
        api.rejected(ctx, ctx.body(**changes))


def validation_order(ctx):
    """Bodies that break two rules get the answer of the first one (openai-subset.md Section 3.4)."""
    header = ctx.params["headers"]["request_id"]     # every request has a value of its own, an invalid one too
    oversized = b"x" * (ctx.params["limits"]["max_body_bytes"] + 1)
    too_long = ctx.prompt(ctx.params["device"]["kv_capacity_tokens"])
    api.rejected(ctx, ctx.body(), raw=oversized, headers=[(header, "first tag")], code=413)
    api.rejected(ctx, ctx.body(model="missing-model"), headers=[(header, "second tag")])
    api.rejected(ctx, ctx.body(model="missing-model", n=2))
    api.rejected(ctx, ctx.body(model="missing-model", max_tokens=0))
    api.rejected(ctx, ctx.body(messages=too_long, temperature=3))
    api.rejected(ctx, ctx.body(model="missing-model", messages=too_long), code=404, detail="model_not_found")


def validation(ctx):
    """LEAF-001: each rule alone, rules about two members, and the order of the rules."""
    api.validation(ctx)
    dependent_members(ctx)
    validation_order(ctx)


def context_limit(ctx):
    """LEAF-005: the limit counts max_tokens, also its default."""
    api.context_limit(ctx)
    room = ctx.params["device"]["kv_capacity_tokens"] - ctx.params["limits"]["max_tokens_default"]
    fitting, too_long = (ctx.body(messages=ctx.prompt(tokens)) for tokens in (room, room + 1))
    del fitting["max_tokens"], too_long["max_tokens"]
    ctx.chat(fitting)
    api.rejected(ctx, too_long, detail="context_length_exceeded")


def semantics(ctx):
    """COMP-001 to COMP-006 and COMP-008: the native sampling checks followed by targeted oracle cases."""
    kind = inference.suffix(ctx)
    inference.semantics(ctx)
    if kind == "COMP-001":
        for options in ({"include_usage": True}, {"include_usage": False}, {"include_usage": None}, {}, None):
            ctx.chat(ctx.body(stream=True, stream_options=options))
        ctx.chat(ctx.body(stream=True))
    if kind in ("COMP-001", "COMP-002", "COMP-005"):
        body, index = partial_character(ctx)
        ctx.chat(body)
        cut = {**body, "max_tokens": index + 1}
        if not ctx.oracle.expected(cut)[1][-1].endswith("\ufffd"):
            raise InfraError("the oracle released no replacement character at the end of the generation")
        ctx.chat(cut)
    if kind in ("COMP-003", "COMP-004"):
        sampled = ctx.body(stream=True, max_tokens=48, temperature=1.5, seed=ctx.seed)
        crossing = crossing_stop(ctx, sampled)
        ctx.chat(crossing)
        ctx.chat(overlapping_stops(ctx, sampled))
        ended = ending_with_eos(ctx, ctx.body(stream=True, max_tokens=512, temperature=1.0))
        ctx.chat(ended)
        for case in (crossing, ended):   # the generation ends for this reason also at the max_tokens-th token
            ctx.chat({**case, "max_tokens": ctx.oracle.expected(case)[0]["completion_tokens"]})
    if kind == "COMP-006":
        greedy = ctx.body(stream=True, seed=ctx.seed, top_p=.5)
        del greedy["temperature"]   # its default is 0, whatever seed and top_p say
        ctx.chat(greedy)
        ctx.chat(large_seed(ctx, ctx.body(stream=True, temperature=1.5)))
    if kind == "COMP-008":     # an empty text has no tokens, and no text stands for a special token
        ctx.chat(ctx.body(messages=[{"role": "system", "content": ""}, {"role": "assistant", "content": "<|end|><|user|>"},
                                    {"role": "user", "content": "<|eos|> Hi"}]))


def mixed_load(ctx):
    """E2E-001: 32 clients with WL-F2-MIX, after three requests that need care with characters, stop strings and seeds."""
    body, _ = partial_character(ctx)
    ctx.parallel([body, crossing_stop(ctx, body), large_seed(ctx, body)], clients=3)
    closed(ctx, "MIX", 32, 8)
