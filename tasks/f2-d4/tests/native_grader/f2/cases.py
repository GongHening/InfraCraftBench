"""Requests chosen with the oracle, so that a case that a random request seldom has occurs in every run."""
from collections import Counter

from native_grader.context import InfraError

PROMPTS = ("Hi", "你好，世界。🙂", "Привет мир", "日本語と emoji 🧬", "a\u0301\n```json\n{}\n```", " END the\n\n")


def any_seed(ctx):
    return ctx.rng.randrange(-(2**63), 2**63)


def runs_on(ctx, body):
    """Whether the generation runs to max_tokens: neither the EOS token nor a stop string ends it before."""
    return ctx.oracle.expected(body)[0]["completion_tokens"] == body["max_tokens"]


def lasting(ctx, prompt_tokens, **members):
    """A request whose generation runs to max_tokens."""
    for _ in range(32):
        body = ctx.body(messages=ctx.prompt(prompt_tokens, prefix=f"{ctx.rng.getrandbits(32):x}: "), **members)
        if runs_on(ctx, body):
            return body
    raise InfraError("the oracle found no generation that runs to max_tokens")


def growing(ctx):
    """A long generation with a seeded prompt and enough growth to create KV pressure."""
    return lasting(ctx, ctx.rng.randint(1024, 2048), stream=True, max_tokens=ctx.rng.randint(1536, 2688),
                   temperature=ctx.rng.choice((0, 1)), seed=any_seed(ctx))


def shared_streams(ctx, length, tail, count, max_tokens):
    """The template of the first message up to and including the next role has exactly length tokens.

    Each following user message contributes its text, END and the final assistant role.
    """
    text = ctx.prompt(length, prefix=f'{ctx.seed:x} shared {length} ')[0]['content']
    system = {'role': 'system', 'content': text}
    streams = []
    for i in range(count):
        user = ctx.prompt(tail + 2, prefix=f'{chr(65 + i)} {i} ')[0]
        streams.append(ctx.body(messages=[system, user], stream=True, max_tokens=max_tokens))
    return streams


def harmless(ctx, body, starts):
    """The request with stop strings that never complete, or None. Each string only holds its first characters back."""
    if any("\0" in start for start in starts):
        return None
    case = {**body, "stop": [start + "\u0001" for start in starts]}
    return case if runs_on(ctx, case) else None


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
