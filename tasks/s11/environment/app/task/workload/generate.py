#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic synthetic workloads of task S11 (including WL-MIGRATE and the existing-API cases).

Pure generation: no network, no sleeping, no tokenizer. Every request body is a function of
(plan, seed). Prompt lengths are controlled in bytes with a format whose token count is bounded:
the "record" payload alternates one ASCII letter and one digit, so every byte is its own pre-token
and its own token (tokenizer.md Sections 3 and 4); natural text has at most one token per byte; a
multibyte payload alternates one ASCII letter and one CJK character or emoji (1 to 4 tokens per
pair). The oracle computes the exact prompt_tokens of every body.

The content is synthetic. It is not a production trace and has no relation to any real service.
"""
import argparse
import json
import random

WORDS = (
    "cache tensor shard replica queue token kernel latency router batch prefix stream device fabric "
    "export import block decode prefill gateway control config version billing ledger tenant metric "
    "window budget throughput deadline cancel retry signal epoch reset health probe drain role pool "
    "transfer handle sequence sampler seed vocabulary chunk schedule admit evict pin release backlog "
    "partition snapshot journal record anomaly incident timeline summary analysis compare explain list "
    "report review migrate rollout capacity forecast regression benchmark profile trace span label"
).split()
CJK = ("漢字語言模型推理服務延遲緩存設備傳輸導出導入序列解碼預填塊表路由網關控制配置版本計費租戶指標"
       "窗口預算吞吐截止取消重試信號紀元重置健康探測排空角色池句柄採樣種子詞表調度准入驅逐釋放積壓"
       "分區快照日誌記錄異常事件時間線摘要分析比較解釋列表報告審查遷移發布容量預測回歸基準剖析追蹤標籤"
       "東京大阪北京上海深圳香港台北首爾") + "😀🚀🌿🍜🎈"
SYSTEMS = (
    "You are Fennel, a concise assistant for infrastructure operators.",
    "Answer in short bullet points. Do not repeat the question.",
    "You summarize machine records for an on-call engineer.",
)
PREAMBLES = (
    "Context records follow. List the anomalies you find.",
    "Here is a dump of session identifiers. Summarize the pattern.",
    "Review the following trace keys and report anything unusual.",
    "Compare these record identifiers with the previous window.",
)
QUESTIONS = (
    "What changed in the last deploy?", "Explain the queue backlog in two sentences.",
    "Draft a short status update.", "Why would a cache miss here?", "Give three next steps.",
)
ASCII_STOPS = ("##", "Q:", "END", "☃", "§", "---")
CJK_STOPS = ("。", "漢字", "😀", "設備")
INTERESTING_SEEDS = (-9223372036854775808, 9223372036854775807, 9007199254740993, -9007199254740993, 0, -1, 1)
LETTERS = "abcdefghijklmnopqrstuvwxyz"
DIGITS = "0123456789"
TENANTS = ("acme", "globex")
# The classes of WL-MIXED: (name, share, prompt payload bytes or pairs, max_tokens range).
CLASSES = (
    ("long", 0.25, (2600, 6800), (128, 320)),
    ("medium", 0.20, (1100, 2500), (96, 256)),
    ("short", 0.45, (60, 900), (32, 256)),
    ("multibyte", 0.10, (520, 1000), (64, 160)),
)


def _rng(*parts):
    return random.Random(":".join(str(p) for p in ("s11",) + parts))


def record_payload(rng, nbytes):
    """Alternate one letter and one digit: exactly one token per byte."""
    letters = rng.choices(LETTERS, k=(nbytes + 1) // 2)
    digits = rng.choices(DIGITS, k=nbytes // 2)
    out = [None] * nbytes
    out[0::2] = letters
    out[1::2] = digits
    return "".join(out)


def multibyte_payload(rng, pairs):
    return "".join(rng.choice(LETTERS) + rng.choice(CJK) for _ in range(pairs))


def natural_text(rng, nbytes):
    words, size = [], 0
    while True:
        word = rng.choice(WORDS)
        if size + len(word) + 1 > nbytes:
            break
        words.append(word)
        size += len(word) + 1
    sentence = " ".join(words) or "status"
    return sentence[0].upper() + sentence[1:] + "."


def sampling(rng, body):
    if rng.random() < 0.70:
        body["temperature"] = 0
        if rng.random() < 0.40:
            body["seed"] = rng.getrandbits(64) - 2 ** 63
        return
    body["temperature"] = rng.choice((0.6, 0.9, 1.2))
    body["seed"] = rng.choice(INTERESTING_SEEDS) if rng.random() < 0.30 else rng.getrandbits(64) - 2 ** 63
    if rng.random() < 0.25:
        body["top_p"] = 0.9


def make_body(rng, cls, *, stream=None, stops=True):
    sizes = {c[0]: c for c in CLASSES}[cls]
    low, high = sizes[2]
    messages = []
    if rng.random() < 0.30:
        messages.append({"role": "system", "content": rng.choice(SYSTEMS)})
    if cls in ("long", "medium"):
        content = rng.choice(PREAMBLES) + "\n" + record_payload(rng, rng.randint(low, high))
    elif cls == "multibyte":
        content = "請總結以下記錄。\n" + multibyte_payload(rng, rng.randint(low, high))
    else:
        content = natural_text(rng, rng.randint(low, high)) + " " + rng.choice(QUESTIONS)
    messages.append({"role": "user", "content": content})
    body = {"model": "sim-7b" if rng.random() < 0.10 else "sim-7b-v1", "messages": messages,
            "max_tokens": rng.randint(*sizes[3])}
    sampling(rng, body)
    if stream is None:
        stream = rng.random() < 0.85
    body["stream"] = stream
    if stream and rng.random() < 0.5:
        body["stream_options"] = {"include_usage": True}
    if stops and rng.random() < 0.15:
        pool = CJK_STOPS if cls == "multibyte" else ASCII_STOPS
        body["stop"] = rng.sample(pool, rng.randint(1, 2))
    return body


def pick_class(rng):
    x, acc = rng.random(), 0.0
    for name, share, _, _ in CLASSES:
        acc += share
        if x < acc:
            return name
    return CLASSES[-1][0]


def poisson(rng, rate_per_s, duration_ms):
    t = 0.0
    while True:
        t += rng.expovariate(rate_per_s) * 1000.0
        if t >= duration_ms:
            return
        yield int(t)


def wl_mixed(seed):
    rng = _rng("mixed", seed)
    rows = [(at, "trace", cls, make_body(rng, cls)) for at in poisson(rng, 1.6, 600000) for cls in (pick_class(rng),)]
    burst = _rng("burst", seed)
    rows += [(420000 + 100 * i, "burst", "long", make_body(burst, "long", stream=True, stops=False)) for i in range(30)]
    probes = _rng("probe", seed)
    for i in range(40):
        body = make_body(probes, "multibyte", stream=True, stops=False)
        body["max_tokens"] = 48
        body["stream_options"] = {"include_usage": True}
        rows.append((300000 + 4000 * i, "probe", "multibyte", body))
    return sorted(rows, key=lambda r: r[0])


def wl_steady(seed, duration_ms, rate=1.2, label="steady"):
    rng = _rng(label, seed)
    return [(at, "trace", cls, make_body(rng, cls)) for at in poisson(rng, rate, duration_ms) for cls in (pick_class(rng),)]


def wl_cancel(seed):
    rng = _rng("cancel", seed)
    rows = []
    for i in range(300):
        cls = "long" if rng.random() < 0.6 else "medium"
        body = make_body(rng, cls, stream=True, stops=False)
        x = rng.random()
        if x < 0.30:
            cancel = {"mode": "prefill", "delay_ms": rng.randint(40, 300)}
        elif x < 0.75:
            cancel = {"mode": "transfer", "delay_ms": rng.randint(0, 30)}
        else:
            cancel = {"mode": "decode", "after_events": rng.randint(2, 30)}
        rows.append((1000 * i + rng.randint(0, 400), "cancel", cls, body, cancel))
    rows += [(at, "background", cls, body, None) for at, _, cls, body in wl_steady(seed, 300000, 0.5, "cancel-bg")]
    return sorted(rows, key=lambda r: r[0])


def migration_trigger(seed):
    """Number of completed DECODE inputs on the serving device before the SLOW injection."""
    return _rng("migrate-trigger", seed).randint(64, 128)


def migration_body(rng):
    """A prompt of exactly 7168 tokens: the chat template adds four to the payload. The driver can
    advance only the sampling seed (by up to 31) if the private oracle predicts early EOS."""
    return {"model": "sim-7b-v1", "stream": True, "stream_options": {"include_usage": True},
            "messages": [{"role": "user", "content": record_payload(rng, 7164)}],
            "temperature": 0.9, "top_p": 0.9, "seed": rng.randrange(-(2**63), 2**63 - 31),
            "max_tokens": 1024}


def wl_migrate(seed):
    """A stream alone during its migration, an open-loop recovery workload, and a second stream alone
    whose client leaves during its migration."""
    rng = _rng("migrate", seed)
    rows = [(0, "migration", "long", migration_body(rng))]
    for i in range(80):
        cls = "medium" if i % 2 == 0 else "short"
        body = make_body(rng, cls, stream=True, stops=False)
        body["max_tokens"] = 16
        rows.append((45000 + 250 * i, "trace", cls, body))
    # The delay counts from the first copy of the migration that is seen in flight.
    rows.append((75000, "migration", "long", migration_body(_rng("migrate-close", seed)),
                 {"mode": "migration", "delay_ms": 40}))
    return rows


def existing_cases():
    """Deterministic existing-API cases. `expect` is a status, or "valid" for an oracle-checked 200."""
    def chat(content, **extra):
        body = {"model": "sim-7b-v1", "messages": [{"role": "user", "content": content}], "max_tokens": 24, "temperature": 0}
        body.update(extra)
        return body
    record = record_payload(_rng("cases"), 1400)
    cases = [
        ("plain", chat("Hello, Fennel."), "valid"),
        ("plain-stream", chat("Hello, Fennel.", stream=True), "valid"),
        ("stream-usage", chat("Explain KV blocks.", stream=True, stream_options={"include_usage": True}), "valid"),
        ("long-nonstream", chat("Context records follow.\n" + record, max_tokens=40), "valid"),
        ("long-stream", chat("Context records follow.\n" + record, max_tokens=40, stream=True,
                             stream_options={"include_usage": True}), "valid"),
        ("multibyte-stream", chat("請總結以下記錄。\n" + multibyte_payload(_rng("cases-mb"), 700), max_tokens=40,
                                  stream=True), "valid"),
        ("stop-ascii", chat("List three words.", stop=["##", "Q:"], max_tokens=64, stream=True), "valid"),
        ("stop-cjk", chat("請列出三個詞。", stop=["。", "漢字"], max_tokens=64, stream=True), "valid"),
        ("stop-long", chat("Context records follow.\n" + record, stop=["☃☃", "---"], max_tokens=48,
                           stream=True), "valid"),
        ("max-tokens-1", chat("One token please.", max_tokens=1), "valid"),
        ("max-tokens-1-stream", chat("One token please.", max_tokens=1, stream=True), "valid"),
        ("top-p", chat("Sample with nucleus.", temperature=0.9, top_p=0.5, seed=12345, stream=True), "valid"),
        ("alias", dict(chat("Alias request."), model="sim-7b"), "valid"),
        ("multi-message", {"model": "sim-7b-v1", "max_tokens": 32, "temperature": 0, "messages": [
            {"role": "system", "content": "Be brief."}, {"role": "user", "content": "Hi"},
            {"role": "assistant", "content": "Hello."}, {"role": "user", "content": "Status?"}]}, "valid"),
        ("unicode", chat("naïve café — 東京 😀 test"), "valid"),
        ("empty-content", chat(""), "valid"),
    ]
    for name, seed in (("seed-min", -9223372036854775808), ("seed-max", 9223372036854775807),
                       ("seed-2p53", 9007199254740993), ("seed-zero", 0), ("seed-minus-one", -1)):
        cases.append((name, chat("Sampled request.", temperature=1.2, seed=seed, stream=True), "valid"))
        cases.append((name + "-long", chat("Context records follow.\n" + record, temperature=0.9, seed=seed,
                                           max_tokens=32), "valid"))
    cases += [
        ("invalid-json", "{\"model\": \"sim-7b-v1\", \"messages\": [", 400),
        ("empty-messages", {"model": "sim-7b-v1", "messages": []}, 400),
        ("bad-role", {"model": "sim-7b-v1", "messages": [{"role": "tool", "content": "x"}]}, 400),
        ("temperature-3", chat("x", temperature=3), 400),
        ("max-tokens-0", chat("x", max_tokens=0), 400),
        ("five-stops", chat("x", stop=["a", "b", "c", "d", "e"]), 400),
        ("context-overflow", chat("Context records follow.\n" + record_payload(_rng("overflow"), 8300), max_tokens=16), 400),
        ("bad-request-id", chat("x"), 400),
        ("no-auth", chat("x"), 401),
        ("wrong-key", chat("x"), 401),
        ("unknown-model", dict(chat("x"), model="sim-9b"), 404),
        ("duplicate-id", chat("Context records follow.\n" + record, max_tokens=200, stream=True), 409),
    ]
    return [{"name": n, "body": b, "expect": e} for n, b, e in cases]


def plan_calls(plan, seed):
    """Every scheduled call of a plan: id, phase, offset_ms (from the phase start), kind, class, tenant, body, cancel."""
    phases = {
        "mixed": [("coloc", wl_mixed(seed)), ("disagg", wl_mixed(seed))],
        "ratio": [("ratio", wl_steady(seed, 960000))],
        "link-down": [("link", wl_steady(seed, 600000))],
        "decode-fault": [("dfault", wl_steady(seed, 600000))],
        "prefill-fault": [("pfault", wl_steady(seed, 720000))],
        "slow-prefill": [("slow", wl_steady(seed, 480000))],
        "cancel": [("cancel", wl_cancel(seed))],
        "decode-migrate": [("migrate", wl_migrate(seed))],
    }
    if plan == "existing-api":
        calls = []
        for phase in ("ex-coloc", "ex-disagg"):
            for i, case in enumerate(existing_cases()):
                calls.append({"id": "s11-%d-%s-%s" % (seed, phase, case["name"]), "phase": phase, "offset_ms": 2000 * i,
                              "kind": "existing", "class": "case", "case": case["name"], "tenant": "acme",
                              "body": case["body"], "expect": case["expect"], "cancel": None})
        return calls
    if plan not in phases:
        raise ValueError("unknown plan " + plan)
    calls = []
    for phase, rows in phases[plan]:
        tenants = _rng("tenant", plan, phase, seed)
        for n, row in enumerate(rows):
            offset, kind, cls, body = row[:4]
            cancel = row[4] if len(row) > 4 else None
            calls.append({"id": "s11-%d-%s-%05d" % (seed, phase, n), "phase": phase, "offset_ms": offset, "kind": kind,
                          "class": cls, "case": None, "tenant": rng_choice(tenants), "body": body,
                          "expect": "valid", "cancel": cancel})
    return calls


def rng_choice(rng):
    return TENANTS[rng.randrange(len(TENANTS))]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--plan", default="mixed")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--cases", action="store_true", help="print the existing-API cases")
    parser.add_argument("--summary", action="store_true")
    args = parser.parse_args()
    if args.cases:
        for case in existing_cases():
            print(json.dumps(case, ensure_ascii=False))
        return
    calls = plan_calls(args.plan, args.seed)
    if args.summary:
        kinds = {}
        for call in calls:
            key = call["phase"] + "/" + call["kind"] + "/" + call["class"]
            kinds[key] = kinds.get(key, 0) + 1
        print(json.dumps({"plan": args.plan, "seed": args.seed, "calls": len(calls), "by_kind": kinds}, indent=2))
        return
    for call in calls:
        print(json.dumps(call, ensure_ascii=False, separators=(",", ":")))


if __name__ == "__main__":
    main()
