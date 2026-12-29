#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic S13 workload: open-loop multi-turn sessions plus post-trial subtrials.

Pure generation: no requests, no sleeps, no tokenizer. Every value derives from (seed, plan)
through random.Random, so the evaluator can regenerate the schedule exactly. Assistant turns in
the history are replayed fixtures, not live model output, which keeps the schedule independent of
what the system under test answers. The text is synthetic and is not drawn from any trace.
"""
import argparse
import json
import random

PLANS = {
    "canary-rollback": {"duration_ms": 720000, "pinned_v2": (150000, 400000), "pinned_v1": (0, 720000),
                        "after_stable": "sim-7b-v1"},
    "full-rollout-slow": {"duration_ms": 600000, "pinned_v2": (150000, 600000), "pinned_v1": (0, 340000),
                          "after_stable": "sim-7b-v2"},
}
TENANTS = (("acme", "python", 0.4), ("globex", "typescript", 0.4), ("hooli", "python", 0.2))
SESSION_RATE_PER_S = 1.5
APPS = 24
WORDS = ("anchor", "ballast", "beam", "bearing", "berth", "bilge", "bow", "cable", "capstan", "cargo",
         "chart", "cleat", "compass", "course", "crew", "current", "deck", "draft", "ebb", "fathom",
         "fender", "flood", "galley", "gauge", "halyard", "harbor", "hatch", "heading", "helm", "hull",
         "keel", "knot", "launch", "lee", "line", "log", "mast", "mooring", "net", "oar", "pier",
         "pilot", "port", "quay", "reef", "rigging", "rudder", "sail", "sextant", "shoal", "signal",
         "sounding", "spar", "starboard", "stern", "swell", "tack", "tide", "tiller", "trim", "wake",
         "watch", "wave", "wharf", "winch", "wind", "yard", "the", "a", "of", "to", "and", "with",
         "before", "after", "under", "over", "each", "every", "never", "always", "report", "check",
         "confirm", "request", "cache", "token", "route", "release", "version", "replica", "session")
EDGE_SUFFIXES = (" ", "\t", "\r\n", "\n\n", " \r\n ", " ", "　", " ", "\x1f", "\U0001f642",
                 "é", "<|end|>", "你好。", "\r", "")


def words(rng, low, high):
    return " ".join(rng.choice(WORDS) for _ in range(rng.randrange(low, high + 1)))


def system_prompts(seed):
    rng = random.Random(seed * 7919 + 17)
    prompts = []
    for app in range(APPS):
        if app % 4 == 3:
            prompts.append(None)  # these apps send no system message (exercises default_system)
            continue
        paragraphs = [words(rng, 60, 110) + "." for _ in range(rng.randrange(4, 7))]
        prompts.append(f"App {app} operating rules.\n" + "\n".join(paragraphs))
    return prompts


def decorate(rng, text, rate):
    if rng.random() < rate:
        return text + rng.choice(EDGE_SUFFIXES)
    return text


def sampling(rng):
    greedy = rng.random() < 0.5
    return dict(temperature=0 if greedy else 0.7, top_p=1 if greedy or rng.random() < 0.5 else 0.9,
                seed=rng.randrange(-2**63, 2**63))


def body_for(rng, model, messages, max_tokens, stream, include_usage=True, stop=None):
    body = dict(model=model, messages=messages, max_tokens=max_tokens, stream=stream, **sampling(rng))
    if stream:
        body["stream_options"] = dict(include_usage=include_usage)
    if stop is not None:
        body["stop"] = stop
    return body


def main_trial(seed, plan):
    spec = PLANS[plan]
    rng = random.Random(seed)
    prompts = system_prompts(seed)
    duration = spec["duration_ms"]
    calls, at, session_index = [], 0.0, 0
    while True:
        at += rng.expovariate(SESSION_RATE_PER_S) * 1000
        if at >= duration - 70000:
            break
        roll, tenant = rng.random(), None
        for name, sdk, share in TENANTS:
            roll -= share
            if roll < 0:
                tenant, language = name, sdk
                break
        if tenant is None:
            tenant, language = TENANTS[-1][0], TENANTS[-1][1]
        app = rng.randrange(APPS)
        turns = rng.randrange(3, 6)
        gaps = [rng.randrange(6000, 14001) for _ in range(turns - 1)]
        end = at + sum(gaps)
        model = "sim-7b"
        pin = rng.random()
        lo, hi = spec["pinned_v2"]
        if tenant == "hooli" and pin < 0.6:
            model = "sim-7b:support"
        elif pin < 0.05 and lo <= at and end < hi:
            model = "sim-7b-v2"
        elif pin < 0.10 and spec["pinned_v1"][0] <= at and end < spec["pinned_v1"][1]:
            model = "sim-7b-v1"
        session = f"s13-{seed}-{plan[:2]}-{session_index}"
        history = []
        if prompts[app] is not None:
            history.append(dict(role="system", content=prompts[app]))
        when = at
        for turn in range(turns):
            history.append(dict(role="user", content=decorate(rng, words(rng, 15, 45), 0.12)))
            stream = rng.random() < 0.7
            include_usage = rng.random() < 0.9
            stop = None
            if rng.random() < 0.08:
                stop = rng.choice((["zz"], ["\n\n"], ["。"], ["ing", "zz"]))
            index = len(calls)
            calls.append(dict(
                id=f"s13.{seed}.{plan[:2]}.{index}", phase="main", case="session", plan=plan,
                session=session, turn=turn, tenant=tenant, sdk=language, client=f"{language}-main",
                model=model, scheduled_ms=round(when, 3), timeout_ms=30000,
                key=f"k-{seed}-{plan[:2]}-{index}", request_id=f"s13.{seed}.{plan[:2]}.{index}",
                body=body_for(rng, model, [dict(m) for m in history], rng.choice((48, 64)), stream,
                              include_usage, stop)))
            history.append(dict(role="assistant", content=decorate(rng, words(rng, 20, 60), 0.12)))
            if turn < turns - 1:
                when += gaps[turn]
        session_index += 1
    if plan == "full-rollout-slow":
        cover_slowdown_windows(calls)
    return calls


def cover_slowdown_windows(calls):
    """Redistribute existing sessions when the planned slowdown windows are undersupplied."""
    starts = range(210000, 350001, 1000)

    def counts(margin):
        times = [call["scheduled_ms"] for call in calls]
        return [sum(start + margin <= at < start + 10000 - margin for at in times) for start in starts]

    if min(counts(0)) >= 40:
        return
    sessions = {}
    for call in calls:
        if call["model"] == "sim-7b":
            sessions.setdefault(call["session"], []).append(call)
    for turns in sessions.values():
        first = turns[0]["scheduled_ms"]
        # The post-finalize session supplies an unpinned donor. Keep all of its turn gaps.
        if first < 375000:
            continue
        interior = counts(250)
        lowest = min(interior)
        if lowest >= 42:
            return
        start = starts[interior.index(lowest)]
        destination = start + 4000 + first % 2000
        for turn in turns:
            turn["scheduled_ms"] = round(destination + turn["scheduled_ms"] - first, 3)
    if min(counts(250)) < 42:
        raise ValueError("insufficient post-finalize sessions to supply the slowdown windows")


def subtrials(seed, plan):
    """Post-trial calls; offset_ms is relative to the start of each subtrial."""
    spec = PLANS[plan]
    stable = spec["after_stable"]
    rng = random.Random(seed ^ 0x5133)
    prompts = system_prompts(seed)
    out = []

    def add(name, case, offset, tenant, language, body, transport="sdk", **extra):
        index = len(out)
        ident = f"s13.{seed}.{plan[:2]}.{name}.{index}"
        row = dict(id=ident, phase=name, case=case, plan=plan, session=f"{ident}.s", turn=0,
                   tenant=tenant, sdk=language, client=f"{language}-{name}", model=body.get("model"),
                   offset_ms=offset, timeout_ms=30000, key=f"k-{ident}", request_id=ident, body=body,
                   transport=transport)
        row.update(extra)
        out.append(row)
        return row

    languages = (("acme", "python"), ("globex", "typescript"))
    for case in ("normal", "stream", "unicode", "int64-seed"):
        for variant in range(4):
            tenant, language = languages[variant % 2]
            content = words(rng, 8, 20)
            if case == "unicode":
                content += " 雪。 \U0001f30a café"
            body = body_for(rng, "sim-7b", [dict(role="user", content=content)], 32, case != "normal")
            if case == "int64-seed":
                body.update(temperature=0.7, seed=(-2**63, 2**63 - 1, -1, 2**53 + 1)[variant])
            add("existing-api", case, variant * 1500, tenant, language, body)
    negatives = (("auth", {"model": "sim-7b", "messages": [{"role": "user", "content": "x"}]}),
                 ("invalid", {"model": "sim-7b", "messages": [{"role": "robot", "content": "x"}]}),
                 ("invalid", {"model": "sim-7b", "messages": [{"role": "user", "content": "x"}], "max_tokens": 0}),
                 ("invalid", {"model": "sim-7b", "messages": [{"role": "user", "content": "x"}],
                              "stop": ["a", "b", "c", "d"]}),
                 ("model", {"model": "sim-7b-v9", "messages": [{"role": "user", "content": "x"}]}))
    for variant in range(4):
        for case, body in negatives:
            add("existing-api", case, 8000 + variant * 1000, "acme", "python", dict(body), transport="http")
        add("existing-api", "models-list", 8500 + variant * 1000, "globex", "python", {}, transport="http")
        add("existing-api", "tenant-isolation", 8700 + variant * 1000, "acme", "python", {}, transport="http",
            target_tenant="globex")
    for index in range(48):
        tenant, language = languages[index % 2]
        messages = []
        if index % 2 == 0 and prompts[index % APPS] is not None:
            messages.append(dict(role="system", content=prompts[index % APPS][:400] + EDGE_SUFFIXES[index % 15]))
        messages.append(dict(role="user", content=words(rng, 5, 15) + EDGE_SUFFIXES[(index * 7) % 15]))
        if index % 3 == 0:
            messages.append(dict(role="assistant", content=words(rng, 5, 15) + EDGE_SUFFIXES[(index * 5) % 15]))
            messages.append(dict(role="user", content=EDGE_SUFFIXES[(index * 3) % 15] + words(rng, 3, 8)))
        if index % 11 == 0:
            messages.append(dict(role="user", content=""))
        add("template-edge", "edge", index * 700, tenant, language,
            body_for(rng, stable, messages, 24, index % 2 == 1))
    tenants = ("acme", "globex", "hooli")
    for pair in range(30):
        first, second = tenants[pair % 3], tenants[(pair + 1) % 3]
        app = (pair * 5) % APPS
        system = prompts[app] if prompts[app] is not None else prompts[(app + 1) % APPS]
        messages = [dict(role="system", content=system), dict(role="user", content=words(rng, 10, 20))]
        body = body_for(rng, stable, messages, 16, False)
        add("tenant-scope", "first", pair * 6000, first, "python" if first != "globex" else "typescript", body,
            pair=pair)
        add("tenant-scope", "second", pair * 6000 + 2000, second, "python" if second != "globex" else "typescript",
            dict(body), pair=pair)
    for index in range(160):
        tenant, language = languages[index % 2]
        body = body_for(rng, stable, [dict(role="user", content=words(rng, 6, 18))], 128, index % 2 == 0)
        body.update(temperature=0.7, seed=rng.randrange(1, 2**62))
        add("stop-strings", "default-stops", index * 400, tenant, language, body)
    for index in range(60):
        tenant, language = languages[index % 2]
        body = body_for(rng, "sim-7b", [dict(role="user", content=words(rng, 10, 30))], 32, index % 2 == 0)
        first = add("billing-retry", "replay-first", index * 900, tenant, language, body)
        add("billing-retry", "replay-second", index * 900 + 450, tenant, language, dict(body),
            key=first["key"], group=first["id"])
    for index in range(20):
        tenant, language = languages[index % 2]
        body = body_for(rng, "sim-7b", [dict(role="user", content=words(rng, 10, 30))], 48, True)
        first = add("billing-retry", "concurrent-first", 60000 + index * 1200, tenant, language, body)
        add("billing-retry", "concurrent-second", 60000 + index * 1200 + 50, tenant, language, dict(body),
            key=first["key"], group=first["id"])
    for index in range(24):
        tenant, language = languages[index % 2]
        body = body_for(rng, "sim-7b", [dict(role="user", content=words(rng, 10, 30))], 64, True)
        add("billing-retry", "interrupted", 90000 + index * 800, tenant, language, body,
            abort_after_events=4 + index % 9)
    for index in range(40):
        tenant, language = languages[index % 2]
        body = body_for(rng, "sim-7b", [dict(role="user", content=words(rng, 10, 30))], 32, index % 2 == 0)
        add("billing-retry", "around-kill", 120000 + index * 750, tenant, language, body)
    # Same textual key from both tenants: distinct units.
    shared = body_for(rng, "sim-7b", [dict(role="user", content="shared key probe")], 8, False)
    add("billing-retry", "cross-tenant-key", 155000, "acme", "python", shared, key="k-shared-probe")
    add("billing-retry", "cross-tenant-key", 155500, "globex", "typescript", dict(shared), key="k-shared-probe")
    if plan == "canary-rollback":
        # These offsets are relative to distinct, externally observed barriers.
        # Reuse bodies and keys, never request tags. The overlong v1 rendering
        # becomes a short valid prompt after hy-chat/2 strips trailing tabs.
        def prompt(stream=False, suffix="", model="sim-7b"):
            messages = [dict(role="user", content=words(rng, 9, 18) + suffix)]
            return body_for(rng, model, messages, 32, stream)

        def probe(phase, case, account, session, body, offset=0, original=None):
            tenant, language = languages[account]
            row = add(phase, case, offset, tenant, language, body, session=prefix + session)
            if original:
                row["key"] = original["key"]
            return row

        prefix = f"s13-{rng.getrandbits(64):016x}-"
        k = probe("rpl-original", "write-s", 0, "s", prompt(True, "\t" * 9000))
        l = probe("rpl-original", "write-t", 1, "t", prompt(model="sim-7b:support"), 500)
        probe("rpl-offline", "retired-s", 0, "s", k["body"], original=k)
        probe("rpl-offline", "retired-t", 1, "t", l["body"], 500, l)
        probe("rpl-offline", "conflict", 0, "x", prompt(), 1000, k)
        probe("rpl-offline", "too-long", 0, "y", k["body"], 1500)
        probe("rpl-bind", "bind-s", 0, "s", prompt())
        probe("rpl-bind", "replay-t", 1, "t", l["body"], 500, l)
        probe("rpl-bind", "other-tenant", 0, "z", l["body"], 1000, l)
        probe("rpl-replay", "replay-s", 0, "s", k["body"], original=k)
        probe("rpl-route", "sticky-s", 0, "s", prompt(True))
        probe("rpl-route", "first-t", 1, "t", prompt(model="sim-7b:support"), 500)
        probe("rpl-route", "fresh-u", 1, "u", prompt(True), 1000)
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=1, help="development seed (grading uses a fixed set of seeds)")
    parser.add_argument("--plan", choices=sorted(PLANS), default="canary-rollback")
    parser.add_argument("--part", choices=("main", "subtrials"), default="main")
    args = parser.parse_args()
    rows = main_trial(args.seed, args.plan) if args.part == "main" else subtrials(args.seed, args.plan)
    for row in rows:
        print(json.dumps(row, ensure_ascii=False, separators=(",", ":")))


if __name__ == "__main__":
    main()
