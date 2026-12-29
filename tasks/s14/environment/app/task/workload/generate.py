#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic Lanternfish workloads with public development seeds.

Pure generation: prints one JSON request description per line and never contacts a service.
The grading profile uses a fixed set of seeds and its own workload generator.
"""
import argparse
import json
import random

DEV_SEEDS = (7, 11, 13)
TENANTS = ("acme", "birch", "cobalt", "delta", "ember", "fjord")
WORDS = (
    "account", "adapter", "advance", "agenda", "airport", "almond", "amber", "anchor", "answer", "apron",
    "archive", "argument", "arrow", "aspect", "atlas", "audit", "autumn", "avenue", "balance", "ballad",
    "banner", "barrel", "basket", "beacon", "becoming", "billing", "biscuit", "blanket", "border", "bottle",
    "breeze", "bridge", "bucket", "budget", "cabinet", "cactus", "camera", "canal", "candle", "canyon",
    "capital", "carbon", "cargo", "carpet", "castle", "catalog", "cellar", "cement", "census", "channel",
    "chapter", "charter", "cherry", "circle", "citizen", "climate", "cluster", "coastal", "cobalt", "column",
    "comfort", "compass", "concert", "contract", "copper", "corner", "cotton", "council", "courier", "crystal",
    "culture", "current", "cushion", "custom", "dancer", "deadline", "decimal", "delta", "density", "deposit",
    "desert", "detail", "diamond", "digital", "dinner", "display", "district", "doctor", "domain", "dragon",
    "drawer", "eagle", "economy", "editor", "element", "embassy", "emerald", "engine", "estate", "evening",
    "fabric", "factor", "falcon", "feather", "festival", "fiction", "figure", "filter", "finance", "fjord",
    "flavor", "forest", "fortune", "fountain", "freight", "galaxy", "garden", "garlic", "gateway", "glacier",
    "harbor", "harvest", "helmet", "highway", "history", "horizon", "hunter", "icicle", "imprint", "income",
    "island", "jacket", "journal", "journey", "kernel", "kettle", "kingdom", "ladder", "lantern", "lattice",
    "ledger", "legend", "lemon", "letter", "library", "lighthouse", "limit", "linen", "lobster", "machine",
    "magnet", "mandate", "marble", "market", "meadow", "medal", "memory", "message", "method", "mirror",
    "module", "monitor", "mountain", "museum", "narrative", "network", "notebook", "number", "ocean", "office",
    "orbit", "orchard", "outline", "oxygen", "paddle", "palace", "parcel", "pattern", "pebble", "pepper",
    "permit", "pilot", "planet", "pocket", "policy", "portal", "pottery", "prairie", "profile", "quarry",
    "quartz", "rabbit", "radar", "railway", "random", "record", "region", "report", "ribbon", "river",
    "rocket", "saddle", "salmon", "satellite", "schedule", "season", "signal", "silver", "sketch", "socket",
    "spiral", "station", "summit", "surface", "system", "tablet", "tenant", "theory", "thunder", "timber",
    "token", "tower", "tunnel", "uniform", "valley", "vector", "velvet", "village", "voyage", "walnut",
    "window", "winter", "yellow", "zenith",
)


def text(rng, words):
    """Random words; the evaluator measures token counts with simtok, not word counts."""
    return " ".join(rng.choice(WORDS) for _ in range(words)).capitalize() + "."


def reuse(seed, duration_s=300.0, rate_per_tenant=1.0):
    """WL-REUSE: two private system prompts per tenant, open-loop Poisson arrivals."""
    rng = random.Random(seed)
    prompts = {tenant: [text(rng, 380), text(rng, 380)] for tenant in TENANTS}
    arrivals = []
    for tenant in TENANTS:
        at = rng.expovariate(rate_per_tenant)
        while at < duration_s:
            arrivals.append((at, tenant))
            at += rng.expovariate(rate_per_tenant)
    arrivals.sort()
    for index, (at, tenant) in enumerate(arrivals):
        question = text(rng, rng.randint(15, 150))
        yield {
            "workload": "WL-REUSE", "id": "wl-reuse-%d-%d" % (seed, index), "tenant": tenant,
            "at_ms": round(at * 1000.0, 3), "gateway_index": rng.randrange(3),
            "body": {"model": "sim-7b-v1", "stream": True, "stream_options": {"include_usage": True},
                     "max_tokens": 16, "temperature": 0.7, "top_p": 1,
                     "seed": rng.randrange(-2**63, 2**63),
                     "messages": [{"role": "system", "content": prompts[tenant][rng.randrange(2)]},
                                  {"role": "user", "content": question}]},
        }


def latency_pairs(seed, pairs_per_tenant=20):
    """Cold request with a fresh ~1000-token system prompt, then a hit with the same prompt."""
    rng = random.Random(seed * 7919 + 1)
    for tenant in TENANTS:
        for pair in range(pairs_per_tenant):
            system = text(rng, 760)
            gateway = rng.randrange(3)
            for role, user in (("cold", "First question."), ("hit", "Second question.")):
                yield {
                    "workload": "latency-pairs", "id": "lat-%d-%s-%d-%s" % (seed, tenant, pair, role),
                    "tenant": tenant, "pair": pair, "role": role, "gateway_index": gateway,
                    "body": {"model": "sim-7b-v1", "stream": True, "stream_options": {"include_usage": True},
                             "max_tokens": 1, "temperature": 0, "seed": 0,
                             "messages": [{"role": "system", "content": system},
                                          {"role": "user", "content": user}]},
                }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, choices=DEV_SEEDS, required=True)
    parser.add_argument("--workload", choices=("reuse", "latency-pairs"), default="reuse")
    parser.add_argument("--duration-s", type=float, default=300.0)
    args = parser.parse_args()
    rows = reuse(args.seed, args.duration_s) if args.workload == "reuse" else latency_pairs(args.seed)
    for row in rows:
        print(json.dumps(row, separators=(",", ":")))


if __name__ == "__main__":
    main()
