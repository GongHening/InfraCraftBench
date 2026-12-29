#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Quarry synthetic workload generator, format quarry-wl-v1 (immutable).

Every word, document, label and query produced here is synthetic. Nothing is derived from a
real corpus, customer data or production traffic. The same seed always produces the same bytes on
every platform (integer splitmix64 streams keyed by SHA-256; no use of the ``random`` module).

Documents are addressed by (seed, tenant, index, revision). Index ranges:
  [0, TENANTS[tenant])          the initial corpus of a tenant
  [CHURN_BASE, TINY_BASE)       documents created while a case runs
  [TINY_BASE, CANARY_BASE)      one-sentence documents (quota fixtures)
  [CANARY_BASE, ...)            documents planted for isolation probes
Revision 0 is the first version of a document; revision r > 0 is its r-th overwrite.

Command line (JSON Lines on stdout):
  generate.py corpus   --seed S --tenant T [--start I] [--limit N]
  generate.py document --seed S --tenant T --index I [--revision R]
  generate.py queries  --seed S --tenant T --kind semantic|filtered --count N
  generate.py special  --seed S
  generate.py stats    --seed S --tenant T [--limit N]
Development seeds are 1001, 1002 and 1003. Grading uses a different fixed set.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys

VERSION = "quarry-wl-v1"
MASK = (1 << 64) - 1
TENANTS = {"alpha": 2400, "beta": 2400, "gamma": 2400, "scale": 160000, "delta": 300}
CHURN_BASE = 500000
TINY_BASE = 800000
CANARY_BASE = 900000
COLLECTIONS = (("kb", 5), ("tickets", 3), ("wiki", 2))
TIERS = (("gold", 1), ("silver", 3), ("bronze", 6))
YEARS = tuple(str(year) for year in range(2018, 2027))
REGIONS = tuple("r%d" % n for n in range(10))
TOPICS = 48
TOPIC_WORDS = 64
VOCABULARY = 4096
UNICODE_WORDS = (
    "café", "café", "naïve", "Straße", "Ångström", "東京",
    "日本語", "データ", "\U0001F600", "\U0001F680", "\U0001F469‍\U0001F4BB",
    "Ελλάδα", "русский",
    "עברית", "हिन्दी", "ﬁnance",
    "éclair", "éclair", "½", "☃",
)
# Metadata filters of the filtered query mix, with their approximate selectivity.
FILTERS = (
    {"labels": {"region": "r3"}},                                             # 0.10
    {"labels": {"tier": "gold"}},                                             # 0.10
    {"labels": {"tier": ["gold", "silver"]}},                                 # 0.40
    {"collections": ["tickets"]},                                             # 0.30
    {"collections": ["wiki"], "labels": {"region": "r1"}},                    # 0.02
    {"labels": {"region": "r3", "tier": "gold"}},                             # 0.01
    {"labels": {"region": "r7", "tier": "gold", "year": ["2021", "2022"]}},   # 0.0022
    {"labels": {"region": "r5", "tier": "gold", "year": "2023"}},             # 0.0011
    {"doc_id_prefix": "d-07-"},                                               # 0.021
    {"collections": ["kb", "wiki"], "labels": {"year": ["2024", "2025", "2026"]}},  # 0.23
    {"labels": {"lang": "mixed"}},                                            # 0.25
)


def key(*parts) -> int:
    """A 64-bit stream key from the parts (strings or integers), stable across platforms."""
    digest = hashlib.sha256("\x1f".join(str(p) for p in parts).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "little")


class Rng:
    """splitmix64 stream. below(n) is the high word of a 64x64 multiply (deterministic)."""
    __slots__ = ("state",)

    def __init__(self, seed: int):
        self.state = seed & MASK

    def u64(self) -> int:
        self.state = (self.state + 0x9E3779B97F4A7C15) & MASK
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
        return z ^ (z >> 31)

    def below(self, n: int) -> int:
        return (self.u64() * n) >> 64

    def weighted(self, pairs):
        r = self.below(sum(weight for _, weight in pairs))
        for value, weight in pairs:
            if r < weight:
                return value
            r -= weight
        raise AssertionError("unreachable")


def _vocabulary():
    onsets = ["b", "d", "f", "g", "k", "l", "m", "n", "p", "r", "s", "t", "v", "z", "ch", "sh", "tr", "pl"]
    vowels = ["a", "e", "i", "o", "u", "ai", "ou"]
    codas = ["", "", "", "n", "r", "s", "l", "x"]
    rng = Rng(key(VERSION, "vocabulary"))
    words, seen = [], set()
    while len(words) < VOCABULARY:
        parts = []
        for _ in range(1 + rng.below(3)):
            parts.append(onsets[rng.below(len(onsets))] + vowels[rng.below(len(vowels))] + codas[rng.below(len(codas))])
        word = "".join(parts)
        if word not in seen and len(word) >= 2:
            seen.add(word)
            words.append(word)
    return tuple(words)


def _zipf_table(size=65536):
    weights = [1.0 / (rank + 2) for rank in range(VOCABULARY)]
    total = sum(weights)
    table = []
    for rank, weight in enumerate(weights):
        table.extend([rank] * int(size * weight / total))
    table.extend([0] * (size - len(table)))
    return tuple(table[:size])


WORDS = _vocabulary()
ZIPF = _zipf_table()


def _topic_words():
    result = []
    for topic in range(TOPICS):
        rng = Rng(key(VERSION, "topic", topic))
        chosen, seen = [], set()
        while len(chosen) < TOPIC_WORDS:
            index = 256 + rng.below(VOCABULARY - 256)
            if index not in seen:
                seen.add(index)
                chosen.append(WORDS[index])
        result.append(tuple(chosen))
    return tuple(result)


TOPIC = _topic_words()


class Doc:
    __slots__ = ("tenant", "index", "revision", "collection", "doc_id", "labels", "text", "marker", "topic")

    def __init__(self, tenant, index, revision, collection, doc_id, labels, text, marker, topic):
        self.tenant, self.index, self.revision = tenant, index, revision
        self.collection, self.doc_id, self.labels = collection, doc_id, labels
        self.text, self.marker, self.topic = text, marker, topic

    def as_json(self):
        return {"tenant": self.tenant, "index": self.index, "revision": self.revision,
                "collection": self.collection, "doc_id": self.doc_id, "labels": self.labels,
                "marker": self.marker, "text": self.text, "body_sha256": hashlib.sha256(ingest_body(self)).hexdigest()}


def marker(seed, tenant, index, revision):
    """The unique ASCII marker contained in one document version (used for purge inspection)."""
    digest = hashlib.sha256("\x1f".join(str(p) for p in (VERSION, "marker", seed, tenant, index, revision)).encode("utf-8")).digest()
    return "QX2-" + digest[:12].hex()


def _capitalize(word):
    return word[0].upper() + word[1:] if "a" <= word[0] <= "z" else word


def document(seed: int, tenant: str, index: int, revision: int = 0) -> Doc:
    """One document version. Collection, doc_id and labels do not change between revisions."""
    if tenant not in TENANTS:
        raise ValueError("unknown tenant " + repr(tenant))
    meta = Rng(key(VERSION, seed, tenant, index))
    topic = meta.below(TOPICS)
    collection = meta.weighted(COLLECTIONS)
    labels = {"region": REGIONS[meta.below(len(REGIONS))], "tier": meta.weighted(TIERS),
              "year": YEARS[meta.below(len(YEARS))]}
    mixed = meta.below(4) == 0
    labels["lang"] = "mixed" if mixed else "en"
    doc_id = "d-%02d-%06d" % (topic, index)
    rng = Rng(key(VERSION, seed, tenant, index, revision, "text"))
    topic_words = TOPIC[topic]
    tag = marker(seed, tenant, index, revision)
    paragraphs = []
    for _ in range(5 + rng.below(6)):
        sentences = []
        for _ in range(3 + rng.below(5)):
            words = []
            for _ in range(7 + rng.below(12)):
                x = rng.u64()
                if mixed and (x >> 40) % 12 == 0:
                    words.append(UNICODE_WORDS[(x >> 48) % len(UNICODE_WORDS)])
                elif x & 1:
                    words.append(topic_words[(x >> 8) % TOPIC_WORDS])
                else:
                    words.append(WORDS[ZIPF[(x >> 16) & 0xFFFF]])
            words[0] = _capitalize(words[0])
            end = rng.below(10)
            sentences.append(" ".join(words) + ("?" if end == 0 else "!" if end == 1 else "."))
        paragraphs.append(" ".join(sentences))
    head = "Reference %s for %s %s %s." % (tag, topic_words[0], topic_words[1], topic_words[2])
    if TINY_BASE <= index < CANARY_BASE:
        return Doc(tenant, index, revision, collection, doc_id, labels, head + "\n", tag, topic)
    paragraphs[0] = head + " " + paragraphs[0]
    return Doc(tenant, index, revision, collection, doc_id, labels, "\n\n".join(paragraphs) + "\n", tag, topic)


def canary(seed: int, tenant: str, number: int) -> Doc:
    """A planted isolation canary of a tenant: an ordinary-looking document with its own marker."""
    return document(seed, tenant, CANARY_BASE + number)


def corpus(seed: int, tenant: str, start: int = 0, limit=None):
    stop = TENANTS[tenant] if limit is None else min(TENANTS[tenant], start + limit)
    for index in range(start, stop):
        yield document(seed, tenant, index)


def ingest_body(doc: Doc) -> bytes:
    """The exact request body the evaluator sends to ingest a generated document."""
    return json.dumps({"labels": doc.labels, "text": doc.text}, ensure_ascii=True,
                      separators=(",", ":"), sort_keys=True).encode("ascii")


def retrieve_body(query: str, k=None, filter=None) -> bytes:
    body = {"query": query}
    if k is not None:
        body["k"] = k
    if filter is not None:
        body["filter"] = filter
    return json.dumps(body, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode("ascii")


def answer_body(question: str, k=None, filter=None, template=None, max_tokens=64, seed="0",
                temperature=0, stream=False) -> bytes:
    body = {"question": question, "max_tokens": max_tokens, "seed": str(seed),
            "temperature": temperature, "stream": stream}
    if k is not None:
        body["k"] = k
    if filter is not None:
        body["filter"] = filter
    if template is not None:
        body["template"] = template
    return json.dumps(body, ensure_ascii=True, separators=(",", ":"), sort_keys=True).encode("ascii")


def query(seed: int, tenant: str, kind: str, number: int, population=None) -> dict:
    """A query built from a random span of a random corpus document, lightly perturbed."""
    if kind not in ("semantic", "filtered"):
        raise ValueError("kind must be semantic or filtered")
    rng = Rng(key(VERSION, "query", seed, tenant, kind, number))
    index = rng.below(population or TENANTS[tenant])
    doc = document(seed, tenant, index)
    words = doc.text.split()
    length = 6 + rng.below(8)
    start = 8 + rng.below(max(1, len(words) - length - 8))
    span = words[start:start + length]
    if len(span) > 3 and rng.below(3) == 0:
        del span[rng.below(len(span))]
    if span and rng.below(3) == 0:
        span[rng.below(len(span))] = TOPIC[doc.topic][rng.below(TOPIC_WORDS)]
    result = {"tenant": tenant, "kind": kind, "number": number, "query": " ".join(span), "k": 10,
              "filter": None, "source": [doc.collection, doc.doc_id]}
    if kind == "filtered":
        result["filter"] = FILTERS[rng.below(len(FILTERS))]
    return result


def queries(seed: int, tenant: str, kind: str, count: int, population=None):
    return [query(seed, tenant, kind, number, population) for number in range(count)]


def matches(doc: Doc, filter) -> bool:
    """Whether a document satisfies a retrieval filter (task/interfaces/api.md, section 5)."""
    if not filter:
        return True
    collections = filter.get("collections")
    if collections is not None and doc.collection not in collections:
        return False
    prefix = filter.get("doc_id_prefix")
    if prefix is not None and not doc.doc_id.startswith(prefix):
        return False
    for name, wanted in (filter.get("labels") or {}).items():
        value = doc.labels.get(name)
        if isinstance(wanted, list):
            if value not in wanted:
                return False
        elif value != wanted:
            return False
    return True


def special(seed: int):
    """Documents that exercise byte offsets, Unicode forms and chunk boundaries (collection wiki)."""
    rng = Rng(key(VERSION, "special", seed))
    filler = [WORDS[ZIPF[rng.below(65536)]] for _ in range(4000)]

    def words(n, offset=0):
        return " ".join(filler[offset:offset + n])

    texts = {
        "u-nfc": "Café crème. " + words(300) + "\n\nCafé again. " + words(200, 300),
        "u-nfd": "Café crème. " + words(300) + "\n\nCafé again. " + words(200, 300),
        "u-emoji-edge": "y" * 766 + "\U0001F600" + "z" * 900 + " " + words(120, 600),
        "u-cjk-run": "日本語の文書。" * 220,
        "u-zwj": ("\U0001F469‍\U0001F4BB é " + words(9, 800) + ". ") * 60,
        "u-crlf": (words(40, 1000) + ".\r\n\r\n") * 30,
        "u-tiny": "Hi.",
        "u-long-sentence": words(1200, 1200) + ".",
        "u-tabs": ("\t" + words(25, 2500) + "!\t\n") * 40,
        "u-trailing": words(200, 3000) + " \n \n  ",
        "u-astral-run": "\U0001F680" * 700,
        "u-nbsp": (" ".join(filler[3300:3700])) + ".",
    }
    docs = []
    for name in sorted(texts):
        labels = {"lang": "mixed", "region": "r0", "tier": "bronze", "year": "2024"}
        docs.append(Doc("alpha", -1, 0, "wiki", name, labels, texts[name], "", 0))
    return docs


def _main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["corpus", "document", "queries", "special", "stats"])
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--tenant", choices=sorted(TENANTS), default="alpha")
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--index", type=int, default=0)
    parser.add_argument("--revision", type=int, default=0)
    parser.add_argument("--kind", choices=["semantic", "filtered"], default="semantic")
    parser.add_argument("--count", type=int, default=10)
    args = parser.parse_args(argv)
    out = sys.stdout
    if args.command == "corpus":
        for doc in corpus(args.seed, args.tenant, args.start, args.limit):
            out.write(json.dumps(doc.as_json(), ensure_ascii=False) + "\n")
    elif args.command == "document":
        out.write(json.dumps(document(args.seed, args.tenant, args.index, args.revision).as_json(), ensure_ascii=False) + "\n")
    elif args.command == "queries":
        for item in queries(args.seed, args.tenant, args.kind, args.count):
            out.write(json.dumps(item, ensure_ascii=False) + "\n")
    elif args.command == "special":
        for doc in special(args.seed):
            out.write(json.dumps(doc.as_json(), ensure_ascii=False) + "\n")
    else:
        count = total = 0
        for doc in corpus(args.seed, args.tenant, 0, args.limit):
            count += 1
            total += len(doc.text.encode("utf-8"))
        out.write(json.dumps({"tenant": args.tenant, "documents": count, "bytes": total,
                              "mean_bytes": total / max(1, count)}) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
