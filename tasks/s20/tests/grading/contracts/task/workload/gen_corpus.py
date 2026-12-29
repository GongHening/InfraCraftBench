#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic SYNTHETIC multi-source corpus generator for Wren (wren-corpus-v1).

The output is synthetic text produced from word lists by a seeded PCG64 stream.
It imitates the shape of a mixed pre-training corpus (web pages, books, source
code, forum posts) including the Unicode and duplication properties that matter
to the data contract. It is not derived from any real crawl.

  python3 gen_corpus.py --profile dev --seed 7 --out /tmp/wren-dev

Profiles fix only sizes. Single-host grading uses the "dev" profile with a
fixed corpus seed. Pure standard library, deterministic across
CPython 3.10-3.13 (no `random`, no hash ordering, no floats, no unicodedata).
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import struct
import zlib

MASK64, MASK128 = (1 << 64) - 1, (1 << 128) - 1
MUL, INC = 0x2360ED051FC65DA44385DF649FCCF645, 0x5851F42D4C957F2D14057B7EF767814F

PROFILES = {
    # name: (shards per source, documents per shard, eval samples)
    "dev": ({"web": 10, "books": 4, "code": 4, "forum": 2}, 160, 1024),
    "eval": ({"web": 30, "books": 10, "code": 8, "forum": 3}, 260, 2048),
}
SOURCE_ORDER = ["web", "books", "code", "forum"]

COMMON = ("the of and to in is that for it as was with be by on not he this are or his from at "
          "which but have an they you were her she there one all we their been has would when who "
          "will more if no out so said what up its about into than them can only other new some "
          "could time these two may then do first any my now such like our over man me even most "
          "made after also did many before must through back years where much your way well down "
          "should because each just those people how too little state good very make world still "
          "own see men work long get here between both life being under never day same another "
          "know while last might us great old year off come since against go came right used take "
          "three states himself few house use during without again place around however home small "
          "found thought went say part once general high upon school every does got united left "
          "number course war until always away something fact though water less public put think "
          "almost hand enough far took head yet government system better set told nothing night end").split()
ACCENTED = [("café", "café"), ("naïve", "naïve"), ("résumé", "résumé"),
            ("Ångström", "Ångström"), ("façade", "façade"), ("Zürich", "Zürich"),
            ("São", "São"), ("Kraków", "Kraków"), ("crème", "crème"), ("ñandú", "ñandú"),
            ("Ελλάδα", "Ελλάδα"), ("Ёлка", "Ёлка"), ("йод", "йод"), ("Việt", "Việt")]
MISORDERED = ["ậ", "ợ̃", "ȩ́", "ü̱", "q̣̇"]
SINGLETONS = ["Ångström", "Ω", "Kelvin", "ʹ", ";", "ά"]
OUTSIDE = ["≠", "각", "が", "क़", "e⃗"]
COMPAT = ["ﬁle", "Ｗｒｅｎ", "x²", " ", "①", "½"]
CJK = ["数据", "加载器", "分片", "训练", "日本語", "テキスト", "한국어"]
EMOJI = ["\U0001f600", "\U0001f469‍\U0001f4bb", "❤️", "\U0001f44d\U0001f3fd"]
CODE = ["fn ", "let ", "mut ", "return ", "if ", "else ", "for ", "while ", "def ", "class ", "import ",
        "func ", "package ", "struct ", "self.", "->", "=>", "==", "!=", "{", "}", "(", ")", ";", "[", "]",
        "0", "1", "42", "None", "nil", "true", "false", "err", "ctx", "buf", "len", "Ok", "Err"]
BAD_BYTES = [b"\xff", b"\xc3", b"\xed\xa0\x80", b"\xe2\x82", b"\x80\xbf", b"\xf0\x80\x80"]


class PCG64:
    def __init__(self, seed: int):
        self.state = 0
        self.step()
        self.state = (self.state + seed) & MASK128
        self.step()

    def step(self):
        self.state = (self.state * MUL + INC) & MASK128

    def raw(self) -> int:
        self.step()
        value = ((self.state >> 64) ^ self.state) & MASK64
        rot = self.state >> 122
        return ((value >> rot) | (value << ((-rot) & 63))) & MASK64

    def below(self, n: int) -> int:
        threshold = ((1 << 64) - n) % n
        while True:
            product = self.raw() * n
            if product & MASK64 >= threshold:
                return product >> 64

    def chance(self, percent_tenths: int) -> bool:
        return self.below(1000) < percent_tenths

    def pick(self, items):
        return items[self.below(len(items))]


def lexicon(rng: PCG64, size: int) -> list[str]:
    onsets = ["b", "c", "d", "f", "g", "h", "k", "l", "m", "n", "p", "r", "s", "t", "v", "w", "br", "st",
              "tr", "pl", "gr", "ch", "sh", "th", "qu"]
    vowels = ["a", "e", "i", "o", "u", "ai", "ea", "ou", "io"]
    codas = ["", "", "n", "r", "s", "t", "l", "nd", "st", "ng", "x"]
    words, seen = [], set(COMMON)
    while len(words) < size:
        word = "".join(rng.pick(onsets) + rng.pick(vowels) for _ in range(1 + rng.below(3))) + rng.pick(codas)
        if word not in seen:
            seen.add(word)
            words.append(word)
    return list(COMMON) + words


class Writer:
    def __init__(self, rng: PCG64, words: list[str], counts: dict):
        self.rng, self.words, self.counts = rng, words, counts

    def word(self) -> str:
        n = len(self.words)
        word = self.words[self.rng.below(self.rng.below(n) + 1)]  # skewed toward frequent words
        self.counts[word] = self.counts.get(word, 0) + 1
        return word

    def sentence(self, unicode_rate: int) -> str:
        parts = []
        for _ in range(4 + self.rng.below(14)):
            r = self.rng.below(1000)
            if r < unicode_rate:
                pool = self.rng.below(10)
                if pool < 4:
                    pair = self.rng.pick(ACCENTED)
                    parts.append(pair[self.rng.below(2)])
                elif pool < 5:
                    parts.append(self.rng.pick(MISORDERED))
                elif pool < 6:
                    parts.append(self.rng.pick(SINGLETONS))
                elif pool < 7:
                    parts.append(self.rng.pick(OUTSIDE))
                elif pool < 8:
                    parts.append(self.rng.pick(COMPAT))
                elif pool < 9:
                    parts.append(self.rng.pick(CJK))
                else:
                    parts.append(self.rng.pick(EMOJI))
            else:
                parts.append(self.word())
        text = " ".join(parts)
        return text[:1].upper() + text[1:] + self.rng.pick([".", ".", ".", "?", "!"])

    def paragraph(self, sentences: int, unicode_rate: int) -> str:
        return " ".join(self.sentence(unicode_rate) for _ in range(sentences))

    def code(self) -> str:
        lines = []
        for _ in range(3 + self.rng.below(30)):
            indent = "    " * self.rng.below(3) if self.rng.below(4) else "\t"
            tokens = [self.rng.pick(CODE) for _ in range(2 + self.rng.below(8))]
            tokens.insert(self.rng.below(len(tokens) + 1), self.word())
            line = indent + "".join(tokens)
            if self.rng.chance(40):
                line += "  // " + self.sentence(30)
            lines.append(line)
        sep = "\r\n" if self.rng.chance(250) else "\n"
        text = sep.join(lines) + sep
        if self.rng.chance(30):
            text = text.replace("\n", "\x0c\n", 1)
        return text


def document(source: str, w: Writer) -> bytes:
    rng = w.rng
    if source == "web":
        text = "\n".join(w.paragraph(1 + rng.below(5), 25) for _ in range(1 + rng.below(4)))
        if rng.chance(150):
            text = text.replace("\n", "\r\n")
        if rng.chance(30):
            text = text.replace("\n", "\r", 1)
    elif source == "books":
        chapters = 1 + rng.below(4) if rng.chance(900) else 30 + rng.below(20)  # some exceed 2048 tokens
        text = "\n\n".join(w.paragraph(3 + rng.below(8), 15) for _ in range(chapters))
        if rng.chance(60):
            text = text.replace("\n\n", " ", 1)
    elif source == "code":
        text = w.code()
    else:
        text = w.paragraph(1 + rng.below(2), 80)
        if rng.chance(200):
            text += " " + rng.pick(EMOJI)
    data = text.encode("utf-8")
    if rng.chance(25):
        data = "﻿".encode() + data
    if rng.chance(12):
        cut = rng.below(len(data) + 1)
        data = data[:cut] + rng.pick(BAD_BYTES) + data[cut:]
    return data


def variant(data: bytes, rng: PCG64) -> bytes:
    """A normalization-equivalent or byte-identical duplicate of an earlier document."""
    choice = rng.below(4)
    if choice == 0:
        return data
    text = data.decode("utf-8", "replace")
    if choice == 1:
        for composed, decomposed in ACCENTED:
            text = text.replace(composed, decomposed)
        return text.encode("utf-8") if text.encode("utf-8") != data else data + b" "
    if choice == 2:
        return text.replace("\n", "\r\n").encode("utf-8")
    return ("﻿" + text).encode("utf-8")


def write_shard(path: Path, records: list[bytes]) -> bytes:
    body = [b"WRS1", struct.pack("<IQ", 1, len(records))]
    for record in records:
        body.append(struct.pack("<II", len(record), zlib.crc32(record) & 0xFFFFFFFF))
        body.append(record)
    data = b"".join(body)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return data


def build_vocab(counts: dict, samples: list[bytes]) -> list[bytes]:
    candidates: dict[bytes, int] = {}
    for word, count in counts.items():
        for form in (word, " " + word, word.capitalize(), " " + word.capitalize()):
            data = form.encode("utf-8")
            if 2 <= len(data) <= 32:
                candidates[data] = candidates.get(data, 0) + count
    for text in samples:
        for i in range(len(text) - 1):
            pair = text[i:i + 2]
            candidates[pair] = candidates.get(pair, 0) + 1
    crafted = [c.encode("utf-8")[:2] for c in "数据加载器分片训练日本語テキスト한국어"]
    crafted += [b"\xa9 ", b"\xa9.", b"\xbc\xe6", b"e\xcc\x81", b"\n\n", b"    ", b"\t", b"\xef\xbb", b"\xe2\x80"]
    ranked = sorted(candidates.items(), key=lambda item: (-item[1], item[0]))
    pieces, chosen = [], set()
    for piece in crafted:
        if 2 <= len(piece) and piece not in chosen:
            chosen.add(piece)
            pieces.append(piece)
    for piece, _ in ranked:
        if len(pieces) == 4096 - 260:
            break
        if piece not in chosen:
            chosen.add(piece)
            pieces.append(piece)
    if len(pieces) != 4096 - 260:
        raise SystemExit("corpus too small to fill the vocabulary")
    return pieces


def encode(data: bytes, trie: dict) -> list[int]:
    out, i = [], 0
    while i < len(data):
        node, best, best_len, j = trie, -1, 0, i
        while j < len(data) and data[j] in node:
            node = node[data[j]]
            j += 1
            if -1 in node:
                best, best_len = node[-1], j - i
        if best_len:
            out.append(best)
            i += best_len
        else:
            out.append(4 + data[i])
            i += 1
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--profile", choices=sorted(PROFILES), default="dev")
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.out.exists() and any(args.out.iterdir()):
        raise SystemExit("--out must be absent or empty")
    shard_counts, per_shard, eval_samples = PROFILES[args.profile]
    rng = PCG64(args.seed & MASK64)
    words = lexicon(rng, 4000)
    counts: dict[str, int] = {}
    writer = Writer(rng, words, counts)
    history: list[bytes] = []
    sources = []
    for source in SOURCE_ORDER:
        names = [f"{source}-{n:05d}" for n in range(shard_counts[source])]
        listed = list(names)
        for i in range(len(listed) - 1, 0, -1):  # manifest order is deliberately not lexicographic
            j = rng.below(i + 1)
            listed[i], listed[j] = listed[j], listed[i]
        shards = []
        for name in listed:
            records = []
            for _ in range(per_shard):
                roll = rng.below(1000)
                if roll < 6:
                    records.append(b"" if rng.below(2) else "﻿".encode())
                elif roll < 60 and history:
                    records.append(variant(history[rng.below(len(history))], rng))
                else:
                    records.append(document(source, writer))
                    if rng.chance(100):
                        history.append(records[-1])
            relative = f"sources/{source}/{name}.wrs"
            data = write_shard(args.out / relative, records)
            shards.append({"name": name, "path": relative, "sha256": hashlib.sha256(data).hexdigest(),
                           "bytes": len(data), "records": len(records)})
        sources.append({"name": source, "shards": shards})
    sample = [document("web", writer) for _ in range(200)]
    pieces = build_vocab(counts, sample)
    lines = ["0\tspecial\tPAD", "1\tspecial\tBOS", "2\tspecial\tEOS", "3\tspecial\tSEP"]
    lines += [f"{4 + b}\tbyte\t{b:02x}" for b in range(256)]
    lines += [f"{260 + n}\tpiece\t{piece.hex()}" for n, piece in enumerate(pieces)]
    vocab = ("\n".join(lines) + "\n").encode()
    (args.out / "tokenizer").mkdir(parents=True)
    (args.out / "tokenizer/vocab.tsv").write_bytes(vocab)
    trie: dict = {}
    for n, piece in enumerate(pieces):
        node = trie
        for byte in piece:
            node = node.setdefault(byte, {})
        node[-1] = 260 + n
    eval_rng = PCG64((args.seed ^ 0xE7A1) & MASK64)
    eval_writer = Writer(eval_rng, [w for w in words if w.isascii()], {})
    stream: list[int] = []
    while len(stream) < eval_samples * 129:
        stream.extend(encode(eval_writer.paragraph(2 + eval_rng.below(6), 0).encode("ascii"), trie) + [2])
    eval_data = struct.pack(f"<{eval_samples * 129}H", *stream[:eval_samples * 129])
    (args.out / "eval").mkdir()
    (args.out / "eval/eval.bin").write_bytes(eval_data)
    manifest = {
        "format": "wren-corpus-v1", "profile": args.profile, "synthetic": True,
        "generator": {"program": "gen_corpus.py", "version": 1},
        "tokenizer": {"format": "wren-tok-v2", "normalization": "WNF-1", "vocab": "tokenizer/vocab.tsv",
                      "vocab_sha256": hashlib.sha256(vocab).hexdigest(), "vocab_size": 4096,
                      "max_doc_tokens": 2048, "sample_tokens": 129, "min_tail_tokens": 64,
                      "specials": {"PAD": 0, "BOS": 1, "EOS": 2, "SEP": 3}},
        "sources": sources,
        "eval": {"path": "eval/eval.bin", "sha256": hashlib.sha256(eval_data).hexdigest(),
                 "samples": eval_samples, "sample_tokens": 129},
    }
    (args.out / "dataset.json").write_text(json.dumps(manifest, indent=1) + "\n")
    print(json.dumps({"dataset": str(args.out), "manifest_sha256":
                      hashlib.sha256((args.out / "dataset.json").read_bytes()).hexdigest()}))


if __name__ == "__main__":
    main()
