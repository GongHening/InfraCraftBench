"""Assemble the `corpus-v1` token corpus of the F3 family from public-domain texts.

The texts come from the official Project Gutenberg mirror, exactly as the simtok corpus does
(PROVENANCE.yaml). They are not redistributed: this tool downloads them, strips the Project
Gutenberg header and footer, trains a 4096-entry byte-level BPE vocabulary and writes the token
files with a provenance record. `tokenizers` is needed only here, not in the frozen runtime.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

# The same catalogue file as on www.gutenberg.org, taken from the official mirror with the texts.
CATALOG_URL = "https://gutenberg.pglaf.org/cache/epub/feeds/pg_catalog.csv"
MIRROR = "https://gutenberg.pglaf.org/cache/epub/{n}/pg{n}.txt"
AGENT = "corpus-builder/1.0"
START = re.compile(r"^\*\*\* ?START OF (?:THE|THIS) PROJECT GUTENBERG EBOOK.*$", re.M)
END = re.compile(r"^\*\*\* ?END OF (?:THE|THIS) PROJECT GUTENBERG EBOOK.*$", re.M)
LIFE = re.compile(r"(\d{3,4})\??\s*-\s*(\d{3,4})\??")
VOCAB, SEQUENCE = 4096, 128


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fetch(url: str, timeout: float = 120.0) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read()


def rsync_batch(source: str, numbers: list[int], raw: Path) -> None:
    """Fetch pg<N>.txt of several ebooks in one rsync session, the bulk method the project asks for.

    A number the mirror has no plain-text file for gets a marker, so it is not asked for again.
    """
    with tempfile.TemporaryDirectory() as scratch:
        listing = Path(scratch) / "files"
        listing.write_text("".join(f"{n}/pg{n}.txt\n" for n in numbers))
        done = subprocess.run(["rsync", "--times", "--contimeout=30", "--timeout=120", "--files-from", str(listing),
                               source.rstrip("/") + "/", scratch + "/tree/"], capture_output=True, text=True)
        if done.returncode not in (0, 23):                 # 23: some of the listed files do not exist
            raise RuntimeError(f"rsync from {source} failed ({done.returncode}): {done.stderr[-300:]}")
        for number in numbers:
            fetched = Path(scratch) / "tree" / str(number) / f"pg{number}.txt"
            if fetched.is_file():
                (raw / f"pg{number}.txt").write_bytes(fetched.read_bytes())
            else:
                (raw / f"pg{number}.missing").write_text("rsync\n")


def eligible(row: dict, latest_death: int) -> bool:
    """English texts whose every listed contributor has a known death year not after latest_death."""
    if row.get("Type") != "Text" or row.get("Language") != "en" or not row.get("Authors"):
        return False
    for person in row["Authors"].split(";"):
        match = LIFE.search(person)
        if match is None or int(match.group(2)) > latest_death:
            return False
    return True


def strip(text: str) -> str | None:
    """The work only; None when the standard markers are absent or the file is a copyrighted edition."""
    if "COPYRIGHTED Project Gutenberg" in text:
        return None
    start, end = START.search(text), END.search(text)
    if start is None or end is None or end.start() <= start.end():
        return None
    return text[start.end():end.start()].replace("\r\n", "\n").replace("\r", "\n").strip("\n") + "\n"


def collect(cache: Path, target_bytes: int, first: int, latest_death: int, delay: float,
            minimum: int, maximum: int, rsync: str | None = None, batch: int = 60) -> tuple[list[dict], dict]:
    cache.mkdir(parents=True, exist_ok=True)
    catalog_path = cache / "pg_catalog.csv"
    if not catalog_path.is_file():
        catalog_path.write_bytes(fetch(CATALOG_URL))
    catalog = catalog_path.read_bytes()
    rows = list(csv.DictReader(io.StringIO(catalog.decode("utf-8"))))
    texts, total = [], 0
    candidates = [row for row in sorted(rows, key=lambda r: int(r["Text#"]))
                  if int(row["Text#"]) >= first and eligible(row, latest_death)]
    (cache / "raw").mkdir(parents=True, exist_ok=True)
    for position, row in enumerate(candidates):
        number = int(row["Text#"])
        raw_path = cache / "raw" / f"pg{number}.txt"
        marker = cache / "raw" / f"pg{number}.missing"
        if rsync and not raw_path.is_file() and not marker.is_file():
            ahead = [int(r["Text#"]) for r in candidates[position:position + 4 * batch]]
            wanted = [n for n in ahead if not (cache / "raw" / f"pg{n}.txt").is_file()
                      and not (cache / "raw" / f"pg{n}.missing").is_file()][:batch]
            rsync_batch(rsync, wanted, cache / "raw")
            time.sleep(delay)
        if not raw_path.is_file():
            if marker.is_file():
                continue
            try:
                raw = fetch(MIRROR.format(n=number))
            except urllib.error.HTTPError as error:
                if error.code == 404:
                    marker.write_text("404\n")
                    continue
                raise
            raw_path.write_bytes(raw)
            time.sleep(delay)
        raw = raw_path.read_bytes()
        try:
            work = strip(raw.decode("utf-8-sig"))
        except UnicodeDecodeError:
            work = None
        if work is None or not minimum <= len(work.encode()) <= maximum:
            continue
        encoded = work.encode()
        texts.append({"ebook": number, "title": row["Title"], "authors": row["Authors"],
                      "url": MIRROR.format(n=number), "raw_bytes": len(raw), "raw_sha256": sha256(raw),
                      "stripped_bytes": len(encoded), "stripped_sha256": sha256(encoded), "_text": work})
        total += len(encoded)
        if total >= target_bytes:
            break
    else:
        raise RuntimeError(f"catalogue exhausted after {total} bytes; lower --target-bytes")
    return texts, {"url": CATALOG_URL, "bytes": len(catalog), "sha256": sha256(catalog)}


def build(texts: list[dict], out: Path, eval_every: int) -> dict:
    try:
        import numpy as np
        import tokenizers
        from tokenizers import Tokenizer, decoders, models, pre_tokenizers, trainers
    except ImportError as error:
        raise RuntimeError("corpus assembly needs the numpy and tokenizers packages: " + str(error)) from error
    train = [t for i, t in enumerate(texts) if (i + 1) % eval_every]
    held = [t for i, t in enumerate(texts) if not (i + 1) % eval_every]
    tokenizer = Tokenizer(models.BPE())
    tokenizer.pre_tokenizer = pre_tokenizers.ByteLevel(add_prefix_space=False, use_regex=True)
    tokenizer.decoder = decoders.ByteLevel()
    trainer = trainers.BpeTrainer(vocab_size=VOCAB, min_frequency=2, special_tokens=[], show_progress=False,
                                  initial_alphabet=pre_tokenizers.ByteLevel.alphabet())
    tokenizer.train_from_iterator((t["_text"] for t in train), trainer=trainer)
    if tokenizer.get_vocab_size() != VOCAB:
        raise RuntimeError(f"vocabulary has {tokenizer.get_vocab_size()} entries, not {VOCAB}")
    out.mkdir(parents=True, exist_ok=False)
    tokenizer.save(str(out / "tokenizer.json"))
    counts = {}
    for name, group in (("train", train), ("eval", held)):
        with (out / (name + ".bin")).open("wb") as stream:
            total = 0
            for text in group:
                ids = np.asarray(tokenizer.encode(text["_text"]).ids, dtype="<u2")
                if ids.size and int(ids.max()) >= VOCAB:
                    raise RuntimeError("token id outside the vocabulary")
                text["tokens"], text["split"] = int(ids.size), name
                stream.write(ids.tobytes())
                total += int(ids.size)
        counts[name] = total
    if counts["eval"] // (SEQUENCE + 1) < 4096:
        raise RuntimeError("evaluation stream has fewer than 4096 complete samples")
    manifest = {"format": "corpus-v1", "vocab_size": VOCAB, "sequence_length": SEQUENCE,
                "train_tokens": counts["train"], "eval_tokens": counts["eval"],
                "files": {name: sha256((out / name).read_bytes()) for name in ("train.bin", "eval.bin", "tokenizer.json")}}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return {"manifest": manifest, "tokenizers_version": tokenizers.__version__, "numpy_version": np.__version__}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="infracraftbench f3 corpus", description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="new corpus directory (manifest.json, *.bin, tokenizer.json)")
    parser.add_argument("--cache", type=Path, required=True, help="download cache for the catalogue and raw texts")
    parser.add_argument("--target-bytes", type=int, default=190_000_000, help="stripped text to collect (default 190 MB)")
    parser.add_argument("--first-ebook", type=int, default=1000)
    parser.add_argument("--latest-death", type=int, default=1955, help="latest death year of any contributor")
    parser.add_argument("--min-bytes", type=int, default=100_000)
    parser.add_argument("--max-bytes", type=int, default=3_000_000)
    parser.add_argument("--eval-every", type=int, default=25, help="every Nth selected text is held out for evaluation")
    parser.add_argument("--delay", type=float, default=1.0, help="seconds between mirror requests")
    parser.add_argument("--rsync", help="fetch missing texts in batches from this rsync module instead of one HTTP "
                                        "request each, for example aleph.gutenberg.org::gutenberg-epub")
    a = parser.parse_args(argv)
    try:
        if a.out.exists():
            raise ValueError("output directory already exists")
        texts, catalog = collect(a.cache, a.target_bytes, a.first_ebook, a.latest_death, a.delay,
                                 a.min_bytes, a.max_bytes, a.rsync)
        summary = build(texts, a.out, a.eval_every)
        record = {"format": "corpus-v1-provenance", "assembled_by": "cbtools.runtime.f3.corpus",
                  "catalogue": catalog, "mirror": MIRROR, "bulk_transport": a.rsync,
                  "selection": {"language": "en", "type": "Text", "first_ebook": a.first_ebook,
                                "latest_contributor_death_year": a.latest_death, "min_bytes": a.min_bytes,
                                "max_bytes": a.max_bytes, "target_bytes": a.target_bytes,
                                "order": "ascending ebook number", "eval_every": a.eval_every},
                  "licence": "LicenseRef-PD-US-Gutenberg",
                  "modifications": "Project Gutenberg header (through the START line) and footer (from the END "
                                   "line) removed, line ends normalised to LF; texts not redistributed",
                  "tokenizer": {"algorithm": "byte-level BPE", "vocab_size": VOCAB, "min_frequency": 2,
                                "trained_on": "train split only", "tokenizers_version": summary["tokenizers_version"]},
                  "review": "not reviewed; development asset",
                  "manifest_sha256": sha256((a.out / "manifest.json").read_bytes()),
                  "texts": [{k: v for k, v in t.items() if k != "_text"} for t in texts]}
        (a.out.parent / (a.out.name + ".provenance.json")).write_text(json.dumps(record, indent=1) + "\n")
        print(json.dumps({"out": str(a.out), **summary["manifest"], "texts": len(texts)}, indent=2))
        return 0
    except (OSError, ValueError, RuntimeError, KeyError) as error:
        print(f"corpus assembly failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
