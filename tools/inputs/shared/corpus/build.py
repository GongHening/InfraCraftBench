"""Rebuild corpus-v1 from the pinned list of Project Gutenberg texts (runs inside the runtime image build).

    python build.py --pin corpus-v1.pin --out /datasets/corpus-v1 --cache DIR [--rsync MODULE]
                    [--expect-manifest SHA256] [--strict 1|0]

`cbtools.runtime.f3.corpus` selects texts by walking the catalogue, so its result depends on the mirror's
files on the day it runs. This script removes that dependence: it fetches exactly the texts named in the
pin file, checks each stripped text against its pinned SHA-256 and length, and hands them, in the pinned
order, to the same `build()` that made the development corpus (tokenizer training, token files, manifest).

With --strict 1 (the default) a text that is missing or differs from its pin stops the build: the corpus
would not be the one the F3-D2 closed loop ran on. With --strict 0 such texts are reported, the changed
ones are used as fetched and the missing ones are left out. A manifest that differs from
--expect-manifest although every text matched is reported but does not stop the build (it means the
tokenizer training is not reproducible on this machine); the provenance record says which case occurred.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys
import time
import urllib.error

sys.path.insert(0, str(Path(__file__).resolve().parent))
import f3corpus  # noqa: E402  (a copy of shared/cbtools/runtime/f3/corpus.py placed next to this file)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_pin(path: Path) -> tuple[list[tuple[int, str, int]], dict[str, str]]:
    entries, header = [], {}
    for line in path.read_text().splitlines():
        if line.startswith("#"):
            parts = line[1:].split()
            if len(parts) == 2 and parts[0].endswith("_sha256"):
                header[parts[0]] = parts[1]
            continue
        if line.strip():
            number, digest, size = line.split()
            entries.append((int(number), digest, int(size)))
    return entries, header


def fetch(numbers: list[int], raw: Path, rsync: str | None, delay: float, batch: int = 60) -> None:
    """Fetch pg<N>.txt of every number into raw/: rsync in batches if a module is given, HTTPS otherwise."""
    raw.mkdir(parents=True, exist_ok=True)
    wanted = [n for n in numbers if not (raw / f"pg{n}.txt").is_file()]
    if rsync:
        try:
            for start in range(0, len(wanted), batch):
                f3corpus.rsync_batch(rsync, wanted[start:start + batch], raw)
                time.sleep(delay)
        except (OSError, RuntimeError) as error:   # rsync missing or its port blocked: one HTTPS request per text
            print(f"corpus: rsync from {rsync} failed ({error}); fetching the remaining texts over HTTPS",
                  file=sys.stderr)
    for number in numbers:
        target = raw / f"pg{number}.txt"
        if target.is_file():
            continue
        try:
            target.write_bytes(f3corpus.fetch(f3corpus.MIRROR.format(n=number)))
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
        time.sleep(delay)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pin", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="new corpus directory")
    parser.add_argument("--cache", type=Path, required=True, help="download cache (raw texts)")
    parser.add_argument("--rsync", help="rsync module of the mirror, e.g. aleph.gutenberg.org::gutenberg-epub")
    parser.add_argument("--expect-manifest", help="SHA-256 of the manifest.json the pinned corpus should give")
    parser.add_argument("--strict", choices=("0", "1"), default="1")
    parser.add_argument("--eval-every", type=int, default=25)
    parser.add_argument("--delay", type=float, default=1.0, help="seconds between mirror requests")
    a = parser.parse_args(argv)
    entries, header = read_pin(a.pin)
    listed = "".join(f"{n} {d}\n" for n, d, _ in sorted(entries))
    if header.get("training_input_sha256") and sha256(listed.encode()) != header["training_input_sha256"]:
        print("corpus: the pin file does not match its own training_input_sha256", file=sys.stderr)
        return 1
    if a.out.exists():
        print(f"corpus: {a.out} already exists", file=sys.stderr)
        return 1
    raw = a.cache / "raw"
    fetch([n for n, _, _ in entries], raw, a.rsync, a.delay)
    texts, drift = [], []
    for number, digest, size in entries:
        path = raw / f"pg{number}.txt"
        if not path.is_file():
            drift.append({"ebook": number, "problem": "missing from the mirror"})
            continue
        data = path.read_bytes()
        try:
            work = f3corpus.strip(data.decode("utf-8-sig"))
        except UnicodeDecodeError:
            work = None
        if work is None:
            drift.append({"ebook": number, "problem": "no Project Gutenberg start/end markers"})
            continue
        encoded = work.encode()
        if sha256(encoded) != digest or len(encoded) != size:
            drift.append({"ebook": number, "problem": "text differs from the pin",
                          "stripped_sha256": sha256(encoded), "stripped_bytes": len(encoded)})
        texts.append({"ebook": number, "url": f3corpus.MIRROR.format(n=number), "raw_bytes": len(data),
                      "raw_sha256": sha256(data), "stripped_bytes": len(encoded), "stripped_sha256": sha256(encoded),
                      "_text": work})
    if drift:
        for item in drift:
            print(f"corpus: ebook {item['ebook']}: {item['problem']}", file=sys.stderr)
        if a.strict == "1":
            print(f"corpus: {len(drift)} of {len(entries)} pinned texts are missing or changed on the mirror; "
                  "the corpus would differ from the validated one. Set CB_CORPUS_STRICT=0 to build it anyway.",
                  file=sys.stderr)
            return 1
    summary = f3corpus.build(texts, a.out, a.eval_every)
    manifest_sha256 = sha256((a.out / "manifest.json").read_bytes())
    matches = a.expect_manifest is None or manifest_sha256 == a.expect_manifest
    if not matches:
        print(f"corpus: WARNING manifest {manifest_sha256} differs from the pinned {a.expect_manifest}; "
              + ("the texts all matched, so the tokenizer training differs on this machine"
                 if not drift else "some texts differed from the pin"), file=sys.stderr)
    record = {"format": "corpus-v1-provenance", "assembled_by": "shared/corpus/build.py",
              "pin": {"file": a.pin.name, "sha256": sha256(a.pin.read_bytes()), "texts": len(entries)},
              "mirror": f3corpus.MIRROR, "bulk_transport": a.rsync, "eval_every": a.eval_every,
              "licence": "LicenseRef-PD-US-Gutenberg", "review": "not reviewed; development asset",
              "tokenizer": {"tokenizers_version": summary["tokenizers_version"], "numpy_version": summary["numpy_version"]},
              "manifest_sha256": manifest_sha256, "expected_manifest_sha256": a.expect_manifest,
              "manifest_matches_pin": matches, "strict": a.strict == "1", "drift": drift,
              "texts": [{k: v for k, v in t.items() if k != "_text"} for t in texts]}
    (a.out.parent / (a.out.name + ".provenance.json")).write_text(json.dumps(record, indent=1) + "\n")
    print(json.dumps({"out": str(a.out), "manifest_sha256": manifest_sha256, "manifest_matches_pin": matches,
                      "texts": len(texts), "drift": len(drift)}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
