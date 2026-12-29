#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deterministic SYNTHETIC weight releases for local development.

  generate.py --scope local --release r2 --key-hex 00..00 --out DIR
  generate.py --scope graded --release v2 --key-hex <64 hex> --out DIR

Every 4 MiB block of a weight file is SHAKE-256(label | key | name | block index).
`config.json` is a small JSON document padded with spaces to its listed size.
The evaluator uses the same construction with secret keys that change every run,
so digests computed from a development key are useless for grading.
"""
import argparse
import hashlib
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
BLOCK = 4 * 1024 * 1024
LABEL = b"bramble-s9-content-v1"


def layout(scope, release):
    with open(os.path.join(HERE, "releases.json"), encoding="utf-8") as handle:
        doc = json.load(handle)
    section = doc[scope]
    return section["model"], section["releases"][release]


def config_bytes(key, model, release, size):
    salt = hashlib.sha256(LABEL + key + b"config").hexdigest()[:32]
    text = json.dumps({"model": model, "release": release, "salt": salt}, sort_keys=True, separators=(",", ":"))
    if len(text) > size:
        raise ValueError("config.json size too small for its content")
    return (text + " " * (size - len(text))).encode()


def file_blocks(key, name, size):
    """Yields the file content block by block (never the whole file at once)."""
    index = 0
    produced = 0
    while produced < size:
        length = min(BLOCK, size - produced)
        material = LABEL + b"|" + key + b"|" + name.encode() + b"|" + index.to_bytes(8, "big")
        yield hashlib.shake_256(material).digest(length)
        produced += length
        index += 1


def write_release(scope, release, key, out_dir):
    model, files = layout(scope, release)
    os.makedirs(out_dir, exist_ok=True)
    for entry in files:
        path = os.path.join(out_dir, entry["name"])
        with open(path, "wb") as handle:
            if entry["name"] == "config.json":
                handle.write(config_bytes(key, model, release, entry["bytes"]))
            else:
                for block in file_blocks(key, entry["name"], entry["bytes"]):
                    handle.write(block)
    return model, files


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scope", choices=["local", "graded"], default="local")
    parser.add_argument("--release", required=True)
    parser.add_argument("--key-hex", default="00" * 32)
    parser.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    key = bytes.fromhex(args.key_hex)
    if len(key) != 32:
        parser.error("--key-hex must be 64 hex characters")
    model, files = write_release(args.scope, args.release, key, args.out)
    print(json.dumps({"model": model, "release": args.release, "files": len(files),
                      "total_bytes": sum(f["bytes"] for f in files), "synthetic": True}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
