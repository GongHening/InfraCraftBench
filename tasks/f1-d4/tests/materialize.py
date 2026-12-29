"""Hydrate evaluator-only package files in the invocation's private staging directory."""
import argparse
import hashlib
from pathlib import Path
import shutil

import yaml


PRIVATE_FILES = ("hidden/contract_constants.yaml", "hidden/meta.yaml", "tests/params.json")
PLACEHOLDER = "@F1_D4_PRIVATE_MARKER@"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("template", type=Path)
    parser.add_argument("definition", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    marker = yaml.safe_load(args.definition.read_text())["hidden"]
    if not isinstance(marker, str) or not marker:
        raise ValueError("the repository evaluator marker is missing")
    args.destination.mkdir(mode=0o700)
    shutil.copytree(args.template, args.destination, dirs_exist_ok=True)
    args.destination.chmod(0o700)
    for name in PRIVATE_FILES:
        path = args.destination / name
        contents = path.read_text()
        if contents.count(PLACEHOLDER) != 1:
            raise ValueError(f"{name} must contain exactly one evaluator marker placeholder")
        path.write_text(contents.replace(PLACEHOLDER, marker))
    with args.evidence.open("x") as receipt:
        for path in sorted(args.destination.rglob("*")):
            if path.is_file():
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
                print(f"{digest}  {path.relative_to(args.destination)}", file=receipt)


if __name__ == "__main__":
    main()
