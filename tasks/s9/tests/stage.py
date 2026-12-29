"""Copy an exact candidate snapshot into the offline build sandbox."""
import argparse
from pathlib import Path
import shutil
import sys

parser = argparse.ArgumentParser()
parser.add_argument("--grader", required=True)
parser.add_argument("--target", type=Path, required=True)
parser.add_argument("--source", type=Path, required=True)
# Given for the bundled reference only: the source digest its staged copy must have.
parser.add_argument("--expected-sha256")
args = parser.parse_args()
sys.path.insert(0, args.grader)
from grader import ignored, source_digest

source_digest(args.source)

def ignore(source):
    def names(directory, listing):
        return {name for name in listing if ignored((Path(directory) / name).relative_to(source))}
    return names

shutil.copytree(args.source, args.target, ignore=ignore(args.source), symlinks=True)
digest = source_digest(args.target)
if args.expected_sha256 and digest != args.expected_sha256:
    raise SystemExit(f"Bundled reference source digest differs: {digest}")
print(digest)
