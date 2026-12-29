"""Copy an exact candidate snapshot into the offline build sandbox."""
import argparse
from pathlib import Path
import shutil
import sys

parser = argparse.ArgumentParser()
parser.add_argument("--grader", required=True)
parser.add_argument("--target", type=Path, required=True)
parser.add_argument("--source", type=Path, required=True)
args = parser.parse_args()
sys.path.insert(0, args.grader)
from grader import copy_clean, source_digest

# Reject unsafe links and special files before copying. The receipt describes the staged tree.
source_digest(args.source)
copy_clean(args.source, args.target)
print(source_digest(args.target))
