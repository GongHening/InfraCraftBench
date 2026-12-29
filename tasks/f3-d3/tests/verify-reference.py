"""Check the bundled reference before it is graded: the starting tree with the solution applied.

    verify-reference.py GRADING_DIR REFERENCE_DIR

The expected value is tree_digest (grading/grader.py) of environment/app with solution/solve.sh applied.
"""
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
from grader import tree_digest

expected = "e8cb587ca58fc28a09256d1427820395a2dc6acabbe32bcb915995d063eb1ed2"
actual = tree_digest(Path(sys.argv[2]))
if actual != expected:
    raise SystemExit(f"Reference tree mismatch: {actual}")
print(f"Reference tree SHA256 {actual}")
