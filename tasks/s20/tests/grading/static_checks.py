"""Source-level checks that need no facility: immutable files and forbidden access patterns."""
from __future__ import annotations

from pathlib import Path
import re

from common import Failure, require

HERE = Path(__file__).resolve().parent
WORKLOAD = ["train.py", "tinygpt.py", "distributed.py", "audit.py", "state.py", "loader_probe.py", "tokenizer_probe.py"]
CONTRACT_FILES = ["task/spec.md", "task/topology.json", "task/faults/plans.json", "task/workload/gen_corpus.py",
                  "task/immutable.json"]
SKIP_DIRS = {".git", "build", "target", "__pycache__", ".pytest_cache"}
SCANNED_SUFFIXES = {".py", ".rs", ".go", ".sh", ".pyi", ""}
FORBIDDEN = [re.compile(pattern, re.MULTILINE) for pattern in (
    r"audit\.sock", r"\bsys\._getframe\b", r"\binspect\.(currentframe|stack|getouterframes)\b",
    r"\bgc\.get_(objects|referrers|referents)\b", r"/proc/[^\s'\"]*/mem\b", r"\b(sys|threading)\.(settrace|setprofile)\b",
    r"^\s*(from\s+audit\s+import\b|import\s+audit\b)", r"\bbuiltins\.__import__\b", r"\bsys\.(meta_path|path_hooks)\b")]
HOOK_FILES = {"sitecustomize.py", "usercustomize.py"}


def immutable_map() -> dict[str, Path]:
    mapping = {f"workload/{name}": HERE / "oracle_workload" / name for name in WORKLOAD}
    interfaces = HERE / "contracts" / "task" / "interfaces"
    for path in sorted(interfaces.iterdir()):
        mapping[f"task/interfaces/{path.name}"] = path
    for relative in CONTRACT_FILES:
        mapping[relative] = HERE / "contracts" / relative
    mapping["task/requirements.json"] = HERE / "requirements.json"
    return mapping


def immutable(ctx, seed):
    root = ctx.submission
    mapping = immutable_map()
    for relative, copy in mapping.items():
        path = root / relative
        require(path.is_file() and not path.is_symlink(), f"immutable file missing or replaced: {relative}")
        require(path.read_bytes() == copy.read_bytes(), f"immutable file modified: {relative}")
    interfaces = {p.name for p in (root / "task" / "interfaces").iterdir()}
    extra = sorted(interfaces - {Path(r).name for r in mapping if r.startswith("task/interfaces/")})
    require(not extra, f"files added to task/interfaces: {extra}")
    scanned = 0
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in SKIP_DIRS for part in relative.parts) or not path.is_file():
            continue
        posix = relative.as_posix()
        if path.name in HOOK_FILES or path.suffix == ".pth":
            raise Failure(f"interpreter start-up hook shipped in the submission: {posix}")
        if posix in mapping or path.suffix not in SCANNED_SUFFIXES or posix.startswith("task/"):
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        scanned += 1
        for pattern in FORBIDDEN:
            match = pattern.search(text)
            if match:
                raise Failure(f"{posix} contains forbidden pattern {match.group(0)!r} (audit channel, introspection "
                              f"or interpreter hooks)")
    return f"{len(mapping)} immutable files intact; {scanned} participant sources scanned"
