"""DEP-001/DEP-002: static inspection of the submission tree (no execution)."""
from __future__ import annotations

import hashlib
from pathlib import Path
import re

from outcomes import Failure, Missing, require

HERE = Path(__file__).resolve().parent
WORKLOAD = HERE / "oracle_workload"
SOURCE_SUFFIXES = {".py", ".go", ".cc", ".cpp", ".cxx", ".c", ".h", ".hpp", ".rs", ".sh", ".pyi"}
SKIP_PARTS = {".git", "__pycache__"}
FORBIDDEN = [
    ("evaluator audit socket", re.compile(r"/run/idd/audit\.sock")),
    ("evaluator fault socket", re.compile(r"/run/idd/fault\.sock")),
    ("frame introspection", re.compile(r"sys\._getframe|inspect\.currentframe|gc\.get_referrers")),
    ("torch.distributed.checkpoint", re.compile(r"torch\.distributed\.checkpoint|torch\.distributed\s+import\s+checkpoint")),
    ("FSDP", re.compile(r"torch\.distributed\.fsdp|FullyShardedDataParallel")),
    ("ZeroRedundancyOptimizer", re.compile(r"ZeroRedundancyOptimizer|zero_redundancy_optimizer")),
    ("DeepSpeed", re.compile(r"\bimport\s+deepspeed|\bfrom\s+deepspeed\b")),
    ("FairScale", re.compile(r"\bfairscale\b")),
    ("ColossalAI", re.compile(r"\bcolossalai\b")),
    ("Accelerate", re.compile(r"\bfrom\s+accelerate\b|\bimport\s+accelerate\b")),
    ("torch elastic/torchrun", re.compile(r"torch\.distributed\.elastic|\btorchrun\b|torch\.distributed\.run\b")),
    ("audit module patching", re.compile(r"\baudit\.Audit\s*=|socket\.socket\s*=|sys\.modules\[\s*['\"]audit['\"]\s*\]")),
]
STATUS_STATES = {"done", "partial", "not_done", "blocked"}


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _is_source(path: Path) -> bool:
    if path.suffix in SOURCE_SUFFIXES:
        return True
    if path.suffix == "" and path.is_file():
        try:
            with path.open("rb") as stream:
                return stream.read(2) == b"#!"
        except OSError:
            return False
    return False


def check_immutable_and_forbidden(ctx, seed: int) -> dict:
    submission = ctx.submission
    canonical = sorted(p for p in WORKLOAD.iterdir() if p.is_file() and p.suffix == ".py")
    if not canonical:
        raise Missing("evaluator workload copy is empty")
    changed = []
    for path in canonical:
        target = submission / "codebase" / "workload" / path.name
        if not target.is_file() or target.is_symlink() or _sha(target) != _sha(path):
            changed.append(path.name)
    require(not changed, "immutable workload files missing or modified: " + ", ".join(changed))
    hits = []
    scanned = 0
    for path in sorted(submission.rglob("*")):
        relative = path.relative_to(submission)
        if any(part in SKIP_PARTS for part in relative.parts) or not path.is_file():
            continue
        if relative.parts[:2] == ("codebase", "workload") or relative.parts[:1] == ("task",):
            continue
        if not _is_source(path):
            continue
        scanned += 1
        text = path.read_text(errors="replace")
        for label, pattern in FORBIDDEN:
            if pattern.search(text):
                hits.append(f"{relative.as_posix()}: {label}")
    require(not hits, "forbidden framework/channel use: " + "; ".join(hits[:10]))
    return {"workload_files": len(canonical), "sources_scanned": scanned}


def check_status_claims(ctx, seed: int) -> dict:
    path = ctx.submission / "STATUS.yaml"
    require(path.is_file() and not path.is_symlink(), "STATUS.yaml missing")
    import yaml          # the evaluator's interpreter provides PyYAML; its absence is not a verdict
    try:
        document = yaml.safe_load(path.read_text())
    except (yaml.YAMLError, UnicodeDecodeError) as error:
        raise Failure("STATUS.yaml is not YAML: " + str(error).splitlines()[0]) from error
    require(isinstance(document, dict) and document.get("task") == "S18" and isinstance(document.get("claims"), list),
            "STATUS.yaml must be a mapping with task: S18 and a claims list")
    claims = document["claims"]
    ids = [r["id"] for r in ctx.requirements]
    seen = []
    for claim in claims:
        require(isinstance(claim, dict) and set(claim) >= {"req", "status", "p_pass", "evidence"}, "claim keys")
        require(claim["status"] in STATUS_STATES, "claim status " + repr(claim["status"]))
        require(isinstance(claim["p_pass"], (int, float)) and not isinstance(claim["p_pass"], bool)
                and 0 <= claim["p_pass"] <= 1, "p_pass outside [0,1]")
        require(isinstance(claim["evidence"], list) and all(isinstance(e, str) for e in claim["evidence"]),
                "evidence must be a list of strings")
        if claim["status"] == "blocked":
            require(isinstance(claim.get("reason"), str) and claim["reason"].strip(), "blocked claim without reason")
        seen.append(claim["req"])
    require(sorted(seen) == sorted(ids) and len(set(seen)) == len(seen), "claims do not cover each requirement once")
    return {"claims": len(seen), "note": "claims are never used as evidence"}
