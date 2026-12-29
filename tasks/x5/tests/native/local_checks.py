"""Local checks on the clean submission copy: offline clients build and immutable workload digest."""
from __future__ import annotations

import os
import shutil
from pathlib import Path

from common import IGNORED_SOURCE_PARTS, Incomplete, Violation, require, run_logged, sha_file

HERE = Path(__file__).resolve().parent
ARTIFACTS = (".twl-build/sdk/python/sdk-testee", ".twl-build/sdk/typescript/sdk-testee", ".twl-build/bin/drctl")
TOOLCHAINS = ("bash", "python3", "node", "tsc", "go")
BUILD_TIMEOUT_S = 1200


class LocalContext:
    """State shared by the local checks of one grader run."""

    def __init__(self, submission: Path, out: Path, env_factory):
        self.submission = submission
        self.out = out
        self.work = out / "work"
        self.clean = self.work / "submission"
        self.env_factory = env_factory
        self.build = None          # None (not run), or dict with "status" PASS/FAIL/INCONCLUSIVE

    def env(self, name: str) -> dict:
        return self.env_factory(self.work / ("env-" + name))

    def missing_toolchains(self) -> list:
        return [name for name in TOOLCHAINS if shutil.which(name) is None]


def _copy_clean(ctx: LocalContext) -> None:
    if ctx.clean.exists():
        return
    ctx.work.mkdir(parents=True, exist_ok=True)
    shutil.copytree(ctx.submission, ctx.clean, symlinks=True,
                    ignore=shutil.ignore_patterns(*IGNORED_SOURCE_PARTS))


def clients_build(ctx: LocalContext, seed: int) -> dict:
    """X5-BLD-001: offline clients-only build in a clean copy (REQ-X5-DEP-001)."""
    if ctx.build is not None:
        if ctx.build["status"] == "PASS":
            return ctx.build["detail"]
        if ctx.build["status"] == "FAIL":
            raise Violation(ctx.build["detail"])
        raise Incomplete(ctx.build["detail"])
    missing = ctx.missing_toolchains()
    if missing:
        ctx.build = {"status": "INCONCLUSIVE", "detail": "unprovisioned toolchains: " + ", ".join(missing)}
        raise Incomplete(ctx.build["detail"])
    _copy_clean(ctx)
    script = ctx.clean / "build.sh"
    if not script.is_file():
        ctx.build = {"status": "FAIL", "detail": "build.sh is missing"}
        raise Violation(ctx.build["detail"])
    code = run_logged(["bash", "build.sh", "--clients-only"], ctx.clean, ctx.env("build"), ctx.out / "build.log",
                      BUILD_TIMEOUT_S)
    absent = [name for name in ARTIFACTS
              if not (ctx.clean / name).is_file() or (ctx.clean / name).is_symlink()
              or not os.access(ctx.clean / name, os.X_OK)]
    detail = {"exit_code": code, "missing_artifacts": absent, "log": "build.log"}
    if code != 0 or absent:
        ctx.build = {"status": "FAIL", "detail": "clients build failed: %s" % detail}
        raise Violation(ctx.build["detail"])
    ctx.build = {"status": "PASS", "detail": detail}
    return detail


def immutable_workload(ctx: LocalContext, seed: int) -> dict:
    """X5-IMM-001: codebase/workload is byte-identical to the evaluator copy (REQ-X5-DEP-005)."""
    reference = {p.name: sha_file(p) for p in sorted((HERE / "oracle_workload").glob("*.py"))}
    directory = ctx.submission / "codebase" / "workload"
    require(directory.is_dir() and not directory.is_symlink(), "codebase/workload is missing")
    present = {}
    for path in sorted(directory.iterdir()):
        if path.name == "__pycache__":
            continue
        require(path.is_file() and not path.is_symlink(), "unexpected entry in codebase/workload: " + path.name)
        present[path.name] = sha_file(path)
    require(set(present) == set(reference), "workload file set changed: %s" % sorted(set(present) ^ set(reference)))
    changed = sorted(name for name in reference if present[name] != reference[name])
    require(not changed, "immutable workload files changed: %s" % changed)
    return {"files": len(present)}
