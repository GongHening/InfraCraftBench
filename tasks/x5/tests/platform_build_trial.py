"""Opt-in paired timings for the X5 platform image only. Never called by tests/run."""
import argparse
import json
import os
from pathlib import Path
import secrets

import regional
from native.common import source_digest


def measure(folder, source):
    folder.mkdir(mode=0o700)
    base = os.environ.get("CB_X5_BASE", regional.DEFAULT_BASE)
    driver = regional.Driver(base, folder, source, regional.TASK_DIR.parents[1], bootstrap=False)
    driver.image += "-trial-" + secrets.token_hex(12)
    driver.preflight()
    if problem := regional.tree_problem(source):
        raise ValueError(problem)
    digest = source_digest(source)
    if problem := driver.build(no_cache=True):
        raise RuntimeError(problem)
    try:
        def layers(image):
            result = driver.docker("image", "inspect", image, "--format", "{{json .RootFS.Layers}}", capture_output=True)
            return json.loads(result.stdout)

        expected = layers(regional.DEFAULT_BASE_ID)
        if not expected or layers(driver.image)[:len(expected)] != expected:
            raise ValueError("built image does not derive from the frozen platform base")
        if source_digest(source) != digest:
            raise ValueError("source changed during build")
        if driver.platform_build["elapsed_s"] <= 0:
            raise ValueError("invalid build timing")
        return {**driver.platform_build, "source_sha256": digest}
    finally:
        driver.docker("image", "rm", "--no-prune", driver.image, capture_output=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--candidate-first", action="store_true")
    args = parser.parse_args()
    out = args.out.resolve()
    submission = args.submission.resolve() if args.submission else None
    if out.is_relative_to(regional.TASK_DIR) or out.exists():
        parser.error("--out must name a new directory outside the evaluator")
    if submission and (not submission.is_dir() or out.is_relative_to(submission)):
        parser.error("submission must be a directory disjoint from --out")
    out.mkdir(mode=0o700)
    reference = out / "reference-source"
    roles = [("reference", reference), ("candidate", submission or reference)]
    report = {"format": "x5-platform-build-trial-v1", "self_comparison": not submission, "arms": {}}
    try:
        regional.assemble_reference(reference)
        for role, source in (reversed(roles) if args.candidate_first else roles):
            report["arms"][role] = measure(out / role, source)
        arms = report["arms"]
        report["candidate_over_reference"] = arms["candidate"]["elapsed_s"] / arms["reference"]["elapsed_s"]
    except Exception as error:
        report["unavailable"] = f"{type(error).__name__}: {error}"
    regional.dump(out / "platform-build-trial.json", report)
    return int("unavailable" in report)


if __name__ == "__main__":
    raise SystemExit(main())
