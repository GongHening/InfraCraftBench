#!/usr/bin/env python3
"""Build a clean S12 submission offline, then collect and judge real observations."""
import argparse
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import subprocess
import sys
import time
import traceback

from fleet import client_mounts, cpu_partition, mount, write_json

HERE = Path(__file__).resolve().parent
TASK = HERE.parent              # the task directory: environment/, solution/, tests/
GRADING = HERE / "grading"      # the native grading sources
SPACE_GIB = 16                  # objects, node volumes, build and device logs of one trial


class Unfit(Exception):
    """This host or its assets cannot grade S12. Raised only before the submission is touched."""


def setup(repo, runtime, output):
    simulator = repo / "infrastructure/simaccel"
    # Stage a complete evaluator with the same oracle paths used in the signed evidence.
    grading = output / "trusted-sdk-evaluator"
    shutil.copytree(GRADING, grading)
    grading.chmod(0o700)
    shutil.copyfile(simulator / "interfaces/simaccel_admin.proto", grading / "oracle/simaccel_admin.proto")
    shutil.copyfile(HERE / "performance.json", output / "performance.json")
    sys.path[:0] = [str(grading), str(simulator / "oracle")]
    os.environ.update(SIMACCEL_LIB=str(runtime / "lib/libsimaccel_core.so"),
                      SIMTOK_LIB=str(runtime / "lib/libsimtok.so"),
                      SIMACCEL_VOCAB=str(runtime / "share/simtok-v0.merges"))
    return grading


def source_tree(submitted, root):
    from grader import IGNORED, source_digest
    source = root / "submission"
    if submitted:
        digest = source_digest(submitted)
        shutil.copytree(submitted, source, ignore=shutil.ignore_patterns(*IGNORED))
        if source_digest(source) != digest:
            raise RuntimeError("staged source differs from the original")
    else:
        # The bundled reference is the starting tree with the solution applied.
        shutil.copytree(TASK / "environment/app", source, symlinks=True, ignore=shutil.ignore_patterns(*IGNORED))
        subprocess.run([str(TASK / "solution/solve.sh"), str(source)], check=True, capture_output=True)
        if os.geteuid() == 0:
            # As root, the cp -a in solve.sh gives the files it copies, and the directories it copies them
            # into, the owner of the checkout. The build container runs as this process's user without
            # capabilities and writes below the tree, so the whole tree has to belong to that user.
            for path in (source, *source.rglob("*")):
                os.chown(path, os.getuid(), os.getgid(), follow_symlinks=False)
        digest = source_digest(source)
    return source, digest


def preflight(args, docker, image, run_id, seeds):
    """Everything that a trial needs from the host and the assets. Returns the image id."""
    try:
        import jsonschema  # noqa: F401 - the evidence is validated with it
        cpu_partition()
    except (ImportError, RuntimeError) as error:
        raise Unfit(str(error)) from error
    if shutil.disk_usage(args.out).free < SPACE_GIB << 30:
        raise Unfit(f"{SPACE_GIB} GiB of free space are needed below the output directory")
    inspected = subprocess.run([*docker, "image", "inspect", "--format", "{{.Id}}", image], capture_output=True, text=True)
    if inspected.returncode:
        raise Unfit(f"image {image} is missing or Docker does not answer: {' '.join(inspected.stderr.split())}")
    if not args.prebuilt_runtime:
        with (args.out / "runtime-build.log").open("wb") as stream:
            built = subprocess.run([str(HERE / "bootstrap"), str(args.repo), str(args.runtime)],
                                   env={**os.environ, "CB_S12_IMAGE": image, "CB_SINGLE_HOST_RUN": run_id},
                                   stdout=stream, stderr=subprocess.STDOUT, timeout=900)
        if built.returncode:
            raise Unfit(f"the runtime build failed; see {args.out / 'runtime-build.log'}")
    grading = setup(args.repo, args.runtime, args.out)
    from trial import authored_plans
    authored_plans(seeds)
    return inspected.stdout.strip(), grading


def claim_errors(source, requirements):
    """Requirements without exactly one claim in STATUS.yaml. What a claim says earns nothing."""
    path = source / "STATUS.yaml"
    text = path.read_text(errors="replace") if path.is_file() else ""
    claims = re.findall(r"""["']?req["']?\s*:\s*["']?(REQ-S12-[A-Z]+-[0-9]+)""", text)
    return [row["id"] for row in requirements if claims.count(row["id"]) != 1]


def build(source, runtime, output, docker, image, run_id, requirements):
    from grader import ARTIFACTS
    started = time.monotonic()
    unclaimed = claim_errors(source, requirements)
    name = f"s12-build-{secrets.token_hex(6)}"
    command = [*docker, "run", "--rm", "--name", name, "--network", "none",
               "--label", f"org.infracraftbench.run={run_id}",
               "--label", "org.infracraftbench.role=build",
               "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
               "--user", f"{os.getuid()}:{os.getgid()}",
               *mount(source, "/submission", True), *client_mounts(runtime),
               "-e", "HOME=/tmp", "-e", "GOCACHE=/submission/.idd-build/go-cache",
               "-e", "LD_LIBRARY_PATH=/opt/infracraftbench/lib",
               "-w", "/submission", image, "timeout", "-k", "10", "1800", "bash", "deploy.sh", "build"]
    with (output / "build.log").open("wb") as stream:
        for _ in range(2):
            try:
                code = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, timeout=1830).returncode
            except subprocess.TimeoutExpired:
                code = 124
            subprocess.run([*docker, "rm", "-f", name], capture_output=True)
            if code != 125:  # Docker did not start the container, so nothing of the build has run.
                break
    missing = [name for name in ARTIFACTS if not os.access(source / ".idd-build" / name, os.X_OK)]
    return dict(exit_code=code, missing=missing, requirements_without_one_claim=unclaimed,
                seconds=round(time.monotonic() - started, 3))


def main():
    # Keep the supervisor's private input out of build and client subprocess environments.
    pair_seed = os.environ.pop("ICB_PAIR_SEED", None)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--runtime", type=Path, default=os.environ.get("CB_S12_RUNTIME"))
    args = parser.parse_args()
    args.repo = args.repo.resolve()
    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    args.prebuilt_runtime = args.runtime is not None
    if args.runtime is None:
        args.runtime = args.out / "runtime"
    args.runtime = args.runtime.resolve()
    docker = shlex.split(os.environ.get("CB_DOCKER", "sudo -n docker"))
    image = os.environ.get("CB_S12_IMAGE")
    if not image:
        sys.path.insert(0, str(args.repo / "src"))
        try:
            from infracraftbench.runner.resources import published_image
            image = published_image(args.repo, "S12", "CB_S12_IMAGE")
        finally:
            sys.path.pop(0)
    run_id = os.environ.get("CB_SINGLE_HOST_RUN", "s12-" + secrets.token_hex(8))
    profile = json.loads((HERE / "profile.json").read_text())
    result = {"task": profile["task"], "profile": profile["profile"], "seeds": profile["seeds"],
              "checks": [dict(row, status="INCONCLUSIVE", detail="not observed: the evaluator did not reach this check")
                         for row in profile["checks"]],
              "status": "INCONCLUSIVE", "complete": False, "score_valid": False, "success": None,
              "performance_metrics": {}, "evidence": ["driver.json"]}
    build_row = result["checks"][0]
    try:
        image_id, grading = preflight(args, docker, image, run_id, profile["seeds"])
        try:
            source, digest = source_tree(args.submission, args.out)
        except (ValueError, OSError) as error:  # a link, a special file, an unreadable file or name
            if not args.submission:
                raise
            source = digest = None
            build_row.update(status="FAIL", detail=f"unusable submission tree: {error}")
        write_json(args.out / "driver.json", {"run_id": run_id, "image": image, "image_id": image_id,
                                             "source_sha256": digest})
    except Exception as error:
        print(f"S12 cannot be graded here: {error}", file=sys.stderr)
        return 3

    # From here on the run always ends with a result.
    result["evidence"].append("trusted-sdk-evaluator/sdk_checks.py")
    try:
        if source is not None:
            requirements = json.loads((GRADING / "requirements.json").read_text())
            build_result = build(source, args.runtime, args.out, docker, image, run_id, requirements)
            result["evidence"].append("build.log")
            built = build_result["exit_code"] == 0 and not build_result["missing"]
            build_row.update(status="PASS" if built and not build_result["requirements_without_one_claim"] else "FAIL",
                             detail=build_result)
            if built:
                from trial import evaluate
                evaluate(args, grading, source, digest, image, run_id, result, pair_seed)
        if source is None or not built:
            for row in result["checks"][1:]:
                row["detail"] = "not observed: there is no build to run"
    except Exception:
        (args.out / "driver-error.log").write_text(traceback.format_exc())
        result["evidence"].append("driver-error.log")
    if result["status"] == "INCONCLUSIVE" and "verified_failure" not in result and any(
            row["gate"] and row["status"] == "FAIL" for row in result["checks"]):
        result.update(status="FAIL", score_valid=True, success=False)
    write_json(args.out / "result.json", result)
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]]


if __name__ == "__main__":
    sys.exit(main())
