"""Assemble the F2-D4 scoring package from the committed files and grade with it on one host."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import traceback

import yaml

from native_grader.f2.paired import result_fields
from corpus import generate
from native_grader.grade import Grader

HERE = Path(__file__).resolve().parent
TASK = HERE.parent
PROFILE = json.loads((HERE / "profile.json").read_text())
PERFORMANCE = json.loads((HERE / "performance.json").read_text())
HOST_UNFIT = 3


def write_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n")
    temporary.replace(path)


def materialize(args):
    # The package the native grader reads: the grading files of the task, then the task documents and the
    # statement the agent is given, copied as they are. tests/params.json in it already holds the
    # observation windows and the offered load of this bounded host profile (calibration) and its two
    # admission limits (params.limits). Wire, token, accounting, resource and error bounds are the
    # native contract. Modes are set to those the package was verified with (files 0644, directories
    # 0755), whatever umask the checkout was made with.
    package = args.work / "package"
    shutil.copytree(HERE / "package", package)
    shutil.copytree(TASK / "environment/task", package / "task")
    shutil.copy2(TASK / "instruction.md", package / "instruction.md")
    for path in (package, *package.rglob("*")):
        path.chmod(0o755 if path.is_dir() or path.stat().st_mode & 0o111 else 0o644)
    hidden = json.loads((package / "tests/params.json").read_text())
    plan = yaml.safe_load((package / "tests/tests.yaml").read_text())
    actual = sorted([{"id": row["id"], "gate": row["gate"]} for row in plan], key=lambda row: row["id"])
    if actual != PROFILE["checks"]:
        raise ValueError(f"{len(actual)} native check identities differ from the profile")
    write_json(args.out / "resolved-profile.json",
               {"profile": PROFILE, "native_calibration": hidden["calibration"],
                "limits": hidden["params"]["limits"], "native_test_plan": plan})
    generate(args.work / "corpus")
    os.environ["CB_F2_TRACE_ROOT"] = str(args.work / "corpus")
    return package, hidden["params"]


def reference(args, params):
    # The bundled reference: the task's solution put into a new directory, with the vendor tree of Go
    # modules (CB_F2_VENDOR) as its vendor/ directory. Record both in the run evidence.
    submission = args.work / "reference"
    submission.mkdir()
    subprocess.run([str(TASK / "solution/solve.sh"), str(submission)], check=True)
    shutil.copytree(Path(os.environ["CB_F2_VENDOR"]), submission / "vendor")
    digest = hashlib.sha256()
    count = 0
    for path in sorted(submission.rglob("*"), key=lambda item: os.fsencode(item.relative_to(submission))):
        if path.is_file():
            count += 1
            value = hashlib.sha256(path.read_bytes()).hexdigest().encode()
            name = os.fsencode(path.relative_to(submission))
            digest.update(value + b"  ./" + name + b"\0")
    if json.loads((submission / "params.json").read_text())["limits"] != params["limits"]:
        raise ValueError("bundled reference limits differ from the scoring package")
    write_json(args.out / "reference.json", {"source_sha256": digest.hexdigest(), "source_files": count})
    return submission


def take_pair_seed():
    """Remove supervisor-only context before launching any grading subprocess."""
    seed = os.environ.pop("ICB_PAIR_SEED", None)
    side = os.environ.pop("ICB_PAIR_SIDE", None)
    directory = os.environ.pop("ICB_PAIR_DIR", None)
    os.environ.pop("ICB_PAIR_CASE", None)
    if seed is None and side is None and directory is None and os.environ.get("CB_F2_PAIRED") != "1":
        return None
    if side not in ("submission", "reference") or not re.fullmatch("[0-9a-f]{64}", seed or ""):
        raise ValueError("invalid or incomplete paired run configuration")
    return seed


def report(out, profile=None):
    """Write result.json from the checks that the native grader recorded. Returns the exit status."""
    if profile is None:
        profile = PROFILE
    recorded = out / "native/tests.json"
    details = {row["id"]: row for row in json.loads(recorded.read_text())} if recorded.is_file() else {}
    rows = []
    for row in profile["checks"]:
        detail = details.get(row["id"])
        status = detail["status"] if detail else "INCONCLUSIVE"
        # A pass counts only with the record of its own planned case.
        planned = [case for case in profile["coverage"]["case_ids"] if case.startswith(row["id"] + ":")]
        if status == "PASS" and [note.get("case_identity") for note in detail["notes"]] != planned:
            status = "INCONCLUSIVE"
        rows.append({**row, "status": status if status in ("PASS", "FAIL") else "INCONCLUSIVE",
                     "detail": detail or "the grading process ended before it recorded this check"})
    gates = {row["status"] for row in rows if row["gate"]}
    status = "FAIL" if "FAIL" in gates else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS"
    evidence = ["resolved-profile.json", "native/grader.log", "native/result.json",
                "native/tests.json", "native/build.json", "native/build.log", "driver-error.txt",
                "reference.json", "runtime-build.log", "runtime-assemble.log"]
    evidence = [name for name in evidence if (out / name).is_file()]
    evidence.extend(str(path.relative_to(out)) for path in (out / "native").glob("nodes/*/containers.jsonl"))
    write_json(out / "result.json", {"task": profile["task"], "profile": profile["profile"],
               **result_fields(rows, PERFORMANCE),
               "seeds": profile["seeds"], "checks": rows, "status": status,
               "complete": "INCONCLUSIVE" not in gates, "score_valid": status != "INCONCLUSIVE",
               "success": {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status], "evidence": evidence})
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[status]


def check_host(work):
    """The host conditions of task.toml that the assets do not show themselves."""
    if len(os.sched_getaffinity(0)) < 14:
        raise RuntimeError("F2-D4 needs 14 available logical CPUs")
    flags = set(Path("/proc/cpuinfo").read_text().split())
    if missing := {"avx2", "bmi1", "bmi2", "f16c", "fma", "movbe"} - flags:
        raise RuntimeError(f"F2-D4 needs an x86-64-v3 CPU; this one lacks {', '.join(sorted(missing))}")
    # A host sold with 16 GiB reports a little less.
    if os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") < 15 << 30:
        raise RuntimeError("F2-D4 needs 16 GiB of memory")
    if shutil.disk_usage(work).free < 5 << 30:
        raise RuntimeError(f"F2-D4 needs 5 GiB of free disk space at {work}")


def exact_cases(path):
    if path is None:
        return None
    requested = json.loads(path.read_text())
    if (not isinstance(requested, list) or not requested or
            not all(isinstance(case, str) for case in requested) or
            len(set(requested)) != len(requested)):
        raise ValueError("case file must contain a nonempty JSON list of unique case identities")
    supported = set(PROFILE["coverage"]["case_ids"])
    if unknown := set(requested) - supported:
        raise ValueError(f"unknown native cases: {sorted(unknown)}")
    selected = {}
    for case in requested:
        check_id, seed = case.rsplit(":", 1)
        selected.setdefault(check_id, set()).add(int(seed))
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("out", "work"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--report", action="store_true",
                        help="only write result.json, from the checks recorded in --out")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--bootstrap", help="explicit filtered development selection")
    selection.add_argument("--cases", type=Path, help="exact native case identities to replay from a JSON file")
    selection.add_argument("--reference-profile", type=Path)
    args = parser.parse_args()
    profile = PROFILE
    if args.reference_profile:
        if args.submission or os.environ.get("ICB_PAIR_SIDE") != "reference":
            parser.error("a measurement plan requires the paired bundled reference")
        profile = json.loads(args.reference_profile.read_bytes())
    if args.report:
        return report(args.out, profile)
    def interrupted(*unused):
        raise SystemExit(143)
    signal.signal(signal.SIGTERM, interrupted)
    try:
        pair_seed = take_pair_seed()
        check_host(args.work)
        # Linux CPU affinity supplies distinct simulator and SUT CPU allocations.
        cpus = sorted(os.sched_getaffinity(0))
        selected = exact_cases(args.cases)
        package, params = materialize(args)
        submission = args.submission if args.submission else reference(args, params)
        fmt = lambda values: ",".join(map(str, values))
        # This watchdog covers the grader process. The 3 GiB server cap is sampled per node in cluster.py.
        run_args = argparse.Namespace(task=package, submission=submission, out=args.out / "native",
            suites=None, tests=",".join(sorted(selected)) if selected else args.bootstrap,
            selected_seeds=selected, quick=False, sut_cpus=fmt(cpus[:8]),
            grader_cpus=fmt(cpus[8:14]), tools_bin=None, build="docker",
            canary="record", rss_limit_gib=6, backend="containers")
        grader = Grader(run_args)
        if args.reference_profile:
            wanted = {row["id"] for row in profile["checks"]}
            grader.tests = [test for test in grader.tests if test["id"] in wanted]
        grader.pair_seed = pair_seed
        grader.host_requirements()
    except Exception as error:
        traceback.print_exc()
        print(f"F2-D4 cannot be graded here: {error}", file=sys.stderr)
        return HOST_UNFIT
    try:
        grader.run()
    except (Exception, SystemExit):
        (args.out / "driver-error.txt").write_text(traceback.format_exc())
        traceback.print_exc()
    return report(args.out, profile)


if __name__ == "__main__":
    sys.exit(main())
