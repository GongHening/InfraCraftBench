"""S20 single-host execution and terminal receipt."""
from argparse import ArgumentParser, Namespace
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sys
import threading
import subprocess
import time
import traceback
import uuid

from bootstrap import DATASET, IMAGE, PYTHON, prepare_runtime
from topology import NODES, Topology, command, labels, mount, parallel, prepare_build, sha

ABORT = threading.Event()
PROFILE = Path(__file__).with_name("profile.json")
IGNORE = shutil.ignore_patterns(".git", "build", "target", "__pycache__", ".pytest_cache")
HOST_UNFIT = 3
MIN_CPUS, MIN_DISK, MIN_KERNEL = 10, 30 * 10**9, (5, 19)
# The supervisor stops an invocation after this time, and a stopped run proves nothing. Collection
# ends early enough for the evaluator to judge what was captured.
RUN_LIMIT_S = float(os.environ.get("CB_GRADE_TIMEOUT_S") or 43200)
COLLECT_LIMIT_S = RUN_LIMIT_S * 5 / 6
RESULT_RESERVE_S = 300


def check_host(out):
    """Everything this host must offer. Runs before the submission is touched."""
    if os.geteuid():
        raise RuntimeError("the adapter needs root")
    missing = [tool for tool in ("docker", "ssh", "ssh-keygen", "strace", "chown") if shutil.which(tool) is None]
    if missing:
        raise RuntimeError("missing programs: " + ", ".join(missing))
    kernel = tuple(int(part) for part in re.findall(r"\d+", os.uname().release)[:2])
    if kernel < MIN_KERNEL:
        raise RuntimeError(f"kernel {os.uname().release} lacks the cgroup file memory.peak (5.19 or later)")
    if not Path("/sys/fs/cgroup/cgroup.controllers").is_file():
        raise RuntimeError("cgroup v2 is not mounted at /sys/fs/cgroup")
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < MIN_CPUS:
        raise RuntimeError(f"the nine-node topology needs {MIN_CPUS} logical CPUs, this process has {len(cpus)}")
    free = shutil.disk_usage(out).free
    if free < MIN_DISK:
        raise RuntimeError(f"the output file system needs {MIN_DISK // 10**9} GB of free space, it has {free // 10**9} GB")
    command(["strace", "-qq", "--decode-pids=pidns", "-o", os.devnull, "true"])
    command(["docker", "image", "inspect", IMAGE])
    return physical_groups(cpus)


def evaluator(work, grading, dataset, runtime_lock, mode, selection, *, role, timeout, submission=None,
              submission_run=False):
    screen = Path(__file__).with_name("evaluate.py")
    cpu = sorted(os.sched_getaffinity(0))[:6]
    name = f"wren-evaluator-{uuid.uuid4().hex[:12]}"
    with (work / f"evaluator-{mode}.log").open("wb") as stream:
        try:
            subprocess.run(
                ["docker", "run", "--rm", "--name", name, *labels(role), "--network", "none", "--cap-drop", "ALL",
                 "--security-opt", "no-new-privileges", "--read-only", "--tmpfs", "/tmp",
                 "--cpuset-cpus", ",".join(map(str, cpu)), *mount(screen, "/evaluate.py"),
                 *mount(grading, "/evaluator"), *(mount(submission, "/submission") if submission else []),
                 *mount(dataset, DATASET), *mount(runtime_lock, "/runtime-lock.json"),
                 *mount(work, "/observations", False),
                 IMAGE, PYTHON, "/evaluate.py", mode, *(["--cases", selection] if selection else []),
                 *(["--submission-run"] if submission_run else [])],
                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout, check=True)
        except subprocess.TimeoutExpired:
            # Only the client was stopped. The container goes on until it is removed.
            subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            raise


def physical_groups(cpus):
    physical = {}
    for cpu in cpus:
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        package = int((topology / "physical_package_id").read_text())
        core = int((topology / "core_id").read_text())
        physical.setdefault((package, core), cpu)
    representatives = [cpu for _, cpu in sorted(physical.items())]
    groups = [representatives[i:i + 10] for i in range(0, len(representatives), 10)]
    complete = [group for group in groups if len(group) == 10]
    return complete[:2] or [cpus[:10]]


def failed_build(capture, reason):
    """The record of a build that could not run. Every case that needs the built tree then fails."""
    with (capture / "build.log").open("a") as log:
        log.write(reason + "\n")
    return {"log": "build.log", "duration_s": 0, "exit_code": 125, "network_disabled": True, "artifacts": []}


def run_case(case, args, lock, attestation, app, group, work, capture, *, verify, deadline):
    """Return (case record, node environment, topology record). Only this case depends on the outcome."""
    from cases import CaseRunner
    from observations import Observations

    problem = "evaluation interrupted"
    # The second topology replaces one that the evaluator failed to set up. A submission runs once.
    for suffix in ("", "-retry"):
        if ABORT.is_set():
            break
        topology = Topology(args, lock, work / f"nodes-{case['id']}{suffix}", app, group)
        topology.python_realpath = attestation["python_realpath"]
        topology.train_hash = sha(args.canonical_workload / "train.py")
        try:
            topology.init()
            for node in NODES:
                topology.environment[node]["cpu_isa"] = lock["cpu_isa"]
            if verify:
                observed = parallel(topology.verify, NODES)
                if any(item["python_realpath"] != topology.python_realpath for item in observed):
                    raise RuntimeError("participant node runtime interpreter differs from the attested image")
            inspected = dict(case=case["id"], network=topology.name, roles=topology.inspections)
            (capture / (case["id"] + ".topology.json")).write_text(json.dumps(inspected))
        except Exception as error:
            topology.close()
            problem = f"{type(error).__name__}: {error}"
            print("S20 case", case["id"], "topology", problem, flush=True)
            continue
        runner = CaseRunner(topology, capture, case, ABORT, deadline)
        try:
            result = runner.run()
        except Exception as error:
            print(traceback.format_exc(), flush=True)
            result = runner.obs.finish("infra_error", f"{type(error).__name__}: {error}")
        finally:
            topology.close()
        if result["outcome"] == "collected":
            shutil.rmtree(topology.work, ignore_errors=True)
        return result, topology.environment, inspected
    return Observations(capture, case).finish("infra_error", problem), None, None


def case_observations(capture, cases):
    """One row for every collected case, for the supervisor's coverage record."""
    for case in cases:
        if case["outcome"] != "collected":
            continue

        def rows(name):
            return [json.loads(line) for line in (capture / case["streams"][name]).read_text().splitlines() if line]

        probes, audit, resources = rows("probes"), rows("audit"), rows("resources")
        starts = [row for row in audit if row["record"].get("event") == "process_start"]
        steps = sum(row["record"].get("event") == "step_end" for row in audit)
        if case["kind"] in ("conformance", "loader"):
            if not probes:
                continue
        elif {row["record"].get("seed") for row in starts} != {case["seed"]} or not steps:
            continue
        yield dict(case=case["id"], seed=case["seed"], probe_results=len(probes), trained_processes=len(starts),
                   resource_samples=len(resources), observed_operations=len(probes) + steps)


def collect(work, source, grading, dataset, runtime_lock, lock, attestation, groups, problem, deadline):
    from observations import Observations

    request_path = work / "request.json"
    request = json.loads(request_path.read_bytes())
    capture = work / "capture"
    capture.mkdir()
    build_work = work / "build"
    build_work.mkdir()
    args = Namespace(submission=source, out=capture, canonical_workload=grading / "oracle_workload",
                     dataset=dataset, runtime_lock=runtime_lock)
    try:
        build = (failed_build(capture, problem) if problem else
                 prepare_build(args, lock, build_work, sorted(os.sched_getaffinity(0))[:10]))
    except Exception as error:
        print(traceback.format_exc(), flush=True)
        build = failed_build(capture, f"{type(error).__name__}: {error}")
    output = {"protocol": "s20-evidence-v1", "request_sha256": sha(request_path),
              "nonce": request["nonce"], "submission_sha256": request["submission_sha256"], "build": build,
              "environment": {"lock": lock, "dataset_manifest_sha256": lock["dataset_manifest_sha256"],
                              "python_realpath": attestation["python_realpath"], "nodes": {}, "observers": []}, "cases": []}
    for name in ("cases.py", "observations.py", "runtime_probe.py", "trace.py"):
        output["environment"]["observers"].append(
            {"name": name, "version": "single-host-v3", "sha256": sha(Path(__file__).with_name(name))})

    # A worker group owns its physical cores for the whole case before taking another.
    def run_group(group, specs):
        receipts = []
        for case in specs:
            if ABORT.is_set():
                break
            if build["exit_code"]:
                receipt = Observations(capture, case).finish("agent_fail", "offline build failed"), None, None
            elif time.monotonic() >= deadline:
                receipt = Observations(capture, case).finish(
                    "agent_fail", "the time limit of the whole run expired before this case"), None, None
            else:
                print("S20 case", case["id"], "cpus", group, flush=True)
                receipt = run_case(case, args, lock, attestation, build_work / "app", group, work, capture,
                                   verify=not any(environment for _, environment, _ in receipts), deadline=deadline)
            receipts.append(receipt)
            print("S20 case", case["id"], receipt[0]["outcome"], receipt[0]["reason"], flush=True)
        return receipts

    allocations = [request["cases"][i::len(groups)] for i in range(len(groups))]
    with ThreadPoolExecutor(max_workers=len(groups)) as pool:
        running = [pool.submit(run_group, group, specs) for group, specs in zip(groups, allocations) if specs]
        try:
            receipts = {item[0]["id"]: item for job in running for item in job.result()}
        except BaseException:
            ABORT.set()
            raise
    with (work / "topologies.jsonl").open("w") as log:
        for case in request["cases"]:
            result, environment, inspected = receipts[case["id"]]
            output["cases"].append(result)
            if inspected:
                log.write(json.dumps(inspected) + "\n")
            if environment and not output["environment"]["nodes"]:
                output["environment"]["nodes"] = environment
    with (capture / "case-observations.jsonl").open("w") as stream:
        for row in case_observations(capture, output["cases"]):
            stream.write(json.dumps(row) + "\n")
    files = [p for p in capture.rglob("*") if p.is_file()]
    output["files"] = [{"path": p.relative_to(capture).as_posix(), "sha256": sha(p), "bytes": p.stat().st_size}
                       for p in sorted(files)]
    (capture / "capture.json").write_text(json.dumps(output, indent=1) + "\n")


def stop(signum, frame):
    ABORT.set()
    raise KeyboardInterrupt()


def log_error(work):
    with (work / "infra-error.log").open("a") as log:
        log.write(traceback.format_exc())
    print(traceback.format_exc(), flush=True)


@contextmanager
def logged(work):
    try:
        yield
    except Exception:
        log_error(work)


def native_result(work, grading):
    """The evaluator's result, or the checks that it had finished when it stopped."""
    native = work / "native"
    if (native / "result.json").is_file():
        return json.loads((native / "result.json").read_text())
    partial = native / "partial-results.json"
    finished = {row["id"]: row for row in json.loads(partial.read_text())} if partial.is_file() else {}
    return {"checks": [finished.get(check["id"], dict(
        id=check["id"], gate=check["gate"], status="INCONCLUSIVE",
        detail="the evaluator stopped before this check")) for check in json.loads((grading / "checks.json").read_text())]}


def apply_evaluation(result, native, *, selection, submission_run):
    result["performance_metrics"] = native.get("performance_metrics", {})
    result["performance_diagnostics"] = native.get("performance_diagnostics", {})
    result["checks"] = []
    for native_row in native["checks"]:
        row = dict(native_row)
        invalid = any(item["status"] not in ("PASS", "FAIL") for item in row.get("seeds", []))
        if row["status"] not in ("PASS", "FAIL") or invalid:
            row["native_status"] = row["status"]
            row["status"] = "INCONCLUSIVE"
        result["checks"].append(row)
    if selection:
        return
    gates = {row["status"] for row in result["checks"] if row["gate"]}
    complete = "INCONCLUSIVE" not in gates
    if not complete and submission_run and "verified_failure" in native:
        result.update(success=None, verified_failure=native["verified_failure"])
    elif "FAIL" in gates:
        result.update(status="FAIL", complete=complete, score_valid=complete, success=False)
    elif complete:
        result.update(status="PASS", complete=True, score_valid=True, success=True)


def main():
    parser = ArgumentParser()
    parser.add_argument("--repo", required=True, type=Path,
                        help="the checkout; this program finds the files of its task relative to itself")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--bootstrap-cases", default=os.environ.get("CB_S20_BOOTSTRAP_CASES"),
                        help="development only: run just the named cases (comma-separated); never a valid score")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, stop)
    started = time.monotonic()
    profile = json.loads(PROFILE.read_text())
    out = args.out.resolve()
    out.mkdir(exist_ok=True, parents=True)
    work = out / "execution"
    work.mkdir()
    tests = Path(__file__).resolve().parent
    grading = tests / "grading"
    sys.path.insert(0, str(grading))
    from grader import source_digest
    source = work / "source"
    selection = args.bootstrap_cases
    problem = None
    try:
        groups = check_host(out)
        dataset, runtime_lock, lock, attestation = prepare_runtime(work, grading)
        evaluator(work, grading, dataset, runtime_lock, "prepare", selection, role="preflight", timeout=3600)
        request = json.loads((work / "request.json").read_text())
        if args.submission is None:
            # The bundled reference is the starting tree with the reference solution applied.
            task = tests.parent
            shutil.copytree(task / "environment/app", source, ignore=IGNORE)
            subprocess.run([str(task / "solution/solve.sh"), str(source)], check=True)
            if source_digest(source) != json.loads(PROFILE.with_name("reference-lock.json").read_text())["submission_sha256"]:
                raise RuntimeError("bundled Wren source differs from its single-host reference digest")
    except Exception as error:
        print(traceback.format_exc(), flush=True)
        reason = (getattr(error, "stderr", None) or b"").decode(errors="replace").strip().splitlines()[-1:]
        print("S20 cannot be graded on this host:", " ".join([str(error), *reason]).replace("\n", " "), flush=True)
        return HOST_UNFIT
    result = dict(profile, status="INCONCLUSIVE", complete=False, score_valid=False, success=None, performance_metrics={})
    result.pop("roles")
    result.pop("coverage", None)
    result.pop("verified_failure_roles", None)
    submission_run = args.submission is not None and not selection
    try:
        if args.submission:
            try:
                shutil.copytree(args.submission.resolve(), source, ignore=IGNORE)
            except OSError as error:
                problem = f"the submission tree cannot be copied: {error}"
                source.mkdir(exist_ok=True)
        request["submission_sha256"] = source_digest(source)
        (work / "request.json").write_text(json.dumps(request, indent=1) + "\n")
        # The evaluator also judges an incomplete capture, and the checks it finished keep their verdicts.
        with logged(work):
            collect(work, source, grading, dataset, runtime_lock, lock, attestation, groups, problem,
                    started + COLLECT_LIMIT_S)
        with logged(work):
            evaluator(work, grading, dataset, runtime_lock, "evaluate", selection, role="evaluator",
                      timeout=max(RESULT_RESERVE_S, started + RUN_LIMIT_S - RESULT_RESERVE_S - time.monotonic()),
                      submission=source, submission_run=submission_run)
        apply_evaluation(result, native_result(work, grading), selection=selection, submission_run=submission_run)
    except (Exception, KeyboardInterrupt):
        log_error(work)
    finally:
        for row in result["checks"]:
            row.setdefault("status", "INCONCLUSIVE")
            row.setdefault("detail", "native check did not reach a terminal result")
        paths = ("runtime-lock.json", "request.json", "topologies.jsonl", "capture/capture.json", "capture/build.log",
                 "native/result.json", "capture/case-observations.jsonl",
                 "evaluator-prepare.log", "evaluator-evaluate.log", "infra-error.log")
        result["evidence"] = ["execution/" + path for path in paths if (work / path).is_file()]
        if "verified_failure" in result:
            result["evidence"].extend(result["verified_failure"]["evidence"])
        for pattern in ("replay-*.json", "replay-*.log", "reference-*.json"):
            result["evidence"].extend(path.relative_to(out).as_posix()
                                      for path in sorted((work / "native").glob(pattern)) if path.is_file())
        result["elapsed_s"] = time.monotonic() - started
        if not result["evidence"]:
            (work / "terminal.log").write_text("The evaluator did not create an observation file.\n")
            result["evidence"].append("execution/terminal.log")
        (out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    return {"PASS": 0, "FAIL": 1}.get(result["status"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
