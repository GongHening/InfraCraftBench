"""Build the submission and observe it: its self-test, a probed deployment, loader probes and every planned job."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from queue import Empty, Queue
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import traceback

from .multinode_sandbox import APP_UID, UID_BASE, NODE_IDS, Network, Node, cpu_ids


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def case_cpu_pools():
    configured = os.environ.get("CB_F3_D3_CASE_CPUSETS", "")
    if not configured:
        return [os.environ.get("CB_F3_D3_CPUSET")]
    pools = configured.split(";")
    occupied = set()
    for pool in pools:
        cpus = cpu_ids(pool)
        if len(cpus) != 6:
            raise ValueError("parallel cases require six distinct physical CPU cores per case")
        groups = [cpu_ids((Path("/sys/devices/system/cpu") / f"cpu{cpu}" / "topology/thread_siblings_list")
                          .read_text().strip()) for cpu in cpus]
        combined = set().union(*groups)
        if any(len(group & cpus) != 1 for group in groups) or occupied & combined:
            raise ValueError("case CPU pools overlap physical cores or their siblings")
        occupied.update(combined)
    if occupied & os.sched_getaffinity(0):
        raise ValueError("evaluator CPU affinity overlaps the parallel participant CPU pools")
    return pools


def observe_cases(args, request, cases, root, app, runtime):
    from .multinode_cases import collect_terminal_case
    from .multinode_probe import SubmissionFailure
    pending = Queue()
    for plan in cases:
        pending.put(plan)
    allocation = threading.Lock()

    def worker(cpus):
        replies = {}
        while True:
            try:
                plan = pending.get_nowait()
            except Empty:
                return replies
            identity = {"id": plan["id"], "config": plan["job"], "kind": plan["kind"], "job_id": ""}
            seen = {"case": {**identity, "outcome": "infra_error", "reason": "the case did not end"},
                    "ready": [], "rejected": []}
            case = seen["case"]
            try:
                with ExitStack() as stack:
                    with allocation:
                        network = stack.enter_context(Network())
                        for name in NODE_IDS:
                            network.add(name)
                    collect_terminal_case(args, request, plan, root / plan["id"], app, network, runtime, seen,
                                          cpus=cpus)
            except SubmissionFailure as error:
                case.update(outcome="agent_fail", reason=str(error))
            except Exception as error:
                message = f"{type(error).__name__}: {error}"
                if case["outcome"] == "infra_error":
                    case["reason"] = f"case observer failed: {message}"
                else:
                    # Only the clean-up failed. What the case showed is already complete.
                    case["cleanup_error"] = message
            try:
                json.dumps(case, allow_nan=False)
            except ValueError as error:
                seen["case"] = case = {**identity, "outcome": "infra_error",
                                       "reason": f"case evidence cannot be stored: {error}"}
            replies[plan["id"]] = seen
            print(json.dumps({"case": plan["id"], "outcome": case["outcome"], "reason": case.get("reason"),
                              "unobserved": case.get("unobserved")}), flush=True)

    pools = case_cpu_pools()
    with ThreadPoolExecutor(max_workers=len(pools)) as executor:
        results = {key: value for group in executor.map(worker, pools) for key, value in group.items()}
    return [results[plan["id"]] for plan in cases]


def run_selftest(node, limit=300):
    """Run the submission's own tests on a controller node where nothing else is started."""
    try:
        return node.command("/opt/app/selftest.sh", timeout=limit)
    except subprocess.TimeoutExpired:
        return {"exit_code": 124, "stdout": "", "stderr": f"selftest.sh did not end within {limit} s"}


def publish_coverage(directory, cases):
    """Export observed terminal and authenticated process records for the common runner."""
    with (directory / "coverage.jsonl").open("x") as sink:
        for case in cases:
            if case["outcome"] != "collected":
                continue
            row = {"case": case["id"], "outcome": case["outcome"], "job_id": case["job_id"],
                   "status_trace": case["status_trace"], "terminal": case["status_history"][-1]}
            sink.write(json.dumps(row, allow_nan=False) + "\n")
            if "audit_path" not in case:
                continue
            with (directory / case["audit_path"]).open() as source:
                for line in source:
                    audit = json.loads(line)
                    if audit["record"]["event"] == "process_start" and "send_trace" in audit:
                        sink.write(line)


def capture_build(args):
    from .multinode_probe import SubmissionFailure, collect_probes, deploy
    from .multinode_loader import collect_loaders
    from .multinode_resources import aggregate_deployment

    request = json.loads(args.request.read_text())
    lock = json.loads(args.runtime_lock.read_text())
    runtime = Path(os.environ["CB_F3_RUNTIME"]).resolve(strict=True)
    selection = os.environ.get("CB_F3_D3_CASES")

    # The writable mount belongs to the build. Neither the submission directory
    # nor the evaluator's canonical training files are writable in the namespace.
    with tempfile.TemporaryDirectory(prefix="f3-d3-build-", dir=args.out) as path:
        root = Path(path)
        app = root / "app"
        shared = root / "shared"
        shutil.copytree(args.submission, app, symlinks=True,
                        ignore=shutil.ignore_patterns(".git", "__pycache__"))
        shared.mkdir()
        # The mapped build user must own the temporary sources to write to them.
        uid = UID_BASE + APP_UID
        for item in (app, *app.rglob("*"), shared):
            os.chown(item, uid, uid, follow_symlinks=False)
        with Network() as network:
            for name in NODE_IDS:
                network.add(name)

            def controller(directory, *, build=False):
                return Node(root / directory, "controller", network, app, args.canonical_workload, runtime,
                            args.runtime_lock, args.dataset, shared, build=build,
                            cpuset=os.environ.get("CB_F3_D3_CPUSET"))

            with controller("builder", build=True) as node:
                build = deploy(node, "build", 600)
                write_json(args.out / "build.json", build)
            capture = {
                "protocol": "f3-d3-evidence-v1", "nonce": request["nonce"],
                "submission_sha256": request["submission_sha256"],
                "environment": {"lock": lock, "installed_wheel_sha256": lock["wheel_sha256"],
                                "workload_readonly": None, "dataset_readonly": None,
                                "cgroup_isolated": None, "nodes": {}},
                "deployment": {"build_exit_code": build["exit_code"], "build_trace": "build.json"},
                "invalid_jobs": [], "protocol_probes": [], "http_mutation_probes": [], "http_error_probes": [],
                "probe_errors": [], "recovery_trials": {}, "tamper_events": [], "cases": [], "loader_probes": [],
            }
            if build["exit_code"] != 0:
                return capture

            def phase(name, observe):
                """An error costs the observations of this phase only."""
                try:
                    observe()
                except Exception as error:
                    capture["probe_errors"].append({"id": name, "error": f"{type(error).__name__}: {error}"})

            def selftest():
                with controller("selftest") as node:
                    capture["deployment"]["selftest"] = run_selftest(node)

            def probes():
                try:
                    collect_probes(args, request, capture, root / "probes", app, network, runtime)
                except SubmissionFailure as error:
                    capture["deployment"]["failure"] = str(error)

            if selection in (None, "none"):
                phase("selftest", selftest)
                phase("deployment", probes)
            if selection in (None, "loader"):
                phase("loader", lambda: collect_loaders(args, request, capture, root / "loader", app, network, runtime))
            if selection not in {"none", "loader"}:
                wanted = set(selection.split(",")) if selection else {row["id"] for row in request["cases"]}
                cases = [row for row in request["cases"] if row["id"] in wanted]
                if not cases or len(cases) != len(wanted):
                    raise RuntimeError("no recognized planned cases match this selection")
                for seen in observe_cases(args, request, cases, root, app, runtime):
                    observed_env = seen["case"].pop("environment_observation", None)
                    if observed_env:
                        capture["environment"] = observed_env
                    if seen["ready"]:
                        capture["deployment"].setdefault("readiness", seen["ready"])
                    capture["tamper_events"].extend(seen["rejected"])
                    capture["cases"].append(seen["case"])
            phase("resources", lambda: aggregate_deployment(args.out, capture["deployment"]))
            return capture


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("request", "submission", "out", "canonical-workload", "runtime-lock", "dataset"):
        parser.add_argument("--" + name, type=lambda s: Path(s).resolve(), required=True)
    args = parser.parse_args()
    try:
        if os.geteuid() != 0:
            raise RuntimeError("the node driver requires root for OCI and network namespaces")
        if not args.out.is_dir() or any(args.out.iterdir()):
            raise ValueError("capture must be an existing empty evaluator directory")
        capture = capture_build(args)
        write_json(args.out / "capture.json", capture)
        try:
            publish_coverage(args.out, capture["cases"])
        except Exception:
            traceback.print_exc()  # The records for the common runner decide no check.
        return 0
    except Exception:
        traceback.print_exc()
        return 2


if __name__ == "__main__":
    sys.exit(main())
