#!/usr/bin/env python3
"""X3 evaluator: python3 grader.py --submission DIR --out DIR [--driver EXE --runtime-lock FILE --dataset DIR] [--python EXE].

Never imports or executes submission code in this process. Submitted code runs only in
the external driver's sandbox (kind) and, for the SDK matrix, as subprocesses with a
scrubbed environment and timeouts. Missing facilities yield INCONCLUSIVE, never PASS.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(1, str(HERE.parent / "driver"))

from context import Context  # noqa: E402
from evidence import Evidence, sha_file, source_digest, validate_schema  # noqa: E402
from model import Blocked, Incomplete, InfraError, Stopped, Violation  # noqa: E402
import plan as plan_module  # noqa: E402
from sdk_matrix import SdkStage  # noqa: E402

SCHEMA = "infracraftbench-standalone-result-v1"
LOCAL_CHECKS = {"X3-SDK-001", "X3-SDK-002", "X3-DEL-001", "X3-IMM-001"}
SANDBOX_CHECKS = {"X3-SDK-001", "X3-SDK-002", "X3-DEL-001"}  # they run submitted programs, for minutes
CAPABILITIES = {"fresh-kind", "offline-build", "audit-peercred", "ostore-oplog", "ostore-content", "reward-ledger",
                "fault-control", "http-recorder", "cgroup-sampling", "process-trace", "file-access-trace", "otlp-capture",
                "metrics-scrape", "listener-probe", "sampler-baseline"}
DRIVER_TIMEOUT_S = 15 * 3600  # the rest of the run's limit is for the replays and the SDK stage
FINISH_S = 60  # of the 120 s that the supervisor allows after SIGTERM


def verdict(states):
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def status_of(error):
    if isinstance(error, Violation):
        return "FAIL"
    if isinstance(error, Blocked):
        return "BLOCKED"
    if isinstance(error, InfraError):
        return "ERROR_INFRA"
    if isinstance(error, Incomplete):
        return "INCONCLUSIVE"
    return "VERIFIER_BUG"


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--driver", type=Path, help="evaluator x3-driver-v1 executable")
    parser.add_argument("--runtime-lock", type=Path, help="evaluator x3-runtime-v1 lock file")
    parser.add_argument("--dataset", type=Path, help="evaluator rlprompts-v1 directory")
    parser.add_argument("--python", type=Path, help="frozen interpreter for the replay (default: this interpreter)")
    args = parser.parse_args()
    args.submission = args.submission.resolve()
    args.out = Path(os.path.abspath(args.out))
    if not args.submission.is_dir():
        parser.error("--submission must be a directory")
    if args.out == args.submission or args.out.is_relative_to(args.submission) or args.submission.is_relative_to(args.out):
        parser.error("--out must be outside and disjoint from the submission")
    if args.out.is_relative_to(HERE):
        parser.error("--out must be outside the evaluator materials")
    if args.out.exists() and any(args.out.iterdir()):
        parser.error("--out must be absent or empty")
    args.python = Path(os.path.abspath(args.python)) if args.python else Path(sys.executable)
    for name in ("driver", "runtime_lock", "dataset"):
        value = getattr(args, name)
        if value is not None:
            value = value.resolve()
            if value.is_relative_to(args.submission) or args.submission.is_relative_to(value) or value.is_relative_to(args.out):
                parser.error("--%s must be evaluator-owned, outside the submission and the output" % name.replace("_", "-"))
            setattr(args, name, value)
    if args.python.resolve().is_relative_to(args.submission):
        parser.error("--python must not come from the submission")
    return args


def write_json(path: Path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)


def run_driver(args, context, digest, stage, infrastructure, *, scaling_workers=None):
    """Collect evidence through the trusted driver; sets context.evidence or context.evidence_error."""
    missing = [name for name in ("driver", "runtime_lock", "dataset") if getattr(args, name) is None]
    if missing:
        stage["driver"] = "not_configured"
        context.evidence_error = Incomplete("evaluator facilities not provided: " + ", ".join(missing))
        return
    for name, kind in (("driver", "file"), ("runtime_lock", "file"), ("dataset", "dir")):
        path = getattr(args, name)
        if not (path.is_dir() if kind == "dir" else path.is_file()):
            stage["driver"] = "facility_missing"
            context.evidence_error = Incomplete("facility path missing: " + name)
            return
    if not os.access(args.driver, os.X_OK):
        stage["driver"] = "facility_missing"
        context.evidence_error = Incomplete("driver is not executable")
        return
    try:
        lock = json.loads(args.runtime_lock.read_text())
        if lock.get("format") != "x3-runtime-v1" or sha_file(args.dataset / "manifest.json") != lock.get("dataset_manifest_sha256"):
            raise Incomplete("runtime lock and dataset do not match (format or dataset manifest digest)")
        probe = subprocess.run([str(args.driver), "--capabilities"], capture_output=True, timeout=120, start_new_session=True)
        if probe.returncode != 0:
            raise InfraError("driver --capabilities exited %d" % probe.returncode)
        offered = json.loads(probe.stdout)
        capabilities = set(offered.get("capabilities", []))
        if offered.get("protocol") != "x3-driver-v1" or "offline-build" not in capabilities:
            raise Incomplete("driver does not offer a compatible offline build")
        missing_capabilities = CAPABILITIES - capabilities
        plan_bytes = plan_module.plan_bytes(scaling_workers=scaling_workers)
        (args.out / "plan.json").write_bytes(plan_bytes)
        binding = {"nonce": secrets.token_hex(32), "submission_sha256": digest,
                   "plan_sha256": hashlib.sha256(plan_bytes).hexdigest(),
                   "evaluator_materials_sha256": source_digest(HERE)}
        evidence_dir = args.out / "evidence"
        request = {"protocol": "x3-driver-v1", **binding, "submission": str(args.submission), "plan": str(args.out / "plan.json"),
                   "evaluator_materials": str(HERE), "runtime_lock": str(args.runtime_lock), "dataset": str(args.dataset),
                   "evidence_out": str(evidence_dir)}
        if scaling_workers is not None:
            request["scaling_workers"] = scaling_workers
        write_json(args.out / "driver-request.json", request)
        stage["driver"] = "running"
        with (args.out / "driver.stdout").open("wb") as stdout, (args.out / "driver.stderr").open("wb") as stderr:
            process = subprocess.Popen([str(args.driver), "--collect", "--request", str(args.out / "driver-request.json")],
                                       stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL, start_new_session=True)
            code, problem = None, None
            try:
                with context.interruptible():
                    if not context.stopped:
                        code = process.wait(timeout=DRIVER_TIMEOUT_S)
            except (Stopped, subprocess.TimeoutExpired):
                pass
            if code is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
                problem = "the driver was stopped at the time limit"
            elif code not in (0, 1):
                problem = "driver exited %d (collection facility failure)" % code
        if problem:
            infrastructure.append(problem)
        if not (evidence_dir / "evidence.json").is_file():
            raise InfraError(problem or "driver left no evidence")
        # The driver saves the envelope after every case: what it collected before a problem still counts.
        envelope = json.loads((evidence_dir / "evidence.json").read_text())
        validate_schema(envelope)
        evidence = Evidence(evidence_dir, envelope, binding)
        environment = envelope["environment"]
        if environment["runtime_lock_sha256"] != sha_file(args.runtime_lock):
            raise InfraError("driver used a different runtime lock")
        if environment["dataset_manifest_sha256"] != lock["dataset_manifest_sha256"]:
            raise InfraError("driver used a different dataset")
        for name, expected in lock["wheel_sha256"].items():
            if environment["observed_wheel_sha256"].get(name) != expected:
                raise InfraError("observed wheel differs from the lock: " + name)
        context.evidence = evidence
        if envelope["build"]["exit_code"] != 0:
            stage["driver"] = "build_failed"
            context.evidence_error = Blocked("clean offline build failed on healthy infrastructure")
            context.build_failed = True
        elif missing_capabilities:
            stage["driver"] = "build_only"
            context.limited_driver = True
            context.evidence_error = Incomplete("driver lacks capabilities: %s" % sorted(missing_capabilities))
        else:
            stage["driver"] = "partial" if problem else "ok"
            return json.loads(plan_bytes)["cases"]
    except Incomplete as error:
        stage["driver"] = "unavailable"
        context.evidence, context.evidence_error = None, error
    except (InfraError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        stage["driver"] = "infra_error"
        context.evidence = None
        context.evidence_error = error if isinstance(error, InfraError) else InfraError("%s: %s" % (type(error).__name__, error))
        infrastructure.append(str(context.evidence_error))


class TimeLimit:
    """Finish with what is there on SIGTERM, which the supervisor sends at the end of the run's time limit.

    Checks on collected evidence go on for FINISH_S; the replay, the SDK stage and the driver do not.
    """

    def __init__(self, context):
        self.context = context
        signal.signal(signal.SIGTERM, self)
        signal.signal(signal.SIGALRM, self)

    def __call__(self, number, frame):
        context = self.context
        if number == signal.SIGALRM:
            context.expired = True
        elif context.stopped:
            return
        else:
            context.stopped = True
            signal.alarm(FINISH_S)
        if context.raising:
            context.raising = False
            raise Stopped


def observe(function, context, seed, sdk):
    """Run one check function; Stopped ends it only when the time is really up."""
    while True:
        if context.stopped and sdk:
            raise Incomplete("the time limit of the run expired")
        try:
            with context.interruptible():
                return function(context, seed)
        except Stopped:
            if context.expired:
                raise Incomplete("the time limit of the run expired") from None


def evaluate(check, context, invalid_submission):
    row = {"id": check["id"], "requirements": check["requirements"], "gate": check["gate"]}
    if invalid_submission is not None:
        row.update(status="FAIL" if check["id"] == "X3-BLD-001" else "BLOCKED", detail=invalid_submission)
        return row
    driver_based = check["id"] not in LOCAL_CHECKS
    if check["id"] == "X3-IMM-001" and context.build_failed:
        from static_checks import workload_unchanged
        try:
            workload_unchanged(context.submission)
        except Violation as error:
            row.update(status="FAIL", detail=str(error))
        else:
            row.update(status="BLOCKED", detail=str(context.evidence_error))
        return row
    if driver_based and check["id"] != "X3-BLD-001" and (
        context.evidence is None or context.build_failed or context.limited_driver
    ):
        error = context.evidence_error
        row.update(status=status_of(error), detail=str(error))
        return row
    if check["id"] == "X3-BLD-001" and context.evidence is None:
        row.update(status=status_of(context.evidence_error), detail=str(context.evidence_error))
        return row
    module_name, function_name = check["entrypoint"].split(":", 1)
    function = getattr(importlib.import_module(module_name), function_name)
    seeds = []
    for seed in check["seeds"]:
        started = time.monotonic()
        item = {"seed": seed}
        try:
            observation = observe(function, context, seed, check["id"] in SANDBOX_CHECKS)
            item.update(status="PASS", observation=observation)
        except (Violation, Incomplete, InfraError, Blocked) as error:
            item.update(status=status_of(error), detail=str(error)[:2000])
        except Exception as error:  # a checker defect must not crash the grader
            item.update(status="VERIFIER_BUG", detail="%s: %s | %s" % (type(error).__name__, error,
                                                                         traceback.format_exc(limit=3)[-1200:]))
        item["duration_s"] = round(time.monotonic() - started, 3)
        seeds.append(item)
    states = [s["status"] for s in seeds]
    blocked = "BLOCKED" in states and set(states) <= {"BLOCKED", "PASS"}
    row.update(status="BLOCKED" if blocked else verdict(states), seeds=seeds)
    failing = [s for s in seeds if s["status"] != "PASS"]
    row["detail"] = failing[0].get("detail", failing[0]["status"]) if failing else "all seeds passed"
    return row


def main():
    args = parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    args.out.chmod(0o700)
    started = time.monotonic()
    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "requirements.json").read_text())
    stage = {"source": "not_run", "driver": "not_run", "sdk": "lazy", "replay_python": str(args.python)}
    infrastructure, rows, digest, invalid = [], [], None, None
    try:
        digest = source_digest(args.submission)
        stage["source"] = "ok"
    except ValueError as error:
        invalid = "invalid submission tree: %s" % error
        stage["source"] = "invalid"
    except OSError as error:
        infrastructure.append("cannot read submission: %s" % error)
        stage["source"] = "unreadable"
    context = Context(args.submission, args.out, args, SdkStage(args.submission, args.out))
    TimeLimit(context)
    if digest is not None:
        planned = run_driver(args, context, digest, stage, infrastructure)
        if planned:
            # Only after all live timing measurements and the evidence binding checks.
            began = time.monotonic()
            stage["replay_prefetch"] = context.prefetch_replays(planned)
            stage["replay_prefetch"]["elapsed_s"] = round(time.monotonic() - began, 3)
    elif invalid is None:
        context.evidence_error = InfraError("submission unreadable")
    for check in checks:
        if digest is None and invalid is None:
            row = {"id": check["id"], "requirements": check["requirements"], "gate": check["gate"],
                   "status": "ERROR_INFRA", "detail": "submission unreadable"}
        else:
            row = evaluate(check, context, invalid)
        rows.append(row)
        write_json(args.out / "partial-results.json", rows)
    if context.sdk.languages is not None:
        stage["sdk"] = "built: " + ",".join(context.sdk.languages)
    elif context.sdk.build_error is not None:
        stage["sdk"] = "%s: %s" % (status_of(context.sdk.build_error), context.sdk.build_error)
    for row in rows:
        if row["status"] in ("ERROR_INFRA", "VERIFIER_BUG"):
            infrastructure.append("%s %s: %s" % (row["id"], row["status"], str(row.get("detail"))[:300]))
    gates = [row["status"] for row in rows if row["gate"]]
    status = verdict(gates)
    by_id = {row["id"]: row["status"] for row in rows}
    requirement_rows = [{"id": r["id"], "level": r["level"], "checks": r["checks"],
                         "status": verdict([by_id.get(c, "INCONCLUSIVE") for c in r["checks"]])} for r in requirements]
    result = {"schema": SCHEMA, "task": "X3", "version": "1.0.0-dev", "status": status, "success": status == "PASS",
              "release_eligible": False, "source_sha256": digest, "stage": stage,
              "elapsed_s": round(time.monotonic() - started, 3),
              "gate_counts": {s: gates.count(s) for s in ("PASS", "FAIL", "BLOCKED", "INCONCLUSIVE", "ERROR_INFRA", "VERIFIER_BUG")},
              "checks": rows, "requirements": requirement_rows, "infrastructure": infrastructure,
              "limitations": ["Native results cover correctness. The supervisor compares timings with the same-host reference.",
                              "The trusted kind driver, frozen runtime image, wheels and prompt set are external evaluator assets."]}
    write_json(args.out / "result.json", result)
    if (args.out / "sdk-work").exists():
        shutil.rmtree(args.out / "sdk-work", ignore_errors=True)
    print(json.dumps({"task": "X3", "status": status, "result": str(args.out / "result.json")}))
    return {"PASS": 0, "FAIL": 1}.get(status, 2)


if __name__ == "__main__":
    exit_code = main()
    sys.stdout.flush()
    os._exit(exit_code)  # an abandoned replay thread must not hold the process
