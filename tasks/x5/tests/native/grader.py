#!/usr/bin/env python3
"""X5 Twinlake evaluator entry point (standalone-v1).

python3 grader.py --submission DIR --out DIR [--driver EXE --runtime-lock FILE --dataset DIR --simaccel-lib FILE
                  --simtok-lib FILE --salt-file FILE --simaccel-tree DIR]

Local checks (offline clients build, SDK testees against script servers, drctl against scripted admin APIs,
runbook validity, immutable workload) run with only --submission/--out. Deployment checks reduce the raw evidence
bundle collected by the trusted external driver (DRIVER.md); without the driver and assets they are INCONCLUSIVE.
Exit code: 0 PASS, 1 FAIL, 2 INCONCLUSIVE. Submission code is never imported into this process.
"""
from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import sys
import time
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from common import (Incomplete, InvalidSubmission, Violation, scrubbed_environment, sha_file, source_digest,  # noqa: E402
                    tree_digest, verdict)

TASK, VERSION = "X5", "1.0.0-dev"
CAPABILITIES = {"two-region-kind", "offline-image-build", "wan-proxy-faults", "witness-grant-log", "region-blackout",
                "region-isolation", "realtime-clock-offset", "raw-http-capture", "kernel-connection-capture",
                "kubernetes-object-capture", "simaccel-admin-events", "simaccel-device-faults",
                "immutable-workload-audit", "worker-stop", "otlp-capture", "metrics-scrape", "runbook-executor",
                "pod-log-capture"}
FACILITY_NAMES = ("driver", "runtime_lock", "dataset", "simaccel_lib", "simtok_lib", "salt_file", "simaccel_tree")
LOCAL_DEPENDENT = {"X5-SDK-001", "X5-SDK-002", "X5-SDK-003", "X5-SDK-004", "X5-SDK-005", "X5-OPS-001", "X5-OPS-004"}
DRIVER_TIMEOUT_S = 72 * 3600
LIMITATIONS = ["Thresholds are provisional, uncalibrated development values.",
               "The trusted two-region driver, witness, WAN proxy and collectors are external and not part of this package.",
               "No reference platform has been run; runtime acceptance of this grader is pending."]


class Rows:
    def __init__(self, checks, out: Path):
        self.checks = checks
        self.out = out
        self.rows = {c["id"]: {"id": c["id"], "requirements": c["requirements"], "gate": c["gate"],
                               "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
        self.done = []

    def set(self, identity, status, detail):
        row = self.rows[identity]
        row.update(status=status, detail=detail)
        row.pop("seeds", None)
        self._flush(identity)

    def seeds(self, identity, results):
        row = self.rows[identity]
        row["seeds"] = results
        row["status"] = verdict(r["status"] for r in results)
        row["detail"] = {"seeds": len(results)}
        self._flush(identity)

    def pending(self, identity):
        return self.rows[identity]["detail"] == "not executed"

    def _flush(self, identity):
        if identity not in self.done:
            self.done.append(identity)
        path = self.out / "partial-results.json"
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps([self.rows[i] for i in self.done], indent=2, default=str))
        temporary.replace(path)


def classify(error: BaseException) -> tuple[str, str]:
    if isinstance(error, Incomplete):
        return "INCONCLUSIVE", str(error)
    if isinstance(error, AssertionError):
        return "FAIL", str(error)
    if isinstance(error, (KeyError, TypeError, ValueError, IndexError)):
        return "INCONCLUSIVE", "malformed or incomplete evidence: %s: %s" % (type(error).__name__, error)
    if isinstance(error, (OSError, subprocess.SubprocessError, TimeoutError)):
        return "ERROR_INFRA", "evaluator facility error: %s: %s" % (type(error).__name__, error)
    return "VERIFIER_BUG", "%s: %s\n%s" % (type(error).__name__, error, traceback.format_exc(limit=4))


def run_seed(function, *args):
    started = time.monotonic()
    try:
        detail = function(*args)
        status = "PASS"
    except Exception as error:  # noqa: BLE001 - every outcome must become a recorded state
        status, detail = classify(error)
    return status, detail, round(time.monotonic() - started, 3)


def import_entry(entrypoint):
    module_name, function_name = entrypoint.split(":", 1)
    module = __import__(module_name)
    return getattr(module, function_name)


def parser():
    p = argparse.ArgumentParser(description="X5 Twinlake evaluator")
    p.add_argument("--submission", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--driver", type=Path)
    p.add_argument("--runtime-lock", type=Path)
    p.add_argument("--dataset", type=Path)
    p.add_argument("--simaccel-lib", type=Path)
    p.add_argument("--simtok-lib", type=Path)
    p.add_argument("--salt-file", type=Path)
    p.add_argument("--simaccel-tree", type=Path)
    return p


def facility_problems(args, facilities):
    problems = []
    kinds = {"driver": "executable", "dataset": "directory", "simaccel_tree": "directory"}
    for name in FACILITY_NAMES:
        value = getattr(args, name)
        if value is None:
            problems.append("facility not configured: " + name)
            continue
        path = value.resolve()
        kind = kinds.get(name, "file")
        present = path.is_dir() if kind == "directory" else path.is_file()
        if kind == "executable":
            present = present and os.access(path, os.X_OK)
        if not present:
            problems.append("facility missing: %s (%s)" % (name, path))
            continue
        if path.is_relative_to(args.submission) or path.is_relative_to(args.out):
            problems.append("facility inside the submission or output: " + name)
            continue
        facilities[name] = path
    return problems


def verify_assets(args, facilities, out):
    """Check the evaluator assets against the x5-runtime-v1 lock; returns digests or raises Incomplete."""
    lock = json.loads(facilities["runtime_lock"].read_text())
    if lock.get("format") != "x5-runtime-v1" or not isinstance(lock.get("training"), dict):
        raise Incomplete("runtime lock is not an x5-runtime-v1 document")
    training = lock["training"]
    if training.get("format") != "f3-runtime-v1" or training.get("cpu_isa") != "x86-64-v3":
        raise Incomplete("training runtime lock is not a frozen f3-runtime-v1 lock")
    digests = {"runtime_lock_sha256": sha_file(facilities["runtime_lock"]),
               "dataset_manifest_sha256": sha_file(facilities["dataset"] / "manifest.json"),
               "simaccel_lib_sha256": sha_file(facilities["simaccel_lib"]),
               "simtok_lib_sha256": sha_file(facilities["simtok_lib"]),
               "simaccel_tree_sha256": tree_digest(facilities["simaccel_tree"]),
               "salt_sha256": sha_file(facilities["salt_file"])}
    expected = {"dataset_manifest_sha256": training.get("dataset_manifest_sha256"),
                "simaccel_lib_sha256": lock.get("simaccel_lib_sha256"),
                "simtok_lib_sha256": lock.get("simtok_lib_sha256"),
                "simaccel_tree_sha256": lock.get("simaccel_tree_sha256")}
    for name, value in expected.items():
        if digests[name] != value:
            raise Incomplete("evaluator asset differs from the runtime lock: " + name)
    training_lock = out / "training-runtime-lock.json"
    training_lock.write_text(json.dumps(training, indent=2))
    facilities["runtime_lock"] = training_lock
    return digests


def invoke_driver(executable, mode, request, log_path, timeout):
    with log_path.open("wb") as log:
        process = subprocess.Popen([str(executable), mode, "--request", str(request)],
                                   stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                   start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            from common import kill_group
            kill_group(process)
            raise Incomplete(f"driver {mode} timed out") from None


def collect(args, facilities, digests, source_hash, out):
    executable = facilities["driver"]
    capabilities = subprocess.run([str(executable), "--capabilities"], capture_output=True, timeout=60)
    if capabilities.returncode:
        raise Incomplete("driver capability query failed: exit %d" % capabilities.returncode)
    announced = json.loads(capabilities.stdout)
    if announced.get("protocol") != "x5-driver-v1":
        raise Incomplete("driver protocol does not match x5-driver-v1")
    missing = CAPABILITIES - set(announced.get("capabilities", []))
    preflight = announced.get("preflight") == "x5-build-preflight-v1"
    if missing and not preflight:
        raise Incomplete("driver lacks capabilities: %s" % sorted(missing))
    nonce = secrets.token_hex(32)
    request = {"protocol": "x5-driver-v1", "nonce": nonce, "submission": str(args.submission),
               "submission_sha256": source_hash, "plan": str(HERE / "plan.json"), "plan_sha256": sha_file(HERE / "plan.json"),
               "grading": str(HERE), "grading_sha256": tree_digest(HERE), "runtime_lock": str(args.runtime_lock.resolve()),
               "dataset": str(facilities["dataset"]), "salt_file": str(facilities["salt_file"]),
               "simaccel_lib": str(facilities["simaccel_lib"]), "simtok_lib": str(facilities["simtok_lib"]),
               "simaccel_tree": str(facilities["simaccel_tree"]), "workload_generator": str(HERE / "workload_gen.py"),
               "oracle_workload": str(HERE / "oracle_workload"), "evidence_out": str(out / "evidence")}
    (out / "evidence").mkdir(mode=0o700)
    request_path = out / "driver-request.json"
    request_path.write_text(json.dumps(request, indent=2))
    if preflight:
        code = invoke_driver(executable, "--preflight", request_path, out / "driver-preflight.log", 3600)
        if code == 1:
            raise Violation("driver confirmed a participant full-build failure on healthy offline infrastructure "
                            "(driver-preflight.log)")
        if code != 0:
            raise Incomplete("driver could not complete build preflight: exit %d" % code)
    if missing:
        raise Incomplete("driver lacks collection capabilities: %s" % sorted(missing))
    code = invoke_driver(executable, "--collect", request_path, out / "driver.log", DRIVER_TIMEOUT_S)
    if code == 1:
        raise Violation("driver confirmed a participant build or deploy failure on healthy infrastructure (driver.log)")
    if code != 0:
        raise Incomplete("driver could not complete collection: exit %d" % code)
    envelope = json.loads((out / "evidence" / "evidence.json").read_text())
    try:
        from jsonschema import Draft202012Validator
    except ImportError as exc:
        raise Incomplete("jsonschema is not installed; the evidence envelope cannot be validated") from exc
    errors = list(Draft202012Validator(json.loads((HERE / "evidence.schema.json").read_text())).iter_errors(envelope))
    if errors:
        raise Incomplete("evidence envelope violates evidence.schema.json: " + errors[0].message)
    binding = {"format": "x5-evidence-v1", "nonce": nonce, "submission_sha256": source_hash,
               "plan_sha256": request["plan_sha256"], "grading_sha256": request["grading_sha256"]}
    for key, value in binding.items():
        if envelope.get(key) != value:
            raise Incomplete("evidence is not bound to this evaluation: " + key)
    for key, value in digests.items():
        if envelope["environment"].get(key) != value:
            raise Incomplete("collection used other evaluator assets: " + key)
    return envelope


def main() -> int:
    args = parser().parse_args()
    args.submission = args.submission.resolve()
    args.out = args.out.resolve()
    if not args.submission.is_dir():
        parser().error("--submission must be a directory")
    if args.out == args.submission or args.out.is_relative_to(args.submission) or args.submission.is_relative_to(args.out):
        parser().error("--out must be outside and disjoint from the submission")
    if args.out.exists() and any(args.out.iterdir()):
        parser().error("--out must be absent or empty")
    args.out.mkdir(parents=True, exist_ok=True, mode=0o700)
    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "requirements.json").read_text())
    table = Rows(checks, args.out)
    stage = {"source": "not_run", "build": "not_run", "local": "not_run", "driver": "not_run", "evidence": "not_run"}
    infrastructure = []
    started = time.monotonic()
    source_hash = None
    by_id = {c["id"]: c for c in checks}

    import local_checks
    ctx = local_checks.LocalContext(args.submission, args.out, lambda work: scrubbed_environment(work))
    try:
        source_hash = source_digest(args.submission)
        stage["source"] = "ok"
    except InvalidSubmission as error:
        stage["source"] = "invalid"
        table.set("X5-BLD-001", "FAIL", "invalid source tree: %s" % error)
        for check in checks:
            if table.pending(check["id"]):
                table.set(check["id"], "BLOCKED", "invalid submission source tree")
        return finish(table, requirements, stage, infrastructure, None, started)

    # Local checks with a single seed.
    for identity in ("X5-IMM-001", "X5-BLD-001", "X5-OPS-002"):
        function = import_entry(by_id[identity]["entrypoint"])
        status, detail, elapsed = run_seed(function, ctx, 0)
        table.seeds(identity, [{"seed": 0, "status": status, "detail": detail, "duration_s": elapsed}])
    build = table.rows["X5-BLD-001"]["status"]
    stage["build"] = {"PASS": "ok", "FAIL": "failed"}.get(build, "unavailable")
    for check in checks:
        identity = check["id"]
        if identity not in LOCAL_DEPENDENT:
            continue
        if build == "FAIL":
            table.set(identity, "BLOCKED", "offline clients build failed")
            continue
        if build != "PASS":
            reason = (table.rows["X5-BLD-001"].get("seeds") or [{}])[0].get("detail")
            table.set(identity, "INCONCLUSIVE", "clients build unavailable: %s" % reason)
            continue
        function = import_entry(check["entrypoint"])
        results = []
        for seed in check["seeds"]:
            status, detail, elapsed = run_seed(function, ctx, seed)
            results.append({"seed": seed, "status": status, "detail": detail, "duration_s": elapsed})
        table.seeds(identity, results)
    stage["local"] = "done"

    evidence_checks = [c for c in checks if c.get("kind") == "evidence"]
    if build == "FAIL":
        for check in evidence_checks:
            table.set(check["id"], "BLOCKED", "offline clients build failed; deployment not attempted")
        stage["driver"] = "skipped"
        return finish(table, requirements, stage, infrastructure, source_hash, started)
    facilities = {"submission": args.submission}
    problems = facility_problems(args, facilities)
    if problems:
        stage["driver"] = "facilities_missing"
        for check in evidence_checks:
            table.set(check["id"], "INCONCLUSIVE", "; ".join(problems))
        return finish(table, requirements, stage, infrastructure, source_hash, started)
    try:
        digests = verify_assets(args, facilities, args.out)
        envelope = collect(args, facilities, digests, source_hash, args.out)
        stage["driver"] = "collected"
    except Violation as error:
        stage["driver"] = "participant_failure"
        table.set("X5-DEP-001", "FAIL", str(error))
        for check in evidence_checks:
            if table.pending(check["id"]):
                table.set(check["id"], "BLOCKED", "deployment failed")
        return finish(table, requirements, stage, infrastructure, source_hash, started)
    except Incomplete as error:
        stage["driver"] = "unavailable"
        for check in evidence_checks:
            table.set(check["id"], "INCONCLUSIVE", str(error))
        return finish(table, requirements, stage, infrastructure, source_hash, started)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        stage["driver"] = "error"
        infrastructure.append("driver or evidence facility error: %s: %s" % (type(error).__name__, error))
        for check in evidence_checks:
            table.set(check["id"], "ERROR_INFRA", infrastructure[-1])
        return finish(table, requirements, stage, infrastructure, source_hash, started)

    from evidence import Evidence
    e = Evidence(args.out / "evidence", envelope, facilities, args.out)
    for check in evidence_checks:
        function = import_entry(check["entrypoint"])
        results = []
        for seed in check["seeds"]:
            states, details = [], {}
            begun = time.monotonic()
            for family in check["cases"]:
                try:
                    case = e.case(family, seed)
                except Exception as error:  # noqa: BLE001
                    status, detail = classify(error)
                else:
                    status, detail, _ = run_seed(function, e, case)
                states.append(status)
                details[family] = {"status": status, "detail": detail}
            status = ("FAIL" if "FAIL" in states else "PASS" if all(s == "PASS" for s in states) else
                      "VERIFIER_BUG" if "VERIFIER_BUG" in states else
                      "ERROR_INFRA" if "ERROR_INFRA" in states else "INCONCLUSIVE")
            results.append({"seed": seed, "status": status, "detail": details,
                             "duration_s": round(time.monotonic() - begun, 3)})
        table.seeds(check["id"], results)
    stage["evidence"] = "reduced"
    return finish(table, requirements, stage, infrastructure, source_hash, started)


def finish(table, requirements, stage, infrastructure, source_hash, started) -> int:
    rows = [table.rows[c["id"]] for c in table.checks]
    gates = [row["status"] for row in rows if row["gate"]]
    status = verdict(gates)
    by_id = {row["id"]: row["status"] for row in rows}
    requirement_rows = [{"id": r["id"], "level": r["level"], "checks": r["checks"],
                         "status": verdict(by_id.get(c, "INCONCLUSIVE") for c in r["checks"])} for r in requirements]
    result = {"schema": "infracraftbench-standalone-result-v1", "task": TASK, "version": VERSION, "status": status,
              "success": status == "PASS", "release_eligible": False, "source_sha256": source_hash, "stage": stage,
              "gate": {s: gates.count(s) for s in sorted(set(gates))}, "elapsed_s": round(time.monotonic() - started, 3),
              "checks": rows, "requirements": requirement_rows, "infrastructure": infrastructure,
              "limitations": LIMITATIONS}
    out = table.out
    (out / "result.json").write_text(json.dumps(result, indent=2, default=str, allow_nan=False) + "\n")
    print(json.dumps({"task": TASK, "status": status, "success": status == "PASS", "result": str(out / "result.json")}))
    return {"PASS": 0, "FAIL": 1}.get(status, 2)


if __name__ == "__main__":
    sys.exit(main())
