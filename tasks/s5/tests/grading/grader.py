#!/usr/bin/env python3
"""S5 Tidewater evaluator. Run only inside the benchmark's disposable evaluator sandbox.

Submitted code runs exclusively as subprocesses (build.sh, deploy.sh, selftest.sh, tidectl,
sdk-testee) with a scrubbed environment, timeouts and process-group kill. Nothing from the
submission is imported, and no submitted status, metric or log is accepted as evidence.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from common import (InfraError, Missing, PLANS, SEEDS, Violation, classify, reduce_states)  # noqa: E402

TOP_LEVEL_PRODUCTS = {".git", "bin", "build", "node_modules", "target"}  # build products, top level only
ANYWHERE = {"__pycache__", ".pytest_cache"}
TOOLS = ("bash", "go", "make", "c++", "javac", "java", "python3")
SDK_CHECKS = ("S5-SDK-001", "S5-SDK-002", "S5-SDK-003")
LOCAL_ORDER = ("S5-REG-001", "S5-COD-001", "S5-PLC-001", "S5-RD-001", "S5-RD-002", "S5-SCR-001", "S5-RBK-001",
               "S5-SPC-001", "S5-MDS-001", "S5-MDS-002", "S5-CLI-001", "S5-OBS-001")


class InvalidSubmission(ValueError):
    """The submitted tree violates the trust boundary before anything runs."""


def excluded(relative):
    parts = relative.parts
    return bool(parts) and (parts[0] in TOP_LEVEL_PRODUCTS or any(part in ANYWHERE for part in parts))


def copy_ignore(root):
    def ignore(directory, names):
        relative = Path(directory).relative_to(root)
        return {name for name in names if excluded(relative / name)}
    return ignore


def clean_json(value):
    """Strict JSON for result files: non-finite numbers and unknown objects become strings."""
    if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
        return str(value)
    if isinstance(value, dict):
        return {str(k): clean_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [clean_json(v) for v in value]
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    return str(value)


def source_digest(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if excluded(relative):
            continue
        if path.is_symlink():
            target = Path(os.path.realpath(path))
            if not target.exists() or not target.is_relative_to(root):
                raise InvalidSubmission(f"submission contains a dangling or escaping symlink: {relative}")
            digest.update(relative.as_posix().encode() + b"\0link\0" + os.readlink(path).encode() + b"\n")
            continue
        if path.is_dir():
            continue
        if not path.is_file():
            raise InvalidSubmission(f"submission contains a special file: {relative}")
        digest.update(relative.as_posix().encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest() + b"\n")
    return digest.hexdigest()


def child_environment(work):
    keep = ("PATH", "LANG", "LC_ALL", "JAVA_HOME", "GOROOT")
    env = {k: os.environ[k] for k in keep if k in os.environ}
    for name in ("tmp", "home", "go-cache", "go-path"):
        (work / name).mkdir(parents=True, exist_ok=True)
    env.update(HOME=str(work / "home"), TMPDIR=str(work / "tmp"), GOCACHE=str(work / "go-cache"),
               GOPATH=str(work / "go-path"), GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local",
               GOFLAGS="-mod=readonly", PIP_NO_INDEX="1", PYTHONDONTWRITEBYTECODE="1")
    return env


def missing_claims(clean, requirements):
    """Requirement IDs without a claim in STATUS.yaml. The claims themselves are never judged."""
    try:
        text = (clean / "STATUS.yaml").read_text(errors="replace")
    except OSError:
        text = ""
    return [row["id"] for row in requirements if not re.search(re.escape(row["id"]) + r"(?![0-9A-Za-z-])", text)]


def run(argv, cwd, env, log, timeout):
    with open(log, "ab") as stream:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            return None


def build_stage(clean, env, out):
    """S5-BLD-001: offline build of the clean copy; returns (status, detail)."""
    rc = run(["bash", "build.sh"], clean, env, out / "build.log", 1800)
    if rc is None:
        return "FAIL", {"watchdog": "offline build", "log": "build.log"}
    if rc != 0:
        return "FAIL", {"exit_code": rc, "log": "build.log"}
    missing = [p for p in ("sdk/python/sdk-testee", "sdk/java/sdk-testee", "tidectl", "deploy.sh", "selftest.sh", "stop.sh")
               if not (clean / p).is_file() or not os.access(clean / p, os.X_OK)]
    if missing:
        return "FAIL", {"exit_code": rc, "missing_executables": missing}
    return "PASS", {"exit_code": rc, "log": "build.log"}


class Recorder:
    def __init__(self, out, checks):
        self.out = out
        self.order = [c["id"] for c in checks]
        self.defs = {c["id"]: c for c in checks}
        self.rows = {c["id"]: {"id": c["id"], "requirements": c["requirements"], "gate": c["gate"],
                               "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
        self.done = []

    def set(self, check_id, status, detail, seeds=None):
        row = self.rows[check_id]
        row["detail"] = detail
        row.pop("seeds", None)
        if seeds is not None:
            row["seeds"] = [{"seed": seed, "status": st, "detail": d} for seed, (st, d) in sorted(seeds.items())]
            status = reduce_states(st for st, _ in seeds.values())
        row["status"] = status
        if check_id not in self.done:
            self.done.append(check_id)
        row["detail"] = clean_json(row["detail"])
        if "seeds" in row:
            row["seeds"] = clean_json(row["seeds"])
        partial = [self.rows[c] for c in self.order if c in self.done]
        temporary = self.out / "partial-results.json.tmp"
        temporary.write_text(json.dumps(partial, indent=2, allow_nan=False) + "\n")
        temporary.replace(self.out / "partial-results.json")

    def pending(self):
        return [c for c in self.order if c not in self.done]


def run_seeded(function, contexts):
    seeds = {}
    for seed, ctx in contexts:
        try:
            seeds[seed] = ("PASS", function(ctx))
        except BaseException as exc:  # noqa: BLE001 - every outcome is recorded, never raised
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            if isinstance(exc, TimeoutError):
                seeds[seed] = ("INCONCLUSIVE", f"observation timed out: {exc}")
            elif isinstance(exc, OSError) and not isinstance(exc, InfraError):
                seeds[seed] = ("FAIL", f"system under test unreachable or misbehaving: {exc}")
            else:
                state = classify(exc)
                text = f"{type(exc).__name__}: {exc}"
                if state == "VERIFIER_BUG":
                    text += " | " + traceback.format_exc(limit=3).replace("\n", " ")[-600:]
                seeds[seed] = (state, text)
    return seeds


def local_suite(recorder, clean, env, work, out):
    import local_checks
    for check_id in LOCAL_ORDER:
        sink = local_checks.AlertSink() if check_id == "S5-SCR-001" else None
        deployment = local_checks.Deployment(clean, work, env, check_id.lower(), local_checks.overrides_for(
            check_id, sink.url if sink else ""))
        try:
            try:
                deployment.start()
            except (Missing, TimeoutError) as exc:
                recorder.set(check_id, "INCONCLUSIVE", f"deployment observation unavailable: {exc}")
                continue
            except (Violation, OSError, ValueError, KeyError) as exc:
                if check_id == "S5-REG-001":
                    recorder.set(check_id, "FAIL", None, {s: ("FAIL", f"local deployment failed: {exc}") for s in SEEDS})
                else:
                    recorder.set(check_id, "BLOCKED", f"local deployment failed to start: {exc}")
                continue
            function = local_checks.CHECKS[check_id]
            contexts = [(seed, local_checks.Context(deployment, seed, clean, env, work, check_id, SEEDS, sink)) for seed in SEEDS]
            seeds = run_seeded(function, contexts)
            recorder.set(check_id, None, {"deployment": deployment.name}, seeds)
        except Exception as exc:  # noqa: BLE001 - an evaluator defect must not lose other results
            if check_id in recorder.pending():
                recorder.set(check_id, "VERIFIER_BUG", f"{type(exc).__name__}: {exc}")
        finally:
            try:
                deployment.stop()
            except Exception:  # noqa: BLE001
                pass
            if sink:
                sink.close()


def sdk_suite(recorder, clean, env, work):
    import sdk_checks
    for check_id in SDK_CHECKS:
        contexts = [(seed, sdk_checks.SdkContext(clean, env, work, seed)) for seed in SEEDS]
        recorder.set(check_id, None, {"languages": ["python", "java"]}, run_seeded(sdk_checks.CHECKS[check_id], contexts))


def resolve(entrypoint):
    module, function = entrypoint.split(":", 1)
    return getattr(importlib.import_module(module), function)


def evidence_suite(recorder, checks, topology, key_file, source_hash):
    import evidence
    evidence_checks = [c for c in checks if c["id"] in recorder.pending() and c["entrypoint"].split(":")[0] in ("durability", "predicates")]
    try:
        trials = evidence.load_bundle(topology, key_file, source_hash)
    except Missing as exc:
        for check in evidence_checks:
            recorder.set(check["id"], "INCONCLUSIVE", f"topology evidence unavailable: {exc}")
        return [f"topology evidence: {exc}"]
    results = {c["id"]: {} for c in evidence_checks}
    for (plan, seed), trial in sorted(trials.items()):
        try:
            evidence.validate_infrastructure(trial)
            invalid = None
        except Missing as exc:
            invalid = f"trial {plan}/{seed} invalid: {exc}"
        except Exception as exc:  # noqa: BLE001
            invalid = f"trial {plan}/{seed} validation error: {type(exc).__name__}: {exc}"
        for check in evidence_checks:
            if plan not in check["plans"]:
                continue
            if invalid:
                results[check["id"]][(plan, seed)] = ("INCONCLUSIVE", invalid)
                continue
            try:
                results[check["id"]][(plan, seed)] = ("PASS", resolve(check["entrypoint"])(trial))
            except BaseException as exc:  # noqa: BLE001
                if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                    raise
                state = classify(exc)
                text = f"{type(exc).__name__}: {exc}"
                if state == "VERIFIER_BUG":
                    text += " | " + traceback.format_exc(limit=3).replace("\n", " ")[-600:]
                results[check["id"]][(plan, seed)] = (state, text)
        trial.cache.clear()
        trial._ops = trial._listings = trial._cluster = trial._wire = None
    for check in evidence_checks:
        rows = results[check["id"]]
        seeds = {seed: (reduce_states(rows.get((plan, seed), ("INCONCLUSIVE", ""))[0] for plan in check["plans"]),
                        {plan: rows.get((plan, seed), ("INCONCLUSIVE", "missing"))[1] for plan in check["plans"]})
                 for seed in SEEDS}
        recorder.set(check["id"], None, {"plans": check["plans"]}, seeds)
    return []


def main():
    if not __debug__:
        raise SystemExit("python -O is unsupported")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submission", type=Path, required=True, help="participant repository (read-only input)")
    parser.add_argument("--out", type=Path, required=True, help="empty output directory outside the submission")
    parser.add_argument("--topology-evidence", type=Path, help="signed s5-evidence-v1 bundle from the external driver")
    parser.add_argument("--evidence-key-file", type=Path, help="HMAC key that verifies the evidence bundle")
    args = parser.parse_args()
    source = args.submission.resolve(strict=True)
    out = args.out.resolve()
    if not source.is_dir():
        parser.error("--submission must be a directory")
    if out == source or out.is_relative_to(source) or source.is_relative_to(out):
        parser.error("--out must be outside the submission and must not contain it")
    for external in (args.topology_evidence, args.evidence_key_file):
        if external is not None:
            resolved = external.resolve()
            if resolved.is_relative_to(source) or resolved.is_relative_to(out):
                parser.error("evaluator evidence and keys must live outside the submission and output")
    if out.exists() and any(out.iterdir()):
        parser.error("--out must be absent or empty")
    out.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "requirements.json").read_text())
    recorder = Recorder(out, checks)
    stage = {"build": "not_run", "sdk": "not_run", "local": "not_run", "evidence": "not_run"}
    infrastructure = []
    source_hash = None
    try:
        source_hash = source_digest(source)
    except InvalidSubmission as exc:
        recorder.set("S5-BLD-001", None, None, {SEEDS[0]: ("FAIL", str(exc))})
        for check_id in recorder.pending():
            recorder.set(check_id, "BLOCKED", "invalid submission tree")
        stage["build"] = "failed"
    if source_hash is not None:
        work = Path("/candidate/work")
        clean = work / "submission"
        try:
            work.mkdir()
            env = child_environment(work)
            missing = [tool for tool in TOOLS if shutil.which(tool, path=env.get("PATH")) is None]
            if missing:
                stage["build"] = "infrastructure_unavailable"
                infrastructure.append("unprovisioned toolchains: " + ", ".join(missing))
                recorder.set("S5-BLD-001", None, None, {SEEDS[0]: ("INCONCLUSIVE", "missing toolchains: " + ", ".join(missing))})
                for check_id in SDK_CHECKS + LOCAL_ORDER:
                    recorder.set(check_id, "INCONCLUSIVE", "build prerequisites unavailable")
            else:
                shutil.copytree(source, clean, ignore=copy_ignore(source), symlinks=True)
                status, detail = build_stage(clean, env, out)
                # The rest of the suite runs whatever a successful build.sh has produced.
                stage["build"] = "ok" if detail.get("exit_code") == 0 else "failed"
                claims = missing_claims(clean, requirements)
                if status == "PASS" and claims:
                    status, detail = "FAIL", {**detail, "missing_claims": claims}
                recorder.set("S5-BLD-001", None, detail, {SEEDS[0]: (status, detail)})
                if stage["build"] != "ok":
                    for check_id in recorder.pending():
                        recorder.set(check_id, "BLOCKED", "clean offline build failed")
                else:
                    for name, suite in (("sdk", lambda: sdk_suite(recorder, clean, env, work)),
                                        ("local", lambda: local_suite(recorder, clean, env, work, out))):
                        try:
                            suite()
                            stage[name] = "done"
                        except Exception as exc:  # noqa: BLE001
                            stage[name] = "verifier_error"
                            infrastructure.append(f"{name} suite: {type(exc).__name__}: {exc}")
                            for check_id in (SDK_CHECKS if name == "sdk" else LOCAL_ORDER):
                                if check_id in recorder.pending():
                                    recorder.set(check_id, "VERIFIER_BUG", f"{type(exc).__name__}: {exc}")
        except OSError as exc:
            infrastructure.append(f"evaluator work area: {exc}")
            for check_id in recorder.pending():
                if recorder.defs[check_id]["entrypoint"].split(":")[0] not in ("durability", "predicates"):
                    recorder.set(check_id, "ERROR_INFRA", f"evaluator facility error: {exc}")
        if stage["build"] != "failed":
            try:
                infrastructure += evidence_suite(recorder, checks, args.topology_evidence, args.evidence_key_file, source_hash)
                stage["evidence"] = "done"
            except Exception as exc:  # noqa: BLE001
                stage["evidence"] = "verifier_error"
                infrastructure.append(f"evidence suite: {type(exc).__name__}: {exc}")
                for check_id in recorder.pending():
                    recorder.set(check_id, "VERIFIER_BUG", f"{type(exc).__name__}: {exc}")
    for check_id in recorder.pending():
        recorder.set(check_id, "INCONCLUSIVE", "not executed")
    rows = [recorder.rows[c] for c in recorder.order]
    overall = reduce_states(row["status"] for row in rows if row["gate"])
    by_id = {row["id"]: row["status"] for row in rows}
    req_rows = [{"id": r["id"], "level": r["level"], "checks": r["checks"],
                 "status": reduce_states(by_id.get(c, "INCONCLUSIVE") for c in r["checks"])} for r in requirements]
    result = {"schema": "infracraftbench-standalone-result-v1", "task": "S5", "version": "1.0.0-dev",
              "status": overall, "success": overall == "PASS", "release_eligible": False,
              "source_sha256": source_hash, "stage": stage, "elapsed_s": round(time.monotonic() - started, 1),
              "plans": list(PLANS), "seeds": list(SEEDS), "checks": rows, "requirements": req_rows,
              "infrastructure": infrastructure,
              "limitations": ["Relative performance is evaluated separately from the functional checks.",
                              "Topology checks depend on the external driver that collects the raw evidence.",
                              "The standalone report does not certify the runtime environment."]}
    (out / "result.json").write_text(json.dumps(clean_json(result), indent=2, allow_nan=False) + "\n")
    print(json.dumps({"task": "S5", "status": overall, "result": str(out / "result.json")}))
    return 0 if overall == "PASS" else 1 if overall == "FAIL" else 2


if __name__ == "__main__":
    sys.exit(main())
