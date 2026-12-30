#!/usr/bin/env python3
"""S12 standalone evaluator (Juniper adapter hot-loading).

    python3 grader.py --submission DIR --out DIR [--topology-evidence FILE --evidence-key-file FILE]

Stages: source digest, offline build in a scrubbed copy, the SDK matrix against scripted HTTP, and
the reduction of signed topology evidence collected by the external driver. Missing
facilities make the dependent checks INCONCLUSIVE; nothing is ever inferred as PASS.
Run only inside the evaluator sandbox: this process builds and executes submitted code.
"""
import argparse
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import evidence  # noqa: E402
import predicates  # noqa: E402
from performance import measurements  # noqa: E402
import sdk_checks  # noqa: E402

TASK = "S12"
VERSION = "1.0.0-dev"
IGNORED = {".git", ".idd-build", "target", "__pycache__", ".pytest_cache", "node_modules"}
BUILD_TOOLS = ("bash", "cargo", "rustc", "cc", "ar", "go", "javac", "jar", "java", "python3")
SHARED_FILES = ("/opt/infracraftbench/lib/libsimaccel.so", "/opt/infracraftbench/lib/libsimtok.so",
                "/opt/infracraftbench/share/simtok-v0.merges")
ARTIFACTS = ("sdk/python/sdk-testee", "sdk/python/sdk-load", "sdk/java/sdk-testee", "sdk/java/sdk-load")
BUILD_TIMEOUT_S = 1800
ENV_KEEP = ("PATH", "HOME", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "JAVA_HOME", "LD_LIBRARY_PATH")


class InvalidSubmission(ValueError):
    """A source-tree violation found before any participant code runs."""


def source_digest(root):
    """SHA-256 over (relative path, file digest) of the clean source tree; rejects links and specials."""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if path.is_symlink():
            raise InvalidSubmission("symbolic link in the submission: " + str(relative))
        if path.is_dir():
            continue
        if not path.is_file():
            raise InvalidSubmission("special file in the submission: " + str(relative))
        digest.update(relative.as_posix().encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest() + b"\n")
    return digest.hexdigest()


def scrubbed_environment(work):
    env = {key: os.environ[key] for key in ENV_KEEP if key in os.environ}
    for name in ("tmp", "go-cache", "home"):
        (work / name).mkdir(exist_ok=True)
    env.update(TMPDIR=str(work / "tmp"), GOCACHE=str(work / "go-cache"), GOPROXY="off", GOSUMDB="off",
               GOTOOLCHAIN="local", CARGO_NET_OFFLINE="true", PYTHONDONTWRITEBYTECODE="1")
    env.setdefault("HOME", str(work / "home"))
    return env


def run_command(argv, cwd, env, log_path, timeout):
    with open(log_path, "wb") as log:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=log,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            return None  # Watchdog expiry is not an observed build exit.


def verdict(states):
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(state == "PASS" for state in states) else "INCONCLUSIVE"


class Results:
    def __init__(self, checks, out):
        self.definitions = {c["id"]: c for c in checks}
        self.out = out
        self.rows = {c["id"]: {"id": c["id"], "requirements": list(c["requirements"]), "gate": c["gate"],
                               "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
        self.decided = []
        self.by_check = {}

    def record(self, identifier, status, detail, seeds=None):
        row = self.rows[identifier]
        row["status"] = status
        row["detail"] = detail
        if seeds is not None:
            row["seeds"] = seeds
        elif "seeds" in row:
            del row["seeds"]
        if identifier not in self.decided:
            self.decided.append(identifier)
        self.flush()

    def record_seeds(self, identifier, per_seed):
        """per_seed: {seed: (status, detail)} covering every seed of the definition."""
        self.by_check[identifier] = per_seed
        seeds = self.definitions[identifier]["seeds"]
        entries = [{"seed": seed, "status": per_seed[seed][0]} for seed in seeds]
        details = {str(seed): per_seed[seed][1] for seed in seeds}
        self.record(identifier, verdict([e["status"] for e in entries]), details, entries)

    def pending(self, identifier):
        return identifier not in self.decided

    def flush(self):
        rows = [self.rows[i] for i in self.decided]
        temporary = self.out / "partial-results.json.tmp"
        temporary.write_text(json.dumps(rows, indent=1, allow_nan=False, default=str) + "\n")
        temporary.replace(self.out / "partial-results.json")


def judge(function, argument):
    """(status, detail) of one predicate application."""
    try:
        return "PASS", function(argument)
    except evidence.Violation as error:
        return "FAIL", str(error)
    except evidence.Missing as error:
        return "INCONCLUSIVE", str(error)
    except Exception as error:  # noqa: BLE001 - an evaluator defect must not crash the run
        return "VERIFIER_BUG", "%s: %s | %s" % (type(error).__name__, error, traceback.format_exc(limit=3))


def judge_check(identifier, view):
    """A predicate passes only if every channel that it needs was collected."""
    status, detail = judge(predicates.PREDICATES[identifier], view)
    broken = view.broken(predicates.NEEDS[identifier])
    if broken and status != "FAIL":
        return "INCONCLUSIVE", "not observed: " + "; ".join(broken[:5])
    return status, detail


def build_stage(results, source, work, out, env, stage):
    """Offline build of a clean copy; returns the built tree or None."""
    missing = [tool for tool in BUILD_TOOLS if shutil.which(tool, path=env.get("PATH")) is None]
    missing += [path for path in SHARED_FILES if not Path(path).is_file()]
    seed = results.definitions["S12-BLD-001"]["seeds"][0]
    if missing:
        stage["build"] = "toolchain-missing"
        results.record("S12-BLD-001", "INCONCLUSIVE", {"missing_prerequisites": missing},
                       [{"seed": seed, "status": "INCONCLUSIVE"}])
        return None
    clean = work / "submission"
    shutil.copytree(source, clean, ignore=shutil.ignore_patterns(*IGNORED), symlinks=True)
    started = time.monotonic()
    code = run_command(["bash", "build.sh"], clean, env, out / "build.log", BUILD_TIMEOUT_S)
    if code is None:
        stage["build"] = "timeout"
        results.record("S12-BLD-001", "INCONCLUSIVE", "build watchdog expired",
                       [{"seed": seed, "status": "INCONCLUSIVE"}])
        return None
    absent = [name for name in ARTIFACTS
              if not (clean / ".idd-build" / name).is_file() or not os.access(clean / ".idd-build" / name, os.X_OK)]
    passed = code == 0 and not absent
    stage["build"] = "ok" if passed else "failed"
    detail = {"exit_code": code, "missing_artifacts": absent, "seconds": round(time.monotonic() - started, 1),
              "log": "build.log"}
    results.record("S12-BLD-001", "PASS" if passed else "FAIL", detail, [{"seed": seed, "status": "PASS" if passed else "FAIL"}])
    return clean if passed else None


def sdk_stage(results, clean, out, env, stage):
    seeds = results.definitions["S12-SDK-001"]["seeds"]
    runtime_missing = [tool for tool in ("python3", "java") if shutil.which(tool, path=env.get("PATH")) is None]
    per_check = {identifier: {} for identifier in sdk_checks.CHECKS}
    for seed in seeds:
        if runtime_missing:
            for identifier in per_check:
                per_check[identifier][seed] = ("INCONCLUSIVE", "SDK runtimes missing: %s" % runtime_missing)
            continue
        directory = out / "sdk" / str(seed)
        directory.mkdir(parents=True, exist_ok=True)
        try:
            observations = sdk_checks.run(clean, directory, env, seed)
        except Exception as error:  # noqa: BLE001 - a broken local facility is not a participant failure
            for identifier in per_check:
                per_check[identifier][seed] = ("INCONCLUSIVE", "SDK matrix facility error: %s: %s" % (type(error).__name__, error))
            stage.setdefault("infrastructure_notes", []).append("sdk matrix seed %d: %s" % (seed, error))
            continue
        for identifier, function in sdk_checks.CHECKS.items():
            per_check[identifier][seed] = judge(function, observations)
    for identifier, per_seed in per_check.items():
        results.record_seeds(identifier, per_seed)
    stage["sdk"] = "runtime-missing" if runtime_missing else "executed"


def evidence_stage(results, args, source_hash, stage):
    identifiers = list(predicates.PREDICATES)
    seeds = results.definitions[identifiers[0]]["seeds"]
    try:
        runs = evidence.load(args.topology_evidence, args.evidence_key_file, source_hash)
    except (evidence.Missing, OSError, ValueError, KeyError, TypeError) as error:
        stage["evidence"] = "unavailable: %s" % error
        for identifier in identifiers:
            results.record_seeds(identifier, {seed: ("INCONCLUSIVE", str(error)) for seed in seeds})
        return
    stage["evidence"] = "loaded"
    per_check = {identifier: {} for identifier in identifiers}
    for seed in seeds:
        run = runs.get((evidence.PLAN, seed))
        view = None
        problem = None
        if run is None:
            problem = "no evidence for plan %s seed %d" % (evidence.PLAN, seed)
        else:
            try:
                view = evidence.View(run, *evidence.validate(run))
            except evidence.Missing as error:
                problem = "unusable evidence: %s" % error
            except (KeyError, TypeError, ValueError, IndexError) as error:
                problem = "malformed evidence: %s: %s" % (type(error).__name__, error)
        for identifier in identifiers:
            per_check[identifier][seed] = ("INCONCLUSIVE", problem) if view is None else judge_check(identifier, view)
    for identifier, per_seed in per_check.items():
        results.record_seeds(identifier, per_seed)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--submission", type=Path, required=True, help="participant repository (read-only input)")
    parser.add_argument("--out", type=Path, required=True, help="empty output directory outside the submission")
    parser.add_argument("--topology-evidence", type=Path, help="signed s12-raw-evidence-v2 bundle from the driver")
    parser.add_argument("--evidence-key-file", type=Path, help="evaluator HMAC key of the evidence bundle")
    args = parser.parse_args()
    source = args.submission.resolve(strict=True)
    out = args.out.resolve()
    if out == source or source in out.parents or out in source.parents:
        parser.error("--out must be outside the submission")
    for path in (args.topology_evidence, args.evidence_key_file):
        if path is not None:
            resolved = path.resolve()
            if resolved == source or source in resolved.parents:
                parser.error("evaluator evidence and keys must not come from the submission")
    if out.exists() and any(out.iterdir()):
        parser.error("--out must be absent or empty")
    out.mkdir(parents=True, exist_ok=True)
    checks = json.loads((ROOT / "checks.json").read_text())
    requirements = json.loads((ROOT / "requirements.json").read_text())
    results = Results(checks, out)
    results.flush()
    stage = {}
    infrastructure = []
    source_hash = None
    started = time.monotonic()
    try:
        source_hash = source_digest(source)
        stage["source"] = "hashed"
        work = out / "work"
        work.mkdir()
        env = scrubbed_environment(work)
        clean = build_stage(results, source, work, out, env, stage)
        if clean is None and stage.get("build") == "failed":
            for identifier in results.rows:
                if results.pending(identifier):
                    results.record(identifier, "BLOCKED", "offline build failed")
        else:
            if clean is not None:
                sdk_stage(results, clean, out, env, stage)
            else:
                for identifier in sdk_checks.CHECKS:
                    results.record_seeds(identifier, {seed: ("INCONCLUSIVE", "build prerequisites missing")
                                                      for seed in results.definitions[identifier]["seeds"]})
            evidence_stage(results, args, source_hash, stage)
    except InvalidSubmission as error:
        stage["source"] = "invalid"
        results.record("S12-BLD-001", "FAIL", str(error),
                       [{"seed": results.definitions["S12-BLD-001"]["seeds"][0], "status": "FAIL"}])
        for identifier in results.rows:
            if results.pending(identifier):
                results.record(identifier, "BLOCKED", "invalid submission source tree")
    except Exception as error:  # noqa: BLE001 - keep completed evidence, report the evaluator fault
        infrastructure.append("%s: %s" % (type(error).__name__, error))
        for identifier in results.rows:
            if results.pending(identifier):
                results.record(identifier, "ERROR_INFRA", "evaluator failure: %s" % error)
    gates = [row["status"] for row in results.rows.values() if row["gate"]]
    status = verdict(gates)
    requirement_rows = []
    for requirement in requirements:
        states = [results.rows[c]["status"] for c in requirement["checks"]]
        requirement_rows.append({"id": requirement["id"], "level": requirement["level"], "checks": requirement["checks"],
                                 "status": verdict(states)})
    result = {
        "schema": "infracraftbench-standalone-result-v1", "task": TASK, "version": VERSION, "status": status,
        "success": status == "PASS", "release_eligible": False, "source_sha256": source_hash,
        "oracle_sha256": evidence.oracle_digest(), "stage": stage,
        "gate_counts": {s: gates.count(s) for s in ("PASS", "FAIL", "BLOCKED", "INCONCLUSIVE", "ERROR_INFRA", "VERIFIER_BUG")},
        "elapsed_s": round(time.monotonic() - started, 1),
        "checks": [results.rows[c["id"]] for c in checks], "requirements": requirement_rows,
        "performance_metrics": measurements(results.by_check, results.definitions["S12-REG-001"]["seeds"]),
        "infrastructure": infrastructure,
        "release_blockers": ["Standalone results do not certify the driver, evidence or runtime image.",
                             "The report does not establish matched reference performance, control coverage or workload realism."],
    }
    (out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False, default=str) + "\n")
    print(json.dumps({"task": TASK, "status": status, "success": status == "PASS", "result": str(out / "result.json"),
                      "gates": result["gate_counts"]}))
    return 0 if status == "PASS" else 1 if status == "FAIL" else 2


if __name__ == "__main__":
    sys.exit(main())
