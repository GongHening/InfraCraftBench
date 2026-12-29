#!/usr/bin/env python3
"""S13 development evaluator. Run only inside a disposable evaluator sandbox.

python3 grader.py --submission DIR --out DIR [--topology-evidence FILE --evidence-key-file FILE]
                  [--simtok-merges FILE]
"""
import argparse
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path

import billing_checks
import evidence
import predicates
import replay
import sdk_checks
import simtok_ref
from common import PLANS, ROOT, SEEDS, InfraError, Missing, Violation, reduce_states, sha256_file

TASK, VERSION = "S13", "1.0.0-dev"
IGNORED = {".git", ".halyard-build", "target", "node_modules", "dist", "__pycache__", ".pytest_cache"}
TOOLS = ("bash", "go", "cargo", "rustc", "cc", "ar", "node", "tsc", "python3")
SHARED = ("/opt/infracraftbench/lib/libsimaccel.so", "/opt/infracraftbench/lib/libsimtok.so")
ARTIFACTS = ("bin/halyard-router", "bin/halyard-engine", "bin/halyard-billing", "bin/halyard-ledger-export",
             "bin/halyard-controller", "sdk/python/sdk-testee", "sdk/python/sdk-load", "sdk/typescript/sdk-testee",
             "sdk/typescript/sdk-load")
BUILD_TIMEOUT_S = 1800
MODULES = {"sdk_checks": sdk_checks, "billing_checks": billing_checks, "predicates": predicates, "replay": replay}


def source_digest(root):
    """Digest of the clean source tree. A symbolic link counts with its target text."""
    import hashlib
    digest = hashlib.sha256()
    for file in sorted(Path(root).rglob("*")):
        relative = file.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if file.is_symlink():
            content = hashlib.sha256(b"symlink\0" + os.fsencode(os.readlink(file))).hexdigest()
        elif file.is_file():
            content = sha256_file(file)
        else:
            continue
        digest.update(os.fsencode(relative.as_posix()) + b"\0" + bytes.fromhex(content) + b"\n")
    return digest.hexdigest()


def environment(work):
    allowed = ("PATH", "HOME", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOROOT", "JAVA_HOME")
    env = {k: os.environ[k] for k in allowed if k in os.environ}
    for name in ("tmp", "go-cache", "home"):
        (work / name).mkdir(parents=True, exist_ok=True)
    env["HOME"] = str(work / "home")  # never the evaluator's own home directory
    env.update(TMPDIR=str(work / "tmp"), GOCACHE=str(work / "go-cache"), GOPROXY="off", GOSUMDB="off",
               CARGO_NET_OFFLINE="true", PYTHONDONTWRITEBYTECODE="1", NO_COLOR="1")
    return env


def run_command(argv, cwd, env, log, timeout):
    with open(log, "wb") as stream:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            return 124


def missing_artifacts(target):
    """Paths of deploy.md Section 4 that the build did not produce."""
    absent = [name for name in ARTIFACTS if not (target / name).is_file() or not os.access(target / name, os.X_OK)]
    if not (target / "catalog/release-catalog.json").is_file():
        absent.append("catalog/release-catalog.json")
    return absent


def build(clean, env, out):
    """S13-BLD-001: offline build of the clean copy. Returns (status, detail)."""
    code = run_command(["bash", "build.sh"], clean, env, out / "build.log", BUILD_TIMEOUT_S)
    target = clean / ".halyard-build"
    absent = missing_artifacts(target)
    status = "PASS" if code == 0 and not absent else "FAIL"
    return status, {"exit_code": code, "missing_artifacts": absent, "log": "build.log"}


def outcome(function, *args):
    """Runs one predicate; maps the outcome to a state without letting evaluator bugs escape."""
    try:
        return "PASS", function(*args)
    except Violation as error:
        return "FAIL", str(error)
    except Missing as error:
        return "INCONCLUSIVE", str(error)
    except InfraError as error:
        return "ERROR_INFRA", str(error)
    except Exception as error:  # evaluator defect: recorded, never a pass
        return "VERIFIER_BUG", "%s: %s | %s" % (type(error).__name__, error, traceback.format_exc(limit=3))


def seed_state(states):
    if "FAIL" in states:
        return "FAIL"
    for special in ("VERIFIER_BUG", "ERROR_INFRA"):
        if special in states:
            return special
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


class Results:
    def __init__(self, out, checks):
        self.out = out
        self.definitions = {c["id"]: c for c in checks}
        self.rows = {c["id"]: {"id": c["id"], "requirements": c["requirements"], "gate": c["gate"],
                               "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
        self.done = []

    def record(self, identifier, status, detail, seeds=None):
        row = self.rows[identifier]
        row.update(status=status, detail=detail)
        if seeds is not None:
            row["seeds"] = [{"seed": s, "status": st, "detail": d} for s, (st, d) in seeds.items()]
            row["status"] = reduce_states([st for st, _ in seeds.values()])
        if identifier not in self.done:
            self.done.append(identifier)
        partial = [self.rows[i] for i in self.done]
        temporary = self.out / "partial-results.json.tmp"
        temporary.write_text(json.dumps(partial, indent=1, default=str, allow_nan=False) + "\n")
        temporary.replace(self.out / "partial-results.json")

    def pending(self):
        return [i for i in self.rows if i not in self.done]

    def mark_pending(self, status, detail, only=None):
        for identifier in self.pending():
            if only is None or identifier in only:
                self.record(identifier, status, detail)


def evaluate_local(results, clean, env, out, merges):
    sdk_ids = list(sdk_checks.CHECKS)
    per_seed = {identifier: {} for identifier in sdk_ids}
    for seed in SEEDS:
        directory = out / "sdk"
        directory.mkdir(exist_ok=True)
        try:
            observations = sdk_checks.collect(clean / ".halyard-build", directory, env, seed, merges)
        except InfraError as error:
            for identifier in sdk_ids:
                per_seed[identifier][seed] = ("ERROR_INFRA", str(error))
            continue
        except Exception as error:
            for identifier in sdk_ids:
                per_seed[identifier][seed] = ("VERIFIER_BUG", "%s: %s" % (type(error).__name__, error))
            continue
        for identifier in sdk_ids:
            entry = results.definitions[identifier]["entrypoint"].split(":")[1]
            per_seed[identifier][seed] = outcome(getattr(sdk_checks, entry), observations)
    for identifier in sdk_ids:
        results.record(identifier, None, "scripted SDK matrix per seed", per_seed[identifier])
    seeds = {}
    for seed in SEEDS:
        seeds[seed] = outcome(billing_checks.ingest, clean / ".halyard-build", out / ("billing-%d" % seed), env, seed)
    results.record("S13-BIL-002", None, "local usage-event/2 replay with SIGKILL per seed", seeds)


def evaluate_evidence(results, args, source_hash, merges, failed=None):
    """Decide the topology checks. failed maps (plan, seed) to the reason when the submission did not deploy."""
    failed = failed or {}
    identifiers = [i for i in results.pending() if results.definitions[i].get("plans") != ["local"]]
    if args.topology_evidence is None or args.evidence_key_file is None:
        results.mark_pending("INCONCLUSIVE", "topology evidence and evidence key facilities not provided", identifiers)
        return
    if merges is None:
        results.mark_pending("INCONCLUSIVE", "simtok merges facility not provided; reference renderings unavailable", identifiers)
        return
    try:
        runs = evidence.load(args.topology_evidence, args.evidence_key_file, source_hash)
        vocab = simtok_ref.Vocab(merges)
        catalog = simtok_ref.Catalog(ROOT / "contracts" / "release-catalog.json")
    except (Missing, OSError, ValueError, KeyError, TypeError) as error:
        results.mark_pending("INCONCLUSIVE", "evidence unavailable: %s" % error, identifiers)
        return
    views = evidence.views(runs, vocab, catalog)
    for identifier in identifiers:
        definition = results.definitions[identifier]
        module, function = definition["entrypoint"].split(":")
        predicate = getattr(MODULES[module], function)
        seeds = {}
        for seed in SEEDS:
            states, details = [], {}
            for plan in definition["plans"]:
                view = views.get((plan, seed))
                if (plan, seed) in failed:
                    state, detail = "FAIL", failed[plan, seed]
                elif view is None:
                    state, detail = "INCONCLUSIVE", "run %s/%d missing from the evidence" % (plan, seed)
                elif isinstance(view, Missing):
                    state, detail = "INCONCLUSIVE", str(view)
                elif missing := view.missing(identifier):
                    state, detail = "INCONCLUSIVE", missing
                else:
                    state, detail = outcome(predicate, view)
                states.append(state)
                details[plan] = {"status": state, "detail": detail}
            seeds[seed] = (seed_state(states), details)
        results.record(identifier, None, "evidence reduction over plans %s" % definition["plans"], seeds)


def performance_metrics(results, specs):
    """Use the worst observation across the complete applicable seed/plan matrix."""
    metrics = {}
    for name, spec in specs.items():
        identifier = spec["check"]
        row = results.rows[identifier]
        plans = results.definitions[identifier]["plans"]
        if row["status"] != "PASS" or [r["seed"] for r in row.get("seeds", [])] != list(SEEDS):
            continue
        samples = []
        for seed in row["seeds"]:
            if seed["status"] != "PASS" or not isinstance(seed["detail"], dict):
                continue
            for plan in plans:
                observed = seed["detail"].get(plan)
                if not observed or observed["status"] != "PASS" or not isinstance(observed["detail"], dict):
                    continue
                value = observed["detail"].get(name)
                if type(value) in (int, float) and math.isfinite(value) and value >= 0:
                    samples.append(value)
        if len(samples) == len(SEEDS) * len(plans):
            metrics[name] = (max if spec["direction"] == "lower" else min)(samples)
    return metrics


def performance_diagnostics(results):
    """Keep individual terminal poll delays separate from the scored unload times."""
    identifier = "S13-DIAG-002"
    observed = {}
    for seed in results.rows[identifier].get("seeds", []):
        if not isinstance(seed["detail"], dict):
            continue
        for plan in results.definitions[identifier]["plans"]:
            sample = seed["detail"].get(plan)
            if not sample or sample["status"] != "PASS" or not isinstance(sample["detail"], dict):
                continue
            delay = sample["detail"].get("terminal_after_ms")
            if type(delay) in (int, float) and math.isfinite(delay) and delay >= 0:
                observed.setdefault(str(seed["seed"]), {})[plan] = {"terminal_after_ms": delay}
    return {identifier: observed} if observed else {}


def write_result(results, out, source_hash, stage, infrastructure, started):
    rows = [results.rows[c] for c in results.definitions]
    gates = [r["status"] for r in rows if r["gate"]]
    status = reduce_states(gates)
    requirements = []
    for requirement in json.loads((ROOT / "requirements.json").read_text()):
        states = [results.rows[c]["status"] for c in requirement["checks"] if c in results.rows]
        requirements.append({"id": requirement["id"], "level": requirement["level"], "checks": requirement["checks"],
                             "status": reduce_states(states)})
    # Docker mounts the evaluator and the driver as sibling directories.
    manifest = ROOT.parent / "performance.json"
    if not manifest.is_file():
        manifest = ROOT.parent / "driver" / "performance.json"
    specs = json.loads(manifest.read_text())
    result = {"schema": "infracraftbench-standalone-result-v1", "task": TASK, "version": VERSION, "status": status,
              "success": status == "PASS", "release_eligible": False, "source_sha256": source_hash, "stage": stage,
              "performance_metrics": performance_metrics(results, specs),
              "performance_diagnostics": performance_diagnostics(results),
              "checks": rows, "requirements": requirements, "infrastructure": infrastructure,
              "gate": {s: gates.count(s) for s in ("PASS", "FAIL", "BLOCKED", "INCONCLUSIVE", "ERROR_INFRA", "VERIFIER_BUG")},
              "elapsed_s": time.monotonic() - started,
              "release_blockers": ["runtime validation of the evaluator and driver", "same-host performance validation",
                                   "negative and mutant controls", "realism review of the legacy system"]}
    (out / "result.json").write_text(json.dumps(result, indent=1, default=str, allow_nan=False) + "\n")
    print(json.dumps({"task": TASK, "status": status, "result": str(out / "result.json"), "gate": result["gate"]}))
    return {"PASS": 0, "FAIL": 1}.get(status, 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--submission", type=Path, required=True, help="participant repository (read only)")
    parser.add_argument("--out", type=Path, required=True, help="empty output directory outside the submission")
    parser.add_argument("--topology-evidence", type=Path, help="HMAC-sealed s13-raw-evidence-v1 bundle")
    parser.add_argument("--evidence-key-file", type=Path, help="evaluator-only HMAC key, at least 32 bytes")
    parser.add_argument("--simtok-merges", type=Path, help="evaluator copy of simtok-v0.merges (SHA-256 pinned)")
    args = parser.parse_args()
    source = args.submission.resolve(strict=True)
    out = args.out.resolve()
    if out == source or source in out.parents or out in source.parents:
        parser.error("--out must be disjoint from the submission")
    for facility in (args.topology_evidence, args.evidence_key_file, args.simtok_merges):
        if facility is not None and (facility.resolve() == source or source in facility.resolve().parents):
            parser.error("evaluator facilities must not come from the submission")
    if out.exists() and any(out.iterdir()):
        parser.error("--out must be absent or empty")
    out.mkdir(parents=True, exist_ok=True)
    out.chmod(0o700)
    started = time.monotonic()
    checks = json.loads((ROOT / "checks.json").read_text())
    results = Results(out, checks)
    stage = {"build": "not_run", "local": "not_run", "evidence": "not_run"}
    infrastructure = []
    merges = args.simtok_merges.resolve() if args.simtok_merges is not None and args.simtok_merges.is_file() else None
    for name, path in (("topology_evidence", args.topology_evidence), ("evidence_key_file", args.evidence_key_file),
                       ("simtok_merges", args.simtok_merges)):
        if path is None or not path.is_file():
            infrastructure.append({"facility": name, "status": "missing"})
    source_hash = source_digest(source)
    work = out / "work"
    work.mkdir()
    env = environment(work)
    missing = [t for t in TOOLS if shutil.which(t, path=env.get("PATH")) is None] + [p for p in SHARED if not Path(p).is_file()]
    if missing:
        stage["build"] = "infrastructure_unavailable"
        infrastructure.append({"facility": "build_toolchain", "status": "missing", "detail": missing})
        results.record("S13-BLD-001", "INCONCLUSIVE", "unprovisioned build prerequisites: " + ", ".join(missing))
        results.mark_pending("INCONCLUSIVE", "local build prerequisites missing",
                             [i for i in results.pending() if results.definitions[i].get("plans") == ["local"]])
    else:
        clean = work / "submission"
        try:
            shutil.copytree(source, clean, ignore=shutil.ignore_patterns(*IGNORED), symlinks=True)
            status, detail = build(clean, env, out)
        except OSError as error:
            status, detail = "ERROR_INFRA", "evaluator could not stage or run the build: %s" % error
            infrastructure.append({"facility": "build_workspace", "status": "error", "detail": str(error)})
        stage["build"] = {"PASS": "ok", "FAIL": "failed"}.get(status, "infrastructure_unavailable")
        results.record("S13-BLD-001", status, detail, {seed: (status, "one build for all seeds") for seed in SEEDS})
        if status == "FAIL":
            results.mark_pending("BLOCKED", "offline build failed")
            return write_result(results, out, source_hash, stage, infrastructure, started)
        if status == "PASS":
            evaluate_local(results, clean, env, out, merges)
            stage["local"] = "done"
        else:
            results.mark_pending("ERROR_INFRA", "build workspace unavailable",
                                 [i for i in results.pending() if results.definitions[i].get("plans") == ["local"]])
    try:
        evaluate_evidence(results, args, source_hash, merges)
        stage["evidence"] = "done"
    except Exception as error:  # keep completed rows; the remaining ones are evaluator defects
        results.mark_pending("VERIFIER_BUG", "%s: %s" % (type(error).__name__, error))
        stage["evidence"] = "verifier_bug"
    results.mark_pending("INCONCLUSIVE", "not reached")
    return write_result(results, out, source_hash, stage, infrastructure, started)


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["PLANS", "build", "main", "source_digest"]
