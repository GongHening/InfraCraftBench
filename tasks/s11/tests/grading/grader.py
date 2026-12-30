#!/usr/bin/env python3
"""S11 standalone evaluator. Run it only inside the evaluator's sandbox.

python3 grader.py --submission DIR --out DIR [--topology-evidence DIR --evidence-key-file FILE]

Local checks build the submission offline and drive its SDK testees against scripted servers.
Topology checks reduce the raw evidence that the external driver collected and
signed; without it they are INCONCLUSIVE. Exit code: 0 PASS, 1 FAIL, 2 INCONCLUSIVE.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import evidence  # noqa: E402
import predicates  # noqa: E402
import sdk_checks  # noqa: E402
import status_check  # noqa: E402
from evidence import Missing, Violation  # noqa: E402
from timeline import RunView  # noqa: E402

TASK, VERSION = "S11", "1.0.0-dev"
SCHEMA = "infracraftbench-standalone-result-v1"
IGNORED = {".git", ".fennel-build", "target", "node_modules", "dist", "__pycache__", ".pytest_cache"}
ARTIFACTS = (".fennel-build/bin/fennel-engine", ".fennel-build/bin/fennel-gateway", ".fennel-build/bin/fennel-control",
             ".fennel-build/sdk/python/sdk-testee", ".fennel-build/sdk/typescript/sdk-testee")
TOOLS = ("bash", "cargo", "rustc", "cc", "ar", "go", "node", "tsc", "python3")
SHARED = ("/opt/infracraftbench/lib/libsimaccel.so", "/opt/infracraftbench/lib/libsimtok.so", "/opt/infracraftbench/share/simtok-v0.merges")
BUILD_TIMEOUT_S = 1800
SDK_CHECKS = {"S11-SDK-001": sdk_checks.stream_robustness, "S11-SDK-002": sdk_checks.cancellation,
              "S11-SDK-003": sdk_checks.exact_integers}
LOCAL = {"S11-BLD-001", "S11-STS-001", *SDK_CHECKS}
# The channels of a run that each topology predicate reads beside the deployment record. "pacing" is the
# evaluator's observation of its own send clock. An unusable channel leaves every other check as it is.
CHANNELS_READ = {name: channels.split() for name, channels in {
    "operations": "",
    "existing_api": "topology calls",
    "output_equality": "topology calls faults",
    "boundary_text": "topology calls devices",
    "causality": "topology calls devices",
    "placement": "topology calls config_ops devices faults",
    "transfer_identity": "topology calls config_ops devices faults",
    "sampling_identity": "topology calls devices",
    "import_integrity": "topology calls devices",
    "export_release": "topology calls devices faults",
    "transfer_budgets": "topology calls devices pacing",
    "no_duplicate_prefill": "topology calls devices faults",
    "link_down": "topology calls config_ops devices faults",
    "decode_failure": "topology calls config_ops devices faults",
    "prefill_failure": "topology calls config_ops devices faults",
    "slow_prefill": "topology calls config_ops devices faults",
    "slow_prefill_ttft": "topology calls config_ops devices faults",
    "cancellation": "topology calls devices",
    "quiescent_leaks": "topology calls quiesce",
    "tpot_improvement": "topology calls pacing",
    "ttft_not_worse": "topology calls pacing",
    "billing": "topology calls devices usage",
    "transfer_bytes_metric": "topology calls devices metrics",
    "transfer_outcome_metrics": "topology calls devices metrics",
    "transfer_seconds_metric": "topology calls devices metrics",
    "config_api": "calls config_ops",
    "config_view": "topology calls quiesce devices",
    "config_no_drop": "topology calls",
    "config_versions": "topology calls config_ops devices faults",
    "decode_migration": "topology calls config_ops devices faults",
}.items()}
SEED_AGGREGATORS = {"S11-EQ-002": predicates.boundary_coverage}


class InvalidSubmission(ValueError):
    """A source-tree violation found before anything of the submission runs."""


def source_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for file in sorted(root.rglob("*")):
        relative = file.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if file.is_symlink():
            raise InvalidSubmission("submission contains a symlink: " + str(relative))
        if file.is_dir():
            continue
        if not file.is_file():
            raise InvalidSubmission("submission contains a special file: " + str(relative))
        digest.update(relative.as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(file.read_bytes()).digest())
        digest.update(b"\n")
    return digest.hexdigest()


def child_environment(work: Path) -> dict:
    """Secrets and evaluator paths never reach submitted processes."""
    keep = ("PATH", "HOME", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOROOT", "LD_LIBRARY_PATH")
    env = {k: os.environ[k] for k in keep if k in os.environ}
    for name in ("tmp", "go-cache"):
        (work / name).mkdir(parents=True, exist_ok=True)
    env.update(GOPROXY="off", GOSUMDB="off", GOFLAGS="-buildvcs=false", CARGO_NET_OFFLINE="true",
               GOCACHE=str(work / "go-cache"), TMPDIR=str(work / "tmp"), PYTHONDONTWRITEBYTECODE="1")
    return env


def run_command(argv, cwd: Path, env: dict, log: Path, timeout: float) -> int:
    with log.open("wb") as stream:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            return None  # The evaluator watchdog expired. No participant exit code was observed.


def verdict(states):
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def plain(value):
    """JSON-safe copy (non-finite floats become strings)."""
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


class Recorder:
    def __init__(self, checks, out: Path):
        self.checks = checks
        self.out = out
        self.rows = {c["id"]: {"id": c["id"], "requirements": list(c["requirements"]), "gate": c["gate"],
                               "status": "INCONCLUSIVE", "detail": "not executed"} for c in checks}
        self.finished = []

    def finish(self, check_id, status, detail, seeds=None):
        row = self.rows[check_id]
        row["status"] = status
        row["detail"] = plain(detail)
        if seeds is not None:
            row["seeds"] = plain(seeds)
        if check_id not in self.finished:
            self.finished.append(check_id)
        self.save_partial()

    def finish_all(self, status, detail, skip=()):
        for check in self.checks:
            if check["id"] not in skip and check["id"] not in self.finished:
                self.finish(check["id"], status, detail)

    def save_partial(self):
        rows = [self.rows[i] for i in self.finished]
        tmp = self.out / "partial-results.json.tmp"
        tmp.write_text(json.dumps(rows, indent=1, allow_nan=False) + "\n")
        tmp.replace(self.out / "partial-results.json")

    def ordered(self):
        return [self.rows[c["id"]] for c in self.checks]


def per_seed(check, status, detail):
    return [{"seed": seed, "status": status, "detail": detail} for seed in check["seeds"]]


def check_build(submission: Path, out: Path):
    """S11-BLD-001: one offline build of a clean copy; returns (status, detail, built tree, environment)."""
    missing = [t for t in TOOLS if shutil.which(t) is None] + [p for p in SHARED if not Path(p).is_file()]
    if missing:
        return "INCONCLUSIVE", {"evaluator_host_missing": missing}, None, None
    work = out / "work"
    work.mkdir(parents=True, exist_ok=True)
    clean = work / "submission"
    shutil.copytree(submission, clean, ignore=shutil.ignore_patterns(*IGNORED))
    env = child_environment(work)
    rc = run_command(["bash", "build.sh"], clean, env, out / "build.log", BUILD_TIMEOUT_S)
    if rc is None:
        return "INCONCLUSIVE", "offline build watchdog expired", clean, env
    absent = [a for a in ARTIFACTS if not ((clean / a).is_file() and os.access(clean / a, os.X_OK))]
    status = "PASS" if rc == 0 and not absent else "FAIL"
    return status, {"exit_code": rc, "missing_artifacts": absent, "log": "build.log"}, clean, env


def sdk_phase(rec, checks, build_status, build_dir, env, out, infra):
    by_id = {c["id"]: c for c in checks}
    for check_id, function in SDK_CHECKS.items():
        check = by_id[check_id]
        if build_status != "PASS":
            rec.finish(check_id, "INCONCLUSIVE", "built testees unavailable (build %s)" % build_status)
            continue
        seeds = []
        for seed in check["seeds"]:
            workdir = out / "sdk" / check_id / str(seed)
            workdir.mkdir(parents=True, exist_ok=True)
            try:
                status, detail = function(build_dir, env, workdir, seed)
            except Exception as exc:  # noqa: BLE001 - a verifier defect must not stop the evaluation
                status, detail = "VERIFIER_BUG", "%s: %s" % (type(exc).__name__, exc)
                infra.append({"check": check_id, "seed": seed, "verifier_bug": detail})
            seeds.append({"seed": seed, "status": status, "detail": detail})
        rec.finish(check_id, verdict([s["status"] for s in seeds]), "per-seed SDK matrix results", seeds=seeds)


def reduce_plans(results):
    states = [r[0] for r in results]
    if "FAIL" in states:
        return "FAIL"
    if all(s == "PASS" for s in states):
        return "PASS"
    if "VERIFIER_BUG" in states:
        return "VERIFIER_BUG"
    if "ERROR_INFRA" in states:
        return "ERROR_INFRA"
    return "INCONCLUSIVE"


def topology_phase(rec, checks, args, source_hash, infra):
    topo = [c for c in checks if c["id"] not in LOCAL]
    try:
        manifest = evidence.load_manifest(args.topology_evidence, args.evidence_key_file, source_hash)
    except Missing as exc:
        for check in topo:
            rec.finish(check["id"], "INCONCLUSIVE", str(exc))
        infra.append({"evidence": str(exc)})
        return "unavailable"
    runs = {(r["plan"], r["seed"]): r for r in manifest["runs"]}
    bases = {b["seed"]: b for b in manifest["baselines"]}
    table = {}
    for seed in evidence.SEEDS:
        baseline = None
        if seed in bases:
            try:
                base = evidence.load_file(args.topology_evidence, bases[seed], "baseline")
                require_seed(base["seed"] == seed, "baseline seed mismatch")
                if manifest["collector_version"] == "single-host-v1":
                    require_seed(base["source_sha256"] == manifest["baseline_sha256"],
                                 "baseline source differs from the signed comparator source")
                evidence.validate_baseline(base)
                baseline = predicates.BaselineView(base)
            except Missing as exc:
                infra.append({"baseline": seed, "problem": str(exc)})
            except Exception as exc:  # noqa: BLE001
                infra.append({"baseline": seed, "verifier_bug": "%s: %s" % (type(exc).__name__, exc)})
        ctx = predicates.Context(seed, {seed: baseline})
        for plan in evidence.PLANS:
            applicable = [c for c in topo if plan in c["plans"]]
            if not applicable:
                continue
            entry = runs.get((plan, seed))
            if entry is None:
                for check in applicable:
                    table[(check["id"], seed, plan)] = ("INCONCLUSIVE", "run %s/%d missing from the evidence" % (plan, seed))
                continue
            try:
                run = evidence.load_file(args.topology_evidence, entry, "run")
                require_seed(run["plan"] == plan and run["seed"] == seed, "run file names another plan or seed")
                problems = evidence.examine_run(run)
                problems.update(getattr(args, "problems", {}).get((plan, seed), {}))
                view = RunView(run)
            except Missing as exc:
                for check in applicable:
                    table[(check["id"], seed, plan)] = ("INCONCLUSIVE", "run %s/%d invalid: %s" % (plan, seed, exc))
                continue
            except Exception as exc:  # noqa: BLE001
                problem = "%s: %s" % (type(exc).__name__, exc)
                infra.append({"run": [plan, seed], "verifier_bug": problem})
                for check in applicable:
                    table[(check["id"], seed, plan)] = ("VERIFIER_BUG", "run %s/%d unreadable: %s" % (plan, seed, problem))
                continue
            for check in applicable:
                name = check["entrypoint"].split(":", 1)[1]
                function = getattr(predicates, name)
                unusable = ["%s: %s" % (channel, problems[channel]) for channel in CHANNELS_READ[name] if channel in problems]
                if unusable:
                    table[(check["id"], seed, plan)] = ("INCONCLUSIVE", "not observed, " + "; ".join(unusable))
                    continue
                try:
                    table[(check["id"], seed, plan)] = ("PASS", function(ctx, view))
                except Violation as exc:
                    table[(check["id"], seed, plan)] = ("FAIL", str(exc))
                except Missing as exc:
                    table[(check["id"], seed, plan)] = ("INCONCLUSIVE", str(exc))
                except Exception as exc:  # noqa: BLE001
                    problem = "%s: %s" % (type(exc).__name__, exc)
                    infra.append({"check": check["id"], "run": [plan, seed], "verifier_bug": problem})
                    table[(check["id"], seed, plan)] = ("VERIFIER_BUG", problem)
            del run, view
    for check in topo:
        seeds = []
        for seed in check["seeds"]:
            results = [table.get((check["id"], seed, plan), ("INCONCLUSIVE", "not evaluated")) for plan in check["plans"]]
            status = reduce_plans(results)
            detail = {plan: r[1] for plan, r in zip(check["plans"], results)}
            aggregate = SEED_AGGREGATORS.get(check["id"])
            if status == "PASS" and aggregate is not None:
                try:
                    detail["coverage"] = aggregate([r[1] for r in results])
                except Missing as exc:
                    status, detail["coverage"] = "INCONCLUSIVE", str(exc)
            seeds.append({"seed": seed, "status": status, "detail": detail})
        states = [s["status"] for s in seeds]
        rec.finish(check["id"], verdict(states), "per-seed results over plans %s" % ", ".join(check["plans"]), seeds=seeds)
    return "evaluated"


def require_seed(condition, message):
    if not condition:
        raise Missing(message)


def performance_metrics(rows, declarations=None):
    """Worst observation across the applicable plans or SDKs, then median over all configured seeds."""
    if declarations is None:
        manifest = ROOT / "performance.json"
        if not manifest.is_file():  # Unstaged native standalone evaluator.
            manifest = ROOT.parent / "performance.json"
        declarations = json.loads(manifest.read_text())
    by_id = {row["id"]: row for row in rows if row["gate"]}
    metrics = {}
    for name, spec in declarations.items():
        row = by_id.get(spec["check"], {})
        seeds = row.get("seeds", [])
        if [seed["seed"] for seed in seeds] != list(evidence.SEEDS):
            continue
        samples = []
        for seed in seeds:
            detail = seed["detail"]
            if not isinstance(detail, dict) or not detail:
                break
            parts = list(detail.values())
            if any(not isinstance(part, dict) for part in parts):
                break
            values = [part.get(name) for part in parts]
            if not all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in values):
                break
            samples.append(max(values))
        if len(samples) == len(evidence.SEEDS):
            metrics[name] = sorted(samples)[len(samples) // 2]
    return metrics


def main() -> int:
    parser = argparse.ArgumentParser(description="S11 evaluator")
    parser.add_argument("--submission", type=Path, required=True, help="participant repository (read only)")
    parser.add_argument("--out", type=Path, required=True, help="new or empty output directory outside the submission")
    parser.add_argument("--topology-evidence", type=Path, help="evaluator-owned evidence directory")
    parser.add_argument("--evidence-key-file", type=Path, help="evaluator-owned HMAC key of the evidence")
    args = parser.parse_args()
    submission = args.submission.resolve()
    out = args.out.resolve()
    if not submission.is_dir():
        parser.error("submission must be a directory")
    if out == submission or submission in out.parents:
        parser.error("output must be outside the submission")
    for path in (args.topology_evidence, args.evidence_key_file):
        if path is not None:
            resolved = path.resolve()
            if resolved == submission or submission in resolved.parents or resolved in submission.parents:
                parser.error("evaluator evidence and keys must not come from the submission")
    if out.exists() and any(out.iterdir()):
        parser.error("output must be absent or empty")
    out.mkdir(parents=True, exist_ok=True)
    checks = json.loads((ROOT / "checks.json").read_text())
    requirements = json.loads((ROOT / "requirements.json").read_text())
    by_id = {c["id"]: c for c in checks}
    rec = Recorder(checks, out)
    infra, stage = [], {}
    started = time.monotonic()
    source_hash = None
    try:
        source_hash = source_digest(submission)
        stage["source"] = "ok"
    except (InvalidSubmission, OSError) as exc:
        stage["source"] = "invalid"
        rec.finish("S11-BLD-001", "FAIL", "invalid source tree: %s" % exc, seeds=per_seed(by_id["S11-BLD-001"], "FAIL", "invalid source tree"))
        rec.finish_all("BLOCKED", "invalid submission source tree")
    if source_hash is not None:
        try:
            status, detail = status_check.check_status(submission, requirements)
        except Exception as exc:  # noqa: BLE001
            status, detail = "VERIFIER_BUG", "%s: %s" % (type(exc).__name__, exc)
            infra.append({"check": "S11-STS-001", "verifier_bug": detail})
        rec.finish("S11-STS-001", status, detail, seeds=per_seed(by_id["S11-STS-001"], status, detail))
        try:
            build_status, build_detail, build_dir, env = check_build(submission, out)
        except (OSError, shutil.Error) as exc:
            build_status, build_detail, build_dir, env = "ERROR_INFRA", "evaluator could not stage the build: %s" % exc, None, None
            infra.append({"build": build_detail})
        if build_status == "INCONCLUSIVE":
            infra.append({"build": build_detail})
        stage["build"] = build_status
        rec.finish("S11-BLD-001", build_status, build_detail, seeds=per_seed(by_id["S11-BLD-001"], build_status, "one offline build"))
        if build_status == "FAIL":
            rec.finish_all("BLOCKED", "offline build failed")
        else:
            sdk_phase(rec, checks, build_status, build_dir, env, out, infra)
            stage["topology"] = topology_phase(rec, checks, args, source_hash, infra)
    rows = rec.ordered()
    status = verdict([r["status"] for r in rows if r["gate"]])
    req_rows = []
    for req in requirements:
        states = [rec.rows[c]["status"] for c in req["checks"]]
        req_rows.append({"id": req["id"], "level": req["level"], "checks": req["checks"], "status": verdict(states)})
    result = {"schema": SCHEMA, "task": TASK, "version": VERSION, "status": status, "success": status == "PASS",
              "release_eligible": False, "source_sha256": source_hash, "oracle_sha256": evidence.oracle_digest(),
              "stage": stage, "elapsed_s": round(time.monotonic() - started, 3), "checks": rows,
              "requirements": req_rows, "infrastructure": plain(infra),
              "performance_metrics": performance_metrics(rows),
              "release_blockers": ["Standalone results omit supervisor grading and same-host comparison."]}
    (out / "result.json").write_text(json.dumps(result, indent=1, allow_nan=False) + "\n")
    gates = [r for r in rows if r["gate"]]
    print(json.dumps({"task": TASK, "status": status, "gates": {s: sum(r["status"] == s for r in gates)
                                                               for s in ("PASS", "FAIL", "BLOCKED", "INCONCLUSIVE")},
                      "result": str(out / "result.json")}))
    return {"PASS": 0, "FAIL": 1}.get(status, 2)


if __name__ == "__main__":
    sys.exit(main())
