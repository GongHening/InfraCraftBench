#!/usr/bin/env python3
"""S8 (Lattice FS) evaluator entry point.

Run only inside the disposable container that the single-host adapter starts for
it through driver/native.py. The submission is copied, built and launched in
a sibling container with a scrubbed environment. Only this evaluator mounts
the signed evidence and verification key.
"""
import argparse
import json
import math
import os
from pathlib import Path
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import evidence  # noqa: E402
import harness  # noqa: E402
import performance  # noqa: E402
import predicates  # noqa: E402
from common import SEEDS, Blocked, Incomplete, InfraError, RequiredApiMissing, Violation  # noqa: E402

LIMITATIONS = [
    "This native verdict covers correctness. Relative performance is scored by the supervisor.",
    "Workloads, incident data and content are synthetic.",
    "Topology, power-loss, clock-skew and performance checks need the external driver's signed evidence bundle.",
]


class BuildRun:
    def __init__(self, src, env, out):
        self.src, self.env, self.out = src, env, out


def reduce_states(states):
    if "FAIL" in states:
        return "FAIL"
    return "PASS" if states and all(s == "PASS" for s in states) else "INCONCLUSIVE"


def clean(value):
    """JSON-safe copy: non-finite floats become strings, tuples/sets become lists."""
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, dict):
        return {str(k): clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [clean(v) for v in value]
    if isinstance(value, (str, int, bool)) or value is None:
        return value
    return str(value)


def run_check(fn, ctx):
    started = time.monotonic()
    try:
        observed = fn(ctx)
        return "PASS", {"evidence": clean(observed), "elapsed_s": round(time.monotonic() - started, 3)}
    except RequiredApiMissing as exc:
        return "FAIL", {"problem": str(exc), "api_probe": clean(exc.probe)}
    except Violation as exc:
        return "FAIL", str(exc)
    except Incomplete as exc:
        return "INCONCLUSIVE", str(exc)
    except InfraError as exc:
        return "ERROR_INFRA", str(exc)
    except Blocked as exc:
        return "BLOCKED", str(exc)
    except Exception as exc:  # noqa: BLE001 - a checker crash must not crash the grader
        return "VERIFIER_BUG", f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=6)}"


class Results:
    def __init__(self, out, checks):
        self.out = out
        self.checks = checks
        self.defs = {c["id"]: c for c in checks}
        self.rows = {}
        self.seeds = {c["id"]: {} for c in checks}

    def finalize(self, cid, status=None, detail=None, seeds=None):
        definition = self.defs[cid]
        row = {"id": cid, "requirements": definition["requirements"], "gate": definition["gate"]}
        if seeds is not None:
            row["seeds"] = [{"seed": s["seed"], "status": s["status"]} for s in seeds]
            row["status"] = status or reduce_states([s["status"] for s in seeds])
            row["detail"] = clean(detail if detail is not None else {str(s["seed"]): s.get("detail") for s in seeds})
        else:
            row["status"] = status
            row["detail"] = clean(detail)
        self.rows[cid] = row
        partial = [self.rows[c["id"]] for c in self.checks if c["id"] in self.rows]
        tmp = self.out / "partial-results.json.tmp"
        tmp.write_text(json.dumps(partial, indent=2, allow_nan=False) + "\n")
        tmp.replace(self.out / "partial-results.json")

    def seed(self, cid, seed, status, detail):
        self.seeds[cid][seed] = {"seed": seed, "status": status, "detail": detail}
        with (self.out / "observations.jsonl").open("a") as observations:
            observations.write(json.dumps({"check": cid, **self.seeds[cid][seed]}, allow_nan=False) + "\n")
        wanted = self.defs[cid]["seeds"]
        if all(s in self.seeds[cid] for s in wanted):
            self.finalize(cid, seeds=[self.seeds[cid][s] for s in wanted])

    def fill(self, status, detail):
        for c in self.checks:
            if c["id"] not in self.rows:
                self.finalize(c["id"], status, detail)


def after_check(action):
    """Restore or remove a deployment. A failure here is logged and never changes a finished row."""
    try:
        action()
    except Exception:  # noqa: BLE001
        traceback.print_exc()


def outside(path, root):
    path = path.resolve()
    return not (path == root or root in path.parents or path in root.parents)


def write_result(out, results, requirements, source_hash, stage, infrastructure, started):
    results.fill("INCONCLUSIVE", "not executed")
    checks = results.checks
    gates = [results.rows[c["id"]]["status"] for c in checks if c["gate"]]
    overall = reduce_states(gates)
    req_rows = []
    for req in requirements:
        states = [results.rows[cid]["status"] for cid in req["checks"]]
        req_rows.append({"id": req["id"], "level": req["level"], "checks": req["checks"], "status": reduce_states(states)})
    result = {"schema": "infracraftbench-standalone-result-v1", "task": "S8", "version": "1.0.0-dev",
              "status": overall, "success": overall == "PASS", "release_eligible": False,
              "source_sha256": source_hash, "stage": stage,
              "performance_metrics": performance.collect(results.rows),
              "performance_diagnostics": performance.diagnostics(results.rows),
              "checks": [results.rows[c["id"]] for c in checks], "requirements": req_rows,
              "infrastructure": infrastructure, "limitations": LIMITATIONS,
              "gate_counts": {s: gates.count(s) for s in sorted(set(gates))},
              "elapsed_s": round(time.monotonic() - started, 1)}
    (out / "result.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps({"task": "S8", "status": overall, "result": str(out / "result.json"), "gates": result["gate_counts"]}))
    return {"PASS": 0, "FAIL": 1}.get(overall, 2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--submission", type=Path, required=True, help="participant repository (read only)")
    parser.add_argument("--out", type=Path, required=True, help="absent or empty evaluator-owned output directory")
    parser.add_argument("--topology-evidence", type=Path, help="signed s8-evidence-v1 bundle from the external driver")
    parser.add_argument("--evidence-key-file", type=Path, help="HMAC key (>= 32 bytes) that sealed the bundle")
    parser.add_argument("--only-scenario", action="append", choices=sorted(predicates.SCENARIOS),
                        help="development aid: run only these local scenarios (others stay INCONCLUSIVE)")
    parser.add_argument("--only-check", action="append", default=[], metavar="CHECK",
                        help="development run of named local predicates; other rows stay INCONCLUSIVE")
    parser.add_argument("--only-seed", type=int, action="append", choices=SEEDS,
                        help="development run of selected local seeds; missing seeds stay INCONCLUSIVE")
    args = parser.parse_args()
    selected = set(args.only_check)
    selected.update(value for value in os.getenv("CB_S8_CHECKS", "").split(",") if value)
    local_ids = {cid for ids in predicates.SCENARIOS.values() for cid in ids}
    if selected - local_ids:
        parser.error("unknown local check: " + ", ".join(sorted(selected - local_ids)))
    if "S8-OBS-003" in selected:
        selected.add("S8-OUL-001")  # produces the physical samples used by the gauge check
    submission = args.submission.resolve()
    out = args.out.resolve()
    if not submission.is_dir():
        parser.error("--submission must be a directory")
    if not outside(out, submission):
        parser.error("--out must be outside and disjoint from the submission")
    for facility in (args.topology_evidence, args.evidence_key_file):
        if facility is not None and not outside(facility, submission):
            parser.error("evaluator evidence and keys must not come from the submission tree")
    if out.exists() and any(out.iterdir()):
        parser.error("--out must be absent or empty")
    out.mkdir(parents=True, exist_ok=True)
    out.chmod(0o700)
    started = time.monotonic()
    checks = json.loads((HERE / "checks.json").read_text())
    requirements = json.loads((HERE / "requirements.json").read_text())
    results = Results(out, checks)
    stage = {"digest": "not_run", "build": "not_run", "local": "not_run", "topology": "not_run"}
    infrastructure = []
    source_hash = None
    try:
        source_hash = harness.source_digest(submission)
        stage["digest"] = "ok"
    except (ValueError, OSError) as exc:
        stage["digest"] = "rejected"
        results.seed("S8-BLD-001", SEEDS[0], "FAIL", f"submission rejected: {exc}")
        results.fill("BLOCKED", "submission rejected before the build")
        return write_result(out, results, requirements, source_hash, stage, infrastructure, started)
    work = Path("/candidate/work")
    src = work / "src"
    work.mkdir()
    harness.copy_clean(submission, src)
    env = harness.child_environment(work, src)
    status, detail = run_check(predicates.build, BuildRun(src, env, out))
    results.seed("S8-BLD-001", SEEDS[0], status, detail)
    stage["build"] = {"PASS": "ok", "FAIL": "failed"}.get(status, "infrastructure_unavailable")
    if status != "PASS":
        if status in ("ERROR_INFRA", "VERIFIER_BUG"):
            infrastructure.append(f"build stage: {status}")
        results.fill("BLOCKED" if status == "FAIL" else "INCONCLUSIVE", "clean build did not succeed")
        return write_result(out, results, requirements, source_hash, stage, infrastructure, started)
    stage["local"] = "running"
    for scenario, ids in predicates.SCENARIOS.items():
        if args.only_scenario and scenario not in args.only_scenario:
            continue
        if selected:
            ids = [cid for cid in ids if cid in selected]
            if not ids:
                continue
        for seed in SEEDS:
            if args.only_seed and seed not in args.only_seed:
                for cid in ids:
                    results.seed(cid, seed, "INCONCLUSIVE", "seed omitted from this development run")
                continue
            ctx = harness.SeedRun(src, work / f"{scenario}-{seed}", env, scenario, seed)
            try:
                ctx.start()
            except Violation as exc:
                for cid in ids:
                    results.seed(cid, seed, "FAIL", f"fresh deployment failed: {exc}")
                after_check(ctx.teardown)
                continue
            except InfraError as exc:
                infrastructure.append(f"{scenario}/{seed}: {exc}")
                for cid in ids:
                    results.seed(cid, seed, "ERROR_INFRA", str(exc))
                after_check(ctx.teardown)
                continue
            except Exception as exc:  # noqa: BLE001
                for cid in ids:
                    results.seed(cid, seed, "VERIFIER_BUG", f"{type(exc).__name__}: {exc}")
                after_check(ctx.teardown)
                continue
            try:
                for cid in ids:
                    function = getattr(predicates, results.defs[cid]["entrypoint"].split(":", 1)[1])
                    status, detail = run_check(function, ctx)
                    results.seed(cid, seed, status, detail)
                    if status != "PASS":
                        after_check(ctx.cluster.recover)
            finally:
                after_check(ctx.teardown)
    stage["local"] = "done"
    try:
        payload = evidence.load_bundle(args.topology_evidence, args.evidence_key_file, source_hash)
    except Incomplete as exc:
        stage["topology"] = "unavailable"
        infrastructure.append(f"topology evidence unavailable: {exc}")
        for cid in evidence.PREDICATES:
            results.finalize(cid, "INCONCLUSIVE", f"topology evidence unavailable: {exc}")
    except Exception as exc:  # noqa: BLE001
        stage["topology"] = "invalid"
        infrastructure.append(f"topology evidence unreadable: {exc}")
        for cid in evidence.PREDICATES:
            results.finalize(cid, "INCONCLUSIVE", f"topology evidence unreadable: {exc}")
    else:
        stage["topology"] = "reduced"
        for cid in evidence.PREDICATES:
            function = getattr(evidence, results.defs[cid]["entrypoint"].split(":", 1)[1])
            try:
                status, detail, seeds = function(payload)
                if cid == "S8-PUB-004" and status == "INCONCLUSIVE":
                    prerequisite = evidence.power_stage_dependency(payload, results.seeds["S8-PUB-002"])
                    if prerequisite is not None:
                        status, detail, seeds = "BLOCKED", prerequisite, None
            except Violation as exc:
                status, detail, seeds = "FAIL", str(exc), None
            except Incomplete as exc:
                status, detail, seeds = "INCONCLUSIVE", str(exc), None
            except Exception as exc:  # noqa: BLE001
                status, detail, seeds = "VERIFIER_BUG", f"{type(exc).__name__}: {exc}", None
            if seeds is not None:
                results.finalize(cid, status=status, detail=detail, seeds=seeds)
            else:
                results.finalize(cid, status, detail)
    return write_result(out, results, requirements, source_hash, stage, infrastructure, started)


if __name__ == "__main__":
    os.umask(0o077)
    sys.exit(main())
