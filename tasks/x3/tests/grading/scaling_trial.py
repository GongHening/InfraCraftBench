"""Operator-only X3 rollout scaling experiment. No grades or threshold decisions."""
import argparse
from functools import partial
import json
from pathlib import Path
from types import SimpleNamespace

import grader
import checks_platform
import checks_rl
from model import Incomplete, Stopped
import plan

TESTS = Path(__file__).resolve().parents[1]


def measure(context, planned):
    seed = planned["seed"]
    spec = planned["jobs"][0]["spec"]
    workers = spec["rollout_workers"]
    checks_platform.immutability(context, seed)
    case, job, view, work, duration, _ = checks_rl._work_rate(context, "clean", seed)
    if case.get("status") != "completed" or job["spec"] != spec or view.total != 16:
        raise Incomplete("incomplete or mismatched 16-update clean workload")
    if case.jsonl("audit_rejections") or any(not a.get("allowed") for a in case.jsonl("file_access")):
        raise Incomplete("audit rejection or protected file access")
    if len({(g.node, g.pid) for g in view.generations if g.done is not None}) != workers:
        raise Incomplete("observed rollout process count differs from plan")
    checks_rl._lineage_valid(context, case, job, view, fault_free=True)
    checks_rl.reward_billing(context, seed)
    checks_platform.job_validation(context, seed)
    if checks_platform.generate_api(context, seed)["responses"] != len(planned["generate_probes"]):
        raise Incomplete("unequal Generate workload")
    alpha = checks_rl._alpha(case)
    return {"updates": view.total, "workers": workers, "work_positions": work, "elapsed_ns": duration,
            "positions_s": work * 1e9 / duration, "sampler_ns_per_position": alpha,
            "efficiency": alpha * work / (workers * duration)}


def collect(out, dataset, source, digest, role, workers):
    folder = out / f"{role}-{workers}"
    folder.mkdir(mode=0o700)
    args = SimpleNamespace(out=folder, submission=source, dataset=dataset, runtime_lock=out / "runtime-lock.json",
                           driver=TESTS / "driver/collect_cases.py", python=TESTS / "driver/replay_python.py")
    context = grader.Context(source, folder, args, None)
    context.plan = SimpleNamespace(case_plan=partial(plan.case_plan, scaling_workers=workers))
    grader.TimeLimit(context)
    stage, problems = {}, []
    cases = grader.run_driver(args, context, digest, stage, problems, scaling_workers=workers)
    if context.stopped:
        raise Stopped
    if problems or stage.get("driver") != "ok" or cases != plan.request_plan(scaling_workers=workers)["cases"]:
        raise Incomplete(f"driver {stage}: {problems or context.evidence_error}")
    checks_platform.build(context, 0)
    data = {str(case["seed"]): measure(context, case) for case in cases}
    if context.stopped:
        raise Stopped
    if grader.source_digest(source) != digest:
        raise Incomplete("source changed during trial")
    return {"plan_sha256": grader.sha_file(folder / "plan.json"), "seeds": data}


def compare(arms):
    for n in (1, 4):
        if arms[f"candidate-{n}"]["plan_sha256"] != arms[f"reference-{n}"]["plan_sha256"]:
            raise Incomplete("candidate and reference ran different plans")
    results = {}
    for seed in map(str, plan.SEEDS):
        speedup = {}
        for role in ("reference", "candidate"):
            one, four = (arms[f"{role}-{n}"]["seeds"][seed] for n in (1, 4))
            speedup[role] = four["positions_s"] / one["positions_s"]
        efficiency = (arms["candidate-4"]["seeds"][seed]["efficiency"] /
                      arms["reference-4"]["seeds"][seed]["efficiency"])
        results[seed] = {"speedup_4_over_1": speedup, "speedup_ratio": speedup["candidate"] / speedup["reference"],
                         "efficiency_ratio_4": efficiency}
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--dataset", type=Path)
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--candidate-first", action="store_true")
    parser.add_argument("--single-first", action="store_true")
    parser.add_argument("--plan-only", action="store_true")
    parser.add_argument("--validate-only", action="store_true")
    args = parser.parse_args()
    order = (1, 4) if args.single_first else (4, 1)
    if args.plan_only and not args.validate_only:
        print(json.dumps([plan.request_plan(scaling_workers=n) for n in order], indent=2))
        return 0
    if not args.out or not args.dataset:
        parser.error("use tests/scaling-trial NEW_OUT [--submission DIR]")
    out, dataset = args.out.resolve(), args.dataset.resolve()
    submission = args.submission.resolve() if args.submission else None
    paths = [out, dataset.parent, TESTS.parent] + ([submission] if submission else [])
    if any(x.is_relative_to(y) for i, x in enumerate(paths) for j, y in enumerate(paths) if i != j):
        parser.error("output, assets, evaluator and submission must be disjoint")
    if submission and not submission.is_dir():
        parser.error("missing submission directory")
    if args.validate_only:
        return 0
    reference = out / "reference"
    roles = [("reference", reference), ("candidate", submission or reference)]
    report = {"format": "x3-scaling-trial-v1", "self_comparison": not submission, "arms": {}, "sources": {}}
    try:
        for role, source in (reversed(roles) if args.candidate_first else roles):
            digest = report["sources"][role] = grader.source_digest(source)
            for workers in order:
                report["arms"][f"{role}-{workers}"] = collect(out, dataset, source, digest, role, workers)
        report["comparison"] = compare(report["arms"])
    except (Exception, Stopped) as error:
        report["unavailable"] = f"{type(error).__name__}: {error}"
    grader.write_json(out / "scaling-trial.json", report)
    return int("unavailable" in report)


if __name__ == "__main__":
    raise SystemExit(main())
