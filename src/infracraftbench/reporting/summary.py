"""Summarize a set of trusted local InfraCraftBench submission runs, one per task.

Example: icb summarize --ranking weighted-v2 /var/tmp/cb/results/* > summary.json
Omit --ranking to report the verified binary-v3 scores alone.
A partial set reports provisional means only. Matching a receipt detects inconsistent
files but does not authenticate an untrusted party who can replace both files.
"""
import argparse
from hashlib import sha256
import json
import math
from pathlib import Path

from ..paths import task_order
from ..scoring.ranking import bind_weights, weighted_score
from ..scoring.replay import TASKS_DIR, read_run
from ..scoring.rubric import RUBRIC_VERSION, TASKS, parse_rubric, unique_keys

WEIGHTED_RANKING = "weighted-v2"


def stats(ids, runs, *, ranked=False):
    valid = [runs[t] for t in ids if t in runs]
    n = len(valid)
    passed = sum(r["status"] == "PASS" for r in valid)
    complete = n == len(ids)
    mean = math.fsum(r["partial_score"] for r in valid) / n if n else None
    # Rounding the sum can otherwise turn an arbitrarily close failure into a perfect mean.
    if passed < n and mean == 1:
        mean = math.nextafter(1.0, 0.0)
    means = {
        "strict_pass_rate": passed / len(valid) if valid else None,
        "mean_partial_score": mean,
    }
    if ranked:
        means["ranking_score"] = math.fsum(r["ranking_score"] for r in valid) / n if n else None
    return {
        "total_count": len(ids), "valid_count": n, "pass_count": passed, "complete": complete,
        "strict_valid_count": len(valid),
        **{key: value if complete else None for key, value in means.items()},
        "provisional": None if complete else means,
    }


def summarize(paths, *, ranking=None):
    if ranking not in (None, WEIGHTED_RANKING):
        raise ValueError(f"unknown ranking rule: {ranking}")
    # The published roster fixes the denominator even in a one-task checkout.
    raw_weights = Path(__file__).with_name("ranking.json").read_bytes()
    published = json.loads(raw_weights, object_pairs_hook=unique_keys)
    if not isinstance(published, dict):
        raise ValueError("invalid ranking weights")
    suite = sorted(set(TASKS) | set(published), key=task_order)
    ranked = ranking == WEIGHTED_RANKING
    runs = {}
    modes = {"x3_mode": None}  # Preserve the report field for partial submissions.
    for path in paths:
        try:
            task, outcomes, run, mode = read_run(path)
            if ranked:
                groups = parse_rubric((TASKS_DIR / task.lower() / "tests/rubric.json").read_bytes())
                weights = bind_weights(task, published[task], groups)
                run.update(weighted_score(weights, task, outcomes))
        except (ValueError, KeyError, TypeError, RecursionError, OSError, OverflowError, AttributeError) as error:
            raise ValueError(f"{path}: {error}") from error
        if task in runs:
            raise ValueError(f"duplicate task {task}. Supply exactly one run per task")
        runs[task] = run
        if mode is not None:
            modes[f"{task.lower()}_mode"] = mode
    overall = stats(suite, runs, ranked=ranked)
    if ranked:
        overall["ranking_rule"] = ranking
        overall["ranking_weights_sha256"] = sha256(raw_weights).hexdigest()
    return {
        **overall, "ranking_eligible": overall["complete"],
        "rubric_version": RUBRIC_VERSION, **modes,
        "missing_tasks": [t for t in suite if t not in runs],
        "strict_only_tasks": [],
        "groups": {g: stats([t for t in suite if t[0] == g], runs, ranked=ranked)
                   for g in "FSX"},
        "tasks": {t: runs[t] for t in suite if t in runs},
    }


def main(argv=None):
    parser = argparse.ArgumentParser(prog="icb summarize", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ranking", choices=[WEIGHTED_RANKING],
                        help="score individual checks, capability groups, performance and strict passes")
    parser.add_argument("paths", nargs="+", type=Path, metavar="DIR",
                        help="output directory of a submission run, or its result.json")
    args = parser.parse_args(argv)
    try:
        report = summarize(args.paths, ranking=args.ranking)
    except (ValueError, OSError) as error:
        parser.error(str(error))
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
