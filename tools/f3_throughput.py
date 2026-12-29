#!/usr/bin/env python3
"""Run paired, serial F3 training diagnostics on one prepared Linux host. No score is produced."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import shlex
import shutil
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
FORMAT = "f3-throughput-trial-v1"
# Reject schedule drift. The job itself comes from the locked plan, never the caller.
WORK = {
    "F3-D2": {"single-17": (1, 61)},
    "F3-D3": {"single-17-w1": (1, 41), "single-17-w2": (2, 41), "single-17-w4": (4, 61)},
}
GLOBAL_BATCH = 32


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode()).hexdigest()


def single_cases(request):
    """Select only the intact, no-fault cases from this task's original plan."""
    chosen = [p for p in request["cases"] if p["kind"] == "single"]
    expected = WORK[request["task"]]
    require([p["id"] for p in chosen] == list(expected), "unexpected single-case schedule")
    for p in chosen:
        job = p["job"]
        require(p["faults"] == [] and not p.get("actions") and job["seed"] == 17
                and (job["world_size"], job["max_steps"]) == expected[p["id"]]
                and job["data"] == "corpus-v1" and job["checkpoint"] == {"interval_steps": 10, "keep_last": 3},
                "unexpected workload for " + p["id"])
    return chosen


def timestamp(value):
    require(type(value) is int and value > 0, "missing or invalid monotonic timestamp")
    return value


def measure(plan, case, audit):
    """Only called after independent replay and checkpoint verification in the frozen evaluator."""
    job = plan["job"]
    world, steps = job["world_size"], job["max_steps"]
    require(case["id"] == plan["id"] and digest(case["config"]) == digest(job)
            and case["outcome"] == "collected" and case.get("kind", "single") == "single",
            "case identity or configuration differs from the plan")
    require(case["faults"] == [] and case["recoveries"] == [] and not case.get("operations")
            and not case.get("driver_retry") and not case.get("stage_failures"),
            "disturbed training case")
    attempts = case["attempts"]
    require(len(attempts) == world and len({a["attempt_id"] for a in attempts}) == 1
            and all(a["restore_step"] is None for a in attempts), "expected one fresh cohort")
    cohort = attempts[0]["attempt_id"]
    starts = []
    last_step = 0
    for rank in range(world):
        rows = [row for row in audit if row["record"]["rank"] == rank]
        require(rows and rows[0]["record"]["event"] == "process_start"
                and rows[-1]["record"]["event"] == "process_end"
                and rows[-1]["record"]["next_step"] == steps, "incomplete process audit")
        events = []
        for row in rows:
            record = row["record"]
            require(record["attempt_id"] == cohort and record["job_id"] == case["job_id"]
                    and record["W"] == world and record["resumed_from_step"] is None
                    and record["skip_ranges"] == [], "unbound rank or skipped work")
            if record["event"] in ("step_begin", "step_end"):
                events.append((record["event"], record["step"]))
                if record["event"] == "step_begin" and record["step"] == 0:
                    starts.append(timestamp(row["at_ns"]))
                if record["event"] == "step_end" and record["step"] == steps - 1:
                    last_step = max(last_step, timestamp(row["at_ns"]))
        require(events == [(event, step) for step in range(steps) for event in ("step_begin", "step_end")],
                "missing, duplicate or out-of-order rank updates")

    # The last step_end precedes logging, checkpointing and finish(). Stop only when
    # the evaluator has observed success, durability and the absence of live workers.
    start = min(starts)
    history = case["status_history"]
    states = {"PENDING": 0, "RUNNING": 1, "SUCCEEDED": 2}
    require(all(row["value"]["state"] in states for row in history), "unexpected job transition")
    transitions = [states[row["value"]["state"]] for row in history]
    require(transitions == sorted(transitions) and 1 in transitions and 2 in transitions
            and all(row["value"]["job_id"] == case["job_id"] for row in history), "no clean completion")
    times = [timestamp(row["at_ns"]) for row in history]
    require(times == sorted(times), "status clock disorder")
    success = history[transitions.index(2)]
    end = success["at_ns"]
    durable = timestamp(case["final"]["durable_ns"])
    require(success["value"]["current_step"] == steps - 1 and success["live_worker_pids"] == []
            and start < last_step <= durable <= end, "premature success or invalid timing evidence")
    due = set(range(job["checkpoint"]["interval_steps"] - 1, steps, job["checkpoint"]["interval_steps"]))
    due.add(steps - 1)
    require(sorted(c["step"] for c in case["commits"]) == sorted(due)
            and all(start < timestamp(c["durable_ns"]) <= end for c in case["commits"]),
            "incomplete or late checkpoint schedule")
    return {"case": case["id"], "world_size": world, "seed": job["seed"], "steps": steps,
            "job_sha256": digest(job), "samples": steps * GLOBAL_BATCH,
            "first_step_ns": start, "last_step_end_ns": last_step, "final_durable_ns": durable,
            "success_ns": end, "elapsed_ns": end - start,
            "samples_per_second": steps * GLOBAL_BATCH * 1e9 / (end - start)}


def check_resources(task, deployment):
    """The trial skips unrelated deployment and fault probes, but keeps the allocation fixed."""
    require(deployment["build_exit_code"] == 0 and not deployment["escaped_pids"]
            and not deployment.get("resource_errors"), "unverified deployment")
    single = task == "F3-D2"
    limits = {"platform": 2} if single else {"controller": 2, **{f"worker-{r}": 1 for r in range(4)}}
    nodes = {"platform": deployment["resources"]} if single else deployment["resources"]
    require(set(nodes) == set(limits) and (single or deployment["shared_peak_bytes"] <= 2 << 30),
            "wrong topology or shared volume usage")
    for node, row in nodes.items():
        require(row["cpu_max_period"] > 0 and row["cpu_max_quota"] == limits[node] * row["cpu_max_period"]
                and row["memory_oom_kills"] == 0 and row["memory_peak_bytes"] <= (8 if single else 4) << 30
                and row["data_peak_bytes"] <= (32 if single else 4) << 30 and row["tmp_peak_bytes"] <= 1 << 30,
                f"resource limits differ on {node}")


def collect(evidence, verify, out, infrastructure):
    """Native grader callback. Never enter the regular scoring loop or emit a result.json."""
    require(not infrastructure, f"unusable trial evidence: {infrastructure[:1]}")
    task = evidence.base.parents[2].name.upper()
    planned = single_cases({"task": task, "cases": list(evidence.expected.values())})
    evidence.expected = {p["id"]: p for p in planned}
    capture = evidence.runtime()
    require([row["id"] for row in capture["cases"]] == list(evidence.expected), "case coverage mismatch")
    env = capture["environment"]
    require(all(env[k] is True for k in ("cgroup_isolated", "workload_readonly", "dataset_readonly")),
            "unverified workload isolation")
    check_resources(task, capture["deployment"])
    verify.check_immutable(evidence)
    verify.check_checkpoint(evidence)
    cases = list(evidence.all_cases("single"))
    require(len(cases) == len(planned), "not every single case reached collection")
    if task == "F3-D2":
        # The full D2 predicate also needs a resumed job, absent by design here.
        files = json.loads((evidence.base / "task/immutable.json").read_text())["files"]
        verify._check_trajectory_case(evidence, cases[0], files)
        require(not evidence.owed and evidence.audit_timed(cases[0]), "incomplete D2 replay or clock evidence")
    else:
        for check in (verify.check_trajectory, verify.check_lifecycle, verify.check_gang, verify.check_ranks,
                      verify.check_crossrank_checkpoint, verify.check_distributed_metrics):
            check(evidence)
        require(not evidence.missing and not evidence.failed, "incomplete D3 verification")

    rows = []
    for p, case in zip(planned, cases):
        row = measure(p, case, evidence.audit(case))
        require(not rows or rows[-1]["success_ns"] < row["first_step_ns"], "overlapping trial jobs")
        row["audit_sha256"] = verify.sha256(evidence.path(case["audit_path"]))
        rows.append(row)
    report = {"format": FORMAT, "task": task, "diagnostic_only": True,
              "submission_sha256": capture["submission_sha256"], "runtime_sha256": digest(env["lock"]),
              "capture_sha256": verify.sha256(out / "capture/capture.json"), "measurements": rows}
    (out / "throughput.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    return 0


def pair(task, reference, candidate):
    """Require matching work, isolated intervals and the verified runtime on the two sides."""
    expected = WORK[task]
    previous = 0
    for side in (reference, candidate):
        require(side["format"] == FORMAT and side["task"] == task and side["diagnostic_only"] is True
                and side["runtime_sha256"] == reference["runtime_sha256"], "incompatible trial runtime")
        rows = side["measurements"]
        require([r["case"] for r in rows] == list(expected), "incompatible trial schedule")
        for row in rows:
            world, updates = expected[row["case"]]
            require((row["world_size"], row["steps"], row["seed"], row["samples"])
                    == (world, updates, 17, updates * GLOBAL_BATCH), "incompatible trial work")
            first, end = timestamp(row["first_step_ns"]), timestamp(row["success_ns"])
            require(previous < first < timestamp(row["last_step_end_ns"]) <= timestamp(row["final_durable_ns"]) <= end
                    and row["elapsed_ns"] == end - first
                    and row["samples_per_second"] == row["samples"] * 1e9 / (end - first),
                    "overlapping, invalid or inconsistent trial timing")
            previous = end
    comparisons = []
    for ref, sub in zip(reference["measurements"], candidate["measurements"]):
        require(ref["job_sha256"] == sub["job_sha256"], "different training jobs")
        comparisons.append({"case": ref["case"], "world_size": ref["world_size"], "samples": ref["samples"],
                            "reference_samples_per_second": ref["samples_per_second"],
                            "submission_samples_per_second": sub["samples_per_second"],
                            "submission_over_reference": ref["elapsed_ns"] / sub["elapsed_ns"]})
    return comparisons


def cpu_sets(task):
    # The adapter pins one worker per physical core. Reserve separate cores for observation.
    count = 2 if task == "F3-D2" else 6
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        siblings = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        cores.setdefault(siblings.read_text().strip(), cpu)
    available = list(cores.values())
    require(len(available) >= count + 2, f"trial needs {count + 2} available physical cores")
    return ",".join(map(str, available[:count])), ",".join(map(str, available[count:count + 2]))


def prepare(stage, task):
    """Use the project's pinned shared sources and release-image loader in an isolated export."""
    repo = stage / "repo"
    tests = Path("tasks") / task.lower() / "tests"
    # The F3 graders, whose digests are locked, import this module from grader/.
    (repo / "grader").mkdir(parents=True)
    shutil.copyfile(__file__, repo / "grader/f3_throughput.py")
    for name in ("tests", "solution", "environment/app"):
        rel = tests.parent / name
        shutil.copytree(ROOT / rel, repo / rel, ignore=shutil.ignore_patterns("__pycache__"))
    if (ROOT / "shared").is_dir():
        for name in ("cbtools", "grader"):
            shutil.copytree(ROOT / "shared" / name, repo / "shared" / name)
    else:
        subprocess.run([ROOT / "tools/image/stage-inputs", repo], cwd=ROOT, check=True)
    launcher = runpy.run_path(str(repo / "shared/grader/launch"))
    release = json.loads((repo / tests / "release.json").read_bytes())
    require(hashlib.sha256((repo / tests / "profile.json").read_bytes()).hexdigest()
            == release["profile_sha256"], "release/profile mismatch")
    env = launcher["release_environment"](release, os.environ)
    for key in ("PYTHONHOME", "PYTHONPATH", "CB_F3D2_WORK_ROOT"):
        env.pop(key, None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONNOUSERSITE"] = "1"
    engine = launcher["docker_command"]()
    env["CB_DOCKER"] = shlex.join(engine)
    images = {name: launcher["pull"](engine, release["repository"], release["platform"], image)
              for name, image in release["images"].items()}
    for key, name in release["image_environment"].items():
        env[key] = images[name]
    for name, variables in release.get("assets", {}).items():
        target = stage / name
        launcher["unpack"](engine, images[name], target)
        for key, rel in variables.items():
            env[key] = str(target / rel)
    return repo, env


def run_pair(task, submission, out):
    require(submission.is_dir() and not out.is_relative_to(submission)
            and not submission.is_relative_to(out), "submission and new output directory must be disjoint")
    task_root = ROOT / "tasks" / task.lower()
    require(not out.exists() and not out.is_relative_to(task_root), "choose a new output directory outside the task")
    roles, evaluator = cpu_sets(task)
    out.mkdir(parents=True, mode=0o700)
    reports = {}
    with tempfile.TemporaryDirectory(prefix=".trial-", dir=out) as work:
        repo, env = prepare(Path(work), task)
        tests = repo / "tasks" / task.lower() / "tests"
        if task == "F3-D3":
            # The native adapter retains raw audit, replay and storage evidence after the trial.
            (out / "raw").mkdir()
            env.update(CB_F3_D3_SCRATCH=str(out / "raw"), CB_F3_D3_EVALUATOR_CPUSET=evaluator)
        for side in ("reference", "submission"):
            directory = out / side
            cmd = [tests / "run", "--repo", repo, "--out", directory, "--throughput-trial", roles]
            if task == "F3-D2":
                cmd = ["taskset", "-c", evaluator, *cmd]
            if side == "submission":
                cmd.extend(["--submission", submission])
            env["CB_SINGLE_HOST_RUN"] = f"{task.lower()}-trial-{secrets.token_hex(8)}"
            subprocess.run(cmd, env=env, cwd=repo, check=True)
            report = json.loads((directory / "throughput.json").read_text())
            logs = directory / ("f3-d2" if task == "F3-D2" else "f3-d3-evidence")
            require(report["capture_sha256"] == (logs / "capture.sha256").read_text().split()[0],
                    "native capture digest mismatch")
            reports[side] = report
    comparisons = pair(task, reports["reference"], reports["submission"])
    report = {"format": FORMAT, "task": task, "diagnostic_only": True, "role_cpus": roles,
              "observer_cpus": evaluator, "comparisons": comparisons,
              "host_boot_sha256": hashlib.sha256(Path("/proc/sys/kernel/random/boot_id").read_bytes()).hexdigest(),
              **reports}
    (out / "throughput.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(out / "throughput.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task", required=True, choices=WORK)
    parser.add_argument("--submission", type=Path, required=True, help="complete participant application tree")
    parser.add_argument("--out", type=Path, required=True, help="new diagnostic directory")
    args = parser.parse_args()
    try:
        # Serialize both F3 variants, including both legs of a comparison, on this host.
        path = "/tmp/infracraftbench-f3-throughput.lock"
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CREAT | os.O_NOFOLLOW, 0o644), "rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            run_pair(args.task, args.submission.resolve(strict=True), args.out.resolve())
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        parser.exit(2, f"F3 trial unavailable: {error}\n")


if __name__ == "__main__":
    main()
