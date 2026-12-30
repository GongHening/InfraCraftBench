"""Run the native suite of /grading against a separate participant container."""
import concurrent.futures
import os
import sys

sys.path.insert(0, "/grading")
import fast_crc
import grader
import local_checks
import recovery_checks
import sdk_checks

sys.path.insert(0, "/opt/cb-runner")
from cb_sandbox import Processes

fast_crc.install()
participant = 65534
CHECKS = {**local_checks.CHECKS, **recovery_checks.CHECKS}
_original_child_environment = grader.child_environment
_original_build = grader.build_stage


def child_environment(work):
    env = _original_child_environment(work)
    # Keep overrides and log names under an evaluator-owned parent.
    work.chmod(0o755)
    for name in ("tmp", "home", "go-cache", "go-path"):
        os.chown(work / name, participant, participant)
    return env


def build_stage(clean, env, out):
    for path in [clean, *clean.rglob("*")]:
        os.chown(path, participant, participant, follow_symlinks=False)
    return _original_build(clean, env, out)


def local_case(check_id, seed, clean, env, work, seeds):
    sink = local_checks.AlertSink() if check_id == "S5-SCR-001" else None
    name = f"{check_id.lower()}-{seed}"
    overrides = local_checks.overrides_for(check_id, sink.url if sink else "")
    deployment = local_checks.Deployment(clean, work, env, name, overrides)
    deployment.state.mkdir()
    os.chown(deployment.state, participant, participant)
    try:
        try:
            deployment.start()
        except (local_checks.Missing, TimeoutError) as exc:
            return "INCONCLUSIVE", f"local deployment observation unavailable: {exc}"
        except (local_checks.Violation, OSError, ValueError, KeyError) as exc:
            status = "FAIL" if check_id == "S5-REG-001" else "INCONCLUSIVE"
            return status, f"local deployment {name} failed to start: {exc}"
        case = local_checks.Context(deployment, seed, clean, env, work, check_id, seeds, sink)
        return grader.run_seeded(CHECKS[check_id], [(seed, case)])[seed]
    finally:
        try:
            deployment.stop()
        except Exception:
            pass
        if sink:
            sink.close()


def local_suite(recorder, clean, env, work):
    # A failed check that killed a meta process must never poison the next seed.
    seeds = tuple(grader.SEEDS)
    observed = {check: {} for check in grader.LOCAL_ORDER}
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        futures = {pool.submit(local_case, check, seed, clean, env, work, seeds): (check, seed)
                   for check in grader.LOCAL_ORDER for seed in seeds}
        for future in concurrent.futures.as_completed(futures):
            check, seed = futures[future]
            try:
                observed[check][seed] = future.result()
            except Exception as exc:
                observed[check][seed] = "VERIFIER_BUG", f"{type(exc).__name__}: {exc}"
            if len(observed[check]) == len(seeds):
                recorder.set(check, None, {"deployment": "fresh local cluster per seed"}, observed[check])


grader.child_environment = child_environment
grader.build_stage = build_stage
# recovery_checks starts and signals processes only through local_checks.
Processes(participant).install(grader, local_checks, sdk_checks)
raise SystemExit(grader.main(local_suite))
