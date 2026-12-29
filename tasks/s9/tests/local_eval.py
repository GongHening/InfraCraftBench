"""Run the authored local plans against the offline participant container."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
from pathlib import Path
import socket
import shutil
import sys
import threading
import time

args = argparse.ArgumentParser()
args.add_argument("--out", type=Path, required=True)
args.add_argument("--built", type=Path, required=True)
args.add_argument("--grader", type=Path, required=True)
args.add_argument("--plan")
args = args.parse_args()
sys.path.insert(0, str(args.grader))
import cluster
import grader
import scenarios
from common import SEEDS

UID_BASE = 23000
case = threading.local()
sys.path.insert(0, "/opt/cb-runner")
from cb_sandbox import Processes

participant = Processes(lambda: case.uid)
participant.install(cluster)
cluster.HERE = "/opt/loader"
OriginalCluster = cluster.Cluster
original_execute = scenarios.execute
original_rollout = scenarios.Run.rollout
port_lock = threading.Lock()
ports = iter(range(18000, 30000))


def free_port():
    # Keep independently reserved participant ports out of the kernel's
    # ephemeral range used by the evaluator's 0-bound proxy listeners.
    with port_lock:
        for port in ports:
            with socket.socket() as test:
                try:
                    test.bind(("127.0.0.1", port))
                    return port
                except OSError:
                    continue
    raise RuntimeError("local evaluator out of reserved TCP ports")


class LocalCluster(OriginalCluster):
    def __init__(self, build, work, env, *argv, **kwargs):
        env = dict(env)
        super().__init__(build, work, env, *argv, **kwargs)
        os.chmod(work, 0o755)
        # Participant state and JUnit are writable. The state dir is also
        # where deploy.sh owns its local pid and log files.
        for folder in ("cache", "origin", "controller", "state", "tmp"):
            path = Path(work) / folder
            path.mkdir(exist_ok=True)
            for item in [path, *path.rglob("*")]:
                os.chown(item, case.uid, case.uid)
        os.chown(self.token_file, case.uid, case.uid)
        # Run.selftest writes the JUnit file into work rather than logs.
        # Create it only just before running selftest, see run_selftest.
        env.update(HOME=str(Path(work) / "tmp"), TMPDIR=str(Path(work) / "tmp"))

    def pid(self, ident):
        pid = super().pid(ident)
        if pid is None or pid <= 1:
            return None
        try:
            participant.status(pid)
            return pid
        except ProcessLookupError:
            return None


def run_selftest(argv, cwd, env, log, timeout):
    if "selftest.sh" in argv and "--out" in argv:
        path = Path(argv[argv.index("--out") + 1])
        path.touch()
        os.chown(path, case.uid, case.uid, follow_symlinks=False)
        env = dict(env, HOME=str(path.parent / "tmp"), TMPDIR=str(path.parent / "tmp"))
    return cluster.run(argv, cwd, env, log, timeout)


def sample(url):
    for _ in range(3):
        status, raw, _ = cluster.sample_get(url, timeout=2)
        if status is not None:
            break
    return status, raw


def observed_rollout(run, label, *argv, **kwargs):
    info = original_rollout(run, label, *argv, **kwargs)
    # The asynchronous observer can miss a terminal transition when a
    # rollout driver returns and immediately tears down the scenario.
    # Take an independent controller sample. Keep a minimum post-terminal tail
    # for duplicate-delivery observations even when all events arrived quickly.
    if run.observer is not None and info.get("id") and info.get("terminal_t") is not None:
        now = run.clock.now()
        url = run.cluster.controller + "/v1/rollouts/" + info["id"]
        status, raw = sample(url)
        if status is not None:
            with run.observer.lock:
                run.observer.controller.append(dict(t=now, t_done=run.clock.now(), rollout=info["id"],
                                                    status=status, body=cluster.as_object(raw)))
        # A terminal poll can race the periodic active-root observer. Read
        # each authoritative node endpoint before starting the next rollout
        # or tearing down the just-completed scenario.
        for node in run.cluster.ids:
            sampled = run.clock.now()
            status, body = sample(f"{run.cluster.node(node)}/v1/models/{scenarios.MODEL_LOCAL}/active")
            if status is None:
                continue
            active = cluster.as_object(body) if status == 200 else {}
            with run.observer.lock:
                run.observer.active.append(dict(t=sampled, node=node, status=status,
                                                root=active.get("root"), previous_root=active.get("previous_root")))
        if label == "r2" and run.plan in ("basic", "hostile", "canary-fail", "abort"):
            wait = info["terminal_t"] + 10.1 - run.clock.now()
            if wait > 0:
                time.sleep(wait)
    return info


def execute(ctx, seed, plan):
    case.uid = UID_BASE + SEEDS.index(seed) * len(scenarios.PLANS) + scenarios.PLANS.index(plan)
    try:
        observation = original_execute(ctx, seed, plan)
    finally:
        del case.uid
    # Keep authored logs, trusted probes and snapshots. Cached corpus itself
    # is regenerated per plan and can consume several gigabytes concurrently.
    work = Path(ctx.work) / "local" / str(seed) / plan
    for name in ("origin", "controller", "cache", "tmp"):
        shutil.rmtree(work / name, ignore_errors=True)
    return observation


scenarios.Cluster = LocalCluster
scenarios.run_command = run_selftest
scenarios.Run.rollout = observed_rollout
scenarios.execute = execute
cluster.free_port = free_port
args.out.mkdir(exist_ok=True)
nonce = (args.out / "local-corpus-key").read_bytes()
if len(nonce) != 32:
    raise ValueError("invalid private local corpus key")
ctx = grader.Context(args.built, args.out, nonce)
ctx.work = Path("/candidate")
ctx.env = grader.scrubbed_env(ctx.work)
ctx.build = str(args.built)
checks = json.loads((args.grader / "checks.json").read_text())
definitions = {c["id"]: c for c in checks}
rows = {}


def with_seeds(cid, per_seed):
    observations = [{"seed": s, "status": per_seed[s][0], "detail": per_seed[s][1]}
                    for s in definitions[cid]["seeds"]]
    rows[cid] = {"id": cid, "gate": definitions[cid]["gate"],
                 "status": grader.reduce([s["status"] for s in observations]), "seeds": observations,
                 "detail": "Authored local observations under local/."}
    (args.out / "checks.tmp").write_text(json.dumps(list(rows.values()), indent=2))
    (args.out / "checks.tmp").replace(args.out / "checks.json")


local = [c for c in checks if grader.entry(c)[0] == "local_checks"]
seeds = sorted({seed for check in local for seed in check["seeds"]})
plans = scenarios.PLANS if args.plan is None else args.plan.split(",")
with ThreadPoolExecutor(max_workers=6) as pool:
    jobs = {pool.submit(scenarios.execute, ctx, seed, plan): (seed, plan) for seed in seeds for plan in plans}
    for future in as_completed(jobs):
        seed, plan = jobs[future]
        try:
            ctx.local[(seed, plan)] = future.result()
        except Exception as exc:  # noqa: BLE001 - the other plans still get their verdict
            ctx.local[(seed, plan)] = {"plan": plan, "seed": seed, "infra": f"plan runner: {type(exc).__name__}: {exc}"}
        (args.out / "local-progress.json").write_text(json.dumps(sorted(f"{s}:{p}" for s, p in ctx.local)))
for check in local:
    predicate = getattr(grader.local_checks, grader.entry(check)[1])
    per_seed = {seed: grader.run_predicate(predicate, ctx, seed) for seed in check["seeds"]}
    with_seeds(check["id"], per_seed)
