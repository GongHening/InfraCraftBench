#!/usr/bin/env python3
"""S2 standalone evaluator; run only inside the benchmark evaluator sandbox."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

import evidence
import predicates
import sdk_checks

ROOT = Path(__file__).resolve().parent
IGNORED = {".git", ".idd-build", "target", "__pycache__", ".pytest_cache"}


class InvalidSubmission(ValueError):
    """A source-tree violation established before participant execution."""


def source_digest(root):
    digest = hashlib.sha256()
    for file in sorted(root.rglob("*")):
        relative = file.relative_to(root)
        if any(part in IGNORED for part in relative.parts):
            continue
        if file.is_symlink():
            raise InvalidSubmission("source symlink: " + str(relative))
        if file.is_dir():
            continue
        if not file.is_file():
            raise InvalidSubmission("source special file: " + str(relative))
        digest.update(relative.as_posix().encode()+b"\0"+hashlib.sha256(file.read_bytes()).digest()+b"\n")
    return digest.hexdigest()


def environment(work):
    allowed = ("PATH", "HOME", "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "LD_LIBRARY_PATH")
    env = {k:os.environ[k] for k in allowed if k in os.environ}
    for name in ("tmp","go-cache"):
        (work/name).mkdir()
    env.update(GOPROXY="off", GOSUMDB="off", CARGO_NET_OFFLINE="true", GOCACHE=str(work/"go-cache"), TMPDIR=str(work/"tmp"))
    return env


def command(argv, cwd, env, log, timeout):
    with log.open("wb") as stream:
        process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=stream,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
            return 124


def reduction(rows):
    # Timing is reported independently. An observed functional failure in any
    # cohort must survive a pass from another applicable case.
    if any(r["status"] == "FAIL" for r in rows):
        return "FAIL"
    return "PASS" if rows and all(r["status"] == "PASS" for r in rows) else "INCONCLUSIVE"


def topology_checks(args, source_hash, record, save):
    """Judge every predicate on the signed capture, each one on its own."""
    try:
        runs, failure = evidence.load(args.topology_evidence, args.evidence_key_file, source_hash)
    except Exception as error:
        runs, failure = {}, None
        reason = f"no usable capture: {type(error).__name__}: {error}"
    else:
        reason = "required plan/seed evidence missing" if failure is None else f"platform not deployed: {failure}"
    views = {}
    for key, run in runs.items():
        try:
            gaps = evidence.validate(run)
            # Every predicate reads the same authenticated topology.
            # Decode and index it once, before evaluating the checks.
            views[key] = predicates.View(run), gaps
        except Exception as error:
            views[key] = f"unusable capture: {type(error).__name__}: {error}"
    for identifier in predicates.PREDICATES:
        rows = []
        for plan in ("larger-burst", "gray-link") if identifier == "S2-DIAG-001" else evidence.PLANS:
            for seed in evidence.SEEDS:
                view = views.get((plan, seed), reason)
                if isinstance(view, str):
                    # Without a deployment the other checks saw nothing. Deploying is the subject of this one.
                    state = "FAIL" if failure is not None and identifier == "S2-REG-001" else "INCONCLUSIVE"
                    detail = view
                else:
                    state, detail = predicates.judge(identifier, *view)
                rows.append(dict(plan=plan, seed=seed, status=state, detail=detail))
        record(identifier, reduction(rows), rows)
        save()


def main():
    if not __debug__:
        raise SystemExit("Python -O is unsupported: assertions are evaluator predicates.")
    parser = argparse.ArgumentParser()
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--topology-evidence", type=Path)
    parser.add_argument("--evidence-key-file", type=Path)
    args = parser.parse_args()
    source, out = args.submission.resolve(strict=True), args.out.resolve()
    if out == source or source in out.parents:
        parser.error("output must be outside the participant tree")
    for path in (args.topology_evidence,args.evidence_key_file):
        if path is not None and (path.resolve() == source or source in path.resolve().parents):
            parser.error("evaluator evidence and key must not come from the participant tree")
    if out.exists() and any(out.iterdir()):
        parser.error("output must be absent or empty")
    out.mkdir(parents=True,exist_ok=True)
    checks = json.loads((ROOT/"checks.json").read_text())
    records = {c["id"]:dict(id=c["id"],requirements=c["requirements"],gate=c["gate"],status="INCONCLUSIVE",detail="not executed") for c in checks}
    def record(identifier,status,detail):
        records[identifier].update(status=status,detail=detail)
    def incomplete_pending(detail):
        for identifier in records:
            if records[identifier]["detail"] == "not executed":
                record(identifier,"INCONCLUSIVE",detail)
    start = time.monotonic()
    source_hash = None
    oracle_hash = None
    build = "not_run"
    def save():
        """Written after every step: a stop of this container keeps the results so far."""
        gates = [r for r in records.values() if r["gate"]]
        status = reduction(gates)
        success = status == "PASS"
        result = dict(schema="infracraftbench-standalone-result-v1",task="S2",version="1.0.0-dev",source_sha256=source_hash,
                      oracle_sha256=oracle_hash,status=status,success=success,release_eligible=False,
                      acceptance="development-suite-complete" if success else "not-accepted",build=build,
                      release_blockers=["Standalone results do not certify the runtime or image.",
                                        "The synthetic workload provides no production trace or independent realism assessment.",
                                        "The report does not establish cross-language calibration."],
                      gate={s:sum(r["status"] == s for r in gates) for s in ("PASS","FAIL","BLOCKED","INCONCLUSIVE")},
                      elapsed_s=time.monotonic()-start,checks=list(records.values()))
        (out/"result.json.tmp").write_text(json.dumps(result,indent=2,allow_nan=False)+"\n")
        (out/"result.json.tmp").replace(out/"result.json")
        return result
    try:
        oracle_hash = evidence.oracle_digest()
        missing = [name for name in ("bash","go","cargo","rustc","cc","ar","tsc","node","python3") if shutil.which(name) is None]
        missing += [path for path in ("/opt/infracraftbench/lib/libsimaccel.so","/opt/infracraftbench/lib/libsimtok.so","/opt/infracraftbench/share/simtok-v0.merges") if not Path(path).is_file()]
        if missing:
            raise evidence.Missing("unprovisioned build prerequisites: " + ", ".join(missing))
        source_hash = source_digest(source)
        work = out/"work"
        work.mkdir()
        clean = work/"submission"
        env = environment(work)
        shutil.copytree(source,clean,ignore=shutil.ignore_patterns(*IGNORED))
        rc = command(["bash","deploy.sh","build"],clean,env,out/"build.log",1200)
        artifacts = ["bin/engine","bin/gateway","bin/ledger-export","sdk/python/sdk-testee","sdk/typescript/sdk-testee","sdk/python/sdk-load","sdk/typescript/sdk-load"]
        absent = [name for name in artifacts if not (clean/".idd-build"/name).is_file() or not os.access(clean/".idd-build"/name,os.X_OK)]
        build = "ok" if rc == 0 and not absent else "failed"
        record("S2-BLD-001","PASS" if build == "ok" else "FAIL",dict(exit_code=rc,missing_artifacts=absent,log="build.log"))
        save()
        if build != "ok":
            for identifier in sdk_checks.IDS:
                record(identifier,"BLOCKED","offline build failed")
        else:
            collected = {identifier:[] for identifier in sdk_checks.IDS}
            for seed in evidence.SEEDS:
                try:
                    directory = out/"sdk"/str(seed)
                    directory.mkdir(parents=True)
                    results = sdk_checks.run(clean,directory,env,seed)
                except Exception as error:
                    # Participant protocol/behavior failures are returned by the
                    # matrix; escaping exceptions belong to its local facility.
                    results = {identifier:dict(status="INCONCLUSIVE",detail="SDK collection unavailable: " + type(error).__name__ + ": " + str(error)) for identifier in sdk_checks.IDS}
                for identifier in collected:
                    value = results.get(identifier,dict(status="INCONCLUSIVE",detail="SDK result missing"))
                    collected[identifier].append(dict(seed=seed,**value))
            for identifier,rows in collected.items():
                record(identifier,reduction(rows),rows)
        save()
        topology_checks(args,source_hash,record,save)
    except evidence.Missing as error:
        incomplete_pending(str(error))
    except InvalidSubmission as error:
        build = "failed"
        record("S2-BLD-001","FAIL",str(error))
        for identifier in records:
            if identifier != "S2-BLD-001" and records[identifier]["detail"] == "not executed":
                record(identifier,"BLOCKED","invalid submission source tree")
    except Exception as error:
        incomplete_pending("evaluator facility unavailable: " + type(error).__name__ + ": " + str(error))
    result = save()
    status = result["status"]
    print(json.dumps(dict(task="S2",status=status,success=result["success"],result=str(out/"result.json"),gate=result["gate"])))
    return 0 if status == "PASS" else 1 if status == "FAIL" else 2


if __name__ == "__main__":
    sys.exit(main())
