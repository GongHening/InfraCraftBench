"""Run native SDK and billing matrices against an offline participant container."""
import os
from pathlib import Path
import shutil
import sys
import tempfile

import billing_checks
import grader
import sdk_checks


def evaluate_local(native, source, env, out, merges):
    sys.path.insert(0, "/opt/cb-runner")
    from cb_sandbox import Processes

    Processes(65534).install(sdk_checks, billing_checks)
    env.update(HOME="/tmp", TMPDIR="/tmp", GOCACHE="/tmp/go-cache")
    sdk_matrix = {key: {} for key in sdk_checks.CHECKS}
    build = source / ".halyard-build"
    sdk_out = out / "sdk"
    sdk_out.mkdir()
    for seed in grader.SEEDS:
        state, detail = grader.outcome(sdk_checks.collect, build, sdk_out, env, seed, merges)
        for key in sdk_matrix:
            predicate = native.definitions[key]["entrypoint"].split(":")[1]
            sdk_matrix[key][seed] = (grader.outcome(getattr(sdk_checks, predicate), detail)
                                     if state == "PASS" else (state, detail))
    for key, seeds in sdk_matrix.items():
        native.record(key, None, "scripted SDK matrix per seed", seeds)
    bills = {}
    for seed in grader.SEEDS:
        with tempfile.TemporaryDirectory(prefix=f"s13-billing-{seed}-", dir="/candidate") as path:
            root = Path(path)
            root.chmod(0o755)
            owned = root / "billing-data"
            owned.mkdir()
            os.chown(owned, 65534, 65534)
            bills[seed] = grader.outcome(billing_checks.ingest, build, root, env, seed)
            for log in root.glob("billing-*.log"):
                shutil.copy(log, out / f"{seed}-{log.name}")
    native.record("S13-BIL-002", None, "local usage-event/2 replay with SIGKILL per seed", bills)
