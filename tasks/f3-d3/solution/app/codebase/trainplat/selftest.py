# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Behavioural self-test of the platform pieces that need no training run.

It exercises the job-file parser, a checkpoint transaction with verification, corruption and
quarantine, the durable store, and, when a runner is deployed, its API and CLI error paths.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def job(**changes):
    value = {"name": "selftest", "tenant": "default", "team": "default", "script": "/opt/idd/train/train.py",
             "args": [], "world_size": 1, "max_steps": 10, "seed": 1,
             "checkpoint": {"interval_steps": 5, "keep_last": 2}, "on_checkpoint_error": "retry",
             "priority": 0, "data": "corpus-v1"}
    value.update(changes)
    return value


def test_spec():
    from trainplat import spec
    check(spec.parse(json.dumps(job())) == job(), "valid JSON job rejected")
    for world in (1, 2, 4, 8):
        check(spec.parse(json.dumps(job(world_size=world)))["world_size"] == world, "valid world size rejected")
    for bad in (job(world_size=3), job(max_steps=True), job(extra=1), {k: v for k, v in job().items() if k != "seed"}):
        try:
            spec.parse(json.dumps(bad))
        except spec.InvalidSpec:
            continue
        raise AssertionError("invalid job accepted: " + json.dumps(bad))
    for text in ("{broken", "name: a\nname: b\n", '{"name": "a", "name": "b"}'):
        try:
            spec.parse(text)
        except spec.InvalidSpec:
            continue
        raise AssertionError("malformed job accepted")


def test_checkpoints_and_store(root: Path):
    os.environ.update(IDD_DATA_DIR=str(root), IDD_CKPT_ROOT=str(root / "ckpt"))
    from trainplat import ckpt
    from trainplat.store import Store
    store = Store()
    store.submit("job-a", job())
    check(store.transition("job-a", "RUNNING", event="running", expect=("PENDING",), attempt_id="a1"), "no transition")
    check(not store.transition("job-a", "RUNNING", expect=("PENDING",)), "transition ignored its precondition")
    payloads = {"model.safetensors": b"m" * 5000, "optim.safetensors": b"o" * 7000, "extra.json": b"{}"}
    for step in (4, 9):
        digest = ckpt.publish("job-a", "a1", step, 4, payloads, lambda: None)
        check(store.record_commit("job-a", "a1", step, digest), "commit not recorded")
        check(not store.record_commit("job-a", "a1", step, digest), "commit recorded twice")
    check([s for s, _ in ckpt.committed_dirs("job-a")] == [9, 4], "committed list")
    check(not list((root / "ckpt/job-a").glob(".staging-*")), "staging directory left behind")
    ckpt.verify(root / "ckpt/job-a/9", "job-a", 9)
    with open(root / "ckpt/job-a/9/optim.safetensors", "r+b") as stream:
        stream.seek(100)
        stream.write(b"X")
    try:
        ckpt.verify(root / "ckpt/job-a/9", "job-a", 9)
        raise AssertionError("corruption not detected")
    except ckpt.Corrupt:
        pass
    ckpt.quarantine("job-a", 9, "a1")
    check([s for s, _ in ckpt.committed_dirs("job-a")] == [4], "quarantined checkpoint still committed")
    store.log_step("job-a", "a1", 0, {"loss_global": 1.5, "loss_rank": 1.5, "lr": 3e-4}, 0.25)
    store.log_step("job-a", "a2", 0, {"loss_global": 2.5, "loss_rank": 2.5, "lr": 3e-4, "eval_loss": 9.0}, 0.5)
    page = store.metrics("job-a", 0, 10)
    check(len(page["items"]) == 1 and page["items"][0]["attempt_id"] == "a2" and page["next_step"] is None,
          "the last attempt does not replace the metric row")
    events = store.events("job-a", -1, 2)
    check([e["seq"] for e in events["items"]] == [0, 1] and events["next_seq"] == 1, "event paging")


def test_deployment(codebase: Path):
    endpoints = Path(os.environ.get("IDD_DATA_DIR", "/data")) / "run" / "endpoints.json"
    if os.environ.get("IDD_NODE_ROLE") == "worker" or not endpoints.is_file():
        return False
    cli = [sys.executable, "-B", str(codebase / "trainctl")]
    for arguments, code, name in ((["status", "no-such-job", "--json"], 3, "NOT_FOUND"),
                                  (["bogus", "--json"], 2, "INVALID_ARGUMENT"),
                                  (["resume", "no-such-job", "--json"], 3, "NOT_FOUND")):
        done = subprocess.run(cli + arguments, capture_output=True, text=True, timeout=60)
        check(done.returncode == code and json.loads(done.stderr)["error"]["code"] == name and done.stdout == "",
              "CLI error path: " + " ".join(arguments))
    return True


def main() -> int:
    codebase = Path(__file__).resolve().parent.parent
    saved = dict(os.environ)
    test_spec()
    deployed = test_deployment(codebase)
    with tempfile.TemporaryDirectory(dir=os.environ.get("IDD_TMP_DIR")) as scratch:
        test_checkpoints_and_store(Path(scratch))
    os.environ.clear()
    os.environ.update(saved)
    print(json.dumps({"selftest": "passed", "deployment_checked": deployed}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
