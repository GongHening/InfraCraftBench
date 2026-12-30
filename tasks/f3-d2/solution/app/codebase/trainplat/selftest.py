# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Behavioural self-test of the platform pieces that need no training run.

It exercises the job-file parser, the store with its fencing, what a killed worker leaves behind in
the checkpoint directory, damaged checkpoints, the start of a worker with the capture of its output,
and, when a runner is deployed, the error paths of API and CLI.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from . import ckpt, processes, rundir, spec
from .registry import Registry
from .store import Fenced, Store


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def raises(kind, action) -> bool:
    try:
        action()
    except kind:
        return True
    return False


def job(**changes):
    value = {"name": "selftest", "tenant": "default", "team": "default", "script": "/opt/idd/train/train.py",
             "args": [], "world_size": 1, "max_steps": 10, "seed": 1,
             "checkpoint": {"interval_steps": 5, "keep_last": 2}, "on_checkpoint_error": "retry",
             "priority": 0, "data": "corpus-v1"}
    value.update(changes)
    return value


def test_spec():
    check(spec.parse(json.dumps(job())) == job(), "valid JSON job rejected")
    for bad in (job(world_size=2), job(max_steps=True), job(extra=1), {k: v for k, v in job().items() if k != "seed"}):
        check(raises(spec.InvalidSpec, lambda: spec.parse(json.dumps(bad))), "invalid job accepted: " + json.dumps(bad))
    for text in ("{broken", "name: a\nname: b\n", '{"name": "a", "name": "b"}'):
        check(raises(spec.InvalidSpec, lambda: spec.parse(text)), "malformed job accepted: " + text)


def test_store():
    store = Store()
    store.submit("job-a", job())
    check(store.begin_attempt("job-a", "a1"), "a waiting job does not begin")
    check(not store.begin_attempt("job-a", "a2"), "a running job began a second time")
    metrics = {"loss_global": 1.5, "loss_rank": 1.5, "lr": 3e-4}
    store.log_step("job-a", "a1", 0, metrics, 0.25)
    check(store.begin_attempt("job-a", "a2", "worker_killed"), "a lost attempt is not replaced")
    check(raises(Fenced, lambda: store.log_step("job-a", "a1", 1, metrics, 0.25)), "a replaced attempt still writes")
    store.log_step("job-a", "a2", 0, {**metrics, "eval_loss": 9.0}, 0.5)
    page = store.metrics("job-a", 0, 10)
    check(len(page["items"]) == 1 and page["items"][0]["attempt_id"] == "a2" and page["next_step"] is None,
          "the last attempt does not replace the metric row")
    first, second = store.events("job-a", -1, 2), store.events("job-a", 1, 2)
    check([e["type"] for e in first["items"]] == ["submitted", "running"] and first["next_seq"] == 1, "event paging")
    check([e["type"] for e in second["items"]] == ["restart"] and second["next_seq"] is None, "event paging")


def test_checkpoints(root: Path):
    store, payloads = Store(), {name: name.encode() * 500 for name in ckpt.SHARDS}
    store.submit("job-b", job())
    store.begin_attempt("job-b", "b1")
    before = Registry(store, "job-b", "b1", keep_last=2)
    check(before.recover() is None, "a new job has a checkpoint")
    for step in (4, 9):
        before.commit(step, ckpt.publish("job-b", "b1", step, payloads))
    # A worker killed after it published step 14 and before it recorded that, with work of its own unfinished.
    ckpt.publish("job-b", "b1", 14, payloads)
    (root / "ckpt/job-b/.staging-19-b1").mkdir()
    store.begin_attempt("job-b", "b2", "worker_killed")
    after = Registry(store, "job-b", "b2", keep_last=2)
    check(after.recover() == 14, "the newest publication is not the restore source")
    after.retain()
    check([(row["step"], row["attempt_id"]) for row in store.checkpoints("job-b")] == [(9, "b1"), (14, "b1")],
          "the records do not match what the killed worker published")
    check(sorted(path.name for path in (root / "ckpt/job-b").iterdir()) == ["14", "9"], "leftovers in the job directory")
    after.rewind(9)
    after.commit(14, ckpt.publish("job-b", "b2", 14, payloads))
    check([(row["step"], row["attempt_id"]) for row in store.checkpoints("job-b")] == [(9, "b1"), (14, "b2")],
          "a job that went back to an older checkpoint cannot write the next one again")
    for step, name, fallback in ((14, "manifest.json", 9), (9, "optim.safetensors", None)):
        with open(ckpt.directory("job-b", step) / name, "r+b") as stream:
            stream.write(b"\x00")
        check(after.recover() == fallback, f"wrong fallback after damage to {name}")
    kinds = [event["type"] for event in store.events("job-b", -1, 100)["items"]]
    check(kinds.count("checkpoint_committed") == 4 and kinds.count("checkpoint_corrupt") == 2 and
          not store.checkpoints("job-b"), "events and records of the damaged checkpoints")


def test_processes():
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    name = processes.name_of(child.pid)
    check(processes.running(name) and not processes.running(name + "0"), "a process is not told from another one")
    processes.end(name)
    check(not processes.running(name) and child.wait(timeout=10) == -signal.SIGKILL, "a process was not ended")


def test_worker_start():
    """A worker that was not put on record ends without training, and the pump stores what is printed."""
    (out_read, out_write), (err_read, err_write), (gate_read, gate_write) = os.pipe(), os.pipe(), os.pipe()
    pump = processes.spawn("logpump", "job-a", str(out_read), str(err_read), pass_fds=(out_read, err_read))
    stage = subprocess.Popen([sys.executable, "-I", "-B", str(processes.CODEBASE / "trainplat/stage.py"), "job.json",
                              str(gate_read)], pass_fds=(gate_read,), stdout=out_write, stderr=err_write)
    for fd in (out_read, err_read, gate_read, gate_write):
        os.close(fd)
    check(stage.wait(timeout=30) == 1, "a worker that is not on record went on")
    os.write(out_write, b"caf\xc3")                       # half a character
    time.sleep(0.2)
    os.write(out_write, b"\xa9\n")
    os.write(err_write, b"warning\n")
    os.close(out_write)
    os.close(err_write)
    check(pump.wait(timeout=30) == 0, "the log pump failed")
    items = Store().logs("job-a", -1, 100)["items"]
    printed = {stream: "".join(i["text"] for i in items if i["stream"] == stream) for stream in ("stdout", "stderr")}
    check(printed == {"stdout": "caf\u00e9\n", "stderr": "warning\n"}, "captured output: " + json.dumps(printed))
    check(all(a["offset"] < b["offset"] for a, b in zip(items, items[1:])), "log offsets do not increase")


def test_deployment() -> bool:
    if not processes.running(rundir.read("runner").get("process")):
        return False
    cli = [sys.executable, "-B", str(processes.CODEBASE / "trainctl")]
    for arguments, code, name in ((["status", "no-such-job", "--json"], 3, "NOT_FOUND"),
                                  (["bogus", "--json"], 2, "INVALID_ARGUMENT"),
                                  (["resume", "no-such-job", "--json"], 3, "NOT_FOUND")):
        done = subprocess.run(cli + arguments, capture_output=True, text=True, timeout=60)
        check(done.returncode == code and json.loads(done.stderr)["error"]["code"] == name and done.stdout == "",
              "CLI error path: " + " ".join(arguments))
    return True


def main() -> int:
    deployed = test_deployment()
    test_spec()
    test_processes()
    with tempfile.TemporaryDirectory(dir=os.environ.get("IDD_TMP_DIR")) as scratch:
        # A data volume of its own; the processes started below inherit this environment.
        os.environ.update(IDD_DATA_DIR=scratch, IDD_CKPT_ROOT=scratch + "/ckpt")
        Store.create()
        test_store()
        test_checkpoints(Path(scratch))
        test_worker_start()
    print(json.dumps({"selftest": "passed", "deployment_checked": deployed}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
