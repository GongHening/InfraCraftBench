# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Behavioural self-test of the platform. It needs neither PyTorch nor other nodes.

The first tests take single pieces: the job-file parser, the store with its fencing, what a killed cohort leaves
behind in the checkpoint directory, damaged checkpoints, and the slot of an agent. The last one runs the whole
platform on the loopback interface, a controller and two workers, with a stand-in for the training program. One
job goes through the loss of its controller, of a rank, and of a rank that stops without ending; another one is
cancelled and resumed.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time

from . import ckpt, processes, spec, web
from .agent import Refused, Slot, recorded
from .registry import Registry, listing
from .standin import advance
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


def wait_for(what: str, condition) -> None:
    """Return when a condition has become true. It is not while the controller cannot be asked."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if condition():
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise AssertionError("timed out while waiting for " + what)


def job(**changes):
    value = {"name": "selftest", "tenant": "default", "team": "default", "script": "/opt/idd/train/train.py",
             "args": [], "world_size": 2, "max_steps": 10, "seed": 1,
             "checkpoint": {"interval_steps": 5, "keep_last": 2}, "on_checkpoint_error": "retry",
             "priority": 0, "data": "corpus-v1"}
    value.update(changes)
    return value


def test_spec():
    for good in (job(), job(world_size=8)):
        check(spec.parse(json.dumps(good)) == good, "valid JSON job rejected")
    lines = [f"{key}: {json.dumps(value)}" for key, value in job().items() if key != "checkpoint"]
    lines += ["checkpoint:            # nested", "  interval_steps: 5", "  keep_last: 2"]
    check(spec.parse("\n".join(lines)) == job(), "valid YAML job rejected")
    for bad in (job(world_size=3), job(max_steps=True), job(extra=1), {k: v for k, v in job().items() if k != "seed"}):
        check(raises(spec.InvalidSpec, lambda: spec.parse(json.dumps(bad))), "invalid job accepted: " + json.dumps(bad))
    for text in ("{broken", "name: a\nname: b\n", '{"name": "a", "name": "b"}'):
        check(raises(spec.InvalidSpec, lambda: spec.parse(text)), "malformed job accepted: " + text)


def test_store():
    store = Store()
    store.submit("job-a", job())
    first = store.begin_attempt("job-a")
    check(first is not None and store.begin_attempt("job-a") is None, "a job does not begin exactly once")
    metrics = {"loss_global": 1.5, "loss_rank": 1.25, "lr": 3e-4}
    store.record_step("job-a", first["attempt_id"], 0, metrics, [0.25, 0.5], 1)
    second = store.begin_attempt("job-a", lost="worker_killed")
    check(second["number"] > first["number"], "the numbers of attempts do not increase")
    store.record_recovery("job-a", second["attempt_id"], None)
    check(raises(Fenced, lambda: store.record_step("job-a", first["attempt_id"], 1, metrics, [0.25, 0.5], 2)),
          "a replaced attempt still changes the record")
    store.record_step("job-a", second["attempt_id"], 0, {**metrics, "eval_loss": 9.0}, [0.5, 0.5], 3)
    page = store.metrics("job-a", 0, 10)
    check([row["attempt_id"] for row in page["items"]] == [second["attempt_id"]] and page["next_step"] is None,
          "the last attempt does not replace the metric row")
    store.decide("job-a", "CANCELLED")
    store.decide("job-a", "FAILED", {"code": "INTERNAL", "message": "too late"})
    check(store.begin_attempt("job-a", lost="worker_killed") is None, "a job goes on although its end was decided")
    store.conclude("job-a", second["attempt_id"], "SUCCEEDED")
    check(store.job("job-a")["state"] == "CANCELLED", "the first decision does not stand")
    check(store.resume("job-a"), "a cancelled job cannot be resumed")
    third = store.begin_attempt("job-a")
    check(third is not None, "a resumed job cannot start")
    store.record_recovery("job-a", third["attempt_id"], None)
    # The same restore point belongs to two different attempts, even across pages and connections.
    reader, events, after = Store(), [], -1
    while after is not None:
        page = reader.events("job-a", after, 2)
        events.extend(page["items"])
        after = page["next_seq"]
    kinds = [event["type"] for event in events]
    check(kinds == ["submitted", "running", "restart", "recovery", "cancelled", "resumed", "running", "recovery"],
          f"events {kinds}")
    check(events[2]["details"] == {"previous_attempt_id": first["attempt_id"], "reason": "worker_killed"},
          "restart lost the identity of the replaced attempt")
    recoveries = [event for event in events if event["type"] == "recovery"]
    check([event["attempt_id"] for event in recoveries] == [second["attempt_id"], third["attempt_id"]]
          and all(event["details"] == {"from_step": None, "next_step": 0} for event in recoveries),
          "recovery events do not identify both attempts")


def test_checkpoints():
    store, payloads = Store(), {name: name.encode() * 500 for name in ckpt.SHARDS}
    store.submit("job-b", job())
    before = store.begin_attempt("job-b")["attempt_id"]
    registry = Registry(store, "job-b", before, job())
    check(registry.source() is None, "a new job has a checkpoint")

    def publish(attempt_id, step, interrupt=None):
        def permit(number, renamed):
            if not renamed:
                store.publication("job-b", attempt_id, number, True)
            if interrupt == ("after" if renamed else "before"):
                raise InterruptedError
            if renamed:
                store.publication("job-b", attempt_id, number, False)

        return ckpt.publish("job-b", attempt_id, step, 2, payloads, permit)

    def records():
        return [(row["step"], row["attempt_id"]) for row in listing(store, store.job("job-b"))]

    for step in (4, 9):
        registry.commit(step, publish(before, step))
    # A cohort that was killed after rank zero had published step 14 and before this was on record, with work of
    # its own unfinished.
    publish(before, 14)
    (ckpt.job_dir("job-b") / f".staging-19-{before}").mkdir()
    registry.recover()
    registry.retain()
    check(records() == [(9, before), (14, before)], f"before relaunch {records()} are on record")
    entries = sorted(path.name for path in ckpt.job_dir("job-b").iterdir())
    check(entries == ["14", "9"], f"leftovers in the job directory: {entries}")
    after = store.begin_attempt("job-b", lost="worker_killed")["attempt_id"]
    registry = Registry(store, "job-b", after, job())
    check(registry.source() == 14, "the newest publication is not the restore source")
    check(registry.source(step=11) is None and registry.source(step=9) == 9, "a given step is not handled as such")
    registry.commit(14, publish(after, 14))
    check(records() == [(9, before), (14, after)], "a job that went back cannot write the next checkpoint again")

    for point in ("before", "after", "rolled_back"):
        interruption = "before" if point == "before" else "after"
        check(raises(InterruptedError, lambda: publish(after, 19, interruption)), "publication did not stop")
        check(store.unconfirmed_step("job-b") == 19 and records() == [(9, before), (14, after)],
              "an unconfirmed checkpoint became public")
        if point == "rolled_back":                       # loss of an unflushed directory rename
            ckpt.directory("job-b", 19).rename(ckpt.job_dir("job-b") / f".staging-19-{after}")
        registry = Registry(Store(), "job-b", after, job())
        check(registry.recover() == 14 and store.unconfirmed_step("job-b") is None,
              f"wrong recovery after interruption at {point}")
        check(sorted(path.name for path in ckpt.job_dir("job-b").iterdir()) == ["14", "9"],
              f"unconfirmed checkpoint left behind at {point}")
    for step, name, rest in ((14, "manifest.json", [9]), (9, "optim.safetensors", [])):
        time.sleep(0.02)                                 # for a file system that counts time in milliseconds
        with open(ckpt.directory("job-b", step) / name, "r+b") as stream:
            stream.write(b"\x00")
        check([row[0] for row in records()] == rest, f"a checkpoint with a damaged {name} is listed")
        check(registry.source() == (rest[0] if rest else None), f"wrong fallback after damage to {name}")
    kinds = [event["type"] for event in store.events("job-b", -1, 100)["items"]]
    check(kinds.count("checkpoint_committed") == 4 and kinds.count("checkpoint_corrupt") == 2 and
          not store.checkpoints("job-b"), "events and records of the damaged checkpoints")


PRINTER = r"""
import os, time
os.write(int(os.environ["IDTRAIN_HEARTBEAT"]), b".")
os.write(1, b"caf\xc3")
time.sleep(0.5)
os.write(1, b"\xa9\n")
os.write(2, b"warning\n")
time.sleep(600)
"""


def test_slot():
    """The slot of an agent, with a rank that prints half a character, gives one sign of life and then sleeps."""
    def request(number):
        return {"number": number, "job_id": "job-c", "attempt_id": f"c{number}", "rank": 0, "spec": job(),
                "rendezvous": "tcp://127.0.0.1:1"}

    def look(slot, number, ask="look"):
        answer = getattr(slot, ask)({"number": number, "seen": seen})
        for piece in answer["output"]:
            printed[piece["stream"]] += piece["text"]
            seen[piece["stream"]] = piece["stop"]
        return answer

    slot = Slot((sys.executable, "-c", PRINTER))
    seen, printed = {"stdout": 0, "stderr": 0}, {"stdout": "", "stderr": ""}
    check(look(slot, 1)["state"] == "absent", "an attempt is known before its launch")
    slot.launch(request(1))
    process = recorded()["process"]
    slot.launch(request(1))
    check(recorded()["process"] == process, "a repeated launch request started a second process")
    check(raises(Refused, lambda: slot.launch(request(2))), "a slot takes a second rank")
    wait_for("the output of a rank", lambda: look(slot, 1) and printed["stderr"])
    wait_for("a rank to be reported silent", lambda: (look(slot, 1)["silent"] or 0) >= 1)
    check(printed == {"stdout": "caf\u00e9\n", "stderr": "warning\n"}, f"captured output: {printed}")
    answer = look(slot, 1, "fence")
    check(answer["state"] == "ended" and answer["complete"] and not processes.running(process), "a rank was not ended")
    look(slot, 3, "fence")                               # that attempt had no rank here yet
    slot = Slot((sys.executable, "-c", PRINTER))         # an agent restart must preserve the unlaunched fence
    for number in (1, 2, 3):
        check(raises(Refused, lambda: slot.launch(request(number))), f"attempt {number} was launched after its end")
    slot.launch(request(4))
    processes.end(recorded()["process"])
    check(look(slot, 4)["status"] == -signal.SIGKILL, "nobody learns that a rank was killed")
    slot.launch(request(5))
    process = recorded()["process"]
    check(processes.running(process), "no rank runs")
    slot = Slot((sys.executable, "-c", PRINTER))           # as when the agent has been killed and started again
    check(look(slot, 5)["state"] == "lost" and not processes.running(process), "a rank outlived its agent")


class Platform:
    """A controller and two workers on this machine. Each has a loopback address and directories of its own."""

    def __init__(self, root: Path):
        self.root = root
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.origin = f"http://127.0.0.1:{probe.getsockname()[1]}"
        (root / "ckpt").mkdir()
        workers = [{"id": f"worker-{n}", "role": "worker", "address": f"127.0.0.{n + 2}", "slots": 1} for n in (0, 1)]
        (root / "topology.json").write_text(json.dumps({
            "nodes": [{"id": "controller", "role": "controller", "address": "127.0.0.1", "slots": 0}, *workers],
            "controller_api": self.origin, "shared_mount": str(root)}))
        self.agents = []

    def environment(self, node: str) -> dict:
        return {**os.environ, "IDD_NODE_ID": node, "IDD_NODE_ROLE": node.partition("-")[0],
                "IDD_TOPOLOGY_FILE": str(self.root / "topology.json"), "IDD_DATA_DIR": str(self.root / node / "data"),
                "IDD_TMP_DIR": str(self.root / node / "tmp"), "IDD_CKPT_ROOT": str(self.root / "ckpt"),
                "TRAIN_API_URL": self.origin}

    def start(self) -> None:
        with open(self.root / "agents.log", "ab") as log:
            for n in (0, 1):
                self.agents.append(processes.spawn("-m", "trainplat.standin", "agent", stdout=log, stderr=log,
                                                   env=self.environment(f"worker-{n}")))
        self.deploy("start")

    def stop(self) -> None:
        for agent in self.agents:
            agent.terminate()
        self.deploy("stop")
        for agent in self.agents:
            check(agent.wait(timeout=20) == 0, "an agent does not stop as it should")

    def deploy(self, action: str) -> dict:
        done = subprocess.run([sys.executable, "-B", "-m", "trainplat.deploy", action], cwd=processes.CODEBASE,
                              env=self.environment("controller"), stdout=subprocess.PIPE, text=True, timeout=60)
        check(done.returncode == 0, f"deploy.sh {action} failed")
        return json.loads(done.stdout or "{}")

    def cli(self, *arguments: str, fails: tuple[int, str] | None = None) -> dict | None:
        """The result of a trainctl command. With fails, it has to end with this exit code and error code."""
        done = subprocess.run([sys.executable, "-B", str(processes.CODEBASE / "trainctl"), *arguments, "--json"],
                              env=self.environment("controller"), capture_output=True, text=True, timeout=60)
        what = "trainctl " + " ".join(arguments)
        if fails is None:
            check(done.returncode == 0, f"{what}: {done.stderr}")
            return json.loads(done.stdout)
        check((done.returncode, json.loads(done.stderr)["error"]["code"], done.stdout) == (*fails, ""),
              f"{what}: exit code {done.returncode}, {done.stderr}")
        return None

    def submit(self, name: str, **changes) -> str:
        (self.root / name).write_text(json.dumps(job(name=name, **changes)))
        return self.cli("submit", str(self.root / name))["job_id"]

    def get(self, path: str) -> dict:
        with web.direct.open(self.origin + "/api/v1/jobs/" + path, timeout=5) as response:
            return json.load(response)

    def rank(self, number: int) -> str:
        """The process of the rank that runs on a worker."""
        return json.loads((self.root / f"worker-{number}/data/state/slot.json").read_text())["process"]


def reached(platform: Platform, job_id: str, step: int, attempts: int) -> bool:
    """Whether a job has completed a step in its latest attempt, and this many attempts have been made."""
    restarts = [event for event in platform.get(f"{job_id}/events?limit=1000")["items"] if event["type"] == "restart"]
    rows = platform.get(f"{job_id}/metrics?from_step={step}")["items"]
    return (len(restarts) == attempts - 1 and bool(rows)
            and rows[0]["attempt_id"] == platform.get(job_id)["attempt_id"])


def test_losses(platform: Platform, shape: dict, losses: list[float]):
    """A job that loses its controller, then a rank, then a rank that is stopped and never ends by itself."""
    disturbances = {
        4: lambda: os.kill(platform.deploy("status")["runner_pid"], signal.SIGKILL),
        8: lambda: os.kill(processes.pid_of(platform.rank(1)), signal.SIGKILL),
        10: lambda: os.kill(processes.pid_of(platform.rank(0)), signal.SIGSTOP),
    }
    holds = {step: platform.root / f"ckpt/hold-{step}" for step in disturbances}
    for hold in holds.values():
        hold.touch()                                     # the ranks wait before each of these steps
    job_id = platform.submit("disturbed", **shape)
    for attempt, (step, disturb) in enumerate(disturbances.items(), 1):
        wait_for(f"attempt {attempt} to come to step {step}", lambda: reached(platform, job_id, step - 1, attempt))
        disturb()
        wait_for(f"attempt {attempt + 1} to come to step {step}",
                 lambda: reached(platform, job_id, step - 1, attempt + 1))
        holds[step].unlink()
    wait_for("the end of the job", lambda: platform.get(job_id)["state"] == "SUCCEEDED")

    rows = platform.cli("metrics", job_id)["items"]
    check([row["loss_global"] for row in rows] == losses, "steps were left out, repeated or made from a wrong state")
    details = {}
    for event in platform.cli("events", job_id, "--limit", "1000")["items"]:
        details.setdefault(event["type"], []).append(event["details"])
    reasons = [restart["reason"] for restart in details["restart"]]
    check(reasons == ["runner_killed", "worker_killed", "worker_unavailable"], f"reasons of the restarts: {reasons}")
    sources = [recovery["from_step"] for recovery in details["recovery"]]
    check(sources == [2, 5, 8], f"the attempts went on from {sources}")
    commits = [commit["step"] for commit in details["checkpoint_committed"]]
    check(commits == [2, 5, 8, 11, 13], f"commits on record: {commits}")
    listed = [item["step"] for item in platform.cli("checkpoints", job_id)["items"]]
    entries = sorted(path.name for path in (platform.root / "ckpt" / job_id).iterdir())
    check(listed == [11, 13] and entries == ["11", "13", "final.safetensors"], f"{listed} listed, {entries} there")
    last = platform.cli("status", job_id)["attempt_id"]
    printed = "".join(record["text"] for record in platform.cli("logs", job_id, "--limit", "1000")["items"]
                      if (record["attempt_id"], record["rank"], record["stream"]) == (last, 1, "stdout"))
    check(printed == "".join(f"{step} {int(losses[step])}\n" for step in range(9, 14)), f"rank 1 printed {printed!r}")


def test_operations(platform: Platform, shape: dict, losses: list[float]):
    """A job that is cancelled while its ranks are at work, and then resumed; and requests that have to fail."""
    hold = platform.root / "ckpt/hold-4"
    hold.touch()
    job_id = platform.submit("cancelled", **shape)
    platform.cli("resume", job_id, fails=(4, "INVALID_STATE"))
    wait_for("the first steps", lambda: reached(platform, job_id, 3, 1))
    ranks = [platform.rank(n) for n in (0, 1)]
    check(all(processes.running(rank) for rank in ranks), "no rank is at work")
    check(platform.cli("cancel", job_id)["state"] == "CANCELLED", "a job was not cancelled")
    check(not any(processes.running(rank) for rank in ranks), "a rank outlived its job")
    hold.unlink()
    platform.cli("resume", job_id)
    wait_for("the end of the resumed job", lambda: platform.get(job_id)["state"] == "SUCCEEDED")
    final = json.loads((platform.root / "ckpt" / job_id / "final.safetensors").read_text())
    check(final == losses[-1], "a resumed job comes to another result")
    platform.cli("cancel", job_id, fails=(4, "INVALID_STATE"))
    platform.cli("status", "no-such-job", fails=(3, "NOT_FOUND"))
    platform.cli("metrics", job_id, "--limit", "0", fails=(2, "INVALID_ARGUMENT"))
    platform.cli("bogus", job_id, fails=(2, "INVALID_ARGUMENT"))


def test_platform(root: Path):
    shape = {"max_steps": 14, "seed": 7, "checkpoint": {"interval_steps": 3, "keep_last": 2}}
    losses, value = [], shape["seed"]
    for _ in range(shape["max_steps"]):
        value = advance(value)
        losses.append(float(value))
    platform = Platform(root)
    try:
        platform.start()
        test_losses(platform, shape, losses)
        test_operations(platform, shape, losses)
    except BaseException:
        for log in sorted(root.rglob("*.log")):
            print(f"---- {log.relative_to(root)}\n{log.read_text()}", file=sys.stderr)
        raise
    finally:
        platform.stop()
    check(not any(processes.running(platform.rank(n)) for n in (0, 1)), "a rank outlived the platform")


def main() -> int:
    test_spec()
    with tempfile.TemporaryDirectory(dir=os.environ.get("IDD_TMP_DIR")) as scratch:
        root = Path(scratch)
        os.environ.update(IDD_DATA_DIR=scratch + "/data", IDD_CKPT_ROOT=scratch + "/ckpt", IDD_TMP_DIR=scratch + "/tmp")
        (root / "tmp").mkdir()
        Store.create()
        test_store()
        test_checkpoints()
        test_slot()
        (root / "platform").mkdir()
        test_platform(root / "platform")
    print(json.dumps({"selftest": "passed"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
