"""Generate one client VM's open-loop benchmark load at the testee pipes."""

import argparse
from collections import deque
import fcntl
import json
import os
from pathlib import Path
import random
import selectors
import time

from ltp import Testee, enc

ROOT = Path("/s8/submission")
MIX = (("stat", 35), ("readdir", 15), ("create", 15), ("mkdir", 10), ("rename", 15), ("unlink", 10))


class Paths:
    def __init__(self, base, index):
        self.index = index
        self.sequence = 0
        self.dirs = [f"{base}/d{x}" for x in range(index * 16, (index + 1) * 16)]
        self.files = [f"{directory}/initial-{n}" for directory in self.dirs for n in range(2)]

    def request(self, rng):
        op = rng.choices([name for name, _ in MIX], [weight for _, weight in MIX])[0]
        if op in ("stat", "readdir"):
            return op, [rng.choice(self.dirs)]
        self.sequence += 1
        leaf = f"{op}-{self.index}-{self.sequence}"
        directory = rng.choice(self.dirs)
        if op == "mkdir":
            return op, [f"{directory}/{leaf}"]
        if op == "create":
            result = f"{directory}/{leaf}"
            self.files.append(result)
            return op, [result]
        if not self.files:
            raise RuntimeError(f"planned file population ran out for testee {self.index}")
        chosen = rng.randrange(len(self.files))
        source = self.files[chosen]
        if op == "unlink":
            self.files[chosen] = self.files[-1]
            self.files.pop()
            return op, [source]
        parent = source.rsplit("/", 1)[0]
        if rng.random() < 0.5:
            directory = parent
        else:
            directory = rng.choice([root for root in self.dirs if root != parent])
        destination = f"{directory}/{leaf}"
        self.files[chosen] = destination
        return op, [source, destination]


class DirectoryReadbacks:
    """Match existing mkdir and later readdir replies without adding load.

    Created directories in this workload are never removed. These observations
    are namespace diagnostics only. The public ABI has no shard selector.
    """

    def __init__(self, start):
        self.start = start
        self.pending = {}
        self.created = {}
        self.samples = []

    def sent(self, rid, sent, op, frame):
        if self.start is not None and sent >= self.start and op in ("mkdir", "readdir"):
            self.pending[rid] = frame.split()[2]

    def reply(self, rid, sent, completed, op, line, outcome):
        path = self.pending.pop(rid, None)
        if path is None or outcome != "ok":
            return
        if op == "mkdir":
            fields = line.split()
            if len(fields) == 3 and fields[2].isdigit():
                parent, _, leaf = path.rpartition(b"/")
                self.created[parent] = (sent, completed, leaf, fields[2])
        elif path in self.created:
            issued, acked, leaf, ino = self.created[path]
            if sent < acked:
                return
            entries = line.split()[3:]
            for i in range(0, len(entries) - 2, 3):
                name, number, kind = entries[i:i + 3]
                if name == leaf and kind == b"d" and number == ino:
                    self.samples.append({"path": (path + b"/" + leaf).decode(), "ino": ino.decode(),
                                         "mkdir_sent": issued, "mkdir_return": acked,
                                         "listing_sent": sent, "listing_return": completed})
                    del self.created[path]
                    # The actual kill can trail the scheduled one by up to 3 s.
                    # Once a sample covers even that case, stop parsing replies.
                    if self.start is not None and issued >= self.start + 3:
                        self.start = None
                    break


class Pipe:
    def __init__(self, spec, index, observe_from=None):
        self.readbacks = DirectoryReadbacks(observe_from)
        self.index = index
        ident = f"perf-{index}"
        argv = ["setpriv", "--reuid=23005", "--regid=23005", "--clear-groups", "--no-new-privs",
                "./bin/lattice-ctestee", "--spec", spec]
        env = {"HOME": "/tmp", "PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LATTICE_LIB": str(ROOT / "lib/liblattice.so")}
        self.testee = Testee(argv, ROOT, env, ident, Path("/run/logs") / f"{ident}.log")
        ready = self.testee.call("hello", timeout=10)
        if not ready.ok:
            self.testee.close()
            raise RuntimeError(f"{ident} did not answer hello: {ready.describe()}")
        self.input = self.testee.proc.stdin.fileno()
        self.output = self.testee.proc.stdout.fileno()
        os.set_blocking(self.input, False)
        os.set_blocking(self.output, False)
        requested = int(os.environ.get("S8_PERF_PIPE_SIZE", str(1 << 20)))
        self.pipe_resize_errno = None
        try:
            self.pipe_capacity = fcntl.fcntl(self.input, fcntl.F_SETPIPE_SZ, requested)
        except PermissionError as error:
            self.pipe_resize_errno = error.errno
            self.pipe_capacity = fcntl.fcntl(self.input, fcntl.F_SETPIPE_SZ, 1 << 20)
        self.pending = {}
        self.unsent = deque()
        self.buffer = b""
        self.dead = False

    def send(self, origin):
        while self.unsent and not self.dead:
            rid, planned, op, frame = self.unsent[0]
            sent = time.monotonic() - origin
            try:
                written = os.write(self.input, frame)
                if written != len(frame):
                    raise RuntimeError("partial write of a testee request")
            except BlockingIOError:
                return
            except BrokenPipeError:
                self.dead = True
                return
            self.unsent.popleft()
            self.pending[rid] = planned, sent, op
            self.readbacks.sent(rid, sent, op, frame)

    def read(self, origin):
        try:
            data = os.read(self.output, 65536)
        except BlockingIOError:
            return []
        if not data:
            self.dead = True
            return []
        completed = time.monotonic() - origin
        self.buffer += data
        lines = self.buffer.split(b"\n")
        self.buffer = lines.pop()
        rows = []
        for line in lines:
            fields = line.split(b" ", 3)
            rid, code = int(fields[0]), fields[1]
            if code not in (b"ok", b"err") or rid not in self.pending:
                raise RuntimeError(f"unmatched performance reply {line[:128]!r}")
            planned, sent, op = self.pending.pop(rid)
            outcome = "ok" if code == b"ok" else "timeout" if fields[2] == b"ETIMEDOUT" else "error"
            self.readbacks.reply(rid, sent, completed, op, line, outcome)
            rows.append([planned, sent, completed, op, outcome])
        return rows


def fixed_arrivals(seed, rate, duration):
    """Offer exactly rate arrivals each second, with seeded within-second jitter."""
    rng = random.Random(f"{seed}:arrival")
    for start in range(duration):
        for fraction in sorted(rng.random() for _ in range(rate)):
            yield start + fraction


def poisson_arrivals(rng, rate, duration):
    planned = rng.expovariate(rate)
    while planned < duration:
        yield planned
        planned += rng.expovariate(rate)


def run(settings):
    origin = settings["origin_ns"] / 1e9
    stop = origin + settings["duration"]
    rng = random.Random(settings["seed"])
    pipes = []
    selector = selectors.DefaultSelector()
    root = Path("/data/evaluator")
    root.mkdir(exist_ok=True, mode=0o700)
    try:
        for index in settings["indexes"]:
            pipe = Pipe(settings["spec"] + f";client=perf-{index}", index, settings.get("observe_from"))
            pipes.append(pipe)
            selector.register(pipe.output, selectors.EVENT_READ, pipe)
        paths = {pipe.index: Paths(settings["base"], pipe.index) for pipe in pipes}
        Path("/run/perf-ready").write_text(str(time.monotonic_ns()))
        sequence = 0
        schedule = (fixed_arrivals(settings["seed"], settings["rate"], settings["duration"])
                    if settings["fixed_arrival"]
                    else poisson_arrivals(rng, settings["rate"], settings["duration"]))
        planned = next(schedule, settings["duration"])
        with (root / "ops.jsonl").open("w", buffering=1 << 20) as receipt:
            while time.monotonic() < stop + 12:
                now = time.monotonic()
                while planned < settings["duration"] and origin + planned <= now:
                    pipe = rng.choice(pipes)
                    op, args = paths[pipe.index].request(rng)
                    sequence += 1
                    text = " ".join([str(sequence), op] + [enc(a) for a in args]) + "\n"
                    pipe.unsent.append((sequence, planned, op, text.encode()))
                    planned = next(schedule, settings["duration"])
                for pipe in pipes:
                    pipe.send(origin)
                if now >= stop and not any(p.unsent or p.pending for p in pipes):
                    break
                wake = max(0, min(0.001, origin + planned - now)) if origin + planned > now else 0.001
                for event, _ in selector.select(wake):
                    pipe = event.data
                    for row in pipe.read(origin):
                        receipt.write(json.dumps(row, separators=(",", ":")) + "\n")
                    if pipe.dead:
                        selector.unregister(pipe.output)
            finished = time.monotonic() - origin
            for pipe in pipes:
                for planned, sent, op in pipe.pending.values():
                    receipt.write(json.dumps([planned, sent, finished, op, "timeout"], separators=(",", ":")) + "\n")
        (root / "scheduler.json").write_text(json.dumps({
            "scheduled": sequence, "unsent": sum(len(pipe.unsent) for pipe in pipes), "finished": finished,
            "readbacks": [row for pipe in pipes for row in pipe.readbacks.samples],
            "kernel_pipe_capacity_bytes": [pipe.pipe_capacity for pipe in pipes],
            "pipe_resize_errno": [pipe.pipe_resize_errno for pipe in pipes],
        }) + "\n")
    finally:
        selector.close()
        for pipe in pipes:
            pipe.testee.kill()
            pipe.testee.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("settings", type=Path)
    run(json.loads(parser.parse_args().settings.read_text()))
