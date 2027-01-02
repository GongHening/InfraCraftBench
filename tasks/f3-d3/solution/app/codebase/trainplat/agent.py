# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The agent of a worker node. It has one slot, in which it runs one rank of one attempt at a time.

The controller decides what runs. Attempts are numbered in the order in which they begin, over all jobs, and
the slot has the highest number it has launched or fenced on record. A launch request that arrives when its
attempt is over is therefore refused, however late it is and whoever sent it.
"""
from __future__ import annotations

import codecs
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import threading
import time
import traceback

from . import files, nodes, processes, rundir, web

RANK = ("/opt/infracraftbench/torch-venv/bin/python", "/opt/idd/train/train.py")
DETERMINISM = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
               "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
INHERITED = ("PATH", "LANG", "IDD_NODE_ID", "IDD_NODE_ROLE", "IDD_TOPOLOGY_FILE", "GLOO_SOCKET_IFNAME")
STREAMS = ("stdout", "stderr")
BEAT_WAIT_SECONDS = 0.5
CHUNK = 1 << 17                                          # of output in one answer, for each stream


class Refused(Exception):
    """The slot cannot do what a request asks for."""


def record_file() -> Path:
    return files.data_dir() / "state" / "slot.json"


def recorded() -> dict:
    """The highest number of an attempt that was launched or fenced here, and the process of its rank if it has one."""
    try:
        return json.loads(record_file().read_text())
    except FileNotFoundError:
        return {"number": 0, "process": None}


def output_file(number: int, stream: str) -> Path:
    return files.data_dir() / "output" / f"{number}.{stream}"


def read_output(path: Path, start: int, final: bool) -> tuple[str, int, bool]:
    """The text of an output file from a position on, where it stops, and whether nothing more will follow. A
    character of which not every byte has been written yet is left for the next call."""
    try:
        with open(path, "rb") as stream:
            stream.seek(start)
            data = stream.read(CHUNK)
    except FileNotFoundError:
        data = b""
    last = final and len(data) < CHUNK
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    text = decoder.decode(data, final=last)
    return text, start + len(data) - len(decoder.getstate()[0]), last


class Rank:
    """A rank that this agent has started."""

    def __init__(self, number: int, process: subprocess.Popen, beats: int):
        self.number, self.process = number, process
        self.fenced = False                              # ended by the platform
        self.silent = 0.0                               # only a launched process has a silence clock
        threading.Thread(target=self.listen, args=(beats,), daemon=True).start()

    def listen(self, beats: int) -> None:
        """Follow the signs of life. What counts is how often this has waited in vain, not the clock: while the
        whole node stands still, so does the rank."""
        initializing, progress = True, None
        while True:
            ready, _, _ = select.select([beats], [], [], BEAT_WAIT_SECONDS)
            if not ready:
                self.silent += BEAT_WAIT_SECONDS
                if initializing:
                    # The frozen script imports torch before it can start its heartbeat.
                    # A slow import still consumes CPU, a stopped process does not.
                    ticks = processes.cpu_ticks(self.process.pid)
                    if ticks is not None and ticks != progress:
                        progress = ticks
                        self.silent = 0.0
            elif os.read(beats, 4096):
                initializing = False
                self.silent = 0.0
            else:
                os.close(beats)
                return                                   # the rank has ended

    def end(self) -> None:
        """End the rank, unless it is about to end by itself: the controller has to know if somebody else killed it."""
        try:
            self.process.wait(0.3)
        except subprocess.TimeoutExpired:
            self.fenced = True
            self.process.kill()                          # also ends a stopped process
            try:
                self.process.wait(3)
            except subprocess.TimeoutExpired as error:
                raise TimeoutError(f"process {self.process.pid} does not end") from error


class Slot:
    def __init__(self, command: tuple[str, ...]):
        self.command = command
        self.lock = threading.Lock()                     # what runs here, and what is on record about it
        self.rank: Rank | None = None
        self.closed = False
        files.make_dirs(record_file().parent)
        files.make_dirs(files.data_dir() / "output")
        processes.end(recorded()["process"])             # an agent before this one has started it

    def launch(self, request: dict) -> dict:
        """Start the rank of an attempt. If it was started already, by a request like this one, nothing happens."""
        number = request["number"]
        with self.lock:
            if self.rank is None or self.rank.number != number:
                if number <= recorded()["number"]:
                    raise Refused(f"attempt {number} is over")
                if self.closed or self.rank is not None and self.rank.process.poll() is None:
                    raise Refused("the slot is not free")
                self.start(request)
        return {}

    def start(self, request: dict) -> None:
        """Start a rank. It is on record before the training program runs, so that whoever has to end it finds it."""
        job_file = files.data_dir() / "jobs" / request["job_id"] / "job.json"
        files.make_dirs(job_file.parent)
        files.replace(job_file, json.dumps(request["spec"]).encode())
        for old in (files.data_dir() / "output").iterdir():
            old.unlink()                                 # the controller has stored it: it begins one attempt at a time
        (gate_read, gate_write), (beats, beat_write) = os.pipe(), os.pipe()
        environment = {**DETERMINISM, **{name: os.environ[name] for name in INHERITED if name in os.environ},
                       "IDTRAIN_JOB_ID": request["job_id"], "IDTRAIN_ATTEMPT_ID": request["attempt_id"],
                       "IDTRAIN_RANK": str(request["rank"]), "IDTRAIN_WORLD_SIZE": str(request["spec"]["world_size"]),
                       "IDTRAIN_JOB_SPEC": str(job_file), "IDTRAIN_RENDEZVOUS": request["rendezvous"],
                       "IDTRAIN_HEARTBEAT": str(beat_write), "IDD_DATA_DIR": str(files.data_dir()),
                       "IDD_CKPT_ROOT": str(files.ckpt_root()), "IDD_TMP_DIR": str(files.tmp_dir()),
                       "TMPDIR": str(files.tmp_dir()), "HOME": str(files.tmp_dir()),
                       "PYTHONPATH": os.pathsep.join((str(processes.CODEBASE), str(Path(request["spec"]["script"]).parent))),
                       "PYTHONDONTWRITEBYTECODE": "1"}
        number = request["number"]
        try:
            stdout, stderr = (open(output_file(number, stream), "ab") for stream in STREAMS)
            with stdout, stderr:
                process = subprocess.Popen([sys.executable, "-I", "-B", str(processes.CODEBASE / "trainplat/stage.py"),
                                            str(gate_read), *self.command, "--job", str(job_file)],
                                           pass_fds=(gate_read, beat_write), env=environment, cwd=files.tmp_dir(),
                                           stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
                                           start_new_session=True)
            self.record(number, processes.name_of(process.pid))
        except OSError:
            os.close(beats)
            raise
        else:
            self.rank = Rank(number, process, beats)
            os.write(gate_write, b"+")
        finally:
            for fd in (gate_read, gate_write, beat_write):
                os.close(fd)

    def record(self, number: int, process: str | None) -> None:
        files.replace(record_file(), json.dumps({"number": number, "process": process}).encode())

    def look(self, request: dict) -> dict:
        """What has become of the rank of an attempt, and what it has printed since the controller last asked."""
        with self.lock:
            return self.report(request)

    def fence(self, request: dict) -> dict:
        """End the rank of an attempt, and make sure that no launch request can start it any more."""
        with self.lock:
            if self.rank is not None and self.rank.number <= request["number"]:
                self.rank.end()
            if recorded()["number"] < request["number"]:
                self.record(request["number"], None)
            return self.report(request)

    def report(self, request: dict) -> dict:
        number, record, rank = request["number"], recorded(), self.rank
        state, status, silent = "ended", None, None
        if number > record["number"]:
            state = "absent"                             # neither launched nor fenced
        elif number == record["number"] and record["process"] is not None:
            if rank is None:
                state = "lost"                           # this agent has replaced the one that started it
            else:
                status = rank.process.poll()
                if status is None:
                    state, silent = "running", rank.silent
                elif not rank.fenced:
                    state = "exited"
        # The state is taken first: of a rank that has ended nothing can be printed after that.
        over = state not in ("absent", "running")
        output, complete = [], over
        for stream in STREAMS:
            text, stop, last = read_output(output_file(number, stream), request["seen"][stream], over)
            complete = complete and last
            if text:
                output.append({"stream": stream, "stop": stop, "text": text})
        return {"state": state, "status": status, "silent": silent, "output": output, "complete": complete}

    def close(self) -> None:
        """End what runs here and accept nothing more. Its job goes on when the platform has been started again."""
        with self.lock:
            self.closed = True
            if self.rank is not None:
                self.rank.end()


def handler(slot: Slot) -> type[web.Handler]:
    controller = nodes.controller()["address"]
    actions = {"/launch": slot.launch, "/look": slot.look, "/fence": slot.fence}

    class Handler(web.Handler):
        def do_GET(self):
            healthy = self.path in ("/healthz", "/readyz")
            self.reply(200 if healthy else 404, {"ok": healthy})

        def do_POST(self):
            request = self.message()
            if self.client_address[0] != controller or self.path not in actions:
                self.reply(403, {"error": "only the controller gives orders to an agent"})
                return
            try:
                answer = actions[self.path](request)
            except (Refused, OSError) as error:
                answer = {"error": str(error)}
            except Exception as error:
                traceback.print_exc()
                answer = {"error": repr(error)}
            self.reply(200, answer)

    return Handler


def main(command: tuple[str, ...] = RANK) -> int:
    rundir.take("runner", wait=True)
    rundir.announce("runner")                            # without an address: at work, but not ready
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)        # who ignores it never learns how a process has ended
    stopping = []
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(True))
    slot = Slot(command)
    address = nodes.here()["address"]
    web.serve(address, nodes.AGENT_PORT, handler(slot))
    rundir.announce("runner", api_url=f"http://{address}:{nodes.AGENT_PORT}")
    while not stopping:
        time.sleep(0.2)
    slot.close()
    return 0
