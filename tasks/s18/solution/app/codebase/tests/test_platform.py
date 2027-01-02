# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The controller, three agents and real ranks on the loopback interface of this host."""
from contextlib import suppress
import importlib.util
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from urllib.request import Request, urlopen

CODEBASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODEBASE))
from tools.inspectlib.cli import run

AGENT = CODEBASE.parent / "bin/osprey-agent"
TRAIN = CODEBASE / "tests/rank/train.py"
TIMEOUT = 300
# As the agent sets them for its ranks.
DETERMINISM = dict(OMP_NUM_THREADS="1", MKL_NUM_THREADS="1", MKL_CBWR="AVX2", ATEN_CPU_CAPABILITY="avx2",
                   ONEDNN_MAX_CPU_ISA="AVX2", PYTHONHASHSEED="0")
SPEC = dict(name="selftest", seed=7, max_steps=4, world_size=3, model=dict(memory_log2_rows=12, memory_warmup_steps=1),
            checkpoint=dict(interval_steps=1, keep_last=2, parity="xor-v1"))


def fetch(url, body=None):
    raw = None if body is None else json.dumps(body).encode()
    with urlopen(Request(url, raw), timeout=30) as response:
        return json.load(response)


def free_ports(count):
    servers = [socket.create_server(("127.0.0.1", 0)) for _ in range(count)]
    ports = [server.getsockname()[1] for server in servers]
    for server in servers:
        server.close()
    return ports


@unittest.skipUnless(AGENT.is_file() and importlib.util.find_spec("torch"), "needs bin/osprey-agent and torch")
class PlatformTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root, self.daemons = Path(tmp.name), []
        port, *ports = free_ports(4)
        self.api, self.agents = f"http://127.0.0.1:{port}", [f"http://127.0.0.1:{p}/v1/processes" for p in ports]
        workers = [dict(id=f"worker-{i}", address="127.0.0.1", agent_port=p) for i, p in enumerate(ports)]
        inventory = self.root / "inventory.json"
        inventory.write_text(json.dumps(dict(
            controller=dict(id="controller", address="127.0.0.1", api_port=port), workers=workers)))
        checkpoints = str(self.root / "ckpt")
        self.addCleanup(self.shut_down)
        self.start("controller", [sys.executable, "-B", "-m", "coordinator"],
                   dict(OSPREY_INVENTORY=str(inventory), OSPREY_CKPT_ROOT=checkpoints))
        for worker in workers:
            data = self.root / worker["id"]
            (data / "logs").mkdir(parents=True)
            self.start(worker["id"], [
                str(AGENT), "-node-id", worker["id"], "-inventory", str(inventory), "-python", sys.executable,
                "-workload", str(TRAIN.parent), "-app-root", str(CODEBASE.parent), "-data-dir", str(data),
                "-ckpt-root", checkpoints])

    def start(self, name, command, environment=()):
        with (self.root / f"{name}.log").open("wb") as log:
            self.daemons.append(subprocess.Popen(command, cwd=CODEBASE, env=dict(os.environ, **dict(environment)),
                                                 stdout=log, stderr=log))

    def shut_down(self):
        """End the controller first, because it would replace the ranks."""
        for process in self.daemons[:1]:
            process.kill()
        for url in self.agents:
            with suppress(OSError):
                for row in fetch(url):
                    os.kill(row["pid"], signal.SIGKILL)
        for process in self.daemons:
            process.kill()
            process.wait()

    def wait(self, condition):
        deadline = time.monotonic() + TIMEOUT
        while True:
            with suppress(OSError):
                if condition():
                    return
            if time.monotonic() > deadline:
                logs = {str(path): path.read_text(errors="replace")[-2000:] for path in self.root.rglob("*.log")}
                self.fail("\n".join(f"{path}\n{text}" for path, text in logs.items()))
            time.sleep(0.1)

    def test_neither_a_dead_rank_nor_a_resize_changes_the_result(self):
        self.wait(lambda: fetch(f"{self.api}/readyz"))
        self.wait(lambda: all(isinstance(fetch(url), list) for url in self.agents))
        job = f"{self.api}/v1/jobs/" + fetch(f"{self.api}/v1/jobs", SPEC)["id"]
        self.wait(lambda: fetch(job)["last_committed_step"] >= 0)
        first = fetch(job)["attempt"]["id"]
        os.kill(fetch(self.agents[1])[0]["pid"], signal.SIGKILL)
        self.wait(lambda: fetch(job)["attempt"]["id"] != first)
        self.assertEqual(fetch(f"{job}/resize", dict(world_size=2)), {"accepted": True, "from": 3, "to": 2})
        self.wait(lambda: fetch(job)["state"] not in ("QUEUED", "RUNNING"))

        view = fetch(job)
        self.assertEqual((view["state"], view["last_completed_step"], view["restarts"], view["attempt"]["world_size"]),
                         ("COMPLETED", 3, 1, 2))
        catalog = fetch(f"{job}/checkpoints")["checkpoints"]
        self.assertEqual([entry["step"] for entry in catalog], [2, 3])
        info, _ = run(["show", catalog[-1]["path"]])
        (self.root / "job.json").write_text(json.dumps(SPEC))
        plain = subprocess.run([sys.executable, str(TRAIN), "--plain", str(self.root / "job.json")],
                               env=dict(os.environ, **DETERMINISM), capture_output=True, text=True, timeout=TIMEOUT)
        self.assertEqual(plain.returncode, 0, plain.stderr)
        self.assertEqual(info["digests"], json.loads(plain.stdout))
