"""Local "nodes" backend: each node is a set of directories, a CPU set and an
idnode agent; node addresses are distinct loopback IPs (127.0.1.x) inside the
grading network namespace (see run.py)."""

from __future__ import annotations

import http.client
import json
import os
import secrets
import socket
import shutil
import signal
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any


def parse_cpus(spec: str) -> list[int]:
    out: list[int] = []
    for part in spec.split(","):
        lo, _, hi = part.partition("-")
        out.extend(range(int(lo), int(hi or lo) + 1))
    return out


def cpus_spec(cpus: list[int]) -> str:
    return ",".join(str(c) for c in cpus)


@dataclass
class Node:
    name: str
    index: int
    address: str
    cpus: list[int]
    mem_mb: int
    zone: str
    rack: str
    root: Path
    agent_port: int
    agent_token: str
    grader_token: str
    fault_volume: bool = False
    volume_bytes: int = 16 << 30
    fs_token: str = ""
    proc: subprocess.Popen | None = None
    fs_proc: subprocess.Popen | None = None

    @property
    def data_dir(self) -> Path:
        return self.root / "data"

    @property
    def tmp_dir(self) -> Path:
        return self.root / "tmp"

    @property
    def log_dir(self) -> Path:
        return self.root / "logs"

    @property
    def agent_url(self) -> str:
        return f"http://{self.address}:{self.agent_port}"

    @property
    def volume_dir(self) -> Path:
        """Backing directory of the fault volume (the grader's view of the disk)."""
        return self.root / "volume"

    @property
    def fs_sock(self) -> Path:
        return self.root / "idfs.sock"


class _UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path: str, timeout: float = 30):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


class AgentError(RuntimeError):
    pass


class SignalTargetGone(AgentError):
    """idnode reported ESRCH while delivering a signal."""


class LocalCluster:
    def __init__(self, root: Path, topology: dict[str, Any], app_dir: Path, tools_bin: Path,
                 sut_cpus: list[int], agent_port: int, deployment_id: str):
        self.root = root
        self.app_dir = app_dir
        self.tools_bin = tools_bin
        self.deployment_id = deployment_id
        self.deployment_token = secrets.token_hex(16)
        self.nodes: list[Node] = []
        pool = list(sut_cpus)
        for i, n in enumerate(topology["nodes"]):
            want = int(n["cpus"])
            if len(pool) < want:
                raise RuntimeError(f"not enough SUT cpus for node {n['name']}")
            cpus, pool = pool[:want], pool[want:]
            self.nodes.append(Node(
                name=n["name"], index=i, address=f"127.0.1.{i + 1}", cpus=cpus, mem_mb=int(n["mem_mb"]),
                zone=n.get("zone", "z1"), rack=n.get("rack", "r1"), root=root / n["name"],
                agent_port=agent_port, agent_token=secrets.token_hex(16), grader_token=secrets.token_hex(16),
                fault_volume=bool(n.get("fault_volume")), volume_bytes=int(n.get("data_volume_gib", 16)) << 30,
                fs_token=secrets.token_hex(16)))

    # ------------------------------------------------------------ lifecycle
    def start(self) -> None:
        nodes_api = ",".join(f"{n.name}={n.agent_url}" for n in self.nodes)
        for n in self.nodes:
            for d in (n.data_dir, n.tmp_dir, n.log_dir):
                d.mkdir(parents=True, exist_ok=True)
            if n.fault_volume:
                self._mount_fault_volume(n)
            agent_log = open(n.root / "idnode.log", "ab")
            n.proc = subprocess.Popen([
                str(self.tools_bin / "idnode"), "--name", n.name, "--listen", f"{n.address}:{n.agent_port}",
                "--address", n.address, "--token", n.agent_token, "--deployment-token", self.deployment_token,
                "--grader-token", n.grader_token, "--app-dir", str(self.app_dir), "--data-dir", str(n.data_dir),
                "--tmp-dir", str(n.tmp_dir), "--log-dir", str(n.log_dir), "--cpus", str(len(n.cpus)),
                "--mem-mb", str(n.mem_mb), "--cpuset", cpus_spec(n.cpus), "--nodes-api", nodes_api,
            ], stdout=agent_log, stderr=subprocess.STDOUT, start_new_session=True)
            agent_log.close()
        deadline = time.monotonic() + 15
        for n in self.nodes:
            while True:
                try:
                    self.agent(n, "GET", "/v1/node")
                    break
                except (AgentError, OSError):
                    if time.monotonic() > deadline or (n.proc and n.proc.poll() is not None):
                        raise RuntimeError(f"node agent {n.name} did not start")
                    time.sleep(0.05)

    def _mount_fault_volume(self, n: Node) -> None:
        n.volume_dir.mkdir(parents=True, exist_ok=True)
        log = open(n.root / "idfs.log", "ab")
        n.fs_proc = subprocess.Popen([
            str(self.tools_bin / "idfs"), "--backing", str(n.volume_dir), "--mount", str(n.data_dir),
            "--control", str(n.fs_sock), "--token", n.fs_token, "--quota-bytes", str(n.volume_bytes),
        ], stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        log.close()
        deadline = time.monotonic() + 10
        while not (self._mounted(n.data_dir) and n.fs_sock.exists()):
            if time.monotonic() > deadline or n.fs_proc.poll() is not None:
                raise RuntimeError(f"idfs on {n.name} did not mount (see {n.root / 'idfs.log'})")
            time.sleep(0.05)

    @staticmethod
    def _mounted(path: Path) -> bool:
        p = str(path)
        with open("/proc/self/mounts") as f:
            return any(line.split()[1] == p for line in f)

    def stop(self) -> None:
        for n in self.nodes:
            if n.proc and n.proc.poll() is None:
                n.proc.send_signal(signal.SIGTERM)
        for n in self.nodes:
            if n.proc:
                try:
                    n.proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(n.proc.pid, signal.SIGKILL)
                    n.proc.wait()
        for n in self.nodes:
            if n.fs_proc and n.fs_proc.poll() is None:
                n.fs_proc.send_signal(signal.SIGTERM)
                try:
                    n.fs_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    n.fs_proc.kill()
            if n.fault_volume and self._mounted(n.data_dir):
                subprocess.run(["umount", "-l", str(n.data_dir)], check=False)

    def wipe(self) -> None:
        """Remove node data (logs are kept by the caller copying them first)."""
        for n in self.nodes:
            shutil.rmtree(n.root, ignore_errors=True)

    def discard_data(self) -> None:
        """After stop(): free the disk held by node data and fault volumes; logs and inventory stay.

        A D3 run redeploys ~40 times and a single deployment can leave several GiB behind
        (CB_KEEP_NODE_DATA=1 keeps them for debugging)."""
        if os.environ.get("CB_KEEP_NODE_DATA") == "1":
            return
        for n in self.nodes:
            for d in (n.volume_dir, n.data_dir, n.tmp_dir):
                if d.is_dir() and not self._mounted(d):
                    shutil.rmtree(d, ignore_errors=True)

    def node(self, name: str) -> Node:
        return next(n for n in self.nodes if n.name == name)

    # ------------------------------------------------------------ inventory
    @property
    def deploy_dir(self) -> Path:
        """Where the grader writes inventory.json and deploy.sh writes endpoints.json."""
        return self.root

    def inventory(self, task: str, variant: str, config: dict[str, Any]) -> dict[str, Any]:
        return {
            "task": task, "variant": variant, "deployment_id": self.deployment_id,
            "nodes": [{
                "name": n.name, "address": n.address, "zone": n.zone, "rack": n.rack, "cpus": len(n.cpus),
                "mem_mb": n.mem_mb, "data_dir": str(n.data_dir), "tmp_dir": str(n.tmp_dir),
                "agent_url": n.agent_url, "agent_token": n.agent_token,
            } for n in self.nodes],
            "config": config,
            "collectors": {"otlp_endpoint": None, "alert_webhook": None},
        }

    # ------------------------------------------------------------ agent calls
    def agent(self, node: Node, method: str, path: str, body: Any = None, grader: bool = False,
              timeout: float = 30) -> Any:
        tok = node.grader_token if grader else node.agent_token
        req = urllib.request.Request(node.agent_url + path, method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": "Bearer " + tok, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                ctype = r.headers.get_content_type()
        except urllib.error.HTTPError as e:
            body = e.read()[:200]
            message = f"{method} {path} -> {e.code}: {body!r}"
            if method == "POST" and path == "/grader/signal" and e.code == 409 and body == b"no such process\n":
                raise SignalTargetGone(message) from None
            raise AgentError(message) from None
        except urllib.error.URLError as e:
            raise AgentError(f"{method} {path}: {e.reason}") from None
        # By content type: service logs are text/plain even when every line is JSON.
        return json.loads(raw) if ctype == "application/json" else raw

    def services(self, node: Node | None = None) -> dict[str, list[dict[str, Any]]]:
        nodes = [node] if node else self.nodes
        return {n.name: self.agent(n, "GET", "/v1/services") for n in nodes}

    def procstat(self, node: Node | None = None) -> dict[str, Any]:
        return self.agent(node or self.nodes[0], "GET", "/grader/procstat", grader=True)

    def events(self, node: Node | None = None) -> list[dict[str, Any]]:
        return self.agent(node or self.nodes[0], "GET", "/grader/events", grader=True)

    def signal(self, service: str, sig: str, node: Node | None = None, group: bool = False) -> dict[str, Any]:
        return self.agent(node or self.nodes[0], "POST", "/grader/signal",
                          {"name": service, "signal": sig, "group": group}, grader=True)

    def service_logs(self, node: Node, name: str, tail: int = 200) -> str:
        raw = self.agent(node, "GET", f"/v1/services/{name}/logs?tail={tail}")
        return raw.decode(errors="replace") if isinstance(raw, bytes) else str(raw)

    # ------------------------------------------------------------ fault volume and restarts
    def fs(self, node: Node, method: str, path: str, body: Any = None) -> Any:
        if not node.fault_volume:
            raise AgentError(f"{node.name} has no fault volume")
        c = _UnixHTTP(str(node.fs_sock))
        c.request(method, path, body=None if body is None else json.dumps(body),
                  headers={"Authorization": "Bearer " + node.fs_token})
        r = c.getresponse()
        raw = r.read()
        c.close()
        if r.status != 200:
            raise AgentError(f"idfs {method} {path} -> {r.status}: {raw[:200]!r}")
        return json.loads(raw)

    def restart_service(self, node: Node, name: str) -> Any:
        return self.agent(node, "POST", "/grader/restart", {"name": name}, grader=True)
