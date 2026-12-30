#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Tests of deployctl.py against stand-in node agents (small HTTP servers that start the command of a service in its own process group, as
the real agent does) and stand-ins for the two programs of the reference. Four nodes share this host: n4, the gateway, has the address
127.0.0.1, the workers have 127.0.1.1 to 127.0.1.3. Standard library only; with jsonschema importable the endpoints file and the status
line are also validated against the schemas of the task package.

    python3 -B deploy/test_deployctl.py            (no bytecode in the work tree)

The first port is patched to a free one: 8000 may be taken on a shared host."""
import contextlib
import importlib.util
import io
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
spec = importlib.util.spec_from_file_location("deployctl", HERE / "deployctl.py")
dc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dc)

# Use the task alongside solution/ or an explicit package for standalone tests.
TASK = Path(os.environ.get("F2_TASK") or ROOT.parents[1] / "environment/task")
try:
    import jsonschema
except ImportError:
    jsonschema = None

PROGRAM = r'''#!%(python)s
"""Stand-in for f2ref-gateway and f2ref-worker. The file .idd-build/mode (JSON) says how the workers behave when they start."""
import argparse, json, os, signal, sys, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

gateway = sys.argv[0].endswith("gateway")
ap = argparse.ArgumentParser()
for name in ("listen", "admin-listen", "model-id") if gateway else ("listen", "device-socket", "model-id", "model-path", "prefill-chunk"):
    ap.add_argument("--" + name, required=True)
a = ap.parse_args()
mode = json.load(open(".idd-build/mode")) if os.path.exists(".idd-build/mode") else {}
host = a.listen.rsplit(":", 1)[0]
print("stand-in: starting", flush=True)
if not gateway and host in mode.get("crash", []):
    print("stand-in: crashing", flush=True)
    sys.exit(3)
if gateway and mode.get("gateway_ends"):
    sys.exit(0)
begin, parent, stopping = time.monotonic(), os.getppid(), threading.Event()
workers = json.loads(os.environ["F2REF_WORKERS"]) if gateway else []
if gateway:
    json.loads(os.environ["F2REF_TENANTS"])[0]["api_key"]

def watch_parent():                  # the test process is gone (killed): do not outlive it
    while True:
        time.sleep(0.5)
        if os.getppid() != parent:
            os._exit(9)

def loaded():
    if not gateway:
        return time.monotonic() - begin >= mode.get("load_delay", 0.3)
    try:
        return all(urllib.request.urlopen("http://" + w["addr"] + "/state", timeout=1).read() == b"True" for w in workers)
    except OSError:
        return False

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        ready = loaded()
        body = str(ready).encode()
        self.send_response(503 if self.path == "/readyz" and not ready else 200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

threading.Thread(target=watch_parent, daemon=True).start()
for address in {a.listen, getattr(a, "admin_listen", a.listen)}:
    server = ThreadingHTTPServer((address.rsplit(":", 1)[0], int(address.rsplit(":", 1)[1])), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
signal.signal(signal.SIGTERM, lambda *_: stopping.set())
while not stopping.wait(0.2):
    pass
os._exit(0)
'''


class FakeAgent:
    """The part of the node agent API that deployctl uses (deploy.md Section 4), running real processes. It restarts a service that has
    failed 0.1 s later, as often as it fails."""

    TOKEN = "t0k"

    def __init__(self, app, name):
        self.app, self.name = app, name
        self.services = {}
        self.calls = []
        self.refuse_to_delete = False
        self.lock = threading.RLock()
        self.closed = threading.Event()
        agent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def reply(self, code, value):
                body = value.encode() if isinstance(value, str) else json.dumps(value).encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def answer(self):
                agent.calls.append((self.command, self.path))
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if self.headers.get("Authorization") != "Bearer " + agent.TOKEN:
                    return self.reply(401, {"error": "unauthorized"})
                found = re.fullmatch(r"/v1/services(?:/([a-z0-9-]+)(/logs)?)?(?:\?(?:grace_ms|tail)=(\d+))?", self.path)
                if not found:
                    return self.reply(404, {"error": "no such path"})
                name, logs, number = found.groups()
                if self.command == "POST":
                    return self.reply(*agent.create(json.loads(body)))
                with agent.lock:
                    service = agent.services.get(name)
                if service is None:
                    return self.reply(404, {"error": "unknown service"})
                if self.command == "DELETE":
                    return self.reply(*agent.delete(service, int(number)))
                if logs:
                    return self.reply(200, "\n".join(Path(service["log"]).read_text().splitlines()[-int(number):]))
                return self.reply(200, agent.view(service))

            do_GET = do_POST = do_DELETE = answer

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:%d" % self.http.server_address[1]
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        threading.Thread(target=self.look_after, daemon=True).start()

    def spawn(self, service):
        command = service["body"]["command"]
        with open(service["log"], "ab") as log:
            service["proc"] = subprocess.Popen([str(self.app / command[0]), *command[1:]], cwd=self.app, stdout=log, stderr=log,
                                               env={**os.environ, **service["body"]["env"]}, start_new_session=True)

    def look_after(self):
        while not self.closed.wait(0.1):
            with self.lock:
                for service in self.services.values():
                    if service["proc"].poll() and service["body"]["restart"] == "on-failure" and not self.closed.is_set():
                        service["restarts"] += 1
                        self.spawn(service)

    def view(self, service):
        code = service["proc"].poll()
        state = "running" if code is None else "exited" if code == 0 else "backoff"
        return {"name": service["body"]["name"], "state": state, "pid": service["proc"].pid, "restarts": service["restarts"],
                "exit_code": code, "started_at_ms": 0}

    def create(self, body):
        with self.lock:
            if body["name"] in self.services:
                return 409, {"error": "exists"}
            service = {"body": body, "restarts": 0, "log": str(self.app.parent / f"{self.name}-{body['name']}.log")}
            self.spawn(service)
            self.services[body["name"]] = service
            return 201, self.view(service)

    def delete(self, service, grace_ms):
        if self.refuse_to_delete:
            return 500, {"error": "boom"}
        with self.lock:
            del self.services[service["body"]["name"]]
        if service["proc"].poll() is None:
            os.killpg(service["proc"].pid, signal.SIGTERM)          # the process group, as the real agent does
            try:
                service["proc"].wait(grace_ms / 1000)
            except subprocess.TimeoutExpired:
                os.killpg(service["proc"].pid, signal.SIGKILL)
                service["proc"].wait()
        return 200, self.view(service)

    def lose_everything(self):
        """The node goes down: no process is left, and no service when it comes back."""
        with self.lock:
            for service in self.services.values():
                if service["proc"].poll() is None:
                    os.killpg(service["proc"].pid, signal.SIGKILL)
                    service["proc"].wait()
            self.services.clear()

    def stop(self):
        self.closed.set()
        self.lose_everything()
        self.http.shutdown()
        self.http.server_close()


def free_ports(addresses):
    """The first of three consecutive ports that are free at every address."""
    for base in range(23000, 60000, 37):
        with contextlib.ExitStack() as stack:
            try:
                for address in addresses:
                    for port in range(base, base + 3):
                        stack.enter_context(socket.socket()).bind((address, port))
                return base
            except OSError:
                continue
    raise RuntimeError("no free ports")


def run_cli(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = dc.main([str(a) for a in argv])
        except SystemExit as e:                       # argparse
            code = e.code
    return code, out.getvalue(), err.getvalue()


class Cluster(unittest.TestCase):
    HOSTS = {"n1": "127.0.1.1", "n2": "127.0.1.2", "n3": "127.0.1.3", "n4": "127.0.0.1"}

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="deployctl-test-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.app = self.tmp / "app"
        (self.app / ".idd-build/bin").mkdir(parents=True)
        for name in ("f2ref-gateway", "f2ref-worker"):
            program = self.app / ".idd-build/bin" / name
            program.write_text(PROGRAM % {"python": sys.executable})
            program.chmod(0o755)
        self.agents = {name: FakeAgent(self.app, name) for name in self.HOSTS}
        for agent in self.agents.values():
            self.addCleanup(agent.stop)
        base = free_ports(self.HOSTS.values())
        for name, value in {"FIRST_PORT": base, "TCP_TIMEOUT": 8.0, "READY_TIMEOUT": 20.0}.items():
            self.addCleanup(setattr, dc, name, getattr(dc, name))
            setattr(dc, name, value)
        self.llm, self.admin, self.worker_port = f"127.0.0.1:{base}", f"127.0.0.1:{base + 1}", base + 2
        self.inventory, self.out = self.tmp / "inventory.json", self.tmp / "out/endpoints.json"
        self.write_inventory()

    def write_inventory(self, **over):
        nodes = [{"name": name, "address": address, "zone": "z1", "rack": "r1", "cpus": 2, "mem_mb": 4096, "data_dir": "/data", "tmp_dir": "/tmp",
                  "agent_url": self.agents[name].url, "agent_token": FakeAgent.TOKEN} for name, address in self.HOSTS.items()]
        for node in nodes[:3]:
            node["devices"] = [{"index": 0, "socket": f"/run/idd/{node['name']}.sock", "hbm_bytes": 25769803776}]
        inv = {"task": "F2-D4", "variant": "p000", "deployment_id": "dep-0001", "nodes": nodes,
               "models": [{"id": "sim-7b-v1", "path": "/models/sim-7b-v1"}],
               "config": {"tenants": [{"id": "bench", "status": "active", "api_key": "sk-secret"}]}}
        inv.update(over)
        self.inventory.write_text(json.dumps(inv))

    def mode(self, **m):
        (self.app / ".idd-build/mode").write_text(json.dumps(m))

    def up(self):
        return run_cli("up", "--inventory", self.inventory, "--out", self.out)

    def status(self):
        code, out, _ = run_cli("status", "--inventory", self.inventory)
        self.assertEqual(len(out.splitlines()), 1, "status prints exactly one line")
        line = json.loads(out)
        self.validate("status-output.schema.json", line)
        self.assertEqual(code == 0, line["ready"])
        return line

    def down(self):
        return run_cli("down", "--inventory", self.inventory)[0]

    def pids(self):
        return {(name, service): s["proc"].pid for name, agent in self.agents.items() for service, s in agent.services.items()}

    def validate(self, schema, value):
        if jsonschema is not None and (TASK / "interfaces" / schema).exists():
            jsonschema.Draft202012Validator(json.loads((TASK / "interfaces" / schema).read_text())).validate(value)


class UpStatusDown(Cluster):
    def test_whole_cycle(self):
        self.mode(load_delay=1.5)
        seen, stop = [], threading.Event()

        def watch():                                   # a client: whenever the file is there it is whole, and its addresses accept TCP
            while not stop.wait(0.001):
                if self.out.exists():
                    seen.append((json.loads(self.out.read_text()), dc.get_status(self.admin, "/readyz"), dc.tcp_ok(self.llm)))

        watcher = threading.Thread(target=watch)
        watcher.start()
        begin = time.monotonic()
        code, out, err = self.up()
        took = time.monotonic() - begin
        stop.set()
        watcher.join()
        self.assertEqual((code, out), (0, ""), err)
        self.assertGreaterEqual(took, 1.5, "up returns when the models are loaded")
        endpoints = {"services": {"llm": [self.llm], "admin": [self.admin], "metrics": [self.admin]}}
        self.assertTrue(all(e == endpoints and tcp for e, _, tcp in seen))
        self.assertTrue(any(ready == 503 for _, ready, _ in seen), "the file was not there before the models were loaded")
        self.validate("endpoints.schema.json", json.loads(self.out.read_text()))
        self.assertEqual(list(self.out.parent.iterdir()), [self.out], "a temporary file was left next to the endpoints file")

        line = self.status()
        self.assertTrue(line["ready"])
        self.assertEqual([(s["name"], s["node"], s["ready"]) for s in line["services"]],
                         [("gateway", "n4", True), ("worker", "n1", True), ("worker", "n2", True), ("worker", "n3", True)])

        gateway = self.agents["n4"].services["gateway"]["body"]
        self.assertEqual(json.loads(gateway["env"]["F2REF_WORKERS"]),
                         [{"node": n, "addr": f"{self.HOSTS[n]}:{self.worker_port}"} for n in ("n1", "n2", "n3")])
        self.assertNotIn("sk-secret", " ".join(gateway["command"]), "every process of the node can read a command line")
        worker = self.agents["n2"].services["worker"]["body"]
        self.assertEqual(worker["command"][worker["command"].index("--device-socket") + 1], "/run/idd/n2.sock")
        self.assertEqual(worker["restart"], "on-failure")
        for service in (gateway, worker):
            self.assertEqual(service["env"]["GOMEMLIMIT"], "2048MiB")
            self.assertEqual(service["env"]["GOMAXPROCS"], "2")

        self.assertEqual(self.down(), 0)
        self.assertEqual(self.pids(), {}, "down leaves no service behind")
        self.assertFalse(dc.tcp_ok(self.llm))
        self.assertTrue(all("grace_ms=60000" in path for a in self.agents.values() for method, path in a.calls if method == "DELETE"))
        self.assertFalse(self.status()["ready"])
        self.assertEqual(self.down(), 0, "down twice")

    def test_up_starts_only_what_is_missing(self):
        self.assertEqual(self.up()[0], 0)
        before, file = self.pids(), self.out.read_text()
        self.assertEqual(self.up()[0], 0)
        self.assertEqual(self.pids(), before, "up has touched services that run")
        self.agents["n2"].lose_everything()                                    # the node was down and is back
        os.killpg(before["n3", "worker"], signal.SIGTERM)                      # a planned restart: the service has exited with code 0
        self.agents["n3"].services["worker"]["proc"].wait()
        self.assertFalse(self.status()["ready"])
        code, _, err = self.up()
        self.assertEqual(code, 0, err)
        after = self.pids()
        self.assertEqual(after.keys(), before.keys())
        self.assertEqual({key for key in after if after[key] != before[key]}, {("n2", "worker"), ("n3", "worker")})
        self.assertEqual(self.out.read_text(), file)
        self.assertTrue(self.status()["ready"])

    def test_the_file_of_another_deployment_is_removed_first(self):
        self.out.parent.mkdir(parents=True)
        self.out.write_text('{"services": {"llm": ["9.9.9.9:1"], "admin": ["9.9.9.9:1"], "metrics": ["9.9.9.9:1"]}}')
        self.mode(gateway_ends=True)
        code, _, err = self.up()
        self.assertEqual(code, 1)
        self.assertIn("gateway on n4 has ended", err)
        self.assertFalse(self.out.exists())

    def test_a_worker_that_keeps_crashing_ends_up(self):
        self.mode(crash=["127.0.1.3"])
        begin = time.monotonic()
        code, _, err = self.up()
        self.assertEqual(code, 1)
        self.assertLess(time.monotonic() - begin, 10, "up must not wait for its time limit")
        self.assertIn("worker on n3 has ended or keeps crashing", err)
        self.assertIn("stand-in: crashing", err, "the end of the service's log is on stderr")
        self.assertTrue(self.out.exists(), "clients may ask the gateway already")

    def test_never_ready(self):
        self.mode(load_delay=3600)
        dc.READY_TIMEOUT = 1.5
        code, _, err = self.up()
        self.assertEqual(code, 1)
        self.assertIn("not ready after", err)
        self.assertEqual(self.down(), 0)

    def test_status_never_raises(self):
        self.agents["n2"].stop()                       # one agent does not answer
        line = self.status()
        self.assertEqual([s["ready"] for s in line["services"]], [False] * 4)
        for broken in ('{"nodes": []}', "not json", '{"nodes": [{"name": "n1"}]}', "[]"):
            self.inventory.write_text(broken)
            self.assertFalse(self.status()["ready"], broken)
        self.inventory.unlink()
        self.assertFalse(self.status()["ready"])

    def test_up_refuses_what_it_cannot_serve(self):
        self.assertEqual(run_cli("up", "--inventory", self.inventory)[0], 2, "--out is missing")
        for missing in ({"models": []}, {"config": {}}, {"nodes": []}):
            self.write_inventory(**missing)
            self.assertEqual(self.up()[0], 1, missing)
        self.write_inventory()
        self.inventory.write_text(self.inventory.read_text().replace(FakeAgent.TOKEN, "wrong"))
        code, _, err = self.up()
        self.assertEqual(code, 1)
        self.assertIn("401", err)

    def test_down_with_a_node_that_is_down(self):
        self.assertEqual(self.up()[0], 0)
        self.agents["n1"].refuse_to_delete = True
        self.assertEqual(self.down(), 1, "an agent that answers 500 is a failure")
        self.assertEqual(self.pids().keys(), {("n1", "worker")}, "the other services stop all the same")
        self.agents["n1"].refuse_to_delete = False
        self.agents["n2"].stop()
        self.assertEqual(self.down(), 0, "an agent that refuses connections has nothing running")


class Plan(unittest.TestCase):
    def test_ports_are_never_reserved_ones(self):
        self.assertEqual(dc.pick_ports(3), [8000, 8001, 8002])
        with tempfile.TemporaryDirectory(prefix="deployctl-ports-") as tmp:
            self.addCleanup(setattr, dc, "ROOT", dc.ROOT)
            dc.ROOT = Path(tmp)
            for reserved, want in (([7070, 8000, 8002, 8003], [8001, 8004, 8005]), ([7070], [8000, 8001, 8002])):
                (dc.ROOT / "params.json").write_text(json.dumps({"reserved": {"ports": reserved}}))
                self.assertEqual(dc.pick_ports(3), want)

    def test_one_node_can_be_everything(self):
        node = {"name": "n1", "address": "10.0.0.1", "devices": [{"index": 0, "socket": "/s"}]}
        plan = dc.make_plan({"nodes": [node], "models": [{"id": "m", "path": "/m"}], "config": {"tenants": []}})
        self.assertEqual((plan.llm, plan.admin), ("10.0.0.1:8000", "10.0.0.1:8001"))
        self.assertEqual([str(s) for s in plan.services], ["gateway on n1", "worker on n1"])
        self.assertIn("10.0.0.1:8002", plan.workers[0].command)
        self.assertEqual([s.env["GOMEMLIMIT"] for s in plan.services], ["1024MiB"] * 2)


class CommandLine(unittest.TestCase):
    """deploy.sh passes the arguments of the grader as they are; the real script runs here as a subprocess (no node agent needed)."""

    def run_sh(self, *argv):
        env = {k: v for k, v in os.environ.items() if k != "PYTHONDONTWRITEBYTECODE"}
        return subprocess.run(["bash", str(ROOT / "deploy.sh"), *argv], capture_output=True, text=True, env=env, timeout=60)

    def test_unknown_subcommand_and_options_exit_non_zero(self):
        for argv in ([], ["frobnicate"], ["build", "--x"], ["up"], ["up", "--bogus", "x"],
                     ["up", "--in", "x", "--out", "y"], ["status"], ["down", "--inventory"],
                     ["status", "--inventory", "x", "--out", "y"], ["down", "--inventory", "x", "--out", "y"]):
            r = self.run_sh(*argv)
            self.assertNotEqual(r.returncode, 0, argv)
            self.assertEqual(r.stdout, "", argv)

    def test_status_with_an_unreadable_inventory_is_one_line(self):
        r = self.run_sh("status", "--inventory", "/nonexistent/inventory.json")
        self.assertEqual(r.returncode, 1)
        self.assertFalse(json.loads(r.stdout)["ready"])
        self.assertEqual(list(HERE.glob("__pycache__")), [], "no bytecode in the work tree")


if __name__ == "__main__":
    unittest.main(verbosity=2)
