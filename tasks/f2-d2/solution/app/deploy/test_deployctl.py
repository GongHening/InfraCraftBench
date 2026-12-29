#!/usr/bin/env python3
# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Tests of deployctl.py against a stand-in node agent (a small HTTP server that starts the service's command in its own process
group, as the real agent does) and a stand-in for f2ref-server (a script that opens the two listeners at once and answers /readyz 200
only after a load time). Standard library only; with jsonschema importable (the repository's .venv/bin/python) the endpoints file and the
status line are also validated against the schemas of the task package.

    python3 -B deploy/test_deployctl.py            (no bytecode in the work tree)

The ports of deployctl are patched to a free pair for the tests: the real ones, 8000 and 8001, may be taken on a shared host. The real
ports and the real node agent are exercised by the gate (devctl.py in the smoke environment), not here."""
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

FAKE_SERVER = r'''#!%(python)s
"""Stand-in for f2ref-server: the flags of deploy/service.json; behaviour from .idd-build/mode (JSON), read at start."""
import argparse, json, os, signal, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ap = argparse.ArgumentParser()
for name in ("listen", "admin-listen", "device-socket", "model-id", "model-path", "vocab"):
    ap.add_argument("--" + name, required=True)
a = ap.parse_args()
mode = json.load(open(".idd-build/mode")) if os.path.exists(".idd-build/mode") else {}
json.dump({"argv": sys.argv[1:], "cwd": os.getcwd(), "pid": os.getpid(), "pgid": os.getpgid(0)}, open(".idd-build/seen.json", "w"))
print("fake server: starting", flush=True)
if mode.get("die_at_start") is not None:
    print("fake server: dying at start", flush=True)
    sys.exit(mode["die_at_start"])
t0 = time.monotonic()
stopping = threading.Event()
ppid0 = os.getppid()

def watch_parent():                  # the test process is gone (killed): do not outlive it
    while True:
        time.sleep(0.5)
        if os.getppid() != ppid0:
            os._exit(9)

threading.Thread(target=watch_parent, daemon=True).start()

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        ready = time.monotonic() - t0 >= mode.get("load_delay", 0.5) and not stopping.is_set()
        code = 200 if (self.path != "/readyz" or ready) else 503
        self.send_response(code); self.send_header("Content-Length", "2"); self.end_headers(); self.wfile.write(b"ok")

def serve(addr):
    host, port = addr.rsplit(":", 1)
    s = ThreadingHTTPServer((host, int(port)), H)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    return s

servers = [serve(a.listen)]
if a.admin_listen != a.listen:
    servers.append(serve(a.admin_listen))
signal.signal(signal.SIGTERM, lambda *_: stopping.set())
if mode.get("die_after_listen") is not None:
    time.sleep(mode["die_after_listen"])
    print("fake server: dying after the listeners opened", flush=True)
    os._exit(4)
stopping.wait()
for s in servers:
    s.shutdown()
os._exit(0)
'''


class FakeAgent:
    """The part of the node agent API that deployctl uses (deploy.md Section 4), running real processes."""

    TOKEN = "t0k"

    def __init__(self, app):
        self.app = app
        self.svcs = {}
        self.calls = []
        self.fail_delete = False
        self.lock = threading.Lock()
        agent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def reply(self, code, obj=None, text=None):
                body = (text if text is not None else json.dumps(obj)).encode()
                self.send_response(code)
                self.send_header("Content-Type", "text/plain" if text is not None else "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def handle_any(self, method):
                agent.calls.append((method, self.path))
                if self.headers.get("Authorization") != "Bearer " + agent.TOKEN:
                    return self.reply(401, {"error": "unauthorized"})
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(n)) if n else None
                path, _, query = self.path.partition("?")
                q = dict(p.split("=", 1) for p in query.split("&") if "=" in p)
                parts = path.strip("/").split("/")
                if parts[:2] != ["v1", "services"]:
                    return self.reply(404, {"error": "no such path"})
                if method == "POST" and len(parts) == 2:
                    return agent.create(self, body)
                if method == "GET" and len(parts) == 2:
                    with agent.lock:
                        return self.reply(200, [agent.view(s) for s in agent.svcs.values()])
                name = parts[2] if len(parts) > 2 else ""
                with agent.lock:
                    s = agent.svcs.get(name)
                if s is None:
                    return self.reply(404, {"error": "unknown service"})
                if method == "GET" and len(parts) == 3:
                    return self.reply(200, agent.view(s))
                if method == "GET" and parts[3:] == ["logs"]:
                    lines = Path(s["log"]).read_text(errors="replace").splitlines()[-int(q.get("tail", 200)):]
                    return self.reply(200, text="\n".join(lines) + "\n")
                if method == "DELETE":
                    if agent.fail_delete:
                        return self.reply(500, {"error": "boom"})
                    return agent.delete(self, s, int(q.get("grace_ms", 10000)))
                return self.reply(405, {"error": "method"})

            def do_GET(self):
                self.handle_any("GET")

            def do_POST(self):
                self.handle_any("POST")

            def do_DELETE(self):
                self.handle_any("DELETE")

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:%d" % self.http.server_address[1]
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

    def view(self, s):
        rc = s["proc"].poll()
        state = "running" if rc is None else ("exited" if rc == 0 else "failed")
        return {"name": s["name"], "state": state, "pid": s["proc"].pid, "restarts": 0, "exit_code": rc, "started_at_ms": s["t0"]}

    def create(self, h, body):
        name = body.get("name", "")
        if not re.fullmatch(r"[a-z0-9-]{1,32}", name) or not body.get("command") or body.get("restart") not in (None, "never", "on-failure"):
            return h.reply(400, {"error": "bad request"})
        with self.lock:
            if name in self.svcs:
                return h.reply(409, {"error": "exists"})
            argv = list(body["command"])
            if "/" in argv[0] and not os.path.isabs(argv[0]):
                argv[0] = str(Path(self.app) / argv[0])
            log = Path(self.app) / (name + ".log")
            lf = open(log, "ab")
            proc = subprocess.Popen(argv, cwd=self.app, env={**os.environ, **body.get("env", {})}, stdout=lf, stderr=lf,
                                    start_new_session=True)
            lf.close()
            self.svcs[name] = {"name": name, "proc": proc, "log": str(log), "t0": int(time.time() * 1000), "req": body}
            return h.reply(201, self.view(self.svcs[name]))

    def delete(self, h, s, grace_ms):
        proc = s["proc"]
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)          # the process group, as the real agent does
            try:
                proc.wait(grace_ms / 1000)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
        with self.lock:
            self.svcs.pop(s["name"], None)
        return h.reply(200, self.view(s))

    def stop(self):
        for s in list(self.svcs.values()):
            if s["proc"].poll() is None:
                os.killpg(s["proc"].pid, signal.SIGKILL)
                s["proc"].wait()
        self.http.shutdown()
        self.http.server_close()


def free_pair():
    """Two consecutive free ports."""
    for base in range(23000, 60000, 37):
        socks = []
        try:
            for p in (base, base + 1):
                s = socket.socket()
                socks.append(s)
                s.bind(("127.0.0.1", p))
            return base
        except OSError:
            continue
        finally:
            for s in socks:
                s.close()
    raise RuntimeError("no free pair of ports")


def run_cli(argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            code = dc.main(argv)
        except SystemExit as e:                       # argparse
            code = e.code
    return code, out.getvalue(), err.getvalue()


class Env(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="deployctl-test-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.app = self.tmp / "app"
        (self.app / ".idd-build" / "bin").mkdir(parents=True)
        (self.app / ".idd-build" / "share").mkdir()
        srv = self.app / ".idd-build" / "bin" / "f2ref-server"
        srv.write_text(FAKE_SERVER % {"python": sys.executable})
        srv.chmod(0o755)
        (self.app / ".idd-build" / "share" / "simtok-v0.merges").write_text("")
        self.agent = FakeAgent(self.app)
        self.addCleanup(self.agent.stop)
        self.base = free_pair()
        self.patches = {"FIRST_PORT": dc.FIRST_PORT, "READY_TIMEOUT": dc.READY_TIMEOUT, "TCP_TIMEOUT": dc.TCP_TIMEOUT}
        dc.FIRST_PORT = self.base
        dc.TCP_TIMEOUT, dc.READY_TIMEOUT = 8.0, 20.0         # a deployctl that waits for ever fails the test instead of hanging it
        self.addCleanup(lambda: [setattr(dc, k, v) for k, v in self.patches.items()])
        self.inv_path = self.tmp / "inventory.json"
        self.out = self.tmp / "out" / "endpoints.json"
        self.write_inventory()

    def write_inventory(self, **over):
        inv = {"task": "F2-D2", "variant": "p000", "deployment_id": "dep-0001",
               "nodes": [{"name": "n1", "address": "127.0.0.1", "zone": "z1", "rack": "r1", "cpus": 4, "mem_mb": 8192,
                          "data_dir": "/data", "tmp_dir": "/tmp", "agent_url": self.agent.url, "agent_token": FakeAgent.TOKEN,
                          "devices": [{"index": 0, "socket": "/run/idd/simaccel-0.sock", "hbm_bytes": 25769803776}]}],
               "models": [{"id": "sim-7b-v1", "path": "/models/sim-7b-v1"}], "config": {}, "collectors": {"otlp_endpoint": None, "alert_webhook": None}}
        inv.update(over)
        self.inv_path.write_text(json.dumps(inv))

    def mode(self, **m):
        (self.app / ".idd-build" / "mode").write_text(json.dumps(m))

    def up(self, limit=30.0):
        """deployctl up, in a thread: a deployctl that does not come back fails the test instead of hanging the run."""
        res = []
        th = threading.Thread(target=lambda: res.append(run_cli(["up", "--inventory", str(self.inv_path), "--out", str(self.out)])), daemon=True)
        th.start()
        th.join(limit)
        if th.is_alive():
            self.fail("up did not return within %.0f s" % limit)
        return res[0]

    def status(self):
        return run_cli(["status", "--inventory", str(self.inv_path)])

    def down(self):
        return run_cli(["down", "--inventory", str(self.inv_path)])

    def readyz(self):
        return dc.get_status("127.0.0.1:%d" % (self.base + 1), "/readyz")

    def validate(self, schema, obj):
        if jsonschema is None or not (TASK / "interfaces" / schema).exists():
            return
        jsonschema.Draft202012Validator(json.loads((TASK / "interfaces" / schema).read_text())).validate(obj)


class UpStatusDown(Env):
    def test_whole_cycle(self):
        self.mode(load_delay=1.5)
        seen_partial, seen_files, early = [], [], []
        stop = threading.Event()

        def watch():                                   # the grader: the file exists and is valid, with addresses that accept TCP, before /readyz is 200
            while not stop.is_set():
                if self.out.exists():
                    try:
                        seen_files.append(json.loads(self.out.read_text()))
                        early.append((time.monotonic(), self.readyz(), dc.tcp_ok("127.0.0.1:%d" % self.base)))
                    except ValueError as e:
                        seen_partial.append(str(e))
                time.sleep(0.001)

        w = threading.Thread(target=watch)
        w.start()
        t0 = time.monotonic()
        code, out, err = self.up()
        took = time.monotonic() - t0
        stop.set()
        w.join()
        self.assertEqual(code, 0, err)
        self.assertEqual(out, "", "up writes nothing to stdout")
        self.assertGreaterEqual(took, 1.5, "up returns when the model is loaded")
        self.assertEqual(seen_partial, [], "a reader saw a partial endpoints file")
        self.assertTrue(seen_files, "the file was never seen")
        self.assertTrue(any(r is not None and r != 200 for _, r, _ in early), "the file was not there before /readyz was 200 (%s)" % early[:3])
        self.assertTrue(all(t for _, _, t in early), "an address of the file did not accept TCP when the file appeared")
        eps = json.loads(self.out.read_text())
        self.assertEqual(eps, {"services": {"llm": ["127.0.0.1:%d" % self.base], "admin": ["127.0.0.1:%d" % (self.base + 1)],
                                            "metrics": ["127.0.0.1:%d" % (self.base + 1)]}})
        self.validate("endpoints.schema.json", eps)
        self.assertEqual([p for p in self.out.parent.iterdir()], [self.out], "a temporary file was left next to the endpoints file")

        code, out, err = self.status()
        self.assertEqual(code, 0, err)
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 1, "status prints exactly one line")
        st = json.loads(lines[0])
        self.assertTrue(st["ready"])
        self.assertEqual([(s["name"], s["node"], s["ready"]) for s in st["services"]], [("f2ref", "n1", True)])
        self.validate("status-output.schema.json", st)

        seen = json.loads((self.app / ".idd-build" / "seen.json").read_text())
        self.assertEqual(seen["argv"], ["--listen", "127.0.0.1:%d" % self.base, "--admin-listen", "127.0.0.1:%d" % (self.base + 1),
                                        "--device-socket", "/run/idd/simaccel-0.sock", "--model-id", "sim-7b-v1",
                                        "--model-path", "/models/sim-7b-v1", "--vocab", ".idd-build/share/simtok-v0.merges"])
        self.assertEqual(seen["cwd"], str(self.app))
        req = self.agent.svcs["f2ref"]["req"]
        self.assertEqual((req["name"], req["restart"], req["env"]), ("f2ref", "never", {}))
        self.assertEqual(req["command"][0], ".idd-build/bin/f2ref-server", "the command starts with the relative path, resolved by the agent")

        code, out, err = self.down()
        self.assertEqual((code, out), (0, ""), err)
        self.assertEqual(self.agent.svcs, {}, "down leaves no service behind")
        self.assertFalse(dc.tcp_ok("127.0.0.1:%d" % self.base))
        self.assertFalse(dc.tcp_ok("127.0.0.1:%d" % (self.base + 1)))
        self.assertIn("DELETE", [m for m, _ in self.agent.calls])
        self.assertIn("grace_ms=60000", [p for m, p in self.agent.calls if m == "DELETE"][0])
        self.assertEqual(self.down()[0], 0, "down twice")

    def test_status_while_loading_and_when_nothing_runs(self):
        code, out, _ = self.status()
        self.assertEqual(code, 1)
        st = json.loads(out)
        self.assertFalse(st["ready"])
        self.assertEqual(st["services"][0]["ready"], False)
        self.assertIn("does not know", st["services"][0]["detail"])
        self.validate("status-output.schema.json", st)

        self.mode(load_delay=1.0)
        # run_cli swaps sys.stdout and sys.stderr for the whole process: the concurrent up calls main directly (it prints to stderr only)
        threading.Thread(target=lambda: dc.main(["up", "--inventory", str(self.inv_path), "--out", str(self.out)])).start()
        deadline = time.monotonic() + 10
        while not self.out.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        code, out, _ = self.status()
        self.assertEqual(code, 1, "ready before the model is loaded")
        st = json.loads(out)
        self.assertEqual((st["ready"], len(out.strip().splitlines())), (False, 1))
        self.assertIn("503", st["services"][0]["detail"])
        deadline = time.monotonic() + 10
        while self.status()[0] != 0 and time.monotonic() < deadline:
            time.sleep(0.1)
        self.assertEqual(self.status()[0], 0)

    def test_status_never_raises(self):
        self.agent.stop()                              # the agent does not answer
        code, out, _ = self.status()
        st = json.loads(out)
        self.assertEqual((code, st["ready"], len(out.strip().splitlines())), (1, False, 1))
        self.assertTrue(st["services"][0]["detail"])
        self.validate("status-output.schema.json", st)
        for broken in ('{"nodes": []}', "not json", '{"nodes": [{"name": "n1"}]}'):
            self.inv_path.write_text(broken)
            code, out, _ = self.status()
            self.assertEqual(code, 1)
            self.assertEqual(len(out.strip().splitlines()), 1, broken)
            self.assertFalse(json.loads(out)["ready"])
        self.inv_path.unlink()
        code, out, _ = self.status()
        self.assertEqual((code, json.loads(out)["ready"]), (1, False))

    def test_a_service_of_that_name_is_replaced(self):
        self.mode(load_delay=0.3)
        self.assertEqual(self.up()[0], 0)
        first = self.agent.svcs["f2ref"]["proc"].pid
        self.out.unlink()
        code, _, err = self.up()                       # 409 -> DELETE -> POST
        self.assertEqual(code, 0, err)
        self.assertNotEqual(self.agent.svcs["f2ref"]["proc"].pid, first)
        self.assertIn(("POST", "/v1/services"), self.agent.calls)
        self.assertEqual([m for m, _ in self.agent.calls].count("POST"), 3)   # POST, POST (409), POST
        self.assertTrue(self.out.exists())
        self.assertEqual(self.down()[0], 0)

    def test_a_stale_endpoints_file_is_removed_first(self):
        self.out.parent.mkdir(parents=True)
        self.out.write_text('{"services": {"llm": ["9.9.9.9:1"], "admin": ["9.9.9.9:1"], "metrics": ["9.9.9.9:1"]}}')
        self.mode(die_at_start=3)
        code, _, _ = self.up()
        self.assertEqual(code, 1)
        self.assertFalse(self.out.exists(), "a failed up must not leave the file of an earlier deployment")

    def test_the_service_dies_at_start(self):
        self.mode(die_at_start=3)
        t0 = time.monotonic()
        code, out, err = self.up()
        self.assertEqual(code, 1)
        self.assertLess(time.monotonic() - t0, 4, "up must notice that the service has ended, not run into its time limit")
        self.assertIn("dying at start", err, "the tail of the service log is on stderr")
        self.assertEqual(out, "")

    def test_the_service_dies_before_it_is_ready(self):
        self.mode(die_after_listen=0.5, load_delay=60)
        t0 = time.monotonic()
        code, _, err = self.up()
        self.assertEqual(code, 1)
        self.assertLess(time.monotonic() - t0, 5, "up must notice that the service has ended, not run into its time limit")
        self.assertTrue(self.out.exists(), "the endpoints file was written as soon as the addresses accepted connections")
        self.assertIn("dying after the listeners opened", err)

    def test_never_ready(self):
        self.mode(load_delay=3600)
        dc.READY_TIMEOUT = 1.5
        t0 = time.monotonic()
        code, _, err = self.up(limit=10)
        self.assertEqual(code, 1)
        self.assertTrue(1.4 <= time.monotonic() - t0 < 6)
        self.assertIn("not ready after", err)
        self.assertEqual(self.down()[0], 0)

    def test_up_rejects_what_it_cannot_serve(self):
        code, _, err = run_cli(["up", "--inventory", str(self.inv_path)])
        self.assertEqual(code, 2)
        self.write_inventory(models=[])
        self.assertEqual(self.up()[0], 1)
        self.write_inventory()
        inv = json.loads(self.inv_path.read_text())
        inv["nodes"][0]["devices"] = []
        self.inv_path.write_text(json.dumps(inv))
        self.assertEqual(self.up()[0], 1)
        inv["nodes"][0]["agent_token"] = "wrong"
        inv["nodes"][0]["devices"] = [{"index": 0, "socket": "/s"}]
        self.inv_path.write_text(json.dumps(inv))
        code, _, err = self.up()
        self.assertEqual(code, 1)
        self.assertIn("401", err)

    def test_down_cases(self):
        self.assertEqual(self.down()[0], 0, "nothing running")
        self.mode(load_delay=0.2)
        self.assertEqual(self.up()[0], 0)
        self.agent.fail_delete = True
        self.assertEqual(self.down()[0], 1, "an agent that answers 500 is a failure")
        self.agent.fail_delete = False
        self.agent.stop()
        code, _, err = self.down()
        self.assertEqual(code, 0, "an agent that refuses connections has nothing running")
        self.assertIn("nothing to stop", err)


class Ports(unittest.TestCase):
    def setUp(self):
        self.old = (dc.ROOT, dc.FIRST_PORT)
        self.tmp = Path(tempfile.mkdtemp(prefix="deployctl-ports-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        dc.ROOT = self.tmp
        dc.FIRST_PORT = 8000
        self.addCleanup(lambda: (setattr(dc, "ROOT", self.old[0]), setattr(dc, "FIRST_PORT", self.old[1])))

    def test_real_params_json(self):
        dc.ROOT = ROOT
        self.assertEqual(dc.pick_ports(), (8000, 8001))

    def test_reserved_ports_come_from_params_json(self):
        (self.tmp / "params.json").write_text(json.dumps({"reserved": {"ports": [7070, 8000, 8002, 8003]}}))
        self.assertEqual(dc.pick_ports(), (8001, 8004))
        (self.tmp / "params.json").write_text(json.dumps({"reserved": {"ports": [7070, 7071, 9464]}}))
        self.assertEqual(dc.pick_ports(), (8000, 8001))

    def test_defaults_when_params_json_is_unusable(self):
        self.assertEqual(dc.pick_ports(), (8000, 8001))
        for bad in ("not json", "{}", '{"reserved": {"ports": "x"}}', '{"reserved": null}'):
            (self.tmp / "params.json").write_text(bad)
            self.assertEqual(dc.pick_ports(), (8000, 8001), bad)
        self.assertTrue({7070, 7071, 9464} <= dc.reserved_ports())

    def test_never_a_reserved_port(self):
        for reserved in ([8000], [8001], [8000, 8001], [7070, 8000, 8001, 8002, 8003, 8004, 8005]):
            (self.tmp / "params.json").write_text(json.dumps({"reserved": {"ports": reserved}}))
            a, b = dc.pick_ports()
            self.assertTrue(a not in reserved and b not in reserved and a != b and a >= 8000, (reserved, a, b))


class CommandLine(unittest.TestCase):
    """deploy.sh passes the arguments of the grader as they are; the real script runs here as a subprocess (no node agent needed)."""

    def run_sh(self, *argv, expect=None):
        env = {k: v for k, v in os.environ.items() if k != "PYTHONDONTWRITEBYTECODE"}
        return subprocess.run(["bash", str(ROOT / "deploy.sh"), *argv], capture_output=True, text=True, env=env, timeout=60)

    def test_unknown_subcommand_and_options_exit_non_zero(self):
        for argv in ([], ["frobnicate"], ["build", "--x"], ["up"], ["up", "--bogus", "x"], ["status"], ["down", "--inventory"]):
            r = self.run_sh(*argv)
            self.assertNotEqual(r.returncode, 0, argv)
            self.assertEqual(r.stdout, "", argv)

    def test_status_with_an_unreadable_inventory_is_one_line(self):
        r = self.run_sh("status", "--inventory", "/nonexistent/inventory.json")
        self.assertEqual(r.returncode, 1)
        self.assertEqual(len(r.stdout.strip().splitlines()), 1)
        self.assertFalse(json.loads(r.stdout)["ready"])

    def test_no_bytecode_in_the_work_tree(self):
        self.run_sh("status", "--inventory", "/nonexistent/inventory.json")
        self.assertEqual(list(HERE.glob("__pycache__")), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
