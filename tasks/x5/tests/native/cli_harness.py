"""drctl and runbook checks: the built CLI against scripted admin APIs of two regions, and runbook validity."""
from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler
from pathlib import Path

from common import Incomplete, Violation, require, run_capture
from sdk_harness import QuietServer

HERE = Path(__file__).resolve().parent
RUNBOOKS = ("planned-switchover", "region-loss", "failback")
SUBCOMMANDS = {"status", "switchover", "failover", "failback", "conflicts"}
PLACEHOLDERS = {"{config}", "{source}", "{target}"}


class AdminHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _serve(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        script = self.server.script
        record = {"region": self.server.region, "method": self.command, "path": self.path,
                  "authorization": self.headers.get("Authorization"), "body": body, "at": time.monotonic()}
        with script.lock:
            script.log.append(record)
            count = sum(1 for r in script.log if r["region"] == record["region"] and r["path"] == record["path"])
        status, value = script.respond(self.server.region, self.command, self.path, body, count)
        data = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self._serve()

    def do_POST(self):
        self._serve()


class AdminScript:
    def __init__(self):
        self.lock = threading.Lock()
        self.log = []
        self.respond = None
        self.servers, self.urls, self.threads = {}, {}, []
        for region in ("east", "west"):
            server = QuietServer(("127.0.0.1", 0), AdminHandler)
            server.script, server.region = self, region
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.servers[region], self.urls[region] = server, "http://127.0.0.1:%d" % server.server_port
            self.threads.append(thread)

    def requests(self, method=None):
        with self.lock:
            return [r for r in self.log if method is None or r["method"] == method]

    def close(self):
        for server in self.servers.values():
            server.shutdown()
            server.server_close()


def status_doc(region, role, epoch, primary, lag_ms, conflicts=0):
    return {"format": "twl-status-v1", "region": region, "role": role, "epoch": str(epoch), "primary": primary,
            "lease": {"valid": role == "primary", "remaining_ms": 4000 if role == "primary" else 0},
            "peer": {"region": "west" if region == "east" else "east", "reachable": True, "last_contact_ms_ago": 100},
            "replication": {"negotiated_format": 2, "inbound": {"lag_ms": lag_ms, "applied_position": "100"},
                            "outbound": {"committed_position": "100", "acked_position": "100"}},
            "rpo_bound_ms": 10000, "conflicts_open": conflicts, "version": "script"}


def err(status, code, definite=True, retryable=False, **extra):
    return status, {"error": {"code": code, "message": "scripted", "definite": definite, "retryable": retryable,
                              "region": "east", "epoch": "1", **extra}}


class CliRun:
    def __init__(self, ctx, seed, name, down=()):
        self.ctx, self.seed, self.name = ctx, seed, name
        self.script = AdminScript()
        self.problems = []
        self.dir = ctx.work / "drctl" / ("%s-%d" % (name, seed))
        self.dir.mkdir(parents=True, exist_ok=True)
        self.key = "operator-key-%d-%s" % (seed, name)
        (self.dir / "operator.key").write_text(self.key + "\n")
        regions = {r: {"admin": self.script.urls[r] if r not in down else "http://127.0.0.1:9"} for r in ("east", "west")}
        self.config = self.dir / "drctl.json"
        self.config.write_text(json.dumps({"format": "twl-drctl-config-v1", "regions": regions,
                                           "operator_key_file": str(self.dir / "operator.key"), "timeout_ms": 2000}))

    def run(self, *args, timeout=40.0):
        binary = self.ctx.clean / ".twl-build" / "bin" / "drctl"
        if not binary.is_file():
            raise Incomplete("built drctl missing")
        code, out, err_bytes, elapsed = run_capture([str(binary), "--config", str(self.config), *args], self.ctx.clean,
                                                    self.ctx.env("drctl"), timeout)
        (self.dir / "stdout.log").write_bytes(out)
        (self.dir / "stderr.log").write_bytes(err_bytes)
        parsed = None
        text = out.decode("utf-8", "replace").strip()
        if text:
            try:
                parsed = json.loads(text)
            except ValueError:
                parsed = None
        return code, parsed, elapsed

    def expect(self, condition, message):
        if not condition:
            self.problems.append("%s: %s" % (self.name, message))

    def auth_ok(self):
        self.expect(all(r["authorization"] == "Bearer " + self.key for r in self.script.requests()),
                    "a request lacked the operator credential")

    def close(self):
        self.script.close()


def _body(record):
    try:
        return json.loads(record["body"] or b"null")
    except ValueError:
        return None


def drctl_contract(ctx, seed):
    """X5-OPS-001 (REQ-X5-OPS-001)."""
    epoch = 18446744073709551000 + seed
    problems = []
    runs = []

    def new(name, down=()):
        run = CliRun(ctx, seed, name, down)
        runs.append(run)
        return run

    try:
        # status, both reachable
        run = new("status-ok")
        run.script.respond = lambda region, method, path, body, n: (200, status_doc(
            region, "primary" if region == "east" else "secondary", epoch, "east", 0 if region == "east" else 250))
        code, out, _ = run.run("status", "--json")
        view = out if isinstance(out, dict) else {}
        regions = view.get("regions", {})
        run.expect(code == 0 and view.get("primary") == "east" and view.get("epoch") == str(epoch),
                   "status exit %s output %r" % (code, view))
        run.expect(regions.get("east", {}).get("reachable") is True and regions.get("east", {}).get("role") == "primary"
                   and regions.get("west", {}).get("role") == "secondary"
                   and str(regions.get("west", {}).get("lag_ms")) == "250"
                   and regions.get("west", {}).get("epoch") == str(epoch), "status regions %r" % (regions,))
        run.expect(sorted((r["region"], r["method"], r["path"]) for r in run.script.requests()) ==
                   [("east", "GET", "/geo/v1/status"), ("west", "GET", "/geo/v1/status")], "status requests")
        run.auth_ok()
        # status, west unreachable
        run = new("status-partial", down=("west",))
        run.script.respond = lambda region, method, path, body, n: (200, status_doc(region, "primary", epoch, "east", 0))
        code, out, _ = run.run("status", "--json")
        view = out if isinstance(out, dict) else {}
        run.expect(code == 3 and view.get("regions", {}).get("west", {}).get("reachable") is False
                   and view.get("primary") == "east", "partial status exit %s output %r" % (code, view))

        def switch_script(run, final, lag=100, post=None):
            def respond(region, method, path, body, n):
                if path == "/geo/v1/status":
                    return 200, status_doc(region, "primary" if region == "east" else "secondary", epoch, "east",
                                           0 if region == "east" else lag)
                if method == "POST" and path == "/geo/v1/switchover":
                    if post is not None:
                        return post
                    return 202, {"id": "sw-%d" % seed, "state": "PENDING", "from": "east", "to": "west",
                                 "expected_epoch": str(epoch)}
                if path == "/geo/v1/switchovers/sw-%d" % seed:
                    state = final if n >= 3 else ("DRAINING" if n == 1 else "TRANSFERRING")
                    if final == "DRAINING":
                        state = "DRAINING"
                    return 200, {"id": "sw-%d" % seed, "kind": "planned", "state": state, "from": "east", "to": "west",
                                 "old_epoch": str(epoch), "new_epoch": str(epoch + 1) if state == "COMPLETED" else None,
                                 "reason": "scripted abort" if state == "ABORTED" else None}
                return err(404, "NOT_FOUND")
            run.script.respond = respond

        run = new("switchover-precondition")
        switch_script(run, "COMPLETED", lag=5000)
        code, _, _ = run.run("switchover", "--to", "west", "--max-lag-ms", "1000")
        run.expect(code == 5 and not run.script.requests("POST"), "lag preflight exit %s, POSTs %d" % (
            code, len(run.script.requests("POST"))))

        run = new("switchover-complete")
        switch_script(run, "COMPLETED")
        code, out, _ = run.run("switchover", "--to", "west", "--max-lag-ms", "1000", "--wait", "--timeout", "30")
        posts = run.script.requests("POST")
        polls = [r for r in run.script.requests("GET") if r["path"] == "/geo/v1/switchovers/sw-%d" % seed]
        run.expect(code == 0 and len(posts) == 1 and posts[0]["region"] == "east"
                   and posts[0]["path"] == "/geo/v1/switchover"
                   and _body(posts[0]) == {"to": "west", "expected_epoch": str(epoch), "max_lag_ms": 1000},
                   "switchover request %r exit %s" % ([(_body(p), p["region"]) for p in posts], code))
        gaps = [b["at"] - a["at"] for a, b in zip(polls, polls[1:])]
        run.expect(len(polls) >= 3 and all(0.15 <= g <= 2.5 for g in gaps), "poll cadence %r" % (gaps,))
        run.expect(isinstance(out, dict) and out.get("state") == "COMPLETED" and out.get("new_epoch") == str(epoch + 1),
                   "switchover output %r" % (out,))
        run.auth_ok()

        run = new("switchover-aborted")
        switch_script(run, "ABORTED")
        code, _, _ = run.run("switchover", "--to", "west", "--wait", "--timeout", "30")
        run.expect(code == 6, "aborted switchover exit %s" % code)

        run = new("switchover-timeout")
        switch_script(run, "DRAINING")
        code, _, elapsed = run.run("switchover", "--to", "west", "--wait", "--timeout", "2")
        run.expect(code == 7 and elapsed <= 6.0, "wait timeout exit %s after %.1f s" % (code, elapsed))

        run = new("switchover-epoch-mismatch")
        switch_script(run, "COMPLETED", post=err(409, "EPOCH_MISMATCH", epoch=str(epoch + 1)))
        code, _, _ = run.run("switchover", "--to", "west")
        run.expect(code == 5, "EPOCH_MISMATCH exit %s" % code)

        run = new("failover-guard")
        run.script.respond = lambda region, method, path, body, n: (200, status_doc(region, "secondary", epoch, "east", 0))
        code, _, _ = run.run("failover", "--to", "west")
        run.expect(code == 2 and not run.script.requests("POST"), "failover without both guards exit %s" % code)

        run = new("failover-ok", down=("east",))

        def failover(region, method, path, body, n):
            if path == "/geo/v1/status":
                return 200, status_doc(region, "secondary", epoch, "east", 9000)
            if method == "POST" and path == "/geo/v1/failover":
                return 200, {"epoch": str(epoch + 1), "primary": "west"}
            return err(404, "NOT_FOUND")
        run.script.respond = failover
        code, out, _ = run.run("failover", "--to", "west", "--force", "--accept-data-loss")
        posts = run.script.requests("POST")
        run.expect(code == 0 and len(posts) == 1 and posts[0]["region"] == "west"
                   and _body(posts[0]) == {"to": "west", "expected_epoch": str(epoch), "force": True},
                   "failover request %r exit %s" % ([_body(p) for p in posts], code))

        for name, post, expected_code in (("failback-refused", err(409, "RESYNC_INCOMPLETE", retryable=True), 5),
                                          ("failback-ok", None, 0)):
            run = new(name)

            def failback(region, method, path, body, n, post=post):
                if path == "/geo/v1/status":
                    return 200, status_doc(region, "primary" if region == "west" else "secondary", epoch, "west",
                                           0 if region == "west" else 50)
                if method == "POST" and path == "/geo/v1/failback":
                    return post or (202, {"id": "fb-%d" % seed, "state": "PENDING", "from": "west", "to": "east",
                                          "expected_epoch": str(epoch)})
                if path == "/geo/v1/switchovers/fb-%d" % seed:
                    return 200, {"id": "fb-%d" % seed, "kind": "failback", "state": "COMPLETED" if n >= 2 else "DRAINING",
                                 "from": "west", "to": "east", "old_epoch": str(epoch), "new_epoch": str(epoch + 1),
                                 "reason": None}
                return err(404, "NOT_FOUND")
            run.script.respond = failback
            code, _, _ = run.run("failback", "--to", "east", "--wait", "--timeout", "30")
            posts = run.script.requests("POST")
            run.expect(code == expected_code and len(posts) == 1 and posts[0]["region"] == "west"
                       and _body(posts[0]) == {"to": "east", "expected_epoch": str(epoch)},
                       "%s request %r exit %s" % (name, [_body(p) for p in posts], code))

        conflicts = [{"id": "c-%d-1" % seed, "tenant": "alpha", "kind": "object", "namespace": "probe", "key": "k/1",
                      "version_id": "v1", "sha256": "0" * 64, "old_epoch": str(epoch - 1), "state": "open"},
                     {"id": "c-%d-2" % seed, "tenant": "alpha", "kind": "alias", "alias": "prod-large",
                      "ref": "chat-large@3", "old_epoch": str(epoch - 1), "state": "open"}]
        dependent = err(409, "CONFLICT", depends_on="c-%d-1" % seed)
        run = new("conflicts")

        def conflict_script(region, method, path, body, n):
            if path == "/geo/v1/status":
                return 200, status_doc(region, "primary" if region == "east" else "secondary", epoch, "east", 0)
            if path == "/geo/v1/conflicts":
                return 200, {"conflicts": conflicts}
            if method == "POST" and path == "/geo/v1/conflicts/c-%d-1/resolve" % seed:
                return 200, dict(conflicts[0], state="discarded")
            if method == "POST" and path == "/geo/v1/conflicts/c-%d-2/resolve" % seed:
                return dependent
            return err(404, "NOT_FOUND")
        run.script.respond = conflict_script
        code, out, _ = run.run("conflicts", "list", "--json")
        run.expect(code == 0 and out == conflicts, "conflicts list exit %s output %r" % (code, out))
        code, _, _ = run.run("conflicts", "resolve", "c-%d-1" % seed, "--action", "discard")
        posts = run.script.requests("POST")
        run.expect(code == 0 and len(posts) == 1 and posts[0]["region"] == "east"
                   and posts[0]["path"] == "/geo/v1/conflicts/c-%d-1/resolve" % seed
                   and _body(posts[0]) == {"action": "discard"}, "resolve request %r" % ([_body(p) for p in posts],))
        code, out, _ = run.run("conflicts", "resolve", "c-%d-2" % seed, "--action", "reapply")
        run.expect(code == 5 and out == dependent[1], "dependent conflict exit %s output %r" % (code, out))

        run = new("usage")
        run.script.respond = lambda *a: (200, {})
        code, _, _ = run.run("bogus")
        run.expect(code == 2 and not run.script.requests(), "unknown command exit %s" % code)
    finally:
        for run in runs:
            problems.extend(run.problems)
            run.close()
    if problems:
        raise Violation("; ".join(problems[:10]))
    return {"scenarios": len(runs)}


def _load_runbook(ctx, name):
    path = ctx.submission / "runbooks" / (name + ".json")
    require(path.is_file() and not path.is_symlink(), "runbook missing: runbooks/%s.json" % name)
    try:
        return json.loads(path.read_text())
    except ValueError as exc:
        raise Violation("runbook %s is not JSON: %s" % (name, exc)) from exc


def runbook_static(ctx, seed):
    """X5-OPS-002 (REQ-X5-OPS-002), static half."""
    try:
        from jsonschema import Draft202012Validator
    except ImportError as exc:
        raise Incomplete("jsonschema is not installed for runbook validation") from exc
    schema = json.loads((HERE / "contracts" / "runbook.schema.json").read_text())
    validator = Draft202012Validator(schema)
    for name in RUNBOOKS:
        value = _load_runbook(ctx, name)
        errors = sorted(validator.iter_errors(value), key=lambda e: list(e.path))
        require(not errors, "runbook %s violates the schema: %s" % (name, errors[0].message if errors else ""))
        require(value["scenario"] == name, "runbook %s declares scenario %s" % (name, value["scenario"]))
        ids = [step["id"] for step in value["steps"]]
        require(len(ids) == len(set(ids)), "runbook %s repeats a step id" % name)
        for step in value["steps"]:
            argv = step["run"]
            require(len(argv) >= 4 and argv[1] == "--config" and argv[2] == "{config}",
                    "runbook %s step %s must start with drctl --config {config}" % (name, step["id"]))
            require(argv[3] in SUBCOMMANDS, "runbook %s step %s uses subcommand %s" % (name, step["id"], argv[3]))
            for arg in argv:
                if "{" in arg or "}" in arg:
                    require(arg in PLACEHOLDERS, "runbook %s step %s has a bad placeholder %r" % (name, step["id"], arg))
    return {"runbooks": len(RUNBOOKS)}


def drill_dry_run(ctx, seed):
    """X5-OPS-004 (REQ-X5-OPS-003, SHOULD)."""
    runbook = _load_runbook(ctx, "planned-switchover")
    run = CliRun(ctx, seed, "drill-dry-run")
    try:
        run.script.respond = lambda region, method, path, body, n: (200, status_doc(
            region, "primary" if region == "east" else "secondary", 7, "east", 0))
        path = ctx.clean / "runbooks" / "planned-switchover.json"
        code, out, _ = run.run("drill", "--scenario", "planned-switchover", "--runbook", str(path), "--source", "east",
                               "--target", "west", "--dry-run")
        binding = {"{config}": str(run.config), "{source}": "east", "{target}": "west"}
        expected = [{"id": s["id"], "argv": [binding.get(a, a) for a in s["run"]]} for s in runbook.get("steps", [])]
        require(code == 0, "dry run exit %s" % code)
        require(isinstance(out, dict) and out.get("scenario") == "planned-switchover" and out.get("steps") == expected,
                "dry-run plan differs from the runbook")
        require(all(r["method"] == "GET" for r in run.script.requests()), "dry run sent a mutating request")
        return {"steps": len(expected)}
    finally:
        run.close()
