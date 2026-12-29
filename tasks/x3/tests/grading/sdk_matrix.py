"""Local SDK stage: offline `build.sh sdk`, then every sdk-testee against evaluator script servers.

Submitted code runs only as subprocesses (own session, scrubbed environment, timeouts).
The grader process never imports it.
"""
from __future__ import annotations

from contextlib import nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import signal
import struct
import subprocess
import threading
import time
from urllib.parse import parse_qsl, unquote, urlsplit

from model import InfraError, Incomplete, Violation, require, strict_json
from sdk_cases import cases, cli_cases
import sdk_container

LANGUAGES = ("python", "go", "javascript", "typescript", "rust", "java", "cpp")
COMPILED = {"go", "rust", "java", "cpp"}
SCRIPTED = {"javascript", "typescript"}
TOLERANCE_MS = 25
TIMEOUT = "no exit within 60 s"
PRINTABLE = set(range(0x21, 0x7F))


class ScriptServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, script):
        super().__init__(("127.0.0.1", 0), ScriptHandler)
        self.script, self.requests, self.lock = list(script), [], threading.Lock()


class ScriptHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def _serve(self):
        start = time.monotonic_ns()
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        with self.server.lock:
            index = len(self.server.requests)
            record = {"method": self.command, "target": self.path, "headers": {k.lower(): v for k, v in self.headers.items()},
                      "body": body.decode("utf-8", "replace"), "start_ns": start, "end_ns": None}
            self.server.requests.append(record)
            action = self.server.script[index] if index < len(self.server.script) else \
                {"status": 500, "headers": {}, "body": '{"error":{"code":"UNSCRIPTED","message":"x","retryable":false}}', "delay_ms": 0}
        if action.get("delay_ms"):
            time.sleep(action["delay_ms"] / 1000.0)
        payload = action["body"].encode("utf-8")
        # Taken before the reply leaves, so that a delay of this thread cannot shorten a measured wait.
        record["end_ns"] = time.monotonic_ns()
        try:
            self.send_response(action["status"])
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            for name, value in action.get("headers", {}).items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(payload)
        except OSError:
            pass

    do_GET = do_POST = do_PUT = do_DELETE = _serve


def twice(action, *args):
    """Repeat an evaluator action (not the program under test) that failed once."""
    try:
        return action(*args)
    except (OSError, RuntimeError, subprocess.SubprocessError):
        return action(*args)


def frame(value) -> bytes:
    data = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return struct.pack(">I", len(data)) + data


def unframe(raw: bytes) -> list:
    frames, position = [], 0
    while position < len(raw):
        require(position + 4 <= len(raw), "truncated sdk-testee frame prefix")
        size = struct.unpack(">I", raw[position:position + 4])[0]
        position += 4
        require(0 < size <= 4194304 and position + size <= len(raw), "invalid or truncated sdk-testee frame")
        try:
            frames.append(strict_json(raw[position:position + size]))
        except (ValueError, UnicodeDecodeError) as error:
            raise Violation("sdk-testee frame is not strict UTF-8 JSON: %s" % error) from None
        position += size
    return frames


def scrubbed_environment(work: Path) -> dict:
    environment = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL", "SSL_CERT_FILE") if key in os.environ}
    home = work / "home"
    home.mkdir(parents=True, exist_ok=True)
    environment.update({"HOME": str(home), "TMPDIR": str(home), "GOPROXY": "off", "GOSUMDB": "off", "GOTOOLCHAIN": "local",
                        "GOFLAGS": "-modcacherw", "GOCACHE": str(work / "go-cache"), "GOPATH": str(work / "go-path"),
                        "npm_config_offline": "true", "CARGO_NET_OFFLINE": "true", "PYTHONDONTWRITEBYTECODE": "1"})
    return environment


def run_process(command, cwd, environment, timeout, stdin_bytes=b"", split=False, log=None):
    process = subprocess.Popen(command, cwd=cwd, env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, start_new_session=True)
    try:
        try:
            if split:
                for index in range(0, len(stdin_bytes), 3):
                    process.stdin.write(stdin_bytes[index:index + 3])
                    process.stdin.flush()
                    time.sleep(0.002)
                # communicate closes stdin after flushing the remaining buffered bytes.
                stdout, stderr = process.communicate(timeout=timeout)
            else:
                stdout, stderr = process.communicate(stdin_bytes, timeout=timeout)
        except BrokenPipeError:
            process.stdin = None
            stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.communicate()
        raise Violation("%s s time limit exceeded" % timeout) from None
    if log is not None:
        log.write_bytes(stderr[-100000:])
    return process.returncode, stdout, stderr


class SdkStage:
    """Builds once, then serves per-seed results to the two SDK checks."""

    def __init__(self, submission: Path, out: Path):
        self.submission, self.out = submission, out
        self.build_error, self.languages, self.results, self.cli = None, None, {}, None

    def build(self):
        if self.languages is not None or self.build_error is not None:
            return
        containerized = bool(os.environ.get("CB_X3_SDK_IMAGE"))
        missing = [] if containerized else [tool for tool in ("bash", "python3", "go", "node") if shutil.which(tool) is None]
        if missing:
            self.build_error = Incomplete("SDK toolchains unavailable on the evaluator host: " + ", ".join(missing))
            return
        work = self.out / "sdk-work"
        source = work / "source"
        shutil.copytree(self.submission, source, symlinks=False,
                        ignore=shutil.ignore_patterns(".git", "__pycache__", "node_modules", "target", ".idd-build"))
        output = work / "sdk-build"
        environment = scrubbed_environment(work)
        log = self.out / "sdk-build.log"
        try:
            if containerized:
                code, _, _ = sdk_container.build(run_process, source, output, environment, log)
            else:
                code, _, _ = run_process(["bash", "build.sh", "sdk", "--out", str(output)], source, environment,
                                         sdk_container.BUILD_LIMIT_S,
                                         log=log)
        except Violation as error:
            self.build_error = Violation("`build.sh sdk`: %s" % error)
            return
        if code != 0:
            self.build_error = Violation("`build.sh sdk` failed with exit %d (see sdk-build.log)" % code)
            return
        # Docker resolves bind sources on the host. A submitted symlink must
        # never redirect the live root or a matrix language mount outside DIR.
        try:
            root = output.resolve()
            safe = not output.is_symlink() and all((output / lang).resolve().is_relative_to(root)
                                                   for lang in LANGUAGES)
        except (OSError, RuntimeError) as error:
            self.build_error = Violation("the output of `build.sh sdk` cannot be resolved: %s" % error)
            return
        if not safe:
            self.build_error = Violation("`build.sh sdk` left a link in its output that leads outside DIR")
            return
        found = [lang for lang in LANGUAGES if (output / lang / "sdk-testee").is_file()
                 and os.access(output / lang / "sdk-testee", os.X_OK)]
        if not ("python" in found and COMPILED & set(found) and SCRIPTED & set(found)):
            self.build_error = Violation("SDKs required in Python, Go/Rust/Java/C++ and JavaScript/TypeScript; built: %s" % found)
            return
        self.node = None
        if containerized and SCRIPTED & set(found):
            from sdk_live import stage_node

            node_stage = work / 'node-stage'
            node_stage.mkdir()
            try:
                self.node = twice(stage_node, os.environ['CB_X3_SDK_IMAGE'], node_stage, self.out)
            except (OSError, subprocess.SubprocessError) as error:
                self.build_error = InfraError("cannot stage the evaluator's Node.js: %s" % error)
                return
        self.output, self.environment, self.languages = output, environment, found

    def run_seed(self, seed):
        self.build()
        if self.build_error is not None:
            raise self.build_error
        if seed in self.results:
            return self.results[seed]
        per_language = {}
        for language in self.languages:
            outcomes = {}
            for case in cases(seed):
                try:
                    outcomes[case["id"]] = twice(self.run_case, language, case)
                except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                    self.build_error = InfraError("the SDK sandbox did not start: %s" % error)
                    raise self.build_error from None
                if outcomes[case["id"]]["problem"] == TIMEOUT:
                    break  # one hanging program must not cost a minute in every case
            per_language[language] = outcomes
        self.results[seed] = per_language
        (self.out / ("sdk-observations-%d.json" % seed)).write_text(json.dumps(per_language, indent=1, sort_keys=True))
        return per_language

    def run_case(self, language, case):
        server = ScriptServer(case["script"])
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            config = dict(case["config"], base_url="http://127.0.0.1:%d" % server.server_address[1])
            operation = {"cmd": "op", "id": 7, "op": case["op"], "args": case["args"]}
            if case["frames"] == "before-connect":
                sent = [{"cmd": "hello"}, operation, {"cmd": "connect", "config": config}, {"cmd": "close"}, {"cmd": "bye"}]
            else:
                sent = [{"cmd": "hello"}, {"cmd": "connect", "config": config}, operation, {"cmd": "close"}, {"cmd": "bye"}]
            testee = self.output / language / "sdk-testee"
            containerized = bool(os.environ.get("CB_X3_SDK_IMAGE"))
            node = self.node if language in SCRIPTED else None
            sandbox = (sdk_container.testee(testee, server.server_address, node) if containerized
                       else nullcontext([str(testee)]))
            environment = os.environ if containerized else self.environment
            with sandbox as command:
                problem, frames = None, None
                try:
                    code, stdout, stderr = run_process(command, self.output / language, environment, 60,
                                                       b"".join(frame(f) for f in sent), split=case["split"])
                except Violation:
                    code, stdout, stderr, problem = None, b"", b"", TIMEOUT
            if code == 0:
                try:
                    frames = unframe(stdout)
                except Violation as error:
                    problem = str(error)
            elif code is not None:
                problem = "sdk-testee exit %s" % code
        finally:
            server.shutdown()
            server.server_close()
        return {"exit_code": code, "problem": problem, "frames": frames, "requests": server.requests,
                "stderr_has_token": case["config"]["token"].encode() in stderr, "stdout_has_token": case["config"]["token"].encode() in stdout,
                "sent": sent}


    def run_cli(self):
        """Every rlpostctl case once: {id: outcome}."""
        self.build()
        if self.build_error is not None:
            raise self.build_error
        if self.cli is None:
            outcomes = {}
            try:
                for case in cli_cases():
                    outcomes[case["id"]] = twice(self.run_command, case)
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                raise InfraError("the rlpostctl sandbox did not start: %s" % error) from None
            self.cli = outcomes
            (self.out / "cli-observations.json").write_text(json.dumps(outcomes, indent=1, sort_keys=True))
        return self.cli

    def run_command(self, case):
        program = self.output / "cli/rlpostctl"
        require(program.is_file() and os.access(program, os.X_OK), "`build.sh sdk` built no executable cli/rlpostctl")
        server = ScriptServer(case["script"])
        threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        # Port 9 of the container's own loopback: nothing listens there.
        endpoint = "http://127.0.0.1:%d" % (9 if case["exit"] == 3 else server.server_address[1])
        shell = 'umask 077; printf %s "$2" >/tmp/token; printf %s "$3" >/tmp/spec.json; ' \
                'program=$0 endpoint=$1; shift 3; exec "$program" --endpoint "$endpoint" --token-file /tmp/token "$@"'
        containerized = bool(os.environ.get("CB_X3_SDK_IMAGE"))
        try:
            sandbox = (sdk_container.testee(program, server.server_address, self.node, self.output) if containerized
                       else nullcontext([str(program)]))
            with sandbox as command:
                *prefix, path = command
                try:
                    code, stdout, stderr = run_process(
                        [*prefix, "sh", "-c", shell, path, endpoint, case["token"], json.dumps(case["spec"]), *case["argv"]],
                        self.output, os.environ if containerized else self.environment, 60)
                except Violation:
                    code, stdout, stderr = None, b"", TIMEOUT.encode()
        finally:
            server.shutdown()
            server.server_close()
        return {"exit_code": code, "stdout": stdout.decode("utf-8", "replace"), "stderr": stderr.decode("utf-8", "replace"),
                "requests": server.requests}

    def selftest(self):
        """The directory that `selftest.sh --out` wrote."""
        self.build()
        source, output = self.out / "sdk-work/source", self.out / "sdk-work/selftest"
        if not source.is_dir():
            raise self.build_error or Incomplete("no copy of the submission to run selftest.sh in")
        log = self.out / "selftest.log"
        if os.environ.get("CB_X3_SDK_IMAGE"):
            result = sdk_container.selftest(run_process, source, output, scrubbed_environment(self.out / "sdk-work"), log)
            if result[0] == 125:  # Docker's own code: the container did not start
                raise InfraError("the self-test container did not start (see selftest.log)")
        else:
            run_process(["bash", "selftest.sh", "--out", str(output)], source, scrubbed_environment(self.out / "sdk-work"),
                        sdk_container.SELFTEST_LIMIT_S, log=log)
        return output


def _check_cli(outcomes):
    for case in cli_cases():
        name, outcome = "rlpostctl " + case["id"], outcomes[case["id"]]
        require(outcome["exit_code"] == case["exit"], "%s exited %s, expected %s" % (name, outcome["exit_code"], case["exit"]))
        require(case["token"] not in outcome["stdout"] + outcome["stderr"], "%s printed the bearer token" % name)
        if case["exit"] == 0:
            require(_document(outcome["stdout"], name + " stdout") == case["expect"], "%s printed another document" % name)
        else:
            require(not outcome["stdout"].strip(), "%s failed but wrote to stdout" % name)
        if case["exit"] in (1, 3):
            require(_document(outcome["stderr"], name + " stderr") == case["expect"], "%s reported another error" % name)
        if case["exit"] != 3:
            _check_requests(case | {"config": {"token": case["token"]}}, outcome["requests"], "rlpostctl")
    return len(outcomes)


def _document(text, name):
    try:
        value = strict_json(text.encode())
    except ValueError:
        raise Violation("%s is not one JSON document" % name) from None
    require(_no_floats(value), "%s has an inexact number" % name)
    return value


def _check_requests(case, observed, language):
    expected = case["requests"]
    require(len(observed) == len(expected), "%s %s: %d HTTP requests, expected %d" % (language, case["id"], len(observed), len(expected)))
    keys = set()
    for index, (want, got) in enumerate(zip(expected, observed)):
        url, wanted_url = urlsplit(got["target"]), urlsplit(want["target"])
        require(got["method"] == want["method"] and unquote(url.path) == unquote(wanted_url.path)
                and url.path.lower() == wanted_url.path.lower()
                and sorted(parse_qsl(url.query, keep_blank_values=True)) == sorted(parse_qsl(wanted_url.query, keep_blank_values=True)),
                "%s %s: request %d is %s %s, expected %s %s" % (language, case["id"], index, got["method"], got["target"], want["method"], want["target"]))
        require(got["headers"].get("authorization") == "Bearer " + case["config"]["token"],
                "%s %s: Authorization header missing or altered" % (language, case["id"]))
        if want["body"] is not None:
            try:
                body = strict_json(got["body"])
            except ValueError:
                raise Violation("%s %s: request body is not strict JSON" % (language, case["id"])) from None
            require(body == want["body"] and _no_floats(body), "%s %s: request body differs (int64 or field encoding)" % (language, case["id"]))
        if want.get("idempotency_key"):
            key = got["headers"].get("idempotency-key", "")
            require(key and len(key) <= 128 and all(ord(c) in PRINTABLE for c in key),
                    "%s %s: Idempotency-Key missing or invalid" % (language, case["id"]))
            if want["idempotency_key"] != "same":
                require(key == want["idempotency_key"], "%s %s: Idempotency-Key not the given key" % (language, case["id"]))
            keys.add(key)
        if want.get("min_wait_ms") and index:
            previous = observed[index - 1]
            gap_ms = (got["start_ns"] - (previous["end_ns"] or previous["start_ns"])) / 1e6
            require(gap_ms + TOLERANCE_MS >= want["min_wait_ms"], "%s %s: retry after %.0f ms, required %d ms"
                    % (language, case["id"], gap_ms, want["min_wait_ms"]))
    if any(w.get("idempotency_key") == "same" for w in expected):
        require(len(keys) == 1, "%s %s: submit retry changed the Idempotency-Key" % (language, case["id"]))
    if len({o["body"] for o in observed if o["method"] == "POST"}) > 1:
        raise Violation("%s %s: retried request body changed" % (language, case["id"]))


def _no_floats(value):
    if isinstance(value, float):
        return False
    if isinstance(value, list):
        return all(_no_floats(v) for v in value)
    if isinstance(value, dict):
        return all(_no_floats(v) for v in value.values())
    return True


def _expected_frames(case, language):
    hello = {"lang": language, "sdk_version": "1.0.0-dev"}
    okay = {"result": "ok"}
    result = dict(case["expect"], id=7)
    if case["frames"] == "before-connect":
        return [hello, result, okay, okay, okay]
    return [hello, okay, result, okay, okay]


def _outcome(outcomes, language, case):
    outcome = outcomes[case["id"]]
    require(outcome["problem"] is None, "%s %s: %s" % (language, case["id"], outcome["problem"]))
    return outcome


def required_cases(context, seed):
    results = context.sdk.run_seed(seed)
    count = 0
    for language, outcomes in results.items():
        for case in cases(seed):
            outcome = _outcome(outcomes, language, case)
            require(not outcome["stdout_has_token"] and not outcome["stderr_has_token"], "%s printed the bearer token" % language)
            require(outcome["frames"] == _expected_frames(case, language), "%s %s: frames %s differ from expected %s"
                    % (language, case["id"], json.dumps(outcome["frames"])[:400], json.dumps(_expected_frames(case, language))[:400]))
            _check_requests(case, outcome["requests"], language)
            count += 1
    return {"languages": sorted(results), "cases": count, "cli_cases": _check_cli(context.sdk.run_cli())}


def consistency(context, seed):
    results = context.sdk.run_seed(seed)
    signatures = {}
    for language, outcomes in results.items():
        signature = {}
        for case in cases(seed):
            signature[case["id"]] = [f for f in _outcome(outcomes, language, case)["frames"] if "lang" not in f]
        signatures[language] = json.dumps(signature, sort_keys=True, ensure_ascii=False)
    require(len(set(signatures.values())) == 1, "SDK results differ across languages: %s" % sorted(signatures))
    return {"languages": sorted(signatures)}
