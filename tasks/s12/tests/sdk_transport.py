"""Evaluator HTTP capture proxy and the two real submission SDK load protocols."""
from collections import defaultdict
from concurrent.futures import Future, TimeoutError as ResultTimeout
import http.client
import http.server
import json
import subprocess
import threading
import time

from fleet import b64, headers_lower


class Proxy(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 192

    def __init__(self, gateway, router):
        super().__init__((gateway, 0), Handler)
        self.router = router
        self.lock = threading.Lock()
        self.by_tag = {}
        self.by_usage = {}
        self.attempts = defaultdict(list)
        self.unmatched = []


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def relay(self):
        seen = time.monotonic_ns()
        headers = headers_lower(self.headers.items())
        raw = self.rfile.read(int(headers.get("content-length", "0")))
        key = headers.get("x-juniper-request-id")
        proxy = self.server
        with proxy.lock:
            identifier = (proxy.by_usage.get(headers.get("authorization")) if self.path.startswith("/v1/usage")
                          else proxy.by_tag.get(key))
            group = proxy.attempts[identifier] if identifier is not None else proxy.unmatched
            number = len(group) + 1
            row = dict(id=f"{identifier}.{number}", logical_id=identifier, attempt=number,
                       method=self.command, path=self.path, headers=headers, request_body_b64=b64(raw),
                       sent_ns=seen, status=0, response_headers={}, headers_ns=None,
                       response=bytearray(), chunks=[], ended_ns=None, client_closed=False, error=None)
            group.append(row)
        upstream = http.client.HTTPConnection(*proxy.router, timeout=120)
        forwarded = {name: value for name, value in headers.items()
                     if name not in ("host", "connection", "transfer-encoding")}
        try:
            upstream.request(self.command, self.path, body=raw or None, headers=forwarded)
            response = upstream.getresponse()
            row["status"] = response.status
            row["headers_ns"] = time.monotonic_ns()
            row["response_headers"] = headers_lower(response.getheaders())
            self.send_response_only(response.status)
            for name, value in response.getheaders():
                if name.lower() not in ("connection", "transfer-encoding"):
                    self.send_header(name, value)
            self.send_header("Connection", "close")
            self.end_headers()
            while part := response.read1(65536):
                row["response"].extend(part)
                row["chunks"].append([time.monotonic_ns(), len(row["response"])])
                self.wfile.write(part)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError) as error:
            row["client_closed"] = True
            row["error"] = str(error)
        except (OSError, http.client.HTTPException) as error:
            row["error"] = str(error)
        finally:
            row["ended_ns"] = time.monotonic_ns()
            upstream.close()

    do_GET = do_POST = do_PUT = do_DELETE = relay


class LoadProcess:
    def __init__(self, command, error_log, config):
        self.lock = threading.Lock()
        self.futures = {}
        self.failure = None
        self.reader = threading.Thread(target=self.receive, daemon=True)
        with error_log.open("wb") as self.log:
            self.job = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=self.log, text=True, encoding="utf-8", bufsize=1)
        try:
            self.reader.start()
            try:
                self.write({"cmd": "connect", "config": config})
            except OSError as error:
                self.failure = error
        except BaseException:
            # SDKFleet registers close only after construction succeeds.
            self.close()
            raise

    def receive(self):
        try:
            for line in self.job.stdout:
                value = json.loads(line)
                # The evidence is canonical JSON: no NaN, infinity or lone surrogate.
                json.dumps(value, allow_nan=False, ensure_ascii=False).encode()
                result = value["sdk_result"]
                if not isinstance(result, dict):
                    raise ValueError("sdk_result is not an object")
                with self.lock:
                    future = self.futures.pop(value["id"])
                future.set_result(result)
        except (ValueError, KeyError, TypeError, RecursionError) as error:
            self.failure = error
        finally:
            self.job.stdout.close()
            with self.lock:
                self.failure = self.failure or RuntimeError("sdk-load closed its output")
                for future in self.futures.values():
                    future.set_exception(self.failure)
                self.futures.clear()

    def write(self, value):
        self.job.stdin.write(json.dumps(value, separators=(",", ":"), ensure_ascii=False) + "\n")
        self.job.stdin.flush()

    def submit(self, identifier, op, args):
        future = Future()
        with self.lock:
            if self.failure:
                raise RuntimeError(f"sdk-load is unusable: {self.failure}") from self.failure
            self.futures[identifier] = future
            self.write({"cmd": "submit", "id": identifier, "op": op, "args": args})
        return future

    def result(self, identifier, op, args, timeout):
        """The reply of sdk-load, or an error row when it gave none."""
        try:
            return self.submit(identifier, op, args).result(timeout=timeout)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, ResultTimeout) as error:
            return {"result": "error", "code": "sdk-load", "message": f"{type(error).__name__}: {error}"}

    def close(self):
        try:
            self.job.stdin.close()
        except OSError:
            pass
        if self.job.poll() is None:
            try:
                self.job.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.job.kill()
                self.job.wait()
        if self.reader.ident is None:
            self.job.stdout.close()
        else:
            self.reader.join(timeout=3)


class SDKClient:
    def __init__(self, fleet):
        from fleet import mount
        self.fleet = fleet
        fleet.sdk = self
        self.client = fleet.container("sdk", "sdk-client", ["sleep", "infinity"],
                                      mount(fleet.built, "/submission"), env={
                                          "JDK_JAVA_OPTIONS": "-XX:ActiveProcessorCount=2 -Xmx96m -XX:+UseSerialGC",
                                      })

    def launch(self, executable):
        relative = executable.relative_to(self.fleet.built)
        return [*self.fleet.docker, "exec", "-i", self.client, f"/submission/{relative}"]


class SDKFleet(SDKClient):
    def __init__(self, fleet, keys):
        super().__init__(fleet)
        self.keys = keys
        self.loads = {}
        self.proxy = fleet.start_threaded(Proxy(fleet.gateway, fleet.router))
        self.base_url = f"http://{fleet.gateway}:{self.proxy.server_port}"
        self.lock = threading.Lock()

    def prepare(self, plan):
        for row in [*plan["calls"], *plan["admin"]]:
            client = row.get("client", "http")
            if client == "http" or row.get("substitute"):
                continue
            self.process(client, row["tenant"], row.get("timeout_ms", 30000))

    def process(self, client, tenant, timeout_ms):
        key = (client, tenant, timeout_ms)
        with self.lock:
            if key not in self.loads:
                language = client.removeprefix("sdk-")
                path = self.fleet.built / ".idd-build" / "sdk" / language / "sdk-load"
                log = self.fleet.root / f"{language}-{tenant}-{timeout_ms}-sdk.log"
                self.loads[key] = LoadProcess(self.launch(path), log, {
                    "base_url": self.base_url, "api_key": self.keys[tenant], "timeout_ms": timeout_ms,
                    "max_retries": 2,
                })
                self.fleet.stack.callback(self.loads[key].close)
            return self.loads[key]

    def chat(self, call):
        identifier = call["id"]
        with self.proxy.lock:
            self.proxy.by_tag[call["request_id"]] = identifier
        body = call["body"]
        args = {key: value for key, value in body.items() if key != "stream_options"}
        if "seed" in args:
            args["seed"] = str(args["seed"])
        args.update(request_id=call["request_id"], idempotency_key=call["key"],
                    include_usage=(body.get("stream_options") or {}).get("include_usage", False))
        process = self.process(call["client"], call["tenant"], call["timeout_ms"])
        return process.result(identifier, "chat", args, 130)

    def usage(self, op, start, end):
        identifier = op["id"]
        with self.proxy.lock:
            self.proxy.by_usage["Bearer " + self.keys[op["tenant"]]] = identifier
        process = self.process(op["client"], op["tenant"], 30000)
        return process.result(identifier, "usage", {"from": str(start), "to": str(end)}, 120)
