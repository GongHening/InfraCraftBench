"""Execute and capture literal participant runbooks in a Docker operator role."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import subprocess
from pathlib import Path
import threading
import time

from toolkit.capture import observe

RUNBOOKS = {"planned-switchover", "region-loss", "failback"}
REGIONS = ("east", "west")
HOP = {"connection", "transfer-encoding", "content-length", "host", "keep-alive", "proxy-connection"}


class Relay(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def request(self):
        if not self.path.startswith("/geo/v1/") or self.headers.get("Transfer-Encoding"):
            self.send_error(404)
            return
        try:
            n = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.send_error(400)
            return
        if not 0 <= n <= 1024 * 1024:
            self.send_error(400)
            return
        headers = {key: value for key, value in self.headers.items() if key.lower() not in HOP}
        record, raw = observe(self.server.sink, base=self.server.origin, client="runbook",
                              region=self.server.region, method=self.command, path=self.path,
                              headers=headers, body=self.rfile.read(n) if n else None, timeout_s=2)
        accepted = self.server.failback_accepted
        if (accepted is not None and self.command == "POST" and self.path == "/geo/v1/failback"
                and record["status"] == 202 and record["transport"] is None):
            accepted.set()
        if record["status"] is None:
            self.close_connection = True
            return
        self.send_response(record["status"])
        for key, value in record["response_headers"].items():
            if key.lower() not in HOP:
                self.send_header(key, value)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        if raw:
            self.wfile.write(raw)

    do_GET = do_POST = do_PUT = request


def execute(case, scenario, source, target, *, failback_accepted=None):
    if scenario not in RUNBOOKS or {source, target} != set(REGIONS):
        raise ValueError("invalid runbook target")
    driver, client, sink = case.driver, case.client, case.sink
    if not driver.drctl.is_file():
        raise RuntimeError("operator CLI unavailable")
    runbook_bytes = (driver.submission / "runbooks" / (scenario + ".json")).read_bytes()
    runbook = json.loads(runbook_bytes)
    case.require(runbook["scenario"] == scenario, "runbook identity differs from its declared scenario")
    folder = sink.root.parent / "operator" / scenario
    folder.mkdir(mode=0o700, parents=True)
    (folder / "operator.key").write_text(client.keys["operator"] + "\n")
    network = case.names[source].rsplit("-", 1)[0]
    net = json.loads(driver.docker("network", "inspect", network, capture_output=True).stdout)[0]
    gateway = net["IPAM"]["Config"][0]["Gateway"]
    name = network + "-operator-" + scenario
    config_path = "/operator/config.json"
    bindings = {"{config}": config_path, "{source}": source, "{target}": target}
    started = time.monotonic_ns()
    rows = []
    with ExitStack() as stack:
        regions = {}
        for region in REGIONS:
            relay = stack.enter_context(ThreadingHTTPServer((gateway, 0), Relay))
            relay.sink, relay.origin, relay.region = sink, client.origins[region]["admin"], region
            relay.failback_accepted = failback_accepted
            threading.Thread(target=relay.serve_forever, daemon=True).start()
            stack.callback(relay.shutdown)
            regions[region] = {"admin": f"http://{gateway}:{relay.server_port}"}
        config = {"format": "twl-drctl-config-v1", "regions": regions,
                  "operator_key_file": "/operator/operator.key", "timeout_ms": 2700}
        (folder / "config.json").write_text(json.dumps(config))
        driver.start("operator", name, network, driver.base, "sleep", "180",
                     mounts=[(folder, "/operator", "ro"), (driver.drctl, "/drctl", "ro")], out=sink)
        try:
            for step in runbook["steps"]:
                args = [bindings.get(value, value) for value in step["run"]]
                if (args[:3] != ["drctl", "--config", config_path]
                        or args[3] not in ("status", "switchover", "failover", "failback", "conflicts")):
                    raise AssertionError("runbook requested an operation outside the drctl contract")
                before = time.monotonic_ns()
                try:
                    result = driver.docker("exec", name, "/drctl", *args[1:], capture_output=True,
                                           timeout=min(step["timeout_s"], 150), check=False)
                    code, output, errors = result.returncode, result.stdout, result.stderr
                except subprocess.TimeoutExpired as error:
                    code, output, errors = None, "", str(error)
                rows.append({"id": step["id"], "argv": args, "start_ns": before, "end_ns": time.monotonic_ns(),
                             "stdout": sink.put(output.encode()), "stderr": sink.put(errors.encode()),
                             "exit_code": code})
                if code not in step["expect_exit"] and step["on_failure"] == "abort":
                    break
        finally:
            driver.docker("rm", "-f", name, check=False, capture_output=True)
    sink.append("drills.jsonl", {"scenario": scenario, "runbook": sink.put(runbook_bytes),
                                 "bindings": bindings, "steps": rows})
    action = {"planned-switchover": "switchover", "failback": "failback"}.get(scenario)
    if action:
        traffic = [json.loads(line) for line in (sink.root / "http.jsonl").read_text().splitlines()]
        accepted = [item for item in traffic if item["client"] == "runbook" and item["status"] == 202
                    and item["method"] == "POST" and item["path"] == "/geo/v1/" + action
                    and item["send_ns"] >= started]
        if len(accepted) == 1:
            accepted = accepted[0]
            response = json.loads((sink.root / accepted["response_body"]["path"]).read_bytes())
            identity = response["id"]
            polls = [item["id"] for item in traffic if item["client"] == "runbook" and item["method"] == "GET"
                     and item["path"] == "/geo/v1/switchovers/" + identity and item["send_ns"] >= started]
            sink.append("switchovers.jsonl", {"id": identity, "kind": "drill" if action == "switchover" else action,
                        "from": source, "to": target, "request_http_id": accepted["id"], "poll_http_ids": polls})
    return rows
