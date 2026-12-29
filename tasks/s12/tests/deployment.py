"""Container-native transport for the submission's original node-agent deployment API."""
import hashlib
import http.server
import json
import math
from pathlib import Path
import secrets
import subprocess
import threading
import time
import urllib.parse

from fleet import DEVICES, again, client_mounts, mount, request, wait_for, writable, write_json

DEPLOY_WATCHDOG_S = 900
STATUS_WATCHDOG_S = 30
DOWN_WATCHDOG_S = 120


class DeploymentFailure(Exception):
    """The submission did not bring up a deployment that the trial can use."""


class Agent(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, gateway, fleet, node):
        super().__init__((gateway, 0), Handler)
        self.fleet = fleet
        self.node = node
        self.key = secrets.token_urlsafe(24)
        self.lock = threading.Lock()
        self.processes = {}
        self.sealed = False
        self.teardown = False
        self.observations = []
        self.failure = None

    def service(self, name):
        # A participant name never becomes a path, a Docker option or a
        # grader container identifier. Names are unique only on their node.
        if not isinstance(name, str) or not name or "\0" in name:
            raise ValueError("invalid service name")
        return f"svc-{self.node}-" + hashlib.sha256(name.encode()).hexdigest()[:24]

    def start_service(self, definition):
        if self.sealed:
            raise ValueError("deployment is already running")
        fleet = self.fleet
        label = self.service(definition["name"])
        command = definition["command"]
        env = definition["env"]
        if (not isinstance(command, list) or not command or
                not all(isinstance(part, str) and part and "\x00" not in part for part in command) or
                not isinstance(env, dict) or not all(isinstance(k, str) and isinstance(v, str) and
                                                     "=" not in k and "\x00" not in k + v for k, v in env.items())):
            raise ValueError("invalid node-agent service description")
        if definition["name"] in self.processes:
            raise ValueError("service already exists")
        mounts = [*mount(fleet.built, "/submission"), *client_mounts(fleet.runtime)]
        if self.node == "ctl":
            data = writable(fleet.root / "ctl-data")
        else:
            device = fleet.devices[self.node]
            data = device.data
            mounts += mount(device.public, "/public")
        mounts += mount(data, "/data", True)
        # Keep the aggregate node budget even when a submission splits roles.
        count = len(self.processes) + 1
        cpu = (2_000_000 // count) / 1_000_000
        memory = 6144 // count
        if self.processes:
            fleet.cli("update", "--cpus", str(cpu), "--memory", f"{memory}m",
                      "--memory-swap", f"{2 * memory}m",
                      *(fleet.name(existing) for existing in self.processes.values()))
        if "/" not in command[0]:
            # Docker resolves bare commands via PATH. Prefer an app-relative
            # binary if supplied, preserving normal interpreter lookup.
            command = ["bash", "-c", 'if [[ -x "./$1" && -f "./$1" ]]; then set -- "./$1" "${@:2}"; fi; exec "$@"',
                       "service", *command]
        fleet.container(label, self.node, command, mounts, node_network=self.node, data_tmp=True, workdir="/submission",
                        env={**env, "LD_LIBRARY_PATH": "/opt/infracraftbench/lib",
                             "IDD_APP_DIR": "/submission", "IDD_DATA_DIR": "/data", "IDD_TMP_DIR": "/idd-tmp"},
                        cpus=fleet.participant_cpus, cpu_quota=cpu, memory=memory)
        self.processes[definition["name"]] = label
        if (ended := fleet.started(label, self.node)["exit"]) is not None:
            raise RuntimeError(f"{definition['name']} ended at once: {ended}")
        self.observations.append({"operation": "start", "label": label, "name": definition["name"], "at_ns": time.monotonic_ns(),
                                  "command": command, "container": fleet.containers[label]})
        return {"name": definition["name"], "state": "running"}

    def get_service(self, name):
        label = self.processes.get(name)
        if label is None:
            return 404, {"state": "missing"}
        state = self.fleet.inspect(self.fleet.name(label))["State"]
        return 200, {"name": name, "state": "running" if state["Running"] else "exited",
                     "pid": state["Pid"], "exit_code": state["ExitCode"]}

    def remove_service(self, name, grace_ms):
        label = self.processes.get(name)
        if label is None:
            return 404, {"state": "missing"}
        self.fleet.cli("stop", "-t", str(math.ceil(min(grace_ms, 60000) / 1000)), self.fleet.name(label))
        del self.processes[name]
        return 200, {"name": name, "state": "exited"}


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send_json(self, status, value):
        raw = json.dumps(value).encode()
        self.send_response_only(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def authorized(self):
        if secrets.compare_digest(self.headers.get("Authorization", ""), "Bearer " + self.server.key):
            return True
        self.send_json(401, {"error": "node token invalid"})
        return False

    def do_POST(self):
        if not self.authorized():
            return
        if self.path != "/v1/services":
            self.send_json(404, {"error": "unknown node-agent path"})
            return
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 < length <= 65536:
            self.send_json(400, {"error": "invalid node-agent body length"})
            return
        try:
            value = json.loads(self.rfile.read(length))
            with self.server.lock:
                result = self.server.start_service(value)
        except Exception as error:
            self.server.failure = f"{type(error).__name__}: {error}"
            self.send_json(400, {"error": self.server.failure})
        else:
            self.send_json(200, result)

    def do_DELETE(self):
        if not self.authorized():
            return
        target = urllib.parse.urlsplit(self.path)
        if not self.server.teardown or not target.path.startswith("/v1/services/"):
            self.send_json(404, {"error": "unknown node-agent path"})
            return
        try:
            grace_ms = int(urllib.parse.parse_qs(target.query).get("grace_ms", ["0"])[0])
            if grace_ms < 0:
                raise ValueError("grace_ms is negative")
            with self.server.lock:
                status, value = self.server.remove_service(
                    urllib.parse.unquote(target.path[len("/v1/services/"):]), grace_ms)
        except (ValueError, subprocess.SubprocessError) as error:
            self.send_json(400, {"error": str(error)})
        else:
            self.send_json(status, value)

    def do_GET(self):
        if not self.authorized():
            return
        if self.path == "/v1/services":
            with self.server.lock:
                rows = [self.server.get_service(name)[1] for name in sorted(self.server.processes)]
            self.send_json(200, {"services": rows})
            return
        if not self.path.startswith("/v1/services/"):
            self.send_json(404, {"error": "unknown node-agent path"})
            return
        try:
            status, value = self.server.get_service(urllib.parse.unquote(self.path[len("/v1/services/"):]))
        except ValueError as error:
            self.send_json(404, {"error": str(error)})
        else:
            self.send_json(status, value)


def bind_endpoints(fleet, agents):
    # Only route evaluator traffic to the isolated nodes. Never resolve a
    # participant-supplied hostname via host DNS or connect to a host port.
    ips = {node: fleet.address("net-" + node, 0)[0] for node in agents}
    names = {**{node: node for node in ips}, **{ip: node for node, ip in ips.items()}}
    services = fleet.endpoints["services"]

    def addresses(role):
        entries = services[role]
        if not isinstance(entries, list) or not entries:
            raise ValueError(f"missing endpoint for {role}")
        for value in entries:
            host, _, port = value.rpartition(":")
            if host not in names or not port.isascii() or not port.isdigit() or not 1 <= int(port) <= 65535:
                raise ValueError(f"invalid node endpoint for {role}")
            yield names[host], (ips[names[host]], int(port))

    routers = list(addresses("llm"))
    if any(node != "ctl" for node, _ in routers):
        raise ValueError("llm must run on ctl")
    engines = list(addresses("engine"))
    if sorted(node for node, _ in engines) != sorted(DEVICES):
        raise ValueError("expected one engine endpoint per device")
    fleet.router = routers[0][1]
    fleet.engines = dict(engines)
    fleet.admin = [address for _, address in addresses("admin")]
    fleet.services = {node: dict(agent.processes) for node, agent in agents.items()}
    fleet.owners = {}
    for node, address in [routers[0], *engines]:
        labels = list(fleet.services[node].values())
        if len(labels) > 1:
            labels = [label for label in labels if address[1] in again(fleet.listener_ports, node, label)]
        if len(labels) != 1:
            raise RuntimeError(f"could not attribute {node} listener on port {address[1]} to one service")
        fleet.owners[node] = labels[0]
    write_json(fleet.root / "service-topology.json", dict(services=fleet.services, owners=fleet.owners,
                                                       router=fleet.router, engines=fleet.engines, admin=fleet.admin))


def deployer(fleet, label, action, limit_s, arguments=(), mounts=()):
    """Exit code and standard output of one deploy.sh action. A code of 124 means that it ran out of time."""
    name = fleet.container(label, "deployer", [
        "timeout", "-k", "5", str(limit_s), "bash", "/submission/deploy.sh", action, "--inventory", "/inventory.json",
        *arguments], [*mount(fleet.built, "/submission"), *mount(fleet.root / "inventory.json", "/inventory.json"), *mounts])
    try:
        code = int(fleet.cli("wait", name, timeout=limit_s + 30).stdout.strip())
    except subprocess.TimeoutExpired:
        code = 124
    return code, fleet.cli("logs", name).stdout


def tear_down(fleet):
    """Run deploy.sh down twice, because it must also succeed when the services are already gone."""
    for agent in fleet.agents.values():
        agent.teardown = True
    first, _ = deployer(fleet, "deploy-down", "down", DOWN_WATCHDOG_S)
    left = [f"{node}/{name}" for node, agent in fleet.agents.items() for name in list(agent.processes)
            if agent.get_service(name)[1]["state"] == "running"]
    second, _ = deployer(fleet, "deploy-down-again", "down", DOWN_WATCHDOG_S)
    return {"down_exit_codes": [first, second], "services_left": left}


def deploy(fleet, tenants, blob_config):
    # A stable network namespace per node permits arbitrary internal ports,
    # including non-HTTP protocols and localhost, across service restarts.
    for node in ("ctl", *DEVICES):
        fleet.container("net-" + node, "ctl-boundary",
                        ["sleep", "infinity"], alias=node, cpu_quota=0.1, memory=32)
    agents = {node: fleet.start_threaded(Agent(fleet.gateway, fleet, node)) for node in ("ctl", *DEVICES)}
    fleet.agents = agents
    inventory = {
        "task": "S12", "variant": json.loads(Path(__file__).with_name("profile.json").read_text())["profile"],
        "deployment_id": fleet.namespace,
        "config": {"tenants": [{"id": name, "api_key": key} for name, key in tenants.items()]},
        "blobstore": json.loads(blob_config),
        "nodes": [{
            "name": node, "address": node, "cpus": 2, "mem_mb": 6144,
            "data_dir": "/data", "tmp_dir": "/idd-tmp", "data_volume_bytes": 8 * 2**30,
            "agent_url": f"http://{fleet.gateway}:{agent.server_port}", "agent_token": agent.key,
            "devices": [] if node == "ctl" else [{"kind": "simaccel", "index": DEVICES.index(node),
                                                 "socket": "/public/s", "hbm_bytes": 24 * 2**30, "lora_slots": 8}],
        } for node, agent in agents.items()],
    }
    write_json(fleet.root / "inventory.json", inventory)
    output = writable(fleet.root / "deploy-output")
    fleet.up_started_ns = time.monotonic_ns()
    try:
        code, _ = deployer(fleet, "deployer", "up", DEPLOY_WATCHDOG_S, ["--out", "/output/endpoints.json"],
                           mount(output, "/output", True))
    finally:
        for agent in agents.values():
            with agent.lock:
                agent.sealed = True
        write_json(fleet.root / "node-agent-observations.json",
                   {node: {"requests": agent.observations, "error": agent.failure} for node, agent in agents.items()})
    if code != 0:
        details = {node: agent.failure for node, agent in agents.items() if agent.failure}
        raise DeploymentFailure(f"deploy.sh up exited with {code}: {details}")
    endpoints = output / "endpoints.json"
    if endpoints.is_symlink() or not endpoints.is_file():
        raise DeploymentFailure("deploy.sh up wrote no endpoints file")
    try:
        fleet.endpoints = json.loads(endpoints.read_bytes())
        json.dumps(fleet.endpoints, allow_nan=False, ensure_ascii=False).encode()
        bind_endpoints(fleet, agents)
    except (ValueError, KeyError, TypeError, AttributeError, RuntimeError) as error:
        raise DeploymentFailure(f"unusable endpoints file: {type(error).__name__}: {error}") from error
    try:
        wait_for(lambda: all(request(address, "GET", "/readyz", timeout=2)["status"] == 200
                             for address in fleet.admin), "candidate admin readiness", timeout=DEPLOY_WATCHDOG_S)
    except RuntimeError as error:
        raise DeploymentFailure(str(error)) from error
    fleet.status = deployer(fleet, "deploy-status", "status", STATUS_WATCHDOG_S)
