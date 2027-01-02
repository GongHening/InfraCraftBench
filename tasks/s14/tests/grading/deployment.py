"""deploy.sh up, status and down against node agents that record what they are asked to start.

The agents and the endpoints of the services they report as running listen on loopback addresses of
the evaluator. deploy.sh runs in the SDK container, which shares only this network with it.
"""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import TCPServer
import threading
from urllib.parse import urlsplit

from driver import MAX_RUNNING, QUEUE_LIMIT

FRONT = {"c1": "127.0.1.1", "c2": "127.0.1.2", "c3": "127.0.1.3"}
DEVICE = {"n1": "127.0.2.1", "n2": "127.0.2.2", "n3": "127.0.2.3"}
NODES = {**FRONT, **DEVICE}
AGENT = 7070
# deploy.md §1, §4 and §8: what each artifact serves, on which port and on which nodes.
SERVICES = {"services/control/keyd.py": (8300, ["c1"]), "services/billing/service.py": (8400, ["c2"]),
            "bin/lf-gateway": (8080, list(FRONT)), "bin/lf-engine": (8100, list(DEVICE))}
TENANT_FIELDS = ("tenant_id", "prices_nano", "cache_quota_blocks", "shared_opt_in", "keys")


def inventory(tenants):
    nodes = []
    for name, address in NODES.items():
        device = name in DEVICE
        nodes.append(dict(name=name, role="device" if device else "front", address=address, cpus=2,
                          mem_mb=6144 if device else 4096, agent_url=f"http://{address}:{AGENT}",
                          agent_token=f"agent-token-{name}", devices=[]))
        if device:
            nodes[-1].update(dispatch_address=f"{address}:18121", devices=[
                dict(index=0, socket="/run/idd/simaccel-0.sock", hbm_bytes=25769803776)])
    return dict(task="S14", deployment_id="deploy-check", nodes=nodes,
                model=dict(model_id="sim-7b", version="v1", path="/models/sim-7b-v1"),
                config=dict(admin_token="deploy-check-admin", internal_token="deploy-check-internal",
                            shared_capacity_blocks=48, engine_reserve_blocks=72, tenants=tenants, prompts=[]))


def artifact(service):
    """The artifact of deploy.md §1 that a service runs."""
    command = " ".join(map(str, service.get("command") or ()))
    return next((name for name in SERVICES if name in command), None)


class Agents:
    def __init__(self, nodes):
        self.tokens = {node["name"]: node["agent_token"] for node in nodes}
        self.services = {}
        self.started = []
        self.lock = threading.Lock()
        self.servers = []

    def serving(self, node, port):
        with self.lock:
            return any(owner == node and service["state"] == "running" and artifact(service)
                       and SERVICES[artifact(service)][0] == port for (owner, _), service in self.services.items())

    def answer(self, node, method, path, body):
        """(status, value) of one node-agent call, deploy.md §6."""
        name = path.removeprefix("/v1/services").strip("/")
        with self.lock:
            if method == "POST" and not name:
                name = body["name"]
                if (node, name) in self.services:
                    return 409, dict(error="service exists")
                self.started.append(dict(body, node=node))
                self.services[node, name] = dict(body, name=name, state="running", pid=1000 + len(self.started),
                                                 restarts=0, exit_code=None, started_at_ms=1767225600000)
                return 201, self.view(node, name)
            if (node, name) not in self.services:
                return 404, dict(error="no such service")
            if method == "DELETE":
                del self.services[node, name]
                return 200, dict(name=name, state="stopped")
            return 200, self.view(node, name)

    def view(self, node, name):
        fields = ("name", "state", "pid", "restarts", "exit_code", "started_at_ms")
        return {field: self.services[node, name][field] for field in fields}

    def fail_engine(self):
        """One engine exits. Returns whether there was one."""
        with self.lock:
            for service in self.services.values():
                if artifact(service) == "bin/lf-engine":
                    service.update(state="failed", pid=None, exit_code=1)
                    return True
        return False

    def __enter__(self):
        agents = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def handle_call(self):
                node, port = self.server.node, self.server.server_address[1]
                length = int(self.headers.get("Content-Length") or 0)
                data = self.rfile.read(length) if length else b"{}"
                if port != AGENT:
                    status, value = (200, dict(ready=True)) if agents.serving(node, port) else (503, dict(ready=False))
                elif self.headers.get("Authorization") != "Bearer " + agents.tokens[node]:
                    status, value = 401, dict(error="agent token required")
                else:
                    try:
                        status, value = agents.answer(node, self.command, urlsplit(self.path).path, json.loads(data))
                    except (ValueError, KeyError, TypeError) as exc:
                        status, value = 400, dict(error=str(exc))
                reply = json.dumps(value).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

            do_GET = do_POST = do_DELETE = handle_call

        class Server(ThreadingHTTPServer):
            # HTTPServer.server_bind looks up the host name of the address, which these addresses do not have.
            server_bind = TCPServer.server_bind

        listeners = [(node, AGENT) for node in NODES]
        listeners += [(node, port) for port, nodes in SERVICES.values() for node in nodes]
        for node, port in listeners:
            server = Server((NODES[node], port), Handler)
            server.node = node
            self.servers.append(server)
            threading.Thread(target=server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc):
        for server in self.servers:
            server.shutdown()
            server.server_close()


def configuration_problems(inventory, started):
    """The services that the agents were asked to start, against the placement and variables of deploy.md."""
    problems = []
    config = inventory["config"]
    tenants = config["tenants"]
    url = {name: f"http://{address}" for name, address in NODES.items()}

    def expect(service, name, actual, wanted):
        if actual != wanted:
            problems.append(dict(node=service["node"], artifact=artifact(service), field=name,
                                 actual=actual, expected=wanted))

    for name, (_, nodes) in SERVICES.items():
        placed = sorted(service["node"] for service in started if artifact(service) == name)
        if placed != nodes:
            problems.append(dict(artifact=name, placed=placed, expected=nodes))
    tokens = {key: config[key] for key in ("admin_token", "internal_token")}
    for service in started:
        name, env = artifact(service), service.get("env") or {}
        try:
            if name == "services/control/keyd.py":
                given = json.loads(env["LF_CONTROL_CONFIG"])
                for key, value in dict(tokens, shared_capacity_blocks=config["shared_capacity_blocks"]).items():
                    expect(service, key, given.get(key), value)
                rows = [{key: row.get(key) for key in TENANT_FIELDS} for row in given["bootstrap"]["tenants"]]
                expect(service, "bootstrap.tenants", rows, [{key: row[key] for key in TENANT_FIELDS} for row in tenants])
            elif name == "services/billing/service.py":
                given = json.loads(env["LF_BILLING_CONFIG"])
                for key, value in tokens.items():
                    expect(service, key, given.get(key), value)
                expect(service, "plans", given.get("plans"), {str(row["tenant_id"]): row["prices_nano"] for row in tenants})
            elif name == "bin/lf-gateway":
                given = json.loads(env["LF_GATEWAY_CONFIG"])
                engines = [dict(node=node["name"], url="http://" + node["dispatch_address"])
                           for node in inventory["nodes"] if node["role"] == "device"]
                for key, value in dict(replica=service["node"], internal_token=config["internal_token"],
                                       control_url=url["c1"] + ":8300", billing_url=url["c2"] + ":8400").items():
                    expect(service, key, given.get(key), value)
                expect(service, "engines", sorted(given["engines"], key=lambda row: row["node"]), engines)
            elif name == "bin/lf-engine":
                node = next(node for node in inventory["nodes"] if node["name"] == service["node"])
                for key, value in dict(LF_DEVICE_SOCKET=node["devices"][0]["socket"], LF_MODEL_PATH=inventory["model"]["path"],
                                       LF_CONTROL_URL=url["c1"] + ":8300", LF_INTERNAL_TOKEN=config["internal_token"],
                                       LF_MAX_RUNNING=str(MAX_RUNNING), LF_QUEUE_LIMIT=str(QUEUE_LIMIT),
                                       LF_CACHE_RESERVE=str(config["engine_reserve_blocks"]),
                                       LF_SHARED_CAPACITY_BLOCKS=str(config["shared_capacity_blocks"])).items():
                    expect(service, key, env.get(key), value)
                expect(service, "LF_CACHE_QUOTAS", json.loads(env["LF_CACHE_QUOTAS"]),
                       {str(row["tenant_id"]): row["cache_quota_blocks"] for row in tenants})
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            problems.append(dict(node=service["node"], artifact=name, error=f"{type(exc).__name__}: {exc}"))
    return problems


def endpoint_problems(text):
    def at(port, nodes):
        return [f"{NODES[node]}:{port}" for node in nodes]

    places = {name: at(*place) for name, place in SERVICES.items()}
    try:
        given = json.loads(text)["services"]
        given = dict(given, metrics=sorted(given["metrics"]))
    except (KeyError, TypeError, ValueError) as exc:
        return [f"endpoints file: {type(exc).__name__}: {exc}"]
    wanted = dict(llm=places["bin/lf-gateway"], admin=places["services/control/keyd.py"],
                  billing=places["services/billing/service.py"], metrics=sorted(sum(places.values(), [])))
    return [f"endpoints {name}: {actual}, expected {wanted[name]}"
            for name, actual in given.items() if name in wanted and actual != wanted[name]] + [
            f"endpoints lack {name}" for name in wanted.keys() - given.keys()]


def readiness_problem(label, reply, ready):
    """status prints one JSON line and exits 0 exactly when every service is ready."""
    try:
        value = json.loads(reply["stdout"])
        if value["ready"] is ready and isinstance(value["services"], list) and (reply["exit_code"] == 0) is ready \
                and reply["exit_code"] is not None:
            return []
    except (KeyError, TypeError, ValueError):
        pass
    return [f"status {label}: exit {reply['exit_code']}, printed {reply['stdout'][:300]!r}"]


def check(run, tenants):
    """run(action, inventory, timeout) executes deploy.sh and returns its exit code, output and endpoints file."""
    plan = inventory(tenants)
    replies = {}

    def command(label, action, timeout=30):
        replies[label] = run(action, plan, timeout)
        return replies[label]

    with Agents(plan["nodes"]) as agents:
        problems = readiness_problem("before up", command("before", "status"), False)
        up = command("up", "up", 90)
        if up["exit_code"] != 0:
            problems.append(f"up: exit {up['exit_code']}, {up['stderr'][-300:]!r}")
        problems += endpoint_problems(up["endpoints"]) + configuration_problems(plan, agents.started)
        problems += readiness_problem("after up", command("running", "status"), True)
        if agents.fail_engine():
            problems += readiness_problem("with a failed engine", command("degraded", "status"), False)
        down = command("down", "down")
        if down["exit_code"] != 0 or agents.services:
            problems.append(f"down: exit {down['exit_code']}, still present {sorted(agents.services)}")
        return dict(problems=problems, started=agents.started, replies=replies)
