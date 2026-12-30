# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The deploy.sh commands: places Quarry on the six workers of a kind cluster and replaces it one Pod at a time."""
import argparse
import base64
from collections import Counter
import json
from pathlib import Path
import re
import subprocess
import sys
import time

from quarry import call, compact

MILLICORES = 1800       # that all Pods on a worker may have together
READY = "/tmp/ready"    # exists while the role in the container is ready


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError(message)


def validate(value, schema):
    """Check a value against the part of JSON Schema that the configuration schema uses."""
    kind = schema.get("type")
    types = {"object": (dict,), "string": (str,), "integer": (int,), "number": (int, float), "array": (list,),
             "boolean": (bool,)}
    if kind and type(value) not in types[kind]:
        raise ValueError(f"expected {kind}")
    if "const" in schema and value != schema["const"] or "enum" in schema and value not in schema["enum"]:
        raise ValueError(f"unexpected value {value!r}")
    if kind == "object":
        if missing := set(schema.get("required", ())) - value.keys():
            raise ValueError(f"missing field {min(missing)}")
        if len(value) < schema.get("minProperties", 0):
            raise ValueError("too few fields")
        for key, item in value.items():
            validate(key, schema.get("propertyNames", {}) | {"type": "string"})
            child = schema.get("properties", {}).get(key, schema.get("additionalProperties", {}))
            if child is False:
                raise ValueError(f"unknown field {key}")
            validate(item, child)
    elif kind in ("integer", "number"):
        if not (schema.get("minimum", value) <= value <= schema.get("maximum", value) and
                value > schema.get("exclusiveMinimum", value - 1)):
            raise ValueError(f"{value} is out of range")
    elif kind == "string" and not re.search(schema.get("pattern", ""), value):
        raise ValueError(f"malformed name {value!r}")


def validate_config(config):
    validate(config, json.loads(Path("task/interfaces/config.schema.json").read_bytes()))
    if (config["chunk"]["overlap_bytes"] > config["chunk"]["max_bytes"] // 4 or
            config["retrieval"]["default_k"] > config["retrieval"]["max_k"] or
            config["generation"]["default_max_tokens"] > config["generation"]["max_tokens_limit"]):
        raise ValueError("a default or an overlap exceeds its limit")


class Deployment:
    def __init__(self, inventory):
        self.inventory = inventory
        self.kubectl = ["kubectl", "--kubeconfig", inventory["kubeconfig"], "-n", inventory["namespace"]]
        self.addresses = {worker["name"]: worker["address"] for worker in inventory["workers"]}
        self.labels = {"app.kubernetes.io/part-of": "quarry"}
        self.selector = "app.kubernetes.io/part-of=quarry"

    def run(self, *args, data=None):
        done = subprocess.run([*self.kubectl, *args], input=data, capture_output=True, timeout=300)
        if done.returncode:
            raise RuntimeError(done.stderr.decode(errors="replace")[:2000])
        return done.stdout

    def secret(self, role):
        value = json.loads(self.run("get", "secret", self.inventory["secrets"][role], "-o", "json"))
        return base64.b64decode(value["data"]["token"]).decode()

    def instances(self):
        """Name, role, worker, shard, millicores and memory of every instance."""
        workers, index = list(self.addresses), self.inventory["config"]["index"]
        for shard in range(index["shards"]):
            for replica in range(index["replicas"]):
                worker = workers[(shard + 2 * replica) % len(workers)]
                yield f"shard-{shard}-{replica}", "shard", worker, shard, 370, "1300Mi"
        yield "ingest", "ingest", "w3", None, 900, "1400Mi"
        yield "gateway-0", "gateway", "w1", None, 450, "384Mi"
        yield "gateway-1", "gateway", "w2", None, 450, "384Mi"
        for device in self.inventory["devices"]:
            yield "generator-" + device["worker"], "generator", device["worker"], None, 700, "900Mi"

    def settings(self):
        instances, index = list(self.instances()), self.inventory["config"]["index"]
        return {"config": self.inventory["config"], "blobstore": self.inventory["blobstore"],
                "otlp_endpoint": self.inventory["otlp_endpoint"], "writer": "ingest:7070", "peers": "ingest-peers:7070",
                "shards": [[f"shard-{shard}-{replica}:7070" for replica in range(index["replicas"])]
                           for shard in range(index["shards"])],
                "generators": [name + ":7070" for name, role, *_ in instances if role == "generator"],
                "services": [name + ":7070" for name, *_ in instances], "metrics_primary": "gateway-0",
                "placement": {name: worker for name, _, worker, *_ in instances}}

    def objects(self):
        """The settings and the services."""
        yield {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "quarry-config", "labels": self.labels},
               "data": {"settings.json": compact(self.settings()).decode()}}
        for name, role, *_ in self.instances():
            port = {"name": "http", "port": 7070, "targetPort": 7070}
            spec = {"selector": {"quarry.io/name": name}, "ports": [port]}
            if role == "gateway":
                spec["type"], port["nodePort"] = "NodePort", 31070 + int(name[-1])
            yield {"apiVersion": "v1", "kind": "Service", "spec": spec,
                   "metadata": {"name": name, "labels": {**self.labels, "quarry.io/role": role}}}
        # Instances of the ingest role settle which of them leads, so each must reach every other, ready or not.
        yield {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "ingest-peers", "labels": self.labels},
               "spec": {"selector": {"quarry.io/name": "ingest"}, "clusterIP": "None", "publishNotReadyAddresses": True,
                        "ports": [{"name": "http", "port": 7070, "targetPort": 7070}]}}

    def workload(self, instance, version, room):
        """The Deployment of one instance. While it is replaced, the old Pod stays until the new one is ready if the
        worker has room for both."""
        name, role, worker, shard, millicores, memory = instance
        labels = {**self.labels, "quarry.io/role": role, "quarry.io/name": name}
        variables = {"QUARRY_ROLE": role, "QUARRY_SERVICE": name, "QUARRY_READY_FILE": READY}
        if shard is not None:
            labels["quarry.io/shard"] = variables["QUARRY_SHARD"] = str(shard)
        volumes = [("config", {"configMap": {"name": "quarry-config"}}, "/etc/quarry", True),
                   *((kind, {"secret": {"secretName": secret}}, "/var/run/quarry/" + kind, True)
                     for kind, secret in self.inventory["secrets"].items())]
        if role == "generator":
            paths = ("idd", "/run/idd", True), ("weights", "/var/lib/idd/weights", False)
            volumes += [(label, {"hostPath": {"path": path, "type": "Directory"}}, path, read_only)
                        for label, path, read_only in paths]
        container = {
            "name": "service", "image": f"quarry/services:v{version}", "imagePullPolicy": "Never",
            "env": [{"name": "QUARRY_POD", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
                    *({"name": key, "value": value} for key, value in variables.items())],
            "ports": [{"name": "http", "containerPort": 7070}],
            "securityContext": {"runAsNonRoot": True, "allowPrivilegeEscalation": False,
                                "capabilities": {"drop": ["ALL"]}},
            "resources": {"requests": {"cpu": "50m", "memory": "32Mi"},
                          "limits": {"cpu": f"{millicores}m", "memory": memory}},
            "volumeMounts": [{"name": label, "mountPath": path, "readOnly": read_only}
                             for label, _, path, read_only in volumes],
            "readinessProbe": {"exec": {"command": ["test", "-e", READY]}, "periodSeconds": 1, "failureThreshold": 2}}
        if role == "gateway":
            # Clients of a node port can reach a Pod for a moment after its removal has begun.
            container["lifecycle"] = {"preStop": {"exec": {"command": ["sleep", "3"]}}}
        return {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": name, "labels": labels}, "spec": {
            "replicas": 1, "selector": {"matchLabels": {"quarry.io/name": name}},
            "strategy": {"type": "RollingUpdate", "rollingUpdate": {
                "maxSurge": int(room >= millicores), "maxUnavailable": int(room < millicores)}},
            "template": {"metadata": {"labels": labels}, "spec": {
                "containers": [container], "automountServiceAccountToken": False,
                "nodeSelector": {"quarry.io/worker": worker},
                "volumes": [{"name": label, **source} for label, source, *_ in volumes]}}}}

    def apply(self, objects):
        self.run("apply", "-f", "-", data=compact({"apiVersion": "v1", "kind": "List", "items": list(objects)}))

    def deploy(self, version, *, rolling):
        """Bring every instance to a version and return the endpoints file."""
        used = Counter()
        for _, _, worker, _, millicores, _ in self.instances():
            used[worker] += millicores
        workloads = {instance[0]: self.workload(instance, version, MILLICORES - used[instance[2]])
                     for instance in self.instances()}
        self.apply(self.objects())
        if rolling:
            for name in sorted(workloads, key=lambda name: not name.startswith("gateway")):
                self.apply([workloads[name]])
                self.run("rollout", "status", "deployment/" + name, "--timeout=120s")
        else:
            self.apply(workloads.values())
            self.run("wait", "--for=condition=Available", "--timeout=240s", "deployment", "-l", self.selector)
        gateways = [f"{self.addresses[worker]}:{31070 + int(name[-1])}"
                    for name, role, worker, *_ in self.instances() if role == "gateway"]
        self.await_gateways(gateways)
        return {"schema": "quarry-endpoints-v1", "binary_version": version,
                **dict.fromkeys(("gateway", "admin", "health", "metrics"), gateways)}

    def await_gateways(self, gateways):
        token, until = self.secret("health"), time.monotonic() + 120
        for gateway in gateways:
            while True:
                try:
                    if call(gateway, "GET", "/readyz", token, timeout=2)[0] == 200:
                        break
                except OSError:
                    pass
                if time.monotonic() > until:
                    raise RuntimeError(f"{gateway} did not become ready")
                time.sleep(.25)

    def pods(self):
        rows = []
        for pod in json.loads(self.run("get", "pods", "-l", self.selector, "-o", "json"))["items"]:
            metadata, spec, conditions = pod["metadata"], pod["spec"], pod["status"].get("conditions", ())
            rows.append({"name": metadata["name"], "worker": spec["nodeSelector"]["quarry.io/worker"],
                         "role": metadata["labels"]["quarry.io/role"],
                         "ready": any(row["type"] == "Ready" and row["status"] == "True" for row in conditions),
                         "binary_version": int(spec["containers"][0]["image"].rpartition(":v")[2])})
        return rows

    def status(self):
        pods = self.pods()
        versions = {pod["binary_version"] for pod in pods}
        expected = {name for name, *_ in self.instances()}
        ready = len(pods) >= len(expected) and all(pod["ready"] for pod in pods)
        return {"ready": ready, "binary_version": versions.pop() if len(versions) == 1 else "mixed", "pods": pods}

    def remove(self):
        self.run("delete", "deployment,service,configmap", "-l", self.selector, "--ignore-not-found", "--wait=true")
        until = time.monotonic() + 240
        while self.pods():
            if time.monotonic() > until:
                raise RuntimeError("Pods are still terminating")
            time.sleep(1)

    def ledger(self):
        gateway = f"{self.addresses['w1']}:31070"
        status, _, raw = call(gateway, "GET", "/admin/v1/ledger", self.secret("operator"), timeout=60)
        if status != 200:
            raise RuntimeError(f"the gateway answered {status}")
        return b"".join(compact(row) + b"\n" for row in json.loads(raw)["rows"])


def write(path, data):
    """Write an output file that is complete as soon as it exists."""
    path = Path(path)
    staging = path.with_name(path.name + ".tmp")
    staging.write_bytes(data)
    staging.replace(path)


def fail(code, error, status):
    print(json.dumps({"error": {"code": code, "message": str(error)}}))
    return status


def main():
    parser = Parser(prog="deploy.sh", add_help=False)
    parser.add_argument("command", choices=["up", "status", "down", "upgrade", "rollback", "ledger-export"])
    parser.add_argument("--inventory", required=True)
    parser.add_argument("--out")
    parser.add_argument("--to", type=int)
    args = parser.parse_args()
    if args.command in ("up", "ledger-export") and not args.out:
        raise ValueError("--out is required")
    inventory = json.loads(Path(args.inventory).read_bytes())
    if args.command == "up":
        try:
            validate_config(inventory["config"])
        except (ValueError, TypeError, KeyError) as error:
            return fail("CONFIG_INVALID", error, 3)
    deployment = Deployment(inventory)
    if args.command == "up":
        write(args.out, compact(deployment.deploy(1, rolling=False)))
    elif args.command == "status":
        status = deployment.status()
        print(json.dumps(status))
        return 0 if status["ready"] else 1
    elif args.command == "down":
        deployment.remove()
    elif args.command == "ledger-export":
        write(args.out, deployment.ledger())
    else:
        version = {"upgrade": 2, "rollback": 1}[args.command]
        if args.to != version:
            raise ValueError(f"{args.command} needs --to {version}")
        deployment.deploy(version, rolling=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        sys.exit(fail("DEPLOY_FAILED", error, 1))
