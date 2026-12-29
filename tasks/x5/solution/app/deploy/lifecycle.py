# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Deploy and inspect the regional workload through the operator's two kubeconfigs."""
from __future__ import annotations

import argparse
from base64 import b64decode, b64encode
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
NAME = "twl-platform"
PORTS = {"api": (8080, 30080), "admin": (8081, 30081),
         "metrics": (9090, 30082), "replication": (8083, 30083)}
REGIONS = ("east", "west")
LABELS = {"app.kubernetes.io/name": NAME}


def endpoint(base, kind):
    url = urlsplit(base)
    if url.scheme not in ("http", "https") or not url.hostname or url.path not in ("", "/"):
        raise ValueError("inventory endpoint base must be an HTTP origin")
    port = PORTS[kind][1]
    if url.port is not None:
        port = url.port + port - PORTS["api"][1]
    host = "[" + url.hostname + "]" if ":" in url.hostname else url.hostname
    return f"{url.scheme}://{host}:{port}"


def run(argv, input_data=None):
    return subprocess.run(argv, check=True, input=input_data, stdout=subprocess.PIPE,
                          text=True).stdout


def kubectl(inventory, region, *argv, input_data=None):
    config = inventory["regions"][region]
    return run(["kubectl", "--kubeconfig", config["kubeconfig"], "--context", config["context"],
                "--namespace", inventory["namespace"], *argv], input_data)


def meta(name, namespace, labels=None):
    result = {"name": name, "namespace": namespace}
    if labels:
        result["labels"] = labels
    return result


def definition(inventory, region, image):
    namespace = inventory["namespace"]
    other = "west" if region == "east" else "east"
    region_data = inventory["regions"][region]
    peer = inventory["regions"][other]["peer_base"]
    config = {
        "region": region, "initial_primary": inventory["initial_primary"],
        "credentials": {**inventory["credentials"], "tenants": {k: v["key"] for k, v in inventory["tenants"].items()}},
        "catalog": json.loads(Path(inventory["models_catalog"]).read_text()),
        "api_endpoints": {r: [endpoint(inventory["regions"][r]["client_base"], "api")] for r in REGIONS},
        "geo_format_max": region_data["geo_format_max"], "witness_url": region_data["witness_url"],
        "peer_replication": endpoint(peer, "replication"), "peer_admin": endpoint(peer, "admin"),
        "peer_api": endpoint(peer, "api"), "simaccel_socket": "/run/idd/simaccel-0.sock",
        "device_data": "/data", "simtok_vocab": "/opt/infracraftbench/share/simtok-v0.merges",
        "otlp_endpoint": region_data["otlp_endpoint"], "prices": inventory["prices"],
        "quotas": {name: data["quota"] for name, data in inventory["tenants"].items()},
        "initial_balances": {name: data["initial_nanos"] for name, data in inventory["tenants"].items()},
        "namespace": namespace, "training_image": os.environ.get("TWL_TRAIN_IMAGE", "infracraftbench-training:frozen"),
        "training_workers": [w["name"] for w in region_data["workers"] if w["role"] == "training"],
        "training_control_url": f"http://twl-api.{namespace}.svc:8080",
    }
    encoded = json.dumps(config, separators=(",", ":"), sort_keys=True).encode()
    secret = {"apiVersion": "v1", "kind": "Secret", "metadata": meta(NAME, namespace),
              "type": "Opaque", "data": {"config.json": b64encode(encoded).decode()}}
    volume = {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": meta(NAME, namespace, LABELS),
              "spec": {"storageClassName": "idd-fault", "accessModes": ["ReadWriteOnce"],
                       "resources": {"requests": {"storage": "8Gi"}}}}
    probe = ("import json,urllib.request; p=json.load(open('/secret/config.json')); "
             "r=urllib.request.Request('http://127.0.0.1:8080/readyz', "
             "headers={'Authorization':'Bearer '+p['credentials']['health']}); "
             "urllib.request.urlopen(r,timeout=1).close()")
    container = {
        "name": NAME, "image": image, "imagePullPolicy": "IfNotPresent",
        "args": ["--config", "/secret/config.json", "--data", "/journal"],
        "ports": [{"name": name, "containerPort": bound} for name, (bound, _) in PORTS.items()],
        "resources": {"limits": {"cpu": "1500m", "memory": "2Gi"},
                      "requests": {"cpu": "100m", "memory": "128Mi"}},
        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                            "capabilities": {"drop": ["ALL"]}},
        "volumeMounts": [{"name": "secret", "mountPath": "/secret", "readOnly": True},
                         {"name": "journal", "mountPath": "/journal"},
                         {"name": "simaccel", "mountPath": "/run/idd", "readOnly": True},
                         {"name": "weights", "mountPath": "/data"}],
        "readinessProbe": {"exec": {"command": ["python3", "-c", probe]},
                           "periodSeconds": 2, "timeoutSeconds": 2},
    }
    placement = {"serviceAccountName": NAME,
                 "nodeSelector": {"twl.dev/region": region, "twl.dev/role": "device"},
                 "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                                     "fsGroup": 10001, "seccompProfile": {"type": "RuntimeDefault"}},
                 "containers": [container],
                 "volumes": [{"name": "secret", "secret": {"secretName": NAME}},
                             {"name": "journal", "persistentVolumeClaim": {"claimName": NAME}},
                             {"name": "simaccel", "hostPath": {"path": "/run/idd", "type": "Directory"}},
                             {"name": "weights", "hostPath": {"path": "/data", "type": "Directory"}}]}
    template = {"metadata": {"labels": LABELS, "annotations": {
        "twl.dev/config-sha256": sha256(encoded).hexdigest(),
        "twl.dev/geo-format-max": str(region_data["geo_format_max"])}}, "spec": placement}
    deploy = {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta(NAME, namespace, LABELS),
              "spec": {"replicas": 1, "strategy": {"type": "Recreate"}, "selector": {"matchLabels": LABELS},
                       "template": template}}
    services = [{"apiVersion": "v1", "kind": "Service",
                 "metadata": meta("twl-" + name, namespace, {"twl.dev/region": region}),
                 "spec": {"type": "NodePort", "selector": LABELS,
                          "ports": [{"name": name, "port": bound, "targetPort": name, "nodePort": node}]}}
                for name, (bound, node) in PORTS.items()]
    account = {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": meta(NAME, namespace)}
    role = {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": meta(NAME, namespace),
            "rules": [{"apiGroups": [""], "resources": ["pods", "services", "secrets"], "verbs": ["get", "create"]}]}
    binding = {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": meta(NAME, namespace),
               "subjects": [{"kind": "ServiceAccount", "name": NAME, "namespace": namespace}],
               "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": NAME}}
    code = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta("twl-train-code", namespace),
            "data": {name: (ROOT / "codebase" / name).read_text() for name in ("idtrain.py", "train_bootstrap.py")}}
    return {"apiVersion": "v1", "kind": "List", "items": [account, role, binding, code, secret, volume, deploy, *services]}


def image_for(inventory, regions):
    engine = os.environ.get("TWL_CONTAINER_ENGINE", "docker")
    folder = ROOT / ".twl-build" / "images"
    [record] = json.loads((folder / "manifest.json").read_text())["images"]
    archive = folder / record["file"]
    checksum = sha256()
    with archive.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(chunk)
    if checksum.hexdigest() != record["sha256"]:
        raise ValueError("platform archive checksum differs from build manifest")
    run([engine, "image", "load", "--input", str(archive)])
    digest = run([engine, "image", "inspect", record["name"], "--format", "{{.Id}}"]).strip()
    image = {}
    for region in regions:
        registry = inventory["regions"][region]["registry"].rstrip("/")
        image[region] = f"{registry}/{NAME}:{digest.removeprefix('sha256:')}"
        run([engine, "image", "tag", record["name"], image[region]])
        run([engine, "image", "push", image[region]])
    return image


def ready(inventory, region, timeout=2):
    config = inventory["regions"][region]
    base = endpoint(config["client_base"], "api")
    req = Request(base + "/readyz", headers={"Authorization": "Bearer " + inventory["credentials"]["health"]})
    try:
        with urlopen(req, timeout=timeout) as response:
            return response.status == 200 and json.load(response) == {"ready": True}
    except (OSError, ValueError):
        return False


def status(inventory):
    result = {"format": "twl-deploy-status-v1", "version": "reference-dev", "regions": {}}
    for region in REGIONS:
        values = json.loads(kubectl(inventory, region, "get", "pods,pvc", "-l", "app.kubernetes.io/name=" + NAME,
                                    "-o", "json"))["items"]
        pods, pvcs = [], []
        for obj in values:
            name = obj["metadata"]["name"]
            spec, current = obj["spec"], obj.get("status", {})
            if obj["kind"] == "Pod":
                healthy = any(c.get("type") == "Ready" and c.get("status") == "True"
                              for c in current.get("conditions", []))
                pods.append({"name": name, "node": spec.get("nodeName", ""), "ready": healthy})
            elif obj["kind"] == "PersistentVolumeClaim":
                node = obj["metadata"].get("annotations", {}).get("volume.kubernetes.io/selected-node")
                if node is None and len(pods) == 1:
                    node = pods[0]["node"]
                pvcs.append({"name": name, "node": node or "", "storage_class": spec["storageClassName"]})
        result["regions"][region] = {"ready": ready(inventory, region), "pods": pods, "pvcs": pvcs,
                                     "geo_format_max": observed_format(inventory, region, 2)}
    result["ready"] = all(row["ready"] for row in result["regions"].values())
    return result


def read_endpoint(inventory, region, endpoint_kind, path, key, timeout):
    base = endpoint(inventory["regions"][region]["client_base"], endpoint_kind)
    request = Request(base + path, headers={"Authorization": "Bearer " + key})
    try:
        with urlopen(request, timeout=timeout) as response:
            return json.load(response)
    except (OSError, ValueError):
        return {}


def observed_format(inventory, region, timeout):
    peer = "east" if region == "west" else "west"
    key = inventory["credentials"]["replication"][peer + "_to_" + region]
    hello = read_endpoint(inventory, region, "replication", "/replication/v1/hello", key, timeout)
    return hello.get("format_max")


def roll_format(inventory, region, manifest, deadline):
    resources = {record["kind"]: record for record in manifest["items"] if record["kind"] in ("Secret", "Deployment")}
    running = json.loads(kubectl(inventory, region, "get", "deployment/" + NAME, "-o", "json"))
    secret = json.loads(kubectl(inventory, region, "get", "secret/" + NAME, "-o", "json"))
    images = [resource["spec"]["template"]["spec"]["containers"][0]["image"]
              for resource in (running, resources["Deployment"])]
    old, new = [json.loads(b64decode(resource["data"]["config.json"]))
                for resource in (secret, resources["Secret"])]
    previous, maximum = old.pop("geo_format_max"), new.pop("geo_format_max")
    if images[0] != images[1] or old != new or not previous <= maximum <= 2:
        return False

    kubectl(inventory, region, "apply", "--server-side", "-f", "-", input_data=json.dumps(resources["Secret"]))
    peer = "east" if region == "west" else "west"
    health = inventory["credentials"]["health"]
    minimum = min(maximum, inventory["regions"][peer]["geo_format_max"])
    while (remaining := deadline - time.monotonic()) > 0:
        if observed_format(inventory, region, min(2, remaining)) == maximum:
            formats = [read_endpoint(inventory, name, "admin", "/geo/v1/status", health,
                                     min(2, remaining)).get("replication", {}).get("negotiated_format")
                       for name in (region, peer)]
            if formats == [minimum, minimum]:
                return True
        time.sleep(min(.25, max(0, deadline - time.monotonic())))
    raise RuntimeError(f"{region} did not negotiate the updated replication format")


def deploy(inventory, regions, upgrade=False):
    deadline = time.monotonic() + 900
    images = image_for(inventory, regions)
    for region in regions:
        command = definition(inventory, region, images[region])
        if upgrade and roll_format(inventory, region, command, deadline):
            continue
        kubectl(inventory, region, "apply", "--server-side", "-f", "-", input_data=json.dumps(command))
    for region in regions:
        remaining = max(1, math.ceil(deadline - time.monotonic()))
        kubectl(inventory, region, "rollout", "status", "deployment/" + NAME, f"--timeout={remaining}s")
        while (remaining := deadline - time.monotonic()) > 0:
            if ready(inventory, region, timeout=min(2, remaining)):
                break
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))
        else:
            raise RuntimeError(f"{region} readiness did not reach the public NodePort")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("up", "down", "status", "upgrade"))
    parser.add_argument("--inventory", required=True, type=Path)
    parser.add_argument("--region", choices=REGIONS)
    args = parser.parse_args()
    inventory = json.loads(args.inventory.read_text())
    if inventory["namespace"] != "twl-sut" or inventory["format"] != "twl-inventory-v1":
        parser.error("unsupported inventory namespace or format")
    if args.command == "status":
        print(json.dumps(status(inventory)))
        return
    if args.command == "down":
        for region in REGIONS:
            kubectl(inventory, region, "delete", "deployment/" + NAME, "--ignore-not-found", "--wait=true")
            kubectl(inventory, region, "delete", "pods,secrets,services", "-l", "app.kubernetes.io/name=twl-train",
                    "--ignore-not-found", "--wait=true")
            other = ["secret/" + NAME, "pvc/" + NAME, "serviceaccount/" + NAME, "role/" + NAME,
                     "rolebinding/" + NAME, "configmap/twl-train-code"] + ["service/twl-" + name for name in PORTS]
            kubectl(inventory, region, "delete", *other, "--ignore-not-found", "--wait=true")
        return
    if args.command == "upgrade" and args.region is None:
        parser.error("upgrade requires --region")
    upgrade = args.command == "upgrade"
    deploy(inventory, (args.region,) if upgrade else REGIONS, upgrade)
    if args.command == "up":
        out = Path(os.environ["TWL_ENDPOINTS_OUT"])
        data = {"format": "twl-endpoints-v1", "regions": {
            region: {name: [endpoint(inventory["regions"][region]["client_base"], name)] for name in PORTS}
            for region in REGIONS}}
        out.write_text(json.dumps(data) + "\n")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f"deploy: {error}", file=sys.stderr)
        sys.exit(1)
