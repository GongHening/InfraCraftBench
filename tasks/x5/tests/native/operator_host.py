"""An operator host in memory: docker, kind and kubectl for two clusters (interfaces/deploy.md section 7.8).

The tools a submission calls are small clients (SHIM) of the HTTP server below, which holds the images, the
clusters and their objects. No container runs. The Pods of a workload become ready once everything they refer to
exists, and the NodePorts then answer the documented probes. What a command does not support it refuses with a
message; it never pretends to have succeeded.
"""
from __future__ import annotations

import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import re
import tarfile
import threading
import time

REGIONS = ("east", "west")
NAMESPACE = "twl-sut"
BASE_IMAGE = "infracraftbench-platform:offline"
NODEPORTS = {30080: "api", 30081: "admin", 30082: "metrics", 30083: "replication"}
READY_AFTER_S = 1.5
WORKLOADS = ("Deployment", "StatefulSet", "DaemonSet", "Job")
KINDS = {name: kind for kind, names in {
    "Pod": "pod pods po", "Deployment": "deployment deployments deploy", "StatefulSet": "statefulset statefulsets sts",
    "DaemonSet": "daemonset daemonsets ds", "Job": "job jobs", "Service": "service services svc",
    "Secret": "secret secrets", "ConfigMap": "configmap configmaps cm",
    "PersistentVolumeClaim": "persistentvolumeclaim persistentvolumeclaims pvc",
    "ServiceAccount": "serviceaccount serviceaccounts sa", "Role": "role roles",
    "RoleBinding": "rolebinding rolebindings", "NetworkPolicy": "networkpolicy networkpolicies netpol",
    "PodDisruptionBudget": "poddisruptionbudget poddisruptionbudgets pdb", "Namespace": "namespace namespaces ns",
    "Node": "node nodes no"}.items() for name in names.split()}
CLUSTER_SCOPED = ("Namespace", "Node")

SHIM = r'''#!/usr/bin/env -S python3 -I -S -B
import base64, hashlib, json, os, sys, urllib.request
tool, argv = os.path.basename(sys.argv[0]), sys.argv[1:]
files, folders = {}, {}
def add(name):
    if os.path.isfile(name) or name.startswith("/dev/fd/"):
        with open(name, "rb") as stream:
            files[name] = base64.b64encode(stream.read()).decode()
    elif os.path.isdir(name):
        digest, members = hashlib.sha256(), {}
        for root, dirs, names in os.walk(name):
            dirs.sort()
            for item in sorted(names):
                path = os.path.join(root, item)
                if os.path.isfile(path):
                    with open(path, "rb") as stream:
                        data = stream.read()
                    digest.update(os.path.relpath(path, name).encode() + hashlib.sha256(data).digest())
                    if tool == "kubectl" and root == name and item.endswith((".json", ".yaml", ".yml")):
                        members[item] = base64.b64encode(data).decode()
        folders[name] = {"digest": digest.hexdigest(), "files": members}
        recipe = name.rstrip("/") + "/Dockerfile"
        if tool != "kubectl" and os.path.isfile(recipe):
            add(recipe)
for word in argv:
    for name in {word, word.partition("=")[2], word[2:] if word[:2] in ("-f", "-i") else ""} - {"", "-"}:
        add(name)
for name in os.environ.get("KUBECONFIG", "").split(":"):
    if name and tool == "kubectl":
        add(name)
piped = any(word in ("-", "-f-", "/dev/stdin") or word.endswith(("=-", "=/dev/stdin")) for word in argv) or (
    tool in ("docker", "podman") and "load" in argv[:2] and not any(word.startswith(("-i", "--input")) for word in argv))
body = {"tool": tool, "argv": argv, "files": files, "folders": folders, "kubeconfig": os.environ.get("KUBECONFIG"),
        "stdin": base64.b64encode(sys.stdin.buffer.read()).decode() if piped else None}
request = urllib.request.Request("@URL@", json.dumps(body).encode(), {"Content-Type": "application/json"})
with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request) as response:
    answer = json.load(response)
for name, data in answer["write"].items():
    with open(name, "wb") as stream:
        stream.write(base64.b64decode(data))
sys.stderr.write(answer["err"])
sys.stderr.flush()
sys.stdout.buffer.write(base64.b64decode(answer["out"]))
sys.exit(answer["exit"])
'''


class Refused(Exception):
    """The command ends with exit 1 and this message."""


def options(argv, valued, flags=()):
    """Split arguments into positional words and options. An option outside both lists is refused."""
    words, found, index = [], {}, 0
    while index < len(argv):
        word = argv[index]
        index += 1
        if word == "-" or not word.startswith("-"):
            words.append(word)
            continue
        name, equals, value = word.partition("=")
        if not name.startswith("--") and name[:2] in valued and len(name) > 2:
            name, equals, value = word[:2], "=", word[2:].removeprefix("=")
        if name in valued:
            if not equals:
                if index >= len(argv):
                    raise Refused(f"option {name} needs a value")
                value, index = argv[index], index + 1
            found.setdefault(valued[name], []).append(value)
        elif name in flags:
            found.setdefault(name.lstrip("-"), []).append(value if equals else "true")
        else:
            raise Refused(f"unsupported option {name}; see interfaces/deploy.md section 7.8")
    return words, found


def documents(data):
    text = data.decode()
    try:
        parsed = [json.loads(text)]
    except ValueError:
        try:
            import yaml
        except ImportError:
            raise Refused("this evaluator image parses only JSON manifests") from None
        try:
            parsed = list(yaml.safe_load_all(text))
        except yaml.YAMLError as error:
            raise Refused(f"invalid manifest: {error}") from error
    result = []
    for document in parsed:
        if document is None:
            continue
        if not isinstance(document, dict) or not isinstance(document.get("kind"), str):
            raise Refused("a manifest needs apiVersion, kind and metadata")
        result += document["items"] if document["kind"].endswith("List") else [document]
    return result


def matches(labels, selector):
    """equality-based and `in` selectors of the command line."""
    for term in re.split(r",(?![^(]*\))", selector or ""):
        term = term.strip()
        if not term:
            continue
        within = re.fullmatch(r"(\S+) (in|notin) \(([^)]*)\)", term)
        if within:
            key, inside = within[1], labels.get(within[1]) in [v.strip() for v in within[3].split(",")]
            if inside != (within[2] == "in"):
                return False
        elif "!=" in term:
            key, value = term.split("!=")
            if labels.get(key.strip()) == value.strip():
                return False
        elif "=" in term:
            key, value = re.split("==?", term)
            if labels.get(key.strip()) != value.strip():
                return False
        elif term.startswith("!") == (term.lstrip("!") in labels):
            return False
    return True


def jsonpath(value, template):
    def walk(values, path):
        for part in re.findall(r"\[[^\]]*\]|(?:\\.|[^.\[])+", path):
            step = part.strip("[]").strip("'\"").replace("\\.", ".")
            following = []
            for item in values:
                if step == "*":
                    following += item if isinstance(item, list) else list(item.values())
                elif step.startswith("?("):
                    test = re.fullmatch(r"\?\(@\.([\w.]+)\s*==\s*[\"']([^\"']*)[\"']\)", step + ")" * (step.count("(") - step.count(")")))
                    if not test:
                        raise Refused("unsupported JSONPath filter")
                    following += [row for row in item if walk([row], test[1]) == [test[2]]]
                elif isinstance(item, list) and step.lstrip("-").isdigit():
                    following += item[int(step):][:1]
                elif isinstance(item, dict) and step in item:
                    following.append(item[step])
            values = following
        return values

    def text(item):
        return item if isinstance(item, str) else json.dumps(item)
    if "{range" in template:
        head, inner = re.fullmatch(r"\{range ([^}]*)\}(.*)\{end\}.*", template, re.S).groups()
        return "".join(jsonpath(item, inner) for item in walk([value], head))
    return re.sub(r"\{([^}]*)\}", lambda found: json.loads(found[1].replace("'", '"')) if found[1][:1] in "\"'" else
                  " ".join(map(text, walk([value], found[1].removeprefix("$")))), template)


class Cluster:
    def __init__(self, host, region):
        self.host, self.region = host, region
        self.workers = [{"name": f"twl-{region}-worker{number if number > 1 else ''}",
                         "role": "device" if number <= 2 else "training"} for number in range(1, 5)]
        self.objects, self.loaded, self.serial = {}, set(), 0
        self.format_max = None
        self.put({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NAMESPACE}})

    def nodes(self):
        rows = [{"apiVersion": "v1", "kind": "Node", "metadata": {"name": f"twl-{self.region}-control-plane", "labels": {
            "node-role.kubernetes.io/control-plane": "", "kubernetes.io/hostname": f"twl-{self.region}-control-plane"}}}]
        for worker in self.workers:
            rows.append({"apiVersion": "v1", "kind": "Node", "metadata": {"name": worker["name"], "labels": {
                "kubernetes.io/hostname": worker["name"], "twl.dev/region": self.region, "twl.dev/role": worker["role"]}}})
        for row in rows:
            row["status"] = {"conditions": [{"type": "Ready", "status": "True"}]}
        return rows

    # ------------------------------------------------------------------ objects
    def put(self, body):
        self.serial += 1
        key = body["kind"], body["metadata"]["name"]
        previous = self.objects.get(key)
        metadata = {**body["metadata"]}
        if body["kind"] != "Namespace":
            metadata["namespace"] = NAMESPACE
        kept = previous["metadata"] if previous else {
            "uid": f"{self.region}-{self.serial}", "creationTimestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        metadata.update(uid=kept["uid"], creationTimestamp=kept["creationTimestamp"], resourceVersion=str(self.serial))
        self.objects[key] = {**body, "metadata": metadata}
        return self.objects[key]

    def validate(self, body, namespace):
        kind, metadata = body["kind"], body.get("metadata") or {}
        name = metadata.get("name")
        if kind not in KINDS.values() or kind == "Node":
            raise Refused(f"kind {kind} is not available to participants")
        if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?", name):
            raise Refused(f"invalid {kind} name {name!r}")
        if kind == "Namespace":
            if name != NAMESPACE:
                raise Refused(f'namespaces "{name}" is forbidden: participants own only {NAMESPACE}')
            return
        if metadata.get("namespace", namespace) != NAMESPACE:
            raise Refused(f"{kind} {name}: forbidden in namespace {metadata.get('namespace', namespace)!r}")
        if ("Namespace", NAMESPACE) not in self.objects:
            raise Refused(f'namespaces "{NAMESPACE}" not found')
        if kind in WORKLOADS:
            template = body["spec"]["template"]
            labels = (template.get("metadata") or {}).get("labels") or {}
            wanted = (body["spec"].get("selector") or {}).get("matchLabels") or {}
            if kind != "Job" and (not wanted or not wanted.items() <= labels.items()):
                raise Refused(f"{kind} {name}: selector does not match the template labels")
            if not template["spec"]["containers"]:
                raise Refused(f"{kind} {name}: no containers")
        if kind == "Service" and body["spec"].get("type") == "NodePort":
            for port in body["spec"]["ports"]:
                for (other, owner), service in self.objects.items():
                    if other == "Service" and owner != name and any(
                            row.get("nodePort") == port.get("nodePort") for row in service["spec"].get("ports", [])):
                        raise Refused(f"provided port {port.get('nodePort')} is already allocated")

    def apply(self, body, namespace, create=False):
        self.validate(body, namespace)
        key = body["kind"], body["metadata"]["name"]
        previous = self.objects.get(key)
        if create and previous:
            raise Refused(f'{body["kind"]} "{key[1]}" already exists')
        if previous and body["kind"] == "PersistentVolumeClaim":
            body = {**body, "metadata": {**previous["metadata"], **body["metadata"]}, "spec": previous["spec"]}
        if body["kind"] == "Secret" and body.get("stringData"):
            body = {**body, "data": {**(body.get("data") or {}), **{
                name: base64.b64encode(value.encode()).decode() for name, value in body["stringData"].items()}}}
            body.pop("stringData")
        stored = self.put(body)
        if body["kind"] == "Pod" and not previous:
            self.schedule(stored)
        if body["kind"] in WORKLOADS and (previous is None or previous["spec"] != body["spec"]):
            self.roll(stored, None if previous is None else previous["spec"]["template"])
        self.host.touched(self)
        return "configured" if previous else "created"

    def owned(self, kind, name):
        return [pod for (other, _), pod in self.objects.items() if other == "Pod"
                and pod["metadata"].get("ownerReferences", [{}])[0].get("name") == name
                and pod["metadata"]["ownerReferences"][0]["kind"] == kind]

    def roll(self, owner, before=None):
        kind, name, spec = owner["kind"], owner["metadata"]["name"], owner["spec"]
        pods = self.owned(kind, name)
        if before is not None and before != spec["template"]:
            for pod in pods:
                del self.objects["Pod", pod["metadata"]["name"]]
            pods = []
        candidates = [node["metadata"]["name"] for node in self.nodes()[1:] if self.fits(node, spec["template"]["spec"])]
        wanted = len(candidates) if kind == "DaemonSet" else spec.get("parallelism", 1) if kind == "Job" else spec.get("replicas", 1)
        for pod in pods[wanted:]:
            del self.objects["Pod", pod["metadata"]["name"]]
        for index in range(len(pods), wanted):
            self.serial += 1
            suffix = str(index) if kind == "StatefulSet" else hashlib.sha256(f"{self.region}{self.serial}".encode()).hexdigest()[:10]
            template = spec["template"]
            body = {"apiVersion": "v1", "kind": "Pod", "spec": json.loads(json.dumps(template["spec"])), "metadata": {
                "name": f"{name}-{suffix}", "labels": dict((template.get("metadata") or {}).get("labels") or {}),
                "annotations": dict((template.get("metadata") or {}).get("annotations") or {}),
                "ownerReferences": [{"kind": kind, "name": name}]}}
            for claim in spec.get("volumeClaimTemplates") or []:
                title = f"{claim['metadata']['name']}-{name}-{index}"
                if ("PersistentVolumeClaim", title) not in self.objects:
                    self.put({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "spec": claim["spec"], "metadata": {
                        "name": title, "labels": dict(claim["metadata"].get("labels") or wanted_labels(spec))}})
                body["spec"].setdefault("volumes", []).append(
                    {"name": claim["metadata"]["name"], "persistentVolumeClaim": {"claimName": title}})
            self.schedule(self.put(body))

    def fits(self, node, spec):
        labels = node["metadata"]["labels"]
        if not (spec.get("nodeSelector") or {}).items() <= labels.items():
            return False
        required = (((spec.get("affinity") or {}).get("nodeAffinity") or {})
                    .get("requiredDuringSchedulingIgnoredDuringExecution") or {}).get("nodeSelectorTerms")
        return not required or any(all(
            {"In": labels.get(rule["key"]) in (rule.get("values") or []), "Exists": rule["key"] in labels,
             "NotIn": labels.get(rule["key"]) not in (rule.get("values") or []), "DoesNotExist": rule["key"] not in labels
             }.get(rule["operator"], False) for rule in term.get("matchExpressions") or []) for term in required)

    def schedule(self, pod):
        spec = pod["spec"]
        pod["since"] = time.monotonic()
        load = {}
        for (kind, _), other in self.objects.items():
            if kind == "Pod" and other is not pod and other["spec"].get("nodeName"):
                load[other["spec"]["nodeName"]] = load.get(other["spec"]["nodeName"], 0) + 1
        # The control-plane node has a NoSchedule taint. Only an explicit nodeName puts a Pod there.
        nodes = [node["metadata"]["name"] for node in self.nodes()[1:] if self.fits(node, spec)]
        if nodes and "nodeName" not in spec:
            claims = [self.objects.get(("PersistentVolumeClaim", (volume.get("persistentVolumeClaim") or {}).get("claimName")))
                      for volume in spec.get("volumes") or []]
            bound = [claim["metadata"].get("annotations", {}).get("volume.kubernetes.io/selected-node") for claim in claims if claim]
            local = [node for node in bound if node in nodes]
            spec["nodeName"] = local[0] if local else min(nodes, key=lambda name: load.get(name, 0))
        for volume in spec.get("volumes") or []:
            claim = self.objects.get(("PersistentVolumeClaim", (volume.get("persistentVolumeClaim") or {}).get("claimName")))
            if claim and spec.get("nodeName"):
                claim["metadata"].setdefault("annotations", {}).setdefault("volume.kubernetes.io/selected-node", spec["nodeName"])

    def missing(self, pod):
        """What the Pod still waits for."""
        spec = pod["spec"]
        if not spec.get("nodeName"):
            return "no node matches the Pod"
        for container in [*(spec.get("initContainers") or []), *spec["containers"]]:
            image = container.get("image")
            if image not in self.loaded and image not in self.host.pushed:
                return f"image {image} is neither loaded into the cluster nor pushed to its registry"
            for source in container.get("envFrom") or []:
                for kind, field in (("Secret", "secretRef"), ("ConfigMap", "configMapRef")):
                    if field in source and (kind, source[field]["name"]) not in self.objects:
                        return f"{kind} {source[field]['name']} not found"
        for volume in spec.get("volumes") or []:
            for kind, field, key in (("Secret", "secret", "secretName"), ("ConfigMap", "configMap", "name"),
                                     ("PersistentVolumeClaim", "persistentVolumeClaim", "claimName")):
                reference = volume.get(field)
                if reference and not reference.get("optional") and (kind, reference.get(key)) not in self.objects:
                    return f"{kind} {reference.get(key)} not found"
        account = spec.get("serviceAccountName", "default")
        if account != "default" and ("ServiceAccount", account) not in self.objects:
            return f"ServiceAccount {account} not found"
        return None

    def view(self, body):
        """The object as the API server shows it, with its current status."""
        shown = {key: value for key, value in body.items() if key != "since"}
        kind, name = body["kind"], body["metadata"]["name"]
        if kind == "Pod":
            waiting = self.missing(body)
            if waiting:
                body["since"] = time.monotonic()
            ready = not waiting and time.monotonic() - body["since"] >= READY_AFTER_S
            containers = [{"name": item["name"], "image": item.get("image"), "ready": ready, "restartCount": 0,
                           "state": {"running": {}} if ready else {"waiting": {"reason": "ContainerCreating"}}}
                          for item in body["spec"]["containers"]]
            shown["status"] = {"phase": "Running" if ready else "Pending", "containerStatuses": containers,
                               "conditions": [{"type": kind, "status": str(ready), "message": waiting or ""}
                                              for kind in ("Ready", "ContainersReady")]}
        elif kind in WORKLOADS:
            pods = self.owned(kind, name)
            ready = sum(self.ready(pod) for pod in pods)
            full = bool(pods) and ready == len(pods) or body["spec"].get("replicas") == 0
            shown["status"] = {"observedGeneration": 1, "replicas": len(pods), "readyReplicas": ready,
                               "updatedReplicas": len(pods), "availableReplicas": ready, "numberReady": ready,
                               "desiredNumberScheduled": len(pods), "active": ready,
                               "conditions": [{"type": "Complete" if kind == "Job" else "Available", "status": str(full)}]}
        elif kind == "PersistentVolumeClaim":
            node = body["metadata"].get("annotations", {}).get("volume.kubernetes.io/selected-node")
            shown["status"] = {"phase": "Bound" if node else "Pending"}
        elif kind == "Namespace":
            shown["status"] = {"phase": "Active"}
        return shown

    def ready(self, pod):
        return self.view(pod)["status"]["phase"] == "Running"

    def delete(self, kind, name):
        body = self.objects.pop((kind, name))
        if kind in WORKLOADS:
            for pod in self.owned(kind, name):
                del self.objects["Pod", pod["metadata"]["name"]]
        elif kind == "Namespace":
            self.objects.clear()
        elif kind == "Pod" and body["metadata"].get("ownerReferences"):
            owner = body["metadata"]["ownerReferences"][0]
            if (owner["kind"], owner["name"]) in self.objects:
                self.roll(self.objects[owner["kind"], owner["name"]])
        self.host.touched(self)

    def serves(self, port):
        for (kind, _), service in list(self.objects.items()):
            if kind == "Service" and service["spec"].get("type") == "NodePort" and any(
                    row.get("nodePort") == port for row in service["spec"].get("ports") or []):
                selector = service["spec"].get("selector") or {}
                return bool(selector) and any(
                    other == "Pod" and selector.items() <= (pod["metadata"].get("labels") or {}).items() and self.ready(pod)
                    for (other, _), pod in list(self.objects.items()))
        return False


def wanted_labels(spec):
    return (spec.get("selector") or {}).get("matchLabels") or {}


class Host:
    """The engine, the clusters and the tools' server. `inventory` is the inventory of the running command."""
    def __init__(self):
        self.lock = threading.RLock()
        self.images = {BASE_IMAGE: {"Id": "sha256:" + hashlib.sha256(BASE_IMAGE.encode()).hexdigest()}}
        self.pushed = set()
        self.clusters = {region: Cluster(self, region) for region in REGIONS}
        self.contexts = {region: f"kind-twl-{region}" for region in REGIONS}
        self.inventory, self.commands = None, []

    def touched(self, cluster):
        cluster.format_max = self.inventory["regions"][cluster.region]["geo_format_max"]

    def kubeconfig(self, region):
        name = self.contexts[region]
        return json.dumps({"apiVersion": "v1", "kind": "Config", "current-context": name,
                           "clusters": [{"name": name, "cluster": {"server": f"https://{region}.rehearsal.invalid:6443"}}],
                           "contexts": [{"name": name, "context": {"cluster": name, "user": name}}],
                           "users": [{"name": name, "user": {"token": "rehearsal"}}]})

    # ------------------------------------------------------------------ transport
    def serve(self):
        host = self

        class Tools(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                call = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                answer = json.dumps(host.run(call)).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(answer)))
                self.end_headers()
                self.wfile.write(answer)
        server = ThreadingHTTPServer(("127.0.0.1", 0), Tools)
        servers = [server]
        for region, address in zip(REGIONS, ("127.0.0.2", "127.0.0.3")):
            servers += [ThreadingHTTPServer((address, port), self.node_port(region, port)) for port in NODEPORTS]
        for item in servers:
            item.daemon_threads = True
            threading.Thread(target=item.serve_forever, daemon=True).start()
        self.servers = servers
        return f"http://127.0.0.1:{server.server_port}/"

    def close(self):
        for server in self.servers:
            server.shutdown()
            server.server_close()

    def node_port(self, region, port):
        host = self

        class Probe(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                with host.lock:
                    answer = host.answer(region, NODEPORTS[port], port, self.path.partition("?")[0],
                                         self.headers.get("Authorization", ""))
                if answer is None:  # Nothing listens behind the NodePort.
                    self.close_connection = True
                    self.connection.close()
                    return
                status, body = answer
                body = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
        return Probe

    def answer(self, region, endpoint, port, path, authorization):
        cluster = self.clusters[region]
        if self.inventory is None or not cluster.serves(port):
            return None
        credentials = self.inventory["credentials"]
        peer = "west" if region == "east" else "east"
        accepted = {"api": {"/readyz": "health", "/livez": "health"}, "admin": {"/geo/v1/status": "health"},
                    "replication": {"/replication/v1/hello": "peer"}}.get(endpoint, {}).get(path)
        if accepted is None:
            return 404, {"error": {"code": "NOT_FOUND", "message": "not answered in the rehearsal", "definite": True,
                                   "retryable": False, "region": region, "epoch": "1"}}
        keys = [credentials["health"], credentials["operator"]] if endpoint == "admin" else [credentials["health"]] if (
            accepted == "health") else [credentials["replication"][f"{peer}_to_{region}"]]
        if authorization not in ["Bearer " + key for key in keys]:
            return 401, {"error": {"code": "UNAUTHENTICATED", "message": "credential refused", "definite": True,
                                   "retryable": False, "region": region, "epoch": "1"}}
        if path == "/readyz":
            return 200, {"ready": True}
        if path == "/livez":
            return 200, {"live": True}
        other = self.clusters[peer].format_max if self.clusters[peer].serves(30083) else None
        if path == "/replication/v1/hello":
            return 200, {"region": region, "format_max": cluster.format_max, "epoch": "1"}
        return 200, {"region": region, "epoch": "1",
                     "role": "primary" if region == self.inventory["initial_primary"] else "secondary",
                     "replication": {"negotiated_format": min(cluster.format_max, other or cluster.format_max)}}

    def run(self, call):
        try:
            tool = {"docker": self.docker, "podman": self.docker, "kind": self.kind, "kubectl": self.kubectl}[call["tool"]]
            answer = {"exit": 0, "err": "", "out": tool(call["argv"], call)}
        except Refused as error:
            answer = {"exit": 1, "err": f"error: {error}\n", "out": ""}
        except (KeyError, TypeError, ValueError, AttributeError, IndexError) as error:
            answer = {"exit": 1, "err": f"error: malformed request: {type(error).__name__}: {error}\n", "out": ""}
        self.commands.append({"tool": call["tool"], "argv": call["argv"], "exit": answer["exit"], "stderr": answer["err"]})
        out = answer["out"] if isinstance(answer["out"], bytes) else answer["out"].encode()
        return {**answer, "out": base64.b64encode(out).decode(), "write": call.get("write", {})}

    # ------------------------------------------------------------------ docker and kind
    def docker(self, argv, call):
        if argv[0] in ("image", "buildx"):
            argv = [{"ls": "images", "rm": "rmi"}.get(argv[1], argv[1]), *argv[2:]]
        verb, rest = argv[0], argv[1:]
        with self.lock:
            if verb in ("version", "info", "--version", "login"):
                return "Docker version 27.0 (rehearsal)\n"
            if verb == "build":
                return self.docker_build(rest, call)
            if verb == "inspect":
                words, found = options(rest, {"--format": "format", "-f": "format", "--type": "type"})
                rows = [self.described(name) for name in words]
                if "format" in found:
                    template = found["format"][0]
                    fields = re.sub(r"\{\{\s*(?:json\s+)?\.(\w+)\s*\}\}", lambda f: "{." + f[1] + "}", template)
                    if "{{" in fields:
                        raise Refused(f"unsupported format {template}")
                    return "".join(jsonpath(row, fields) + "\n" for row in rows)
                return json.dumps(rows) + "\n"
            if verb == "save":
                words, found = options(rest, {"--output": "output", "-o": "output"})
                archive = self.archive(words)
                if "output" in found:
                    call["write"] = {found["output"][0]: base64.b64encode(archive).decode()}
                    return ""
                return archive
            if verb == "load":
                _, found = options(rest, {"--input": "input", "-i": "input"}, ("--quiet", "-q"))
                data = self.file(call, found["input"][0]) if "input" in found else base64.b64decode(call["stdin"] or "")
                return "".join(f"Loaded image: {name}\n" for name in self.unpack(data, self.images))
            if verb == "tag":
                source, target = rest
                self.images[target] = {"Id": self.described(source)["Id"]}
                return ""
            if verb == "push":
                words, _ = options(rest, {}, ("--quiet", "-q"))
                [name] = words
                registries = [region["registry"].rstrip("/") for region in self.inventory["regions"].values()]
                if not any(name.startswith(registry + "/") for registry in registries):
                    raise Refused(f"{name} names no registry of the inventory")
                identity = self.described(name)["Id"]
                self.pushed.add(name)
                self.pushed.add(name.rpartition(":")[0] + "@" + identity)
                return f"digest: {identity} size: 1\n"
            if verb == "images":
                return "".join(name + "\n" for name in self.images)
            if verb == "rmi":
                words, _ = options(rest, {}, ("--force", "-f"))
                for name in words:
                    self.described(name)
                    self.images.pop(name, None)
                return ""
        raise Refused(f"docker {verb} is not available in the rehearsal")

    def docker_build(self, argv, call):
        valued = {name: name.lstrip("-") for name in ("--build-arg", "--label", "--platform", "--target", "--network",
                                                      "--progress", "--pull")}
        argv = [f"{word}=true" if word == "--pull" else word for word in argv]
        words, found = options(argv, {**valued, "-t": "tag", "--tag": "tag", "-f": "file", "--file": "file"},
                               ("--no-cache", "--quiet", "-q", "--load", "--rm", "--force-rm"))
        [context] = words
        if context not in call["folders"]:
            raise Refused(f"build context {context} is not a directory")
        recipe = self.file(call, (found.get("file") or [context.rstrip("/") + "/Dockerfile"])[0]).decode()
        given = dict(item.partition("=")[::2] for item in found.get("build-arg", []))
        arguments, stages, bases = {}, set(), []
        for line in re.sub(r"\\\n", " ", recipe).splitlines():
            name, _, value = line.strip().partition(" ")
            if name.upper() == "ARG":
                key, equals, default = value.strip().partition("=")
                arguments[key] = given.get(key, default.strip("\"'") if equals else "")
            elif name.upper() == "FROM":
                parts = [part for part in value.split() if not part.startswith("--")]
                base = re.sub(r"\$\{?(\w+)\}?", lambda ref: arguments.get(ref[1], ""), parts[0])
                if base not in self.images and base not in stages and base != "scratch":
                    raise Refused(f"base image {base!r} is not on this offline host")
                bases.append(base)
                if len(parts) == 3:
                    stages.add(parts[2])
        if not bases:
            raise Refused("the Dockerfile has no FROM instruction")
        identity = hashlib.sha256(json.dumps([recipe, given, call["folders"][context]["digest"]]).encode()).hexdigest()
        for tag in found.get("tag", []):
            self.images[tag if ":" in tag.rpartition("/")[2] else tag + ":latest"] = {"Id": "sha256:" + identity}
        return f"sha256:{identity}\n"

    def described(self, name):
        for tag, image in self.images.items():
            if name in (tag, image["Id"], image["Id"].removeprefix("sha256:")) or name + ":latest" == tag:
                return {"Id": image["Id"], "RepoTags": [t for t, other in self.images.items() if other["Id"] == image["Id"]],
                        "RepoDigests": sorted(ref for ref in self.pushed if ref.endswith("@" + image["Id"])),
                        "Os": "linux", "Architecture": "amd64", "Size": 1}
        raise Refused(f"No such image: {name}")

    def archive(self, names):
        buffer, rows, configs = io.BytesIO(), [], {}
        for name in names:
            identity = self.described(name)["Id"].removeprefix("sha256:")
            configs[identity + ".json"] = json.dumps({"rehearsal": identity}).encode()
            rows.append({"Config": identity + ".json", "RepoTags": [name if ":" in name.rpartition("/")[2] else name + ":latest"],
                         "Layers": []})
        if not rows:
            raise Refused("docker save needs an image")
        with tarfile.open(fileobj=buffer, mode="w") as archive:
            for name, data in {**configs, "manifest.json": json.dumps(rows).encode()}.items():
                entry = tarfile.TarInfo(name)
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))
        return buffer.getvalue()

    def unpack(self, data, store):
        try:
            with tarfile.open(fileobj=io.BytesIO(data)) as archive:
                rows = json.loads(archive.extractfile("manifest.json").read())
        except (tarfile.TarError, KeyError, ValueError) as error:
            raise Refused(f"not an image archive: {error}") from error
        names = []
        for row in rows:
            for name in row["RepoTags"]:
                if isinstance(store, dict):
                    store[name] = {"Id": "sha256:" + row["Config"].removesuffix(".json")}
                else:
                    store.add(name)
                names.append(name)
        return names

    def kind(self, argv, call):
        words, found = options(argv, {"--name": "name", "-n": "name", "--nodes": "nodes"})
        names = {f"twl-{region}": cluster for region, cluster in self.clusters.items()}
        with self.lock:
            if words[:1] == ["version"]:
                return "kind v0.24.0 (rehearsal)\n"
            if words[:2] == ["get", "clusters"]:
                return "".join(name + "\n" for name in names)
            cluster = names.get(found.get("name", ["kind"])[0])
            if cluster is None:
                raise Refused(f"no nodes found for cluster {found.get('name', ['kind'])[0]!r}")
            if words[:2] == ["get", "nodes"]:
                return "".join(node["metadata"]["name"] + "\n" for node in cluster.nodes())
            if words[:2] == ["load", "docker-image"]:
                for name in words[2:]:
                    self.described(name)
                    cluster.loaded.add(name)
                return ""
            if words[:2] == ["load", "image-archive"]:
                for path in words[2:]:
                    self.unpack(self.file(call, path), cluster.loaded)
                return ""
        raise Refused("kind " + " ".join(words[:2]) + " is not available in the rehearsal")

    def file(self, call, name):
        if name in ("-", "/dev/stdin"):
            return base64.b64decode(call["stdin"] or "")
        if name not in call["files"]:
            raise Refused(f"{name}: no such file")
        return base64.b64decode(call["files"][name])

    # ------------------------------------------------------------------ kubectl
    def kubectl(self, argv, call):
        valued = {"--kubeconfig": "kubeconfig", "--context": "context", "--namespace": "namespace", "-n": "namespace",
                  "-f": "file", "--filename": "file", "-l": "selector", "--selector": "selector", "-o": "output",
                  "--output": "output", "--timeout": "timeout", "--for": "for", "--replicas": "replicas", "-p": "patch",
                  "--patch": "patch", "--type": "type", "--field-manager": "manager", "--request-timeout": "request",
                  "--cascade": "cascade", "--grace-period": "grace", "--field-selector": "fields", "-v": "verbosity",
                  "--dry-run": "dry-run"}
        flags = ("--server-side", "--force-conflicts", "--ignore-not-found", "--wait", "--all", "--force", "--now",
                 "--no-headers", "--all-namespaces", "-A", "--recursive", "-R", "--overwrite", "--client",
                 "--validate", "--show-labels")
        words, found = options(argv, valued, flags)
        if words[:1] == ["version"]:
            return "Client Version: v1.31.0\n"
        cluster = self.cluster(found, call)
        namespace = NAMESPACE if "all-namespaces" in found or "A" in found else found.get("namespace", ["default"])[-1]
        verb, rest = words[0], words[1:]
        if verb in ("apply", "create", "replace"):
            return self.kubectl_apply(cluster, verb, rest, namespace, found, call)
        if verb == "get":
            return self.kubectl_get(cluster, rest, namespace, found, call)
        if verb == "delete":
            return self.kubectl_delete(cluster, rest, namespace, found, call)
        if verb in ("rollout", "wait"):
            return self.kubectl_wait(cluster, verb, rest, namespace, found)
        if verb in ("scale", "patch"):
            with self.lock:
                outputs = []
                for kind, name in self.targets(cluster, rest, namespace, found):
                    body = json.loads(json.dumps({k: v for k, v in cluster.objects[kind, name].items() if k != "since"}))
                    change = {"spec": {"replicas": int(found["replicas"][0])}} if verb == "scale" else documents(
                        json.dumps({"kind": kind, **json.loads(found["patch"][0])}).encode())[0]
                    if found.get("type", ["strategic"])[0] == "json":
                        raise Refused("only merge patches are available in the rehearsal")
                    cluster.apply(merged(body, change), NAMESPACE)
                    outputs.append(f"{kind.lower()}/{name} {'scaled' if verb == 'scale' else 'patched'}\n")
                return "".join(outputs)
        raise Refused(f"kubectl {verb} is not available in the rehearsal")

    def cluster(self, found, call):
        paths = found.get("kubeconfig") or [p for p in (call["kubeconfig"] or "").split(":") if p]
        contexts = {}
        for path in paths:
            config = documents(self.file(call, path))[0]
            for row in config["contexts"]:
                contexts[row["name"]] = config
        name = found.get("context", [next(iter(contexts.values()))["current-context"] if contexts else None])[-1]
        for region, known in self.contexts.items():
            if name == known and name in contexts:
                return self.clusters[region]
        raise Refused(f"context {name!r} does not exist in the given kubeconfig")

    def manifests(self, found, call):
        result = []
        for name in found.get("file") or []:
            if name in call["folders"]:
                for data in call["folders"][name]["files"].values():
                    result += documents(base64.b64decode(data))
            else:
                result += documents(self.file(call, name))
        return result

    def targets(self, cluster, words, namespace, found, listing=False):
        """The (kind, name) pairs that command words name."""
        if namespace != NAMESPACE and not all(KINDS.get(word.partition("/")[0]) in CLUSTER_SCOPED for word in words[:1]):
            if ("/" in words[0] or len(words) > 1) and "ignore-not-found" not in found:
                raise Refused(f"Error from server (NotFound): {' '.join(words)} in namespace {namespace}")
            return []
        pairs = []
        if words and "/" in words[0]:
            pairs = [(self.kind_of(word.partition("/")[0]), word.partition("/")[2]) for word in words]
        elif words:
            kinds = [kind for word in words[0].split(",") for kind in (
                ("Pod", "Service", *WORKLOADS) if word == "all" else (self.kind_of(word),))]
            if len(words) > 1:
                pairs = [(kind, name) for kind in kinds for name in words[1:]]
            elif listing or "selector" in found or "all" in found:
                selector = found.get("selector", [""])[0]
                return [key for key, body in cluster.objects.items() if key[0] in kinds
                        and matches(body["metadata"].get("labels") or {}, selector)]
            else:
                raise Refused("name, --all or a selector is required")
        missing = [f'{kind.lower()}s "{name}" not found' for kind, name in pairs if (kind, name) not in cluster.objects]
        if missing and "ignore-not-found" not in found:
            raise Refused("Error from server (NotFound): " + "; ".join(missing))
        return [pair for pair in pairs if pair in cluster.objects]

    @staticmethod
    def kind_of(word):
        kind = KINDS.get(word.partition(".")[0].lower())
        if kind is None:
            raise Refused(f'the server doesn\'t have a resource type "{word}"')
        return kind

    def kubectl_apply(self, cluster, verb, words, namespace, found, call):
        if words or "file" not in found:
            raise Refused(f"kubectl {verb} takes manifests with -f in the rehearsal")
        output = []
        with self.lock:
            for body in self.manifests(found, call):
                if "dry-run" in found:
                    cluster.validate(body, namespace)
                    outcome = "unchanged (dry run)"
                else:
                    outcome = cluster.apply(body, namespace, create=verb == "create")
                output.append(f"{body['kind'].lower()}/{body['metadata']['name']} {outcome}\n")
        return "".join(output)

    def kubectl_get(self, cluster, words, namespace, found, call):
        with self.lock:
            if words and KINDS.get(words[0].partition("/")[0]) == "Node":
                name = words[0].partition("/")[2] or "".join(words[1:2])
                rows = [node for node in cluster.nodes() if (not name or node["metadata"]["name"] == name)
                        and matches(node["metadata"]["labels"], found.get("selector", [""])[0])]
            else:
                if "file" in found:
                    words = [f"{body['kind']}/{body['metadata']['name']}" for body in self.manifests(found, call)]
                rows = [cluster.view(cluster.objects[key]) for key in self.targets(cluster, words, namespace, found, listing=True)]
            single = ("/" in words[0] and len(words) == 1) or len(words) == 2
        form = found.get("output", [""])[0]
        document = rows[0] if single and rows else {"apiVersion": "v1", "kind": "List", "items": rows}
        if form in ("json", "yaml"):
            return "" if single and not rows else json.dumps(document) + "\n"
        if form.startswith("jsonpath="):
            return jsonpath(document, form.partition("=")[2])
        if form == "name":
            return "".join(f"{row['kind'].lower()}/{row['metadata']['name']}\n" for row in rows)
        if form not in ("", "wide"):
            raise Refused(f"unsupported output format {form}")
        return "".join(f"{row['kind'].lower()}/{row['metadata']['name']}\n" for row in rows)

    def kubectl_delete(self, cluster, words, namespace, found, call):
        with self.lock:
            if "file" in found:
                words = [f"{body['kind']}/{body['metadata']['name']}" for body in self.manifests(found, call)]
                namespace = NAMESPACE
            pairs = self.targets(cluster, words, namespace, found)
            for pair in pairs:
                if pair in cluster.objects:
                    cluster.delete(*pair)
        return "".join(f'{kind.lower()} "{name}" deleted\n' for kind, name in pairs)

    def kubectl_wait(self, cluster, verb, words, namespace, found):
        text = found.get("timeout", ["30s" if verb == "wait" else "600s"])[0]
        unit = re.fullmatch(r"(\d+)(s|m|h)?", text)
        if unit is None:
            raise Refused(f"invalid timeout {text}")
        deadline = time.monotonic() + (int(unit[1]) * {"m": 60, "h": 3600}.get(unit[2], 1) or 600)
        if verb == "rollout":
            action, words = words[0], words[1:]
            if action == "restart":
                with self.lock:
                    for kind, name in self.targets(cluster, words, namespace, found):
                        owner = cluster.objects[kind, name]
                        cluster.roll(owner, {})
                        cluster.host.touched(cluster)
                return "restarted\n"
            if action != "status":
                raise Refused(f"kubectl rollout {action} is not available in the rehearsal")
            condition = "available"
        else:
            condition = found["for"][0].lower().removeprefix("condition=")
        condition = condition.removesuffix("=true")
        if condition not in ("available", "ready", "complete", "delete"):
            raise Refused(f"kubectl wait --for={condition} is not available in the rehearsal")
        while True:
            with self.lock:
                if condition == "delete":
                    lenient = {**found, "ignore-not-found": ["true"]}
                    done = not self.targets(cluster, words, namespace, lenient, listing=True)
                else:
                    pairs = self.targets(cluster, words, namespace, found, listing=True)
                    if not pairs:
                        raise Refused("no matching resources found")
                    states = [{row["type"].lower(): row["status"] for row in cluster.view(cluster.objects[pair])
                               .get("status", {}).get("conditions", [])} for pair in pairs]
                    done = all(state.get(condition) == "True" for state in states)
            if done:
                return "condition met\n"
            if time.monotonic() >= deadline:
                waiting = [cluster.missing(body) for (kind, _), body in cluster.objects.items() if kind == "Pod"]
                raise Refused("timed out waiting for the condition; " + "; ".join(filter(None, waiting)))
            time.sleep(.1)


def merged(base, change):
    """RFC 7396."""
    if not isinstance(change, dict):
        return change
    result = dict(base) if isinstance(base, dict) else {}
    for key, value in change.items():
        if value is None:
            result.pop(key, None)
        else:
            result[key] = merged(result.get(key), value)
    return result
