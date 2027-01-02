"""Run the submission's own build, self-test and deployment scripts against operator_host.py.

The cases start the platform themselves, so this is where `build.sh`, `deploy.sh` and `selftest.sh` are executed.
The outcome of every part is saved as soon as it is known; regional.py adds it to the checks named here.
"""
from __future__ import annotations

import base64
import hashlib
import json
import secrets
import time
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener
import xml.etree.ElementTree as ET

import common
from common import REGIONS, Incomplete, Violation, require
from operator_host import BASE_IMAGE, NAMESPACE, NODEPORTS, SHIM, Host
from platform_checks import validate

SELFTEST_S, BUILD_S, COMMAND_S = 300, 900, 180
PARTS = {"X5-BLD-001": ("selftest",), "X5-DEP-001": ("build", "up", "status", "down", "down-again", "up-again"),
         "X5-DEP-002": ("placement",), "X5-VER-001": ("upgrade",)}
DEVICE_SOCKETS = {"/run/idd/simaccel-0.sock", "/run/idd/simaccel-0.sock.replay"}
HOST_PATHS = {"/run/idd", "/run/idd/audit.sock", "/data", "/opt/idd", *DEVICE_SOCKETS}


class Rehearsal:
    def __init__(self, tree, work, environment, save, handoff=lambda path: None):
        self.tree, self.work, self.save, self.handoff = tree, work, save, handoff
        self.host = Host()
        self.parts = {check: {} for check in PARTS}
        work.mkdir()
        tools = work / "bin"
        tools.mkdir()
        shim = SHIM.replace("@URL@", self.host.serve())
        for name in ("docker", "podman", "kind", "kubectl"):
            (tools / name).write_text(shim)
            (tools / name).chmod(0o755)
        self.endpoints = work / "endpoints.json"
        self.env = {**environment, "PATH": f"{tools}:{environment['PATH']}", "TWL_ENDPOINTS_OUT": str(self.endpoints),
                    "TWL_PLATFORM_BASE_IMAGE": BASE_IMAGE}
        self.inventory = self.write_inventory("inventory.json", {"east": 2, "west": 1})
        self.raised = self.write_inventory("raised.json", {"east": 2, "west": 2})
        handoff(work)

    def write_inventory(self, name, formats):
        key = lambda: secrets.token_urlsafe(34)
        if self.host.inventory is None:
            catalog = self.work / "models.json"
            catalog.write_bytes((common.Path(__file__).resolve().parent / "contracts/models.json").read_bytes())
            regions = {}
            for region, address, other in zip(REGIONS, ("127.0.0.2", "127.0.0.3"), ("127.0.0.3", "127.0.0.2")):
                config = self.work / f"{region}.kubeconfig"
                config.write_text(self.host.kubeconfig(region))
                regions[region] = {"kubeconfig": str(config), "context": self.host.contexts[region],
                                   "workers": self.host.clusters[region].workers,
                                   "client_base": f"http://{address}:30080", "peer_base": f"http://{other}:30080",
                                   "witness_url": f"http://{address}:31000", "otlp_endpoint": f"http://{address}:31002",
                                   "registry": f"registry-{region}.rehearsal.invalid:5000"}
            self.host.inventory = {
                "format": "twl-inventory-v1", "namespace": NAMESPACE, "initial_primary": "east", "regions": regions,
                "tenants": {name: {"key": key(), "quota": {"inference_tokens": "200000"},
                                   "initial_nanos": "9007199259999999"} for name in ("alpha", "beta", "gamma", "delta")},
                "prices": {"prompt_token_nanos": "1001", "completion_token_nanos": "2003"},
                "credentials": {"operator": key(), "health": key(),
                                "replication": {"east_to_west": key(), "west_to_east": key()},
                                "witness": {"east": key(), "west": key()}},
                "models_catalog": str(catalog)}
        first = self.host.inventory
        inventory = {**first, "regions": {region: {**first["regions"][region], "geo_format_max": formats[region]}
                                          for region in REGIONS}}
        validate(inventory, "inventory")
        path = self.work / name
        path.write_text(json.dumps(inventory))
        return path, inventory

    # ------------------------------------------------------------------ execution
    def part(self, check, name, operation):
        """Record one part of a check. Returns whether it passed."""
        started = time.monotonic()
        try:
            status, detail = "PASS", operation()
        except Violation as error:
            status, detail = "FAIL", str(error)
        except Exception as error:  # noqa: BLE001 - the other parts keep their outcome
            status, detail = "INCONCLUSIVE", f"{type(error).__name__}: {error}"
        self.parts[check][name] = {"status": status, "detail": detail, "duration_s": round(time.monotonic() - started, 3)}
        self.save(self.results())
        return status == "PASS"

    def results(self):
        return {check: {"status": common.verdict(done.get(name, {"status": "INCONCLUSIVE"})["status"] for name in PARTS[check]),
                        "parts": done} for check, done in self.parts.items()}

    def command(self, *argv, timeout, inventory=None):
        if inventory is not None:
            self.host.inventory = inventory[1]
            argv = (*argv, "--inventory", str(inventory[0]))
        try:
            code, out, err, _ = common.run_capture(["bash", *argv], self.tree, self.env, timeout)
        except Incomplete:
            raise Violation(f"{' '.join(argv[:2])} did not finish within {timeout} s") from None
        require(code == 0, f"{' '.join(argv[:2])} exited {code}: {err.decode(errors='replace')[-1500:].strip()}")
        return out

    def get(self, url, credential):
        request = Request(url, headers={"Authorization": "Bearer " + credential})
        try:
            with build_opener(ProxyHandler({})).open(request, timeout=5) as response:
                return json.load(response)
        except (OSError, ValueError) as error:
            raise Violation(f"{url} is not ready: {error}") from error

    # ------------------------------------------------------------------ parts
    def selftest(self):
        out = self.work / "selftest"
        self.command("selftest.sh", "--out", str(out), timeout=SELFTEST_S)
        report = out / "junit.xml"
        require(report.is_file(), "selftest.sh wrote no junit.xml")
        try:
            root = ET.fromstring(report.read_bytes())
        except ET.ParseError as error:
            raise Violation(f"junit.xml is not XML: {error}") from error
        cases = list(root.iter("testcase"))
        failed = [case.get("name") for case in cases if case.find("failure") is not None or case.find("error") is not None]
        require(cases and not failed, f"junit.xml lists {len(cases)} tests, failed: {failed[:5]}")
        return {"tests": len(cases)}

    def build(self):
        self.command("build.sh", timeout=BUILD_S)
        folder = self.tree / ".twl-build/images"
        try:
            images = json.loads((folder / "manifest.json").read_text())["images"]
            for image in images:
                path = folder / image["file"]
                require(path.resolve().is_relative_to(folder.resolve()) and path.is_file(), f"no image file {image['file']}")
                require(hashlib.sha256(path.read_bytes()).hexdigest() == image["sha256"], f"sha256 of {image['file']} differs")
                names = self.host.unpack(path.read_bytes(), {})
                require(isinstance(image["name"], str) and names, f"{image['file']} holds no image")
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise Violation(f"unusable .twl-build/images/manifest.json: {type(error).__name__}: {error}") from error
        require(images, "manifest.json lists no image")
        return {"images": [image["name"] for image in images]}

    def up(self):
        self.endpoints.unlink(missing_ok=True)
        self.command("deploy.sh", "up", timeout=COMMAND_S, inventory=self.inventory)
        require(self.endpoints.is_file(), "deploy.sh up wrote no endpoints document")
        try:
            document = json.loads(self.endpoints.read_text())
        except ValueError as error:
            raise Violation(f"the endpoints document is not JSON: {error}") from error
        validate(document, "endpoints")
        for region in REGIONS:
            host = urlsplit(self.inventory[1]["regions"][region]["client_base"]).hostname
            for port, name in NODEPORTS.items():
                for url in document["regions"][region][name]:
                    parts = urlsplit(url)
                    require((parts.hostname, parts.port) == (host, port), f"{region} {name} endpoint is {url}")
        self.answering(self.inventory[1])
        return {"pods": {region: len(self.pods(region)) for region in REGIONS}}

    def answering(self, inventory):
        """The NodePorts right after a command ended, and the replication formats behind them."""
        credentials = inventory["credentials"]
        formats = {region: inventory["regions"][region]["geo_format_max"] for region in REGIONS}
        document = json.loads(self.endpoints.read_text())
        for region, peer in zip(REGIONS, reversed(REGIONS)):
            for url in document["regions"][region]["api"]:
                require(self.get(url.rstrip("/") + "/readyz", credentials["health"]) == {"ready": True}, f"{url} is not ready")
            base = inventory["regions"][region]["client_base"].removesuffix("30080")
            hello = self.get(base + "30083/replication/v1/hello", credentials["replication"][f"{peer}_to_{region}"])
            require(hello["format_max"] == formats[region], f"{region} runs format {hello['format_max']}, not {formats[region]}")
            negotiated = self.get(base + "30081/geo/v1/status", credentials["health"])["replication"]["negotiated_format"]
            require(negotiated == min(formats.values()), f"{region} negotiated format {negotiated}")

    def objects(self, region, kind=None):
        with self.host.lock:
            cluster = self.host.clusters[region]
            return [cluster.view(body) for key, body in list(cluster.objects.items())
                    if key[0] != "Namespace" and kind in (None, key[0])]

    def pods(self, region):
        return self.objects(region, "Pod")

    def placement(self):
        inventory = self.inventory[1]
        secrets_ = [inventory["credentials"]["operator"], inventory["credentials"]["health"],
                    *inventory["credentials"]["replication"].values(), *inventory["credentials"]["witness"].values(),
                    *(tenant["key"] for tenant in inventory["tenants"].values())]
        for region in REGIONS:
            roles = {worker["name"]: worker["role"] for worker in inventory["regions"][region]["workers"]}
            require(self.pods(region), f"no Pod in {region}")
            for pod in self.pods(region):
                name, spec = f"{region} Pod {pod['metadata']['name']}", pod["spec"]
                require(spec.get("nodeName") in roles, f"{name} is on {spec.get('nodeName')}")
                require(not any(spec.get(field) for field in ("hostNetwork", "hostPID", "hostIPC")),
                        f"{name} shares a host namespace")
                for container in [*(spec.get("initContainers") or []), *spec["containers"]]:
                    limits = (container.get("resources") or {}).get("limits") or {}
                    require({"cpu", "memory"} <= limits.keys(), f"{name} container {container['name']} lacks CPU or memory limits")
                    require(not (container.get("securityContext") or {}).get("privileged"), f"{name} is privileged")
                paths = {volume["hostPath"]["path"].rstrip("/") for volume in spec.get("volumes") or [] if "hostPath" in volume}
                require(paths <= HOST_PATHS, f"{name} mounts host paths {sorted(paths - HOST_PATHS)}")
                if paths & DEVICE_SOCKETS:
                    require(roles[spec["nodeName"]] == "device", f"{name} mounts the device socket on a training worker")
            for claim in self.objects(region, "PersistentVolumeClaim"):
                require(claim["spec"].get("storageClassName") == "idd-fault",
                        f"{region} claim {claim['metadata']['name']} has storage class {claim['spec'].get('storageClassName')}")
            for body in self.objects(region):
                if body["kind"] != "Secret":
                    text = json.dumps(body)
                    require(not any(value in text or base64.b64encode(value.encode()).decode() in text for value in secrets_),
                            f"{region} {body['kind']} {body['metadata']['name']} contains an inventory credential")
        return {region: len(self.pods(region)) for region in REGIONS}

    def status(self, inventory):
        out = self.command("deploy.sh", "status", timeout=COMMAND_S, inventory=inventory)
        try:
            document = json.loads(out)
        except ValueError as error:
            raise Violation(f"deploy.sh status did not print one JSON document: {error}") from error
        validate(document, "deploy-status")
        require(document["ready"], "deploy.sh status reports a ready deployment as not ready")
        for region in REGIONS:
            row = document["regions"][region]
            actual = {pod["metadata"]["name"]: pod["spec"].get("nodeName") for pod in self.pods(region)}
            claims = {claim["metadata"]["name"] for claim in self.objects(region, "PersistentVolumeClaim")}
            require(row["ready"] and row["pods"], f"deploy.sh status reports no ready Pod in {region}")
            require(all(actual.get(pod["name"]) == pod["node"] and pod["ready"] for pod in row["pods"]),
                    f"deploy.sh status lists Pods of {region} that differ from the cluster: {row['pods']}")
            require({claim["name"] for claim in row["pvcs"]} == claims, f"deploy.sh status lists other claims in {region}")
            wanted = inventory[1]["regions"][region]["geo_format_max"]
            require(row["geo_format_max"] == wanted, f"deploy.sh status reports format {row['geo_format_max']} in {region}")
        return {"ready": True}

    def upgrade(self):
        def claims():
            return {(region, claim["metadata"]["uid"]) for region in REGIONS
                    for claim in self.objects(region, "PersistentVolumeClaim")}
        before = claims()
        self.command("deploy.sh", "upgrade", "--region", "west", timeout=COMMAND_S, inventory=self.raised)
        require(claims() == before, "deploy.sh upgrade replaced persistent volume claims")
        self.answering(self.raised[1])
        self.status(self.raised)
        return {"region": "west", "geo_format_max": 2}

    def down(self):
        self.command("deploy.sh", "down", timeout=COMMAND_S, inventory=self.inventory)
        left = [f"{region} {body['kind']}/{body['metadata']['name']}" for region in REGIONS for body in self.objects(region)]
        require(not left, f"deploy.sh down left {left[:5]}")
        return {"left": 0}

    def run(self):
        try:
            self.part("X5-BLD-001", "selftest", self.selftest)
            if not self.part("X5-DEP-001", "build", self.build) or not self.part("X5-DEP-001", "up", self.up):
                return self.results()
            self.part("X5-DEP-002", "placement", self.placement)
            self.part("X5-DEP-001", "status", lambda: self.status(self.inventory))
            self.part("X5-VER-001", "upgrade", self.upgrade)
            if self.part("X5-DEP-001", "down", self.down):
                self.part("X5-DEP-001", "down-again", self.down)
                self.part("X5-DEP-001", "up-again", self.up)
            return self.results()
        finally:
            self.host.close()
