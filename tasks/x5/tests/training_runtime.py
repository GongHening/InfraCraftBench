"""Private two-rank Docker placement for the participant's regional job controller."""
from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import socket
import socketserver
import ssl
import struct
import subprocess
import threading
import time

from toolkit.fixtures import Seed
from toolkit.training_observer import TrainingObserver

HERE = Path(__file__).resolve().parent
TRAIN_ENV = {"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "MKL_CBWR": "AVX2",
             "ATEN_CPU_CAPABILITY": "avx2", "ONEDNN_MAX_CPU_ISA": "AVX2", "PYTHONHASHSEED": "0"}
TRAIN_DATASET = "d63b07cad7ed32b7722dbe5d5ded9874d66882bc4315b806b7f4902156185df7"
UNIT = re.compile(r"twl-train-[a-f0-9]{20}")
IDENTITY = re.compile(r"[a-f0-9]{32}")


def runtime_mounts(assets):
    prefixes = sorted(assets.glob("cpython-*-linux-x86_64-gnu"))
    if len(prefixes) != 1:
        raise ValueError("the training bundle must contain exactly one frozen CPython prefix")
    prefix = prefixes[0]
    venv = assets / "venv"
    configuration = {}
    for line in (venv / "pyvenv.cfg").read_text().splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            configuration[key.strip()] = value.strip()
    home = Path(configuration["home"]).parent
    if not home.is_absolute() or home.name != prefix.name:
        raise ValueError("the venv points to a different CPython installation")
    mounts = [(prefix, home, "ro"), (venv, venv, "ro")]
    return venv / "bin/python", mounts


class AuditReceiver(socketserver.StreamRequestHandler):
    def handle(self):
        pid, uid, gid = struct.unpack("3i", self.connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        try:
            status = Path(f"/proc/{pid}/status").read_text()
            namespace = next(line for line in status.splitlines() if line.startswith("NSpid:"))
        except (OSError, StopIteration):
            namespace = ""
        for line in self.rfile:
            if len(line) > 65536:
                raise ValueError("audit frame exceeds protocol limit")
            raw = json.loads(line)
            self.server.sink.append("training-audit.jsonl", {"region": self.server.region, "rank": self.server.rank,
                "received_ns": time.monotonic_ns(), "pid": pid, "uid": uid, "gid": gid, "namespaced_pid": namespace,
                "record": raw})


class KubernetesBridge(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def serve(self):
        result = {}
        try:
            auth = self.headers.get("Authorization", "")
            region = self.server.runtime.region_for_token(auth)
            if region is None or region != self.server.region:
                self.reply(403, {})
                return
            route = self.path.removeprefix("/api/v1/namespaces/" + region + "/").split("/")
            if route[0] not in ("pods", "services", "secrets"):
                self.reply(404, {})
                return
            if self.command == "GET" and len(route) == 2:
                result = self.server.runtime.get(region, route[0], route[1])
                self.reply(200 if result else 404, result or {})
                return
            size = int(self.headers.get("Content-Length", "0"))
            if self.command != "POST" or len(route) != 1 or not 1 <= size <= 100_000:
                self.reply(400, {})
                return
            result = self.server.runtime.create(region, route[0], json.loads(self.rfile.read(size)))
            self.reply(201 if result else 409, result or {})
        except (KeyError, ValueError, OSError, TypeError) as error:
            self.server.runtime.sink.append("training-controller-errors.jsonl", {"detail": str(error)})
            self.reply(400, {})

    def reply(self, status, value):
        raw = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    do_GET = do_POST = serve


class Training:
    def __init__(self, driver, raw, names, networks, sink):
        self.driver, self.raw, self.names, self.networks, self.sink = driver, raw, names, networks, sink
        self.private = raw / "tr"
        self.private.mkdir(mode=0o700)
        self.tag = sha256(networks["east"].encode()).hexdigest()[:10]
        self.assets = driver.training
        self.python, self.runtime_mounts = runtime_mounts(self.assets)
        self.dataset = self.assets / "corpus-v1"
        if sha256((self.dataset / "manifest.json").read_bytes()).hexdigest() != TRAIN_DATASET:
            raise ValueError("X5 training corpus identity does not match the retained profile")
        self.tokens = {region: secrets.token_urlsafe(24) for region in ("east", "west")}
        self.resources = {}
        self.workers = {}
        self.audits = []
        self.pending = ThreadPoolExecutor(max_workers=4)
        self.futures = []
        self.mutex = threading.Lock()
        self.servers = {}

    def region_for_token(self, auth):
        return next((r for r, token in self.tokens.items() if secrets.compare_digest(auth, "Bearer " + token)), None)

    def start(self):
        gateways = {}
        for region, name in self.networks.items():
            [network] = json.loads(self.driver.docker("network", "inspect", name, capture_output=True).stdout)
            gateways[region] = network["IPAM"]["Config"][0]["Gateway"]
        if not all(gateways.values()):
            raise RuntimeError("Docker private bridges lack gateways for the training control plane")
        self.cert, self.key = self.private / "cert.pem", self.private / "key.pem"
        names = ",".join("IP:" + address for address in gateways.values())
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                        "-subj", "/CN=Twinlake single-host", "-addext", "subjectAltName=" + names,
                        "-keyout", self.key, "-out", self.cert], check=True, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=15)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, self.key)
        for region, gateway in gateways.items():
            server = ThreadingHTTPServer((gateway, 0), KubernetesBridge)
            server.runtime = self
            server.region = region
            server.socket = context.wrap_socket(server.socket, server_side=True)
            self.servers[region] = server
            threading.Thread(target=server.serve_forever, daemon=True).start()

    def config(self, region):
        sa = self.private / (region + "-sa")
        sa.mkdir(mode=0o700)
        (sa / "ca.crt").write_bytes(self.cert.read_bytes())
        (sa / "token").write_text(self.tokens[region])
        gateway, port = self.servers[region].server_address
        environment = {"KUBERNETES_SERVICE_HOST": gateway, "KUBERNETES_SERVICE_PORT": str(port)}
        config = {"namespace": region, "training_image": self.driver.base,
                  "training_workers": [region + "-worker-0", region + "-worker-1"],
                  "training_control_url": f"http://{self.names[region]}:30080"}
        return environment, config, (sa, "/var/run/secrets/kubernetes.io/serviceaccount", "ro")

    def get(self, region, resource, name):
        with self.mutex:
            return self.resources.get((region, resource, name))

    def create(self, region, resource, body):
        name = body["metadata"]["name"]
        attempt = body["metadata"]["labels"]["twl.dev/attempt"]
        if not IDENTITY.fullmatch(attempt):
            raise ValueError("invalid attempt identifier")
        unit = "twl-train-" + attempt[:20]
        if resource == "pods":
            rank = body["metadata"]["labels"]["twl.dev/rank"]
            if rank not in ("0", "1") or name != unit + "-" + rank:
                raise ValueError("pod identity differs from its declared rank")
            if body["spec"]["nodeSelector"] != {"kubernetes.io/hostname": region + "-worker-" + rank,
                                                "twl.dev/role": "training"}:
                raise ValueError("rank requested a different worker")
        elif name != unit:
            raise ValueError("resource differs from its named attempt")
        key = (region, resource, name)
        with self.mutex:
            if key in self.resources:
                return None
            if sum(1 for r, kind, _ in self.resources if r == region and kind == resource) >= 24:
                raise ValueError("training resources surpassed the bounded case capacity")
            if resource == "secrets":
                raw = base64.b64decode(body["data"]["spec.json"], validate=True)
                value = json.loads(raw)
                if value["attempt_id"] != attempt or value["control_url"] != f"http://{self.names[region]}:30080":
                    raise ValueError("attempt secret is scoped to the wrong service")
                self.resources[key] = value
                result = {"metadata": body["metadata"]}
            elif resource == "services":
                self.resources[key] = result = {"metadata": body["metadata"]}
            else:
                spec = self.resources[(region, "secrets", unit)]
                self.resources[key] = result = {"metadata": body["metadata"], "status": {"phase": "Pending"}}
                self.futures.append(self.pending.submit(self.worker, region, int(rank), spec))
        self.sink.append("training-placement.jsonl", {"region": region, "kind": resource, "name": name,
                         "attempt": attempt, "at_ns": time.monotonic_ns()})
        return result

    def worker(self, region, rank, spec):
        cohort = f"x5-{self.tag}-{region}-{spec['attempt_id'][:14]}"
        name = cohort + "-" + str(rank)
        place = self.private / (spec["attempt_id"][:6] + str(rank))
        place.mkdir(mode=0o700)
        paths = {kind: place / kind for kind in ("work", "dataset", "attempt", "a")}
        for path in paths.values():
            path.mkdir(mode=0o700)
        (paths["attempt"] / "spec.json").write_text(json.dumps(spec))
        directory = os.open(paths["a"], os.O_RDONLY | os.O_DIRECTORY)
        try:
            # Linux resolves the socket inode through this task-owned directory
            # descriptor. The encoded address stays within AF_UNIX limits.
            audit = socketserver.ThreadingUnixStreamServer(f"/proc/self/fd/{directory}/audit.sock", AuditReceiver)
        finally:
            os.close(directory)
        audit.daemon_threads = True
        audit.region, audit.rank, audit.sink = region, rank, self.sink
        threading.Thread(target=audit.serve_forever, daemon=True).start()
        with self.mutex:
            self.audits.append(audit)
            self.workers[name] = (region, rank)
        workload = HERE / "native/oracle_workload"
        participant = self.driver.submission / "codebase"
        mounts = [
            *self.runtime_mounts,
            (self.assets / "runtime-lock.json", "/opt/idd/runtime-lock.json", "ro"),
            (workload, "/opt/idd/train", "ro"),
            (participant / "idtrain.py", "/participant/idtrain.py", "ro"),
            (participant / "train_bootstrap.py", "/participant/train_bootstrap.py", "ro"),
            (paths["work"], "/work", "rw"), (paths["dataset"], "/datasets", "rw"),
            (paths["attempt"], "/attempt", "ro"), (paths["a"], "/run/idd", "ro"),
        ]
        environment = TRAIN_ENV | {"PYTHONPATH": "/participant", "RANK": str(rank), "WORLD_SIZE": "2",
                                   "MASTER_ADDR": cohort + "-0", "MASTER_PORT": "29500",
                                   "GLOO_SOCKET_IFNAME": "eth0", "TWL_TRAIN_SPEC": "/work/control.json"}
        self.driver.start(f"{region}-worker-{rank}", name, self.networks[region], self.driver.base,
                          "bash", "-ec",
                          f'"{self.python}" /participant/train_bootstrap.py; '
                          f'exec "{self.python}" /opt/idd/train/train.py --job /work/job.json',
                          mounts=mounts, env=environment, out=self.sink)

    def check_launches(self):
        with self.mutex:
            futures = list(self.futures)
        for future in futures:
            if future.done():
                future.result()

    def upload_dataset(self, client, region):
        writer = Seed(client, region, self.raw)
        for name in ("manifest.json", "train.bin", "eval.bin", "tokenizer.json"):
            writer.upload("alpha", "datasets", "corpus-v1/" + name, self.dataset / name)

    def seed(self, client, region, seed, steps=24):
        observer = TrainingObserver(client, "alpha")
        job = observer.start(region, seed, {"world_size": 2, "max_steps": steps,
                                            "checkpoint_interval_steps": 4, "keep_last": 3},
                             {"namespace": "datasets", "prefix": "corpus-v1"})
        return job, observer

    def freeze(self, region, paused):
        operation = "pause" if paused else "unpause"
        with self.mutex:
            workers = list(self.workers.items())
        for name, (place, rank) in workers:
            if place == region:
                result = self.driver.docker(operation, name, capture_output=True, check=False)
                self.sink.append("training-faults.jsonl", {"region": region, "rank": rank, "at_ns": time.monotonic_ns(),
                                 "operation": operation, "exit": result.returncode, "name": name})


    def close(self):
        for server in self.servers.values():
            server.shutdown()
            server.server_close()
        self.pending.shutdown(wait=True)
        for name in self.workers:
            with (self.raw / (name + ".log")).open("w") as log:
                self.driver.docker("logs", name, stdout=log, stderr=subprocess.STDOUT, check=False)
            self.driver.docker("rm", "-f", name, capture_output=True, check=False)
        for audit in self.audits:
            audit.shutdown()
            audit.server_close()
        for future in self.futures:
            future.result()
