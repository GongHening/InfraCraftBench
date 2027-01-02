"""Public Unix device mounts and independent native SimAccel replay."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import time

from private_draw import private_bytes
from toolkit.device_replay import ReplyGate
from toolkit.fixtures import Seed, SIZE_MIB

KIT_FILES = ("simaccel-daemon", "simaccel-control", "libsimaccel.so", "libsimtok.so")
ROOT = Path(__file__).resolve().parent
SCALE = 1024 * 1024


def json_write(path, data):
    path.write_text(json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False))


def device_salt(family, seed):
    return private_bytes(f"SimAccel/{family}/{seed}", 16)


class SimAccel:
    def __init__(self, driver, raw, seed):
        self.driver = driver
        self.raw = raw
        self.private = raw / "device-private"
        self.private.mkdir(mode=0o700)
        self.weights = self.private / "weights"
        self.weights.mkdir(mode=0o700)
        self.region = {}
        self.seed = seed

    @staticmethod
    def validate(kit, tree):
        if not (tree / "oracle/simaccel_oracle/oracle.py").is_file():
            raise RuntimeError("SimAccel oracle source is missing")
        sources = {name: kit / name for name in KIT_FILES}
        for name in ("simaccel.py", "simaccel_replay.py"):
            sources[name] = tree / "client/python" / name
        return {name: hashlib.sha256(path.read_bytes()).hexdigest() for name, path in sources.items()}

    def evaluator_tool(self, *args, role="oracle"):
        docker_args = ["--rm", "--label", self.driver.label, "--label", f"org.infracraftbench.role={role}",
                       "--network", "none", "--user", self.driver.uid, *self.driver.common_args,
                       "-v", f"{self.driver.simulator}:/kit:ro", "-v", f"{self.driver.sim_tree}:/sim:ro",
                       "-v", f"{self.private}:/case:ro", "-v", f"{ROOT / 'native'}:/native:ro",
                       "-e", "PYTHONPATH=/sim/oracle", "-e", "SIMTOK_LIB=/kit/libsimtok.so",
                       "-e", "SIMACCEL_SIMTOK_DIR=/sim/simtok/python"]
        return self.driver.docker("run", *docker_args, self.driver.base, *args,
                                  timeout=100, capture_output=True).stdout

    def init(self, family):
        self.family = family
        (self.private / "salt").write_bytes(device_salt(family, self.seed))
        canary = self.evaluator_tool(
            "python3", "-B", "-c",
            "from pathlib import Path; from simaccel_oracle import canary; "
            "print(canary.to_json(canary.canary(Path('/case/salt').read_bytes(), "
            "vocab_path='/sim/simtok/vocab/simtok-v0.merges', lib_path='/kit/libsimaccel.so')))")
        (self.private / "canary.json").write_text(canary)
        # Native model sizing and hashes stay intact. The blocks have per-case
        # and per-file contents and compress efficiently in the raw archive.
        manifests = []
        releases = json.loads((ROOT / "native/contracts/models.json").read_text())["releases"]
        if self.driver.bootstrap:
            releases = [item for item in releases if item["family"] == "sim-1b"]
        for release in releases:
            label = release["release"]
            folder = self.weights / label
            folder.mkdir(mode=0o700)
            files = []
            mib = SIZE_MIB[release["family"]]
            for index, offset in enumerate(range(0, mib, 64)):
                file_mib = min(64, mib - offset)
                name = f"weights-{index:04d}.bin"
                pattern = hashlib.shake_256(f"{self.seed}/{label}/{name}".encode()).digest(8192)
                block = pattern * (SCALE // len(pattern))
                checksum = hashlib.sha256()
                with (folder / name).open("wb") as stream:
                    for _ in range(file_mib):
                        stream.write(block)
                        checksum.update(block)
                files.append({"name": name, "bytes": file_mib * SCALE, "sha256": checksum.hexdigest()})
            manifest = {"release": label, "kind": release["kind"], "base": release.get("base"),
                        "files": files, "total_bytes": mib * SCALE}
            json_write(folder / "MANIFEST.json", manifest)
            manifests.append((folder / "MANIFEST.json").read_text())
        (self.private / "catalog.jsonl").write_text("\n".join(manifests) + "\n")

    def start(self, region, container, sink, backup=False):
        key = region + "-backup" if backup else region
        paths = {kind: self.raw / (key + "-" + kind) for kind in ("device-data", "device-socket", "device-events")}
        for path in paths.values():
            path.mkdir(mode=0o700)
        admin = self.private / (key + "-admin")
        admin.mkdir(mode=0o700)
        verification_cpu = sorted(os.sched_getaffinity(0))[-1]
        self.driver.start(
            region + "-device" + ("-backup" if backup else ""), container, "none", self.driver.base,
            "python3", "-B", "/device_replay.py", "/kit/simaccel-daemon",
            "--admin-socket", "/admin/device.sock", "--canary-expect-file", "/device/canary.json",
            "--vocab", "/opt/infracraftbench/share/simtok-v0.merges", "--weights-manifest", "/device/catalog.jsonl",
            "--node-data", "/data=/data", "--verify-cpuset", str(verification_cpu), "--event-dir", "/events",
            env={"SIMACCEL_LIB": "/opt/infracraftbench/lib/libsimaccel.so", "PYTHONPATH": "/replay",
                 "X5_RELAY_AUDIT": "1" if self.family == "recovery" else "0"},
            mounts=[(self.driver.simulator, "/kit", "ro"),
                    (self.driver.sim_tree / "client/python", "/replay", "ro"),
                    (ROOT / "toolkit/device_replay.py", "/device_replay.py", "ro"),
                    (self.private, "/device", "ro"), (admin, "/admin", "rw"),
                    (paths["device-data"], "/data", "rw"), (paths["device-socket"], "/public", "rw"),
                    (paths["device-events"], "/events", "rw")], out=sink)
        self.region[key] = {"paths": paths, "admin": admin, "container": container, "region": region}

    def wait_ready(self, sink):
        """All devices start in parallel. Both sockets must be ready before platform startup."""
        deadline = time.monotonic() + 60
        for key, device in self.region.items():
            ready = device["admin"] / "ready.json"
            failed = device["admin"] / "failed.json"
            while not ready.exists():
                if failed.exists():
                    raise RuntimeError(f"{key} device startup failed: {failed.read_text()}")
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"{key} device or relay did not become ready")
                time.sleep(.05)
            sink.append("device-ready.jsonl", {"uid": device["container"], **json.loads(ready.read_bytes())})

    def reply_gate(self, region):
        return ReplyGate(self.region[region]["admin"])

    def public_mounts(self, region):
        paths = self.region[region]["paths"]
        return [(paths["device-data"], "/data", "rw"), (paths["device-socket"], "/run/idd", "ro")]

    def rpc(self, region, method, request, sink, public=False):
        target = self.region[region]["container"]
        service = "simaccel.v0.SimAccel" if public else "simaccel.admin.v0.SimAccelAdmin"
        path = "/public/simaccel-0.sock" if public else "/admin/device.sock"
        started = time.monotonic_ns()
        process = self.driver.docker("exec", "-i", target, "/kit/simaccel-control", "--socket", path,
                                     "--service", service, "--method", method, "--timeout", "8s",
                                     input=json.dumps(request), capture_output=True, check=False)
        sink.append("device-actuation.jsonl", {"region": region, "device": target, "method": method,
                    "request": request, "at_ns": started, "exit": process.returncode,
                    "response": sink.put(process.stdout.encode()), "stderr": sink.put(process.stderr.encode())})
        process.check_returncode()
        reply = json.loads(process.stdout)
        if reply.get("status", {}).get("code") != "OK":
            raise RuntimeError(f"simulator {region}/{method} rejected the scoped operation: {reply}")
        return reply

    def seal(self, sink):
        from toolkit.device_events import release_catalogue, sequences
        releases = release_catalogue(self.driver.simulator / "libsimaccel.so",
                                     json.loads((ROOT / "native/contracts/models.json").read_text()))
        for key, device in self.region.items():
            reply = self.rpc(key, "RotateLogs", {}, sink)
            region = device["region"]
            root = device["paths"]["device-events"]
            entry = {"uid": device["container"], "region": region, "rotation": reply}
            if self.family == "recovery":
                health = self.rpc(key, "GetLogStatus", {}, sink)
                sealed = {f["name"]: int(f["bytes"]) for f in health["file"]
                          if f["sealed"] and f["name"].endswith(".bin")}
                if ((device["admin"] / "observation-failed").exists()
                        or not health["healthy"] or int(health["records_dropped_total"])
                        or sealed != {p.name: p.stat().st_size for p in root.glob("*.bin")}):
                    raise RuntimeError(f"{key} device logs incomplete")
                entry["log_status"] = health
                entry["relay_log"] = sink.put((device["admin"] / "operations.jsonl").read_bytes())
            sink.append("devices.jsonl", entry)
            for row in sequences(root, sink, device["container"], region, releases, detailed=self.family == "recovery"):
                sink.append("device_sequences.jsonl", row)

    def oracle(self, label, request):
        path = self.private / "oracle-batch.json"
        json_write(path, [{"release": label, "adapter": None, "body": request}])
        [answer] = json.loads(self.evaluator_tool(
            "python3", "-B", "/native/oracle_tokens.py", "--batch", "/case/oracle-batch.json",
            "--simaccel-lib", "/kit/libsimaccel.so", "--simtok-lib", "/kit/libsimtok.so",
            "--salt-file", "/case/salt", "--simaccel-tree", "/sim"))
        return answer

    def bootstrap(self, client, primary):
        if self.driver.bootstrap:
            return self.registry(client, primary)
        return Seed(client, primary, self.weights).bootstrap("alpha")

    def registry(self, client, primary, tenant="alpha", label="sim-1b-v1", first=True):
        seed = Seed(client, primary, self.weights)
        manifest = seed.release(tenant, label)
        version = seed.push(tenant, "POST", "/api/v1/registry/models/chat-small/versions",
                            {"native_release": label, "adapter": None, "manifest": manifest},
                            201, "device-version-" + label)
        alias = "/api/v1/registry/aliases/prod-small"
        seed.push(tenant, "PUT", alias,
                  {"ref": version["ref"], "expected_ref": None if first else "chat-small@1"},
                  200, "device-alias-" + label)
        seed.visible(tenant, alias, version["ref"], timeout_s=150)
        return version["ref"]
