"""Public Unix device mounts and independent native SimAccel replay."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import secrets
import time

from toolkit.fixtures import Seed, SIZE_MIB

KIT_PINS = {
    "simaccel-daemon": "af1f3179e51345ebbce348f8d5a8219bc028ef21fb2ea27f0d21e463804a117b",
    "simaccel-control": "d47e266b8baa0c66af57900fd20b00cc8d42d8cf0867ded43e88ccc496351ac1",
    "libsimaccel.so": "c49e7160f5fff9e9292cc85f950bc4e8779626dd015fa9f11c41c5b054e573ad",
    "libsimtok.so": "3b5895a82e6b084a1e38df8255405f834024118969674334e9912f7b8a4e9e5d",
}
ROOT = Path(__file__).resolve().parent
SCALE = 1024 * 1024


def json_write(path, data):
    path.write_text(json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False))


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
        for name, digest in KIT_PINS.items():
            checksum = hashlib.sha256((kit / name).read_bytes()).hexdigest()
            if checksum != digest:
                raise RuntimeError(f"simulator kit failed digest verification: {name}")
        if not (tree / "oracle/simaccel_oracle/oracle.py").is_file():
            raise RuntimeError("SimAccel oracle source is missing")

    def evaluator_tool(self, *args, role="oracle"):
        docker_args = ["--rm", "--label", self.driver.label, "--label", f"org.infracraftbench.role={role}",
                       "--network", "none", "--user", self.driver.uid, *self.driver.common_args,
                       "-v", f"{self.driver.simulator}:/kit:ro", "-v", f"{self.driver.sim_tree}:/sim:ro",
                       "-v", f"{self.private}:/case:ro", "-v", f"{ROOT / 'native'}:/native:ro",
                       "-e", "PYTHONPATH=/sim/oracle", "-e", "SIMTOK_LIB=/kit/libsimtok.so",
                       "-e", "SIMACCEL_SIMTOK_DIR=/sim/simtok/python"]
        return self.driver.docker("run", *docker_args, self.driver.base, *args,
                                  timeout=100, capture_output=True).stdout

    def init(self):
        (self.private / "salt").write_bytes(secrets.token_bytes(16))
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
            "bash", "-ec",
            "exec 3</device/salt; exec /kit/simaccel-daemon "
            "--socket /public/simaccel-0.sock --admin-socket /admin/device.sock "
            "--salt-fd 3 --canary-expect-file /device/canary.json "
            "--vocab /opt/infracraftbench/share/simtok-v0.merges --weights-manifest /device/catalog.jsonl "
            f"--node-data /data=/data --verify-cpuset {verification_cpu} --event-dir /events",
            mounts=[(self.driver.simulator, "/kit", "ro"),
                    (self.private, "/device", "ro"), (admin, "/admin", "rw"),
                    (paths["device-data"], "/data", "rw"), (paths["device-socket"], "/public", "rw"),
                    (paths["device-events"], "/events", "rw")], out=sink)
        self.region[key] = {"paths": paths, "container": container, "region": region}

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
            sink.append("devices.jsonl", {"uid": device["container"], "region": region, "rotation": reply})
            root = device["paths"]["device-events"]
            if (root / "tags.log").is_file():
                for row in sequences(root, sink, device["container"], region, 0, releases):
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
        return Seed(client, primary, self.weights).bootstrap(["alpha"], alias_tenant="alpha")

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
        seed.visible(tenant, alias, expected=version["ref"], timeout_s=150)
        return version["ref"]
