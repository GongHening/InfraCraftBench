"""Contain the native F1 evaluator's node and deployer on a private bridge."""
import ipaddress
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from cbtools.grader.context import InfraError
from cbtools.runtime import containers

_original = containers.sh
ROOT = Path(os.environ["CB_F1_TRIAL"])
NETWORK = os.environ["CB_F1_NETWORK"]
RUN_ID = os.environ["CB_SINGLE_HOST_RUN"]
LABEL = f"org.infracraftbench.run={RUN_ID}"


def receipt(role, name, cid, **details):
    with (ROOT / "containers.jsonl").open("a") as out:
        out.write(json.dumps({"role": role, "name": name, "id": cid,
                              "monotonic_ns": time.monotonic_ns(), **details}) + "\n")


def scoped_shell(*args, **kwargs):
    if args[:2] == ("docker", "run"):
        name = args[args.index("--name") + 1]
        role = name.rsplit("-", 1)[-1]
        args = tuple(NETWORK if arg == "idd-br" else arg for arg in args)
        args = (*args[:2], "--label", LABEL, "--label", f"org.infracraftbench.role={role}",
                "--security-opt", "no-new-privileges", *args[2:])
        response = _original(*args, **kwargs)
        address = args[args.index("--ip") + 1] if "--ip" in args else None
        receipt(role, name, response.stdout.strip(), network=NETWORK, address=address)
        return response
    if args[:3] == ("mount", "-t", "tmpfs"):
        # The role-specific directory lives in the invocation's private scratch
        # and is emptied by the virtual crash logic. No host tmpfs is mounted.
        return _original("chmod", "1777", args[-1], **kwargs)
    return _original(*args, **kwargs)


class StorageCluster(containers.ContainerCluster):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        network = ipaddress.ip_network(os.environ["CB_F1_SUBNET"])
        if len(self.nodes) != 1 or network.num_addresses < 16:
            raise InfraError("F1-D2/D3 require one node and at least 16 bridge addresses")
        generation = int(self.deployment_id.rsplit("-", 1)[1]) - 1
        # Reserve low addresses for Docker's dynamic evaluator and deployer.
        # Fresh destination tuples keep released evaluator ports independent
        # across deploys, including back-to-back connection-cycle repetitions.
        offset = 11 + generation % (network.num_addresses - 12)
        self.nodes[0].address = str(network.network_address + offset)
        self.volume_names = {}

    def _fault_volume(self, node):
        node.disk_mount = Path(os.environ["CB_F1_D3_VOLUME_DIR"]) / self.deployment_id / node.name
        node.volume_dir.mkdir(parents=True)
        os.chown(node.volume_dir, 1000, 1000)
        name = f"idd-{self.deployment_id}-{node.name}-volume"
        # Restrict the virtual volume to generated data below this invocation's
        # scratch directory. The trusted FUSE role needs host mount visibility
        # so the Docker daemon can attach its single new mount to the node.
        result = _original(
            "docker", "run", "-d", "--init", "--name", name, "--network", "none",
            "--pid", "host", "--cap-add", "SYS_ADMIN", "--cap-add", "SYS_PTRACE",
            "--security-opt", "apparmor=unconfined", "--security-opt", "seccomp=unconfined",
            "--device", "/dev/fuse", "--memory", "24g", "--pids-limit", "64", "--read-only",
            "--label", LABEL, "--label", "org.infracraftbench.role=virtual-volume",
            containers.NODE_IMAGE,
            "nsenter", "--target", "1", "--mount", "--root", "--wd", "--",
            str(self.tools_bin / "idfs"), "--backing", str(node.volume_dir), "--mount", str(node.data_dir),
            "--control", str(node.fs_sock), "--token", node.fs_token, "--quota-bytes", str(node.volume_bytes),
            "--allow-other")
        self.volume_names[node.name] = name
        receipt("virtual-volume", name, result.stdout.strip())
        deadline = time.monotonic() + 15
        while not node.fs_sock.exists():
            if time.monotonic() > deadline:
                logs = _original("docker", "logs", name, check=False)
                (node.root / "idfs.log").write_text(logs.stdout + logs.stderr)
                raise InfraError(f"virtual volume did not start on {node.name}; see idfs.log")
            time.sleep(.05)

    def stop(self):
        names = [node.container for node in self.nodes] + [self.deployer_name]
        for node in self.nodes:
            result = _original("docker", "logs", node.container, check=False)
            node.root.mkdir(parents=True, exist_ok=True)
            (node.root / "idnode.log").write_text(result.stdout + result.stderr)
        _original("docker", "rm", "-f", *names, check=False, timeout=300)
        for node in self.nodes:
            name = self.volume_names.get(node.name)
            if name:
                _original("docker", "stop", "-t", "15", name, check=False)
                result = _original("docker", "logs", name, check=False)
                (node.root / "idfs.log").write_text(result.stdout + result.stderr)
                _original("docker", "rm", "-f", name)
                mountinfo = Path("/proc/1/mountinfo").read_text().splitlines()
                if any(line.split()[4] == str(node.data_dir) for line in mountinfo):
                    raise InfraError(f"virtual volume still mounted: {node.data_dir}")
                shutil.rmtree(node.disk_mount.parent)
        self._archive()


containers.sh = scoped_shell
