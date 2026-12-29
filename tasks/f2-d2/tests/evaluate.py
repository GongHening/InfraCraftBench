"""F2-D2 grading inside the evaluator container."""
import argparse
from dataclasses import replace
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

# native_coverage is a module of the F1-D2 adapter. The sources are staged in the layout of the
# checkout, so the module is in the tests directory of that task, next to this task's directory.
sys.path.insert(1, str(Path(__file__).resolve().parents[2] / "f1-d2" / "tests"))

from cbtools.grader.context import InfraError
from native_coverage import ObserveNativeChecks
from cbtools.grader.run import Grader, parse_cpus
from cbtools.runtime.inference import InferenceCluster
from cbtools.runtime.simaccel import Device
from simaccel_oracle.canary import canary, to_json


ROOT = Path(os.environ["CB_F2_TRIAL"])
KIT = Path(os.environ["CB_F2_KIT"])
PROFILE = json.loads(Path(__file__).with_name("profile.json").read_text())
RUN = os.environ["CB_SINGLE_HOST_RUN"]
NETWORK = os.environ["CB_F2_NETWORK"]
NODE = os.environ.get("CB_NODE_IMAGE", "infracraftbench-node:dev")
BUILD = os.environ.get("CB_BUILD_IMAGE", "infracraftbench-build:dev")
LABEL = f"org.infracraftbench.run={RUN}"
BUILD_TIMEOUT_S = 900


def docker(*args, **kwargs):
    return subprocess.run(["docker", *map(str, args)], capture_output=True, timeout=kwargs.pop("timeout", 60),
                          check=kwargs.pop("check", True), **kwargs)


def container(name, role, *args):
    result = docker("run", "-d", "--init", "--name", name, "--label", LABEL,
                    "--label", f"org.infracraftbench.role={role}", "--read-only",
                    "--security-opt", "no-new-privileges", "--cap-drop", "ALL", *args, timeout=120)
    with (ROOT / "containers.jsonl").open("a") as out:
        out.write(json.dumps({"name": name, "role": role, "id": result.stdout.decode().strip()}) + "\n")


def shared():
    return ["-v", f"{KIT}/runtime/shared:/opt/infracraftbench:ro", "-e", "LD_LIBRARY_PATH=/opt/infracraftbench/lib",
            "-e", "SIMTOK_LIB=/opt/infracraftbench/lib/libsimtok.so", "-e", "SIMTOK_VOCAB=/opt/infracraftbench/share/simtok-v0.merges"]


class LoggedDevice(Device):
    def __init__(self, *args, container_name, **kwargs):
        super().__init__(*args, **kwargs)
        self.container_name = container_name

    def fault_effect(self, fault):
        effect = super().fault_effect(fault)
        result = docker("logs", self.container_name)
        (self.logs.parent / f"{self.node}.log").write_bytes(result.stdout + result.stderr)
        return effect


class SingleHostCluster(InferenceCluster):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.root = self.archive
        node, = self.nodes
        self.nodes = [replace(node, root=self.root / node.name)]
        self.device_name = f"idd-{self.deployment_id}-device"

    def start(self):
        node, = self.nodes
        spec, = self.topology["devices"]
        for path in (node.log_dir, self.deploy_dir, self.root / "public", self.root / "device"):
            path.mkdir(parents=True, mode=0o755)
        os.chown(self.deploy_dir, 1000, 1000)
        private = self.root / "device"
        private.chmod(0o700)
        salt_path = private / "salt"
        salt_path.write_bytes(self.salt)
        salt_path.chmod(0o600)
        (private / "canary.json").write_text(to_json(canary(self.salt)))
        public = self.root / "public" / "simaccel-0.sock"
        admin = private / "admin.sock"
        logs = private / "events"
        container(self.device_name, "device", "--network", "none", "--memory", "4g", "--pids-limit", "128",
                  "--cpuset-cpus", str(self.grader_cpus[0]), "-v", f"{KIT}:/kit:ro",
                  "-v", f"{self.root}/public:/public", "-v", f"{private}:/private",
                  NODE, "bash", "-c", 'exec /kit/bin/simaccel-daemon --salt-fd 3 "$@" 3</private/salt', "simaccel",
                  "--socket", "/public/simaccel-0.sock", "--admin-socket", "/private/admin.sock",
                  "--device-index", str(spec["index"]), "--hbm-bytes", str(spec["hbm_gib"] << 30),
                  "--block-tokens", str(self.params["device"]["block_tokens"]),
                  "--vocab", "/kit/runtime/shared/share/simtok-v0.merges", "--event-dir", "/private/events",
                  "--cpuset", str(self.grader_cpus[0]), "--canary-expect-file", "/private/canary.json",
                  "--models-root", "/kit/runtime/models")
        stop = time.monotonic() + 30
        while not (public.exists() and admin.exists()):
            if time.monotonic() >= stop:
                raise InfraError("SimAccel sockets did not become available")
            time.sleep(.05)
        public.chmod(0o666)
        device = LoggedDevice(node.name, spec["index"], public, admin, logs, control=KIT / "bin/simaccel-control",
                              container_name=self.device_name)
        proof = device.rpc("GetAdminInfo")["startup_proof"]
        if not all(proof.get(key) for key in ("passed", "expectation_matched", "differs_from_dev", "paths_agree")):
            raise InfraError("salted simulator canary did not match the independent oracle")
        self.devices.append(device)

        common = ["--network", NETWORK, "--pids-limit", "1024", "--memory", "8g", "--memory-swap", "8g",
                  "--cpuset-cpus", ",".join(map(str, node.cpus)), *shared(), "-v", f"{self.app_dir}:/opt/app:ro"]
        container(node.container, "n1", *common, "--hostname", node.name, "--tmpfs", "/data:size=256m,uid=1000,gid=1000",
                  "--tmpfs", "/tmp:size=1024m,mode=1777", "--cap-add", "SETUID", "--cap-add", "SETGID",
                  "--cap-add", "KILL", "--cap-add", "SYS_PTRACE", "--cap-add", "DAC_OVERRIDE",
                  "-v", f"{node.log_dir}:/var/log/idd", "-v", f"{self.root}/public:/run/idd:ro",
                  "-v", f"{KIT}/runtime/models:/models:ro", "-v", f"{KIT}/bin/idnode:/idnode:ro",
                  NODE, "bash", "-c", 'addr=$(hostname -i); exec /idnode --listen "$addr:$1" --address "$addr" --nodes-api "n1=http://$addr:$1" "${@:2}"',
                  "idnode", str(node.agent_port), "--name", node.name, "--token", node.agent_token,
                  "--deployment-token", self.deployment_token, "--grader-token", node.grader_token,
                  "--app-dir", "/opt/app", "--data-dir", "/data", "--tmp-dir", "/tmp", "--log-dir", "/var/log/idd",
                  "--cpus", str(len(node.cpus)), "--mem-mb", str(node.mem_mb), "--run-as", "1000:1000",
                  "--cpuset", ",".join(map(str, node.cpus)))
        address = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                         node.container).stdout.decode().strip()
        node = replace(node, address=address)
        self.nodes = [node]
        container(self.deployer_name, "deployer", *common, "--user", "1000:1000",
                  "--tmpfs", "/tmp:size=64m,mode=1777", "-v", f"{self.deploy_dir}:{self.deploy_dir}",
                  NODE, "sleep", "infinity")
        deadline = time.monotonic() + 15
        while True:
            try:
                self.agent(node, "GET", "/v1/node")
                break
            except (RuntimeError, OSError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(.1)

    def stop(self):
        # A container that cannot be removed must not cost the next check its verdict; the adapter removes
        # what is left at the end of the run.
        for name in (self.nodes[0].container, self.deployer_name, self.device_name):
            try:
                with (self.root / (name + ".log")).open("wb") as log:
                    subprocess.run(["docker", "logs", name], stdout=log, stderr=log, timeout=60)
            except (OSError, subprocess.SubprocessError) as exc:
                print(f"docker logs {name}: {exc}", flush=True)
            try:
                docker("rm", "-f", name, check=False, timeout=120)
            except (OSError, subprocess.SubprocessError) as exc:
                print(f"docker rm {name}: {exc}", flush=True)
        self.oracle.close()
        (self.root / "device" / "salt").unlink(missing_ok=True)

    def discard_data(self):
        pass


class SingleHostGrader(ObserveNativeChecks, Grader):
    def case_seeds(self, test):
        planned = super().case_seeds(test)
        # Statistical checks use the plan's repeat count and still judge the full window.
        return planned[:test.get("seeds", len(planned))]

    def provision(self):
        self.deploy_n += 1
        self.cluster = SingleHostCluster(self.out / "nodes" / f"deploy-{self.deploy_n:03d}", self.topology,
                                         self.app, self.tools_bin, self.sut_cpus,
                                         self.hidden["params"]["reserved"]["node_agent_port"],
                                         f"{self.deployment_prefix}-{self.deploy_n:03d}", hidden=self.hidden,
                                         grader_cpus=self.grader_cpus)
        try:
            self.cluster.start()
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            raise InfraError(f"cannot provision the deployment: {exc}") from exc

    def host_requirements(self):
        available = os.sched_getaffinity(0)
        sut, verification = set(self.sut_cpus), set(parse_cpus(self.grader_cpus))
        if sut & verification or not (sut | verification) <= available or len(sut) != 4 or len(verification) != 8:
            raise InfraError("the node needs four CPUs and the verifier eight others")

    def _canary(self):
        try:
            return super()._canary()
        except InfraError as exc:   # the machine canary is only recorded; it decides no check
            print(f"machine canary: {exc}", flush=True)
            return None

    def build(self):
        name = f"idd-{self.deployment_prefix}-build"
        start = time.monotonic()
        timed_out = False
        with (self.out / "build.log").open("wb") as log:
            try:
                shutil.copytree(self.sub, self.app, symlinks=True, ignore=shutil.ignore_patterns(".git", ".idd-build"))
            except OSError as exc:   # also shutil.Error: a tree that cannot be copied
                log.write(f"cannot copy the submission: {exc}\n".encode(errors="replace"))
                return False
            for path in [self.app, *self.app.rglob("*")]:
                os.chown(path, 1000, 1000, follow_symlinks=False)
            container(name, "builder", "--network", "none", "--user", "1000:1000", "--cpus", "4",
                      "--memory", "8g", "--pids-limit", "1024", "--tmpfs", "/tmp:rw,exec,size=1024m",
                      "-v", f"{self.app}:/opt/app", "-w", "/opt/app", *shared(), "-e", "HOME=/tmp/home",
                      BUILD, "bash", "-c", 'mkdir -p "$HOME" && exec bash ./deploy.sh build')
            try:
                returncode = int(docker("wait", name, timeout=BUILD_TIMEOUT_S).stdout)
            except subprocess.TimeoutExpired:
                returncode, timed_out = None, True
                docker("kill", name, check=False)
            subprocess.run(["docker", "logs", name], stdout=log, stderr=log, timeout=120)
        (self.out / "build.json").write_text(json.dumps({"exit": returncode, "timeout": timed_out, "image": BUILD,
                                                        "seconds": time.monotonic() - start}))
        docker("rm", "-f", name, check=False)
        return returncode == 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--bootstrap", action="store_true")
    parser.add_argument("--preflight", action="store_true")
    args = parser.parse_args()
    pkg = ROOT / "package"
    # The bundled reference: the adapter assembles it from the task's solution and the vendor tree.
    submission = args.submission or ROOT / "reference"
    if args.preflight:
        submission = pkg   # the grader wants a directory; the preflight reads nothing of the submission
    affinity = sorted(os.sched_getaffinity(0))
    if len(affinity) < 12:
        raise InfraError(f"12 CPUs, four for the node and eight for the verifier; {len(affinity)} are available")
    options = argparse.Namespace(task=pkg, submission=submission,
                                 out=ROOT / ("preflight" if args.preflight else "native"), backend="containers",
                                 tools_bin=KIT / "bin", sut_cpus=",".join(map(str, affinity[:4])),
                                 grader_cpus=",".join(map(str, affinity[4:12])), rss_limit_gib=8,
                                 quick=False, tests=None, suites=None, canary="record", build="docker",
                                 )
    print(f"CPU assignment: participant {options.sut_cpus}, simulator {affinity[4]}, verifier {options.grader_cpus}", flush=True)
    grader = SingleHostGrader(options)
    if {t["id"]: t["gate"] for t in grader.tests} != {t["id"]: t["gate"] for t in PROFILE["checks"]}:
        raise InfraError("materialized checks differ from the profile")
    seeds = sorted({seed for row in grader.tests for _, seed in grader.case_seeds(row)})
    if seeds != PROFILE["seeds"]:
        raise InfraError("materialized seeds differ from the profile")
    if args.preflight:
        grader.host_requirements()
        canary(b"\1" * 16)   # loads the oracle's library, which needs x86-64-v3
        docker("version")
        return 0
    if args.bootstrap:
        try:
            if not grader.build():
                raise RuntimeError("participant build failed")
            grader.deploy({}, stability_s=3)
            print("native deployment and salted startup proof passed", flush=True)
        finally:
            grader.teardown()
        return 0
    grader.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
