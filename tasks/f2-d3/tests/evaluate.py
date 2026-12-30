"""F2-D3 grading inside the evaluator container."""
import argparse
from contextlib import suppress
from dataclasses import replace
from http.client import HTTPException
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback

import yaml

from acquisition import capture
from native_grader import results
from native_grader.f2.paired import result_fields
from native_grader.context import InfraError, TestFailure
from native_grader.run import DeployFailed, Grader, LIMITS, log, parse_cpus, run_limit
from native_grader.cluster import InferenceCluster
from cbtools.runtime.namespace import AgentError
from native_grader.simaccel import Device
from native_grader.validation import submission as static
from simaccel_oracle.canary import canary, to_json
from simaccel_oracle.paths import cpu_supports_x86_64_v3


ROOT = Path(os.environ["CB_F2_TRIAL"])
KIT = Path(os.environ["CB_F2_KIT"])
POLICY = json.loads(Path(__file__).with_name("performance.json").read_text())
PROFILE = json.loads(Path(__file__).with_name("profile.json").read_text())
RUN = os.environ["CB_SINGLE_HOST_RUN"]
NETWORK = os.environ["CB_F2_NETWORK"]
NODE = os.environ.get("CB_NODE_IMAGE", "infracraftbench-node:dev")
BUILD = os.environ.get("CB_BUILD_IMAGE", "infracraftbench-build:dev")
LABEL = f"org.infracraftbench.run={RUN}"
PROOF_KEYS = ("passed", "expectation_matched", "differs_from_dev", "paths_agree")
SUT_CPUS = 4
VERIFIER_CPUS = 3              # at least: one for the device, two for the load generators and the checks
BUILD_LIMIT_S = 900
RESERVE_S = 1800               # of the grading time: the build, the first deployment and the last cleanup
FAILED_DEPLOYMENTS = 3
HOST_UNFIT = 3


def docker(*args, **kwargs):
    return subprocess.run(["docker", *map(str, args)], capture_output=True, timeout=kwargs.pop("timeout", 60),
                          check=kwargs.pop("check", True), **kwargs)


def container(name, role, *args):
    result = docker("run", "-d", "--init", "--name", name,
                    "--label", LABEL, "--label", f"org.infracraftbench.role={role}", "--read-only",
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
    premature_readiness = None     # what `status` claimed before the model was loaded, judged by COMP-011

    def __init__(self, *args, device_time_scale=1.0, **kwargs):
        super().__init__(*args, **kwargs)
        self.device_time_scale = device_time_scale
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
        container(self.device_name, "device", "--network", "none", "--memory", "512m", "--pids-limit", "128",
                  "--cpuset-cpus", str(self.grader_cpus[0]), "-v", f"{KIT}:/kit:ro",
                  "-v", f"{self.root}/public:/public", "-v", f"{private}:/private",
                  NODE, "bash", "-c", 'exec /kit/bin/simaccel-daemon --salt-fd 3 "$@" 3</private/salt', "simaccel",
                  "--socket", "/public/simaccel-0.sock", "--admin-socket", "/private/admin.sock",
                  "--device-index", str(spec["index"]), "--hbm-bytes", str(spec["hbm_gib"] << 30),
                  "--block-tokens", str(self.params["device"]["block_tokens"]),
                  "--vocab", "/kit/runtime/shared/share/simtok-v0.merges", "--event-dir", "/private/events",
                  "--cpuset", str(self.grader_cpus[0]), "--canary-expect-file", "/private/canary.json",
                  "--models-root", "/kit/runtime/models", "--time-scale", str(self.device_time_scale))
        stop = time.monotonic() + 30
        while not (public.exists() and admin.exists()):
            if time.monotonic() >= stop:
                raise InfraError("SimAccel sockets did not become available")
            time.sleep(.05)
        public.chmod(0o666)
        # AF_UNIX limits addresses to 107 bytes. The evaluator's second view of
        # the same bind mount keeps RPC paths independent of the output path length.
        evaluator_paths = [Path("/grader-trial") / path.relative_to(ROOT) for path in (public, admin, logs)]
        device = LoggedDevice(node.name, spec["index"], *evaluator_paths,
                              control=KIT / "bin/simaccel-control", container_name=self.device_name)
        proof = device.rpc("GetAdminInfo")["startup_proof"]
        if not all(proof.get(key) is True for key in PROOF_KEYS):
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
        for name in (self.nodes[0].container, self.deployer_name, self.device_name):
            result = docker("logs", name, check=False)
            (self.root / (name + ".log")).write_bytes(result.stdout + result.stderr)
            docker("rm", "-f", name, check=False)
        self.oracle.close()
        (self.root / "device" / "salt").unlink(missing_ok=True)

    def discard(self):
        """Remove what a stop that failed has left."""
        docker("rm", "-f", self.nodes[0].container, self.deployer_name, self.device_name, check=False)
        self.oracle.close()

    def discard_data(self):
        pass


class SingleHostGrader(Grader):
    device_time_scale = 1.0
    first_deploy_error = None      # judged by OPS-002
    deployed = False

    def deployer(self, args, timeout):
        if args[0] == "up":
            self.up_began = time.monotonic()
        response = super().deployer(args, timeout)
        if args[0] == "status" and response.returncode == 0 and self.endpoints is None:
            self.await_model()
        return response

    def await_model(self):
        """`status` has reported ready for the deployment under way. Only COMP-011 judges that claim, and
        every check needs the model: record a claim that came too early and wait for the load."""
        required = min(3, len(self.cluster.devices))
        while True:
            loaded = sum(any(row["release"] == self.hidden["params"]["model"]["id"] and row["state"] == "LOADED_LOADED"
                             for row in device.rpc("ListLoaded")["item"]) for device in self.cluster.devices)
            if loaded >= required or time.monotonic() - self.up_began > LIMITS["up"]:
                return
            self.cluster.premature_readiness = f"deploy.sh status reported ready with {loaded} of {required} models loaded"
            time.sleep(.2)

    def run_test(self, test):
        self.device_time_scale = self.hidden["calibration"]["slo_time_scale"] if test["suite"] == "slo" else 1.0
        return super().run_test(test)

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
                                         grader_cpus=self.grader_cpus, device_time_scale=self.device_time_scale)
        self.cluster.start()

    def deploy(self, config, stability_s):
        try:
            endpoints = super().deploy(config, stability_s=stability_s)
        except (AgentError, OSError, HTTPException, subprocess.SubprocessError) as exc:
            raise InfraError(f"cannot provision or observe the deployment: {exc}") from exc
        self.deployed = True
        return endpoints

    def teardown(self):
        cluster = self.cluster
        try:
            super().teardown()
        except Exception as exc:  # noqa: BLE001 - what is left of one check is not charged to the next
            log(self.logf, f"cleanup: {type(exc).__name__}: {exc}")
            cluster.discard()

    def _deploy_cli(self, args):
        try:
            return super()._deploy_cli(args)
        except subprocess.TimeoutExpired:
            raise TestFailure(f"deploy.sh {args[0]} did not end within its time limit") from None

    def build(self):
        shutil.copytree(self.sub, self.app, symlinks=True, ignore=shutil.ignore_patterns(".git", ".idd-build"))
        for path in [self.app, *self.app.rglob("*")]:
            os.chown(path, 1000, 1000, follow_symlinks=False)
        name = f"idd-{self.deployment_prefix}-build"
        args = ("--network", "none", "--user", "1000:1000", "--cpus", "4",
                "--memory", "4g", "--pids-limit", "1024", "--tmpfs", "/tmp:rw,exec,size=1024m",
                "-v", f"{self.app}:/opt/app", "-w", "/opt/app", *shared(), "-e", "HOME=/tmp/home",
                BUILD, "bash", "-c", 'mkdir -p "$HOME" && exec ./deploy.sh build')
        try:
            container(name, "builder", *args)
        except subprocess.SubprocessError:
            # The engine did not start the container, so nothing of the submission has run.
            docker("rm", "-f", name, check=False)
            container(name, "builder", *args)
        start = time.monotonic()
        try:
            status = int(docker("wait", name, timeout=BUILD_LIMIT_S).stdout)
        except subprocess.TimeoutExpired:
            status = None
        (self.out / "build.json").write_text(json.dumps({"exit": status, "image": BUILD,
                                                        "seconds": time.monotonic() - start}))
        with (self.out / "build.log").open("wb") as stream, suppress(subprocess.TimeoutExpired):
            subprocess.run(["docker", "logs", name], stdout=stream, stderr=subprocess.STDOUT, timeout=300)
        docker("rm", "-f", name)
        return status == 0

    def checkpoint(self, records):
        pending = self.out / "tests.json.tmp"
        pending.write_text(json.dumps(records, indent=2, default=str) + "\n")
        pending.replace(self.out / "tests.json")

    def grade(self, tests, records):
        """Run every check on a deployment of its own. Returns the status and the reason of those left out, if any."""
        end = self.began + float(os.environ["CB_GRADE_TIMEOUT_S"]) - RESERVE_S
        try:
            self.deploy({}, stability_s=self.initial_stability_s)
        except (DeployFailed, InfraError) as exc:
            log(self.logf, f"first deployment: {exc}")
            if isinstance(exc, DeployFailed):
                self.first_deploy_error = str(exc)
        signal.signal(signal.SIGALRM, self._on_alarm)
        threading.Thread(target=self._watchdog, name="watchdog", daemon=True).start()
        for test in tests:
            left = end - time.monotonic()
            if left < 1200:
                return results.FAIL, "not run: the time of the grading run was used up"
            if run_limit(test) > left:
                test = {**test, "timeout_s": min(left / 3, left - 600)}
            log(self.logf, f"{test['id']} ({test['suite']})")
            record = self.run_test(test)
            log(self.logf, f"  -> {record['status']} in {record['seconds']}s {record['messages'][:1]}")
            records.append(record)
            self.checkpoint(records)
            # An overrun of one check (its cleanup or the memory of this process) ends with that check.
            self.abort = self.rss_reason = None
            if not self.deployed and len(records) == FAILED_DEPLOYMENTS:
                return record["status"], f"not run: no deployment became ready, the last {FAILED_DEPLOYMENTS} for checks"
        return None

    def run(self):
        self.began = time.monotonic()
        tests, records = self.select(), []
        stages = dict.fromkeys(("static", "build", "deploy"), "skipped")
        extra = {"expected_tests": [test["id"] for test in self.tests],
                 "expected_check_mapping": [{"id": test["id"], "reqs": test["reqs"]} for test in self.tests]}
        # The first verifier CPU belongs to the simulated device.
        os.sched_setaffinity(0, parse_cpus(self.grader_cpus)[1:])
        unrun = None
        try:
            scan = extra["static"] = static.scan(self.sub, self.hidden["hidden_canary"], family=self.family)
            stages["static"] = "violation" if scan["fatal"] else "ok"
            log(self.logf, f"static: {stages['static']} {scan['violations'] or ''} flags={scan['flags']}")
            if scan["fatal"]:
                unrun = results.FAIL, f"not run: {scan['violations']}"
            elif not self.build():
                stages["build"] = "failed"
                unrun = results.FAIL, "not run: deploy.sh build failed (native/build.log)"
            else:
                stages["build"] = "ok"
                unrun = self.grade(tests, records)
                stages["deploy"] = "ok" if self.deployed else "failed"
        except (Exception, KeyboardInterrupt, SystemExit) as exc:  # noqa: BLE001
            unrun = results.INCONCLUSIVE, f"not run: {type(exc).__name__}: {exc}"
            (self.out / "traceback.txt").write_text(traceback.format_exc(), errors="backslashreplace")
        recorded = {record["id"] for record in records}
        records.extend(self._unrun(test, *unrun) for test in tests if test["id"] not in recorded)
        self.checkpoint(records)
        self.finished.set()
        self.teardown()
        status, status_error = results.load_status(self.sub / "STATUS.yaml",
                                                   self.pkg / "task/interfaces/status.schema.json")
        summary = results.summarize(task=self.task, variant=self.hidden["variant"],
                                    run_id=self.deployment_prefix, stages=stages, tests=records, reqs=self.reqs,
                                    status=status, status_err=status_error, depth=self.task["depth"], extra=extra)
        (self.out / "result.json").write_text(json.dumps(summary, indent=2) + "\n")
        return summary


def adapter_result(ledger):
    rows = {row["id"]: row for row in ledger}
    checks = []
    for declared in PROFILE["checks"]:
        detail = rows.get(declared["id"])
        status = detail.get("status") if detail else None
        checks.append({**declared, "status": status if status in ("PASS", "FAIL") else "INCONCLUSIVE",
                       "detail": detail or "the grading process ended before it recorded this check"})
    gates = {row["status"] for row in checks if row["gate"]}
    status = "FAIL" if "FAIL" in gates else "INCONCLUSIVE" if "INCONCLUSIVE" in gates else "PASS"
    evidence = ["native/result.json", "native/tests.json", "native/acquisition.jsonl", "native/build.json",
                "native/build.log", "native/grader.log", "containers.jsonl", "driver.log"]
    result = {"task": PROFILE["task"], "profile": PROFILE["profile"], "seeds": PROFILE["seeds"],
              "checks": checks, "status": status, "complete": "INCONCLUSIVE" not in gates,
              "score_valid": status != "INCONCLUSIVE",
              "success": {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[status],
              "evidence": [name for name in evidence if (ROOT / name).is_file()]}
    result.update(result_fields(checks, POLICY))
    return result


def report():
    """Write result.json from the checks that the native grader recorded. Returns the exit status."""
    recorded = ROOT / "native/tests.json"
    ledger = json.loads(recorded.read_text()) if recorded.is_file() else []
    capture(ROOT / "native", ledger, ROOT / "native/acquisition.jsonl")
    result = adapter_result(ledger)
    pending = ROOT / "result.json.tmp"
    pending.write_text(json.dumps(result, indent=2) + "\n")
    pending.replace(ROOT / "result.json")
    return {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["status"]]


def check_host():
    """What this host and the grading assets have to provide. Nothing of the submission is read here."""
    cpus = len(os.sched_getaffinity(0))
    if cpus < SUT_CPUS + VERIFIER_CPUS:
        raise InfraError(f"{SUT_CPUS + VERIFIER_CPUS} available logical CPUs are needed, there are {cpus}")
    if not cpu_supports_x86_64_v3():
        raise InfraError("every CPU has to support x86-64-v3")
    plan = yaml.safe_load((ROOT / "package/tests/tests.yaml").read_text())
    if {t["id"]: t["gate"] for t in plan} != {t["id"]: t["gate"] for t in PROFILE["checks"]}:
        raise InfraError("the check plan differs from the profile")
    canary(b"\1" * 16)     # loads the oracle, the tokenizer and the vocabulary of the kit
    docker("image", "inspect", NODE, BUILD)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--submission", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--bootstrap", action="store_true")
    mode.add_argument("--preflight", action="store_true", help="only check the host and the grading assets")
    mode.add_argument("--report", action="store_true", help="only write result.json, from the recorded checks")
    args = parser.parse_args()
    if args.preflight:
        try:
            check_host()
        except Exception as exc:  # noqa: BLE001 - the last line of the output is the reason
            traceback.print_exc()
            print(f"F2-D3 cannot be graded here: {exc}", file=sys.stderr)
            return HOST_UNFIT
        return 0
    if args.report:
        return report()
    pkg = ROOT / "package"
    submission = args.submission or pkg / "solution"
    affinity = sorted(os.sched_getaffinity(0))
    options = argparse.Namespace(task=pkg, submission=submission, out=ROOT / "native", backend="containers",
                                 tools_bin=KIT / "bin", sut_cpus=",".join(map(str, affinity[:SUT_CPUS])),
                                 grader_cpus=",".join(map(str, affinity[SUT_CPUS:8])), rss_limit_gib=3,
                                 quick=False, tests=None, suites=None, canary="off", build="docker",
                                 all_seeds=True)
    if args.bootstrap:
        grader = SingleHostGrader(options)
        try:
            if not grader.build():
                raise RuntimeError("participant build failed")
            probe_checks = os.environ.get("CB_F2_BOOTSTRAP_CHECKS", "")
            if probe_checks:
                import scenarios
                scenarios.configure(grader)
                rows = []
                for key in probe_checks.split(","):
                    test = next(test for test in grader.tests if test["id"] == "F2-D3-" + key)
                    configured = test if os.environ.get("CB_F2_BOOTSTRAP_NATIVE_SEEDS") == "1" else {
                        **test, "seeds": 1, "method": "binary"}
                    row = grader.run_test(configured)
                    rows.append(row)
                    print(json.dumps(row), flush=True)
                    grader.checkpoint(rows)
                    capture(grader.out, rows, grader.out / "acquisition.jsonl")
            else:
                grader.deploy({}, stability_s=3)
                print("native deployment and salted startup proof passed", flush=True)
        finally:
            grader.teardown()
        return 0
    try:
        import scenarios
        grader = SingleHostGrader(options)
        scenarios.configure(grader)
        grader.run()
    except (Exception, SystemExit):  # noqa: BLE001 - what was recorded until then counts
        traceback.print_exc()
    return report()


if __name__ == "__main__":
    status = main()
    sys.stdout.flush()
    sys.stderr.flush()
    # Not sys.exit: a client thread of a check that was cut off may still wait for its reply.
    os._exit(status)
