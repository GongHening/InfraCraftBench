"""Run the authored F1 checks inside the trusted scoring container."""
import argparse
import http.client
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

from cbtools.grader.context import InfraError
from native_coverage import ObserveNativeChecks
from cbtools.grader.run import DeployFailed, Grader, log
from cluster import StorageCluster, ROOT, LABEL
KIT = Path(os.environ["CB_F1_KIT"])
# The profile of the task being graded. The adapter stages it the way the checkout holds it,
# <stage>/tasks/<id>/tests/, next to this program's own tasks/f1-d2/tests/.
SELECTED = Path(__file__).resolve().parents[2] / os.environ["CB_F1_TASK"].lower() / "tests"
PROFILE = json.loads((SELECTED / "profile.json").read_text())
BUILD = os.environ.get("CB_BUILD_IMAGE", "infracraftbench-build:dev")
BUILD_LIMIT_S = 900
# The entry of the check that owns the 30-second readiness gate of the first deployment (deploy.md).
READINESS_GATE = "b2_ops:deployment_and_health"
FAILED_DEPLOYS = 3    # without one that worked; the submission then counts as not deployable


def docker(*args, **kwargs):
    return subprocess.run(["docker", *map(str, args)], capture_output=True, timeout=kwargs.pop("timeout", 60),
                          check=kwargs.pop("check", True), **kwargs)


def container(name, role, *args):
    result = docker("run", "-d", "--init", "--name", name,
                    "--label", LABEL, "--label", f"org.infracraftbench.role={role}", "--read-only",
                    "--security-opt", "no-new-privileges", "--cap-drop", "ALL", *args, timeout=120)
    with (ROOT / "containers.jsonl").open("a") as out:
        out.write(json.dumps({"name": name, "role": role, "id": result.stdout.decode().strip()}) + "\n")


class SingleHostGrader(ObserveNativeChecks, Grader):
    first_deploy = False
    readiness_error = None    # (status, reason) of a first deployment that did not pass its readiness gate
    deploy_error = None       # why the latest deployment failed
    deployed = False          # whether any deployment worked
    failed_deploys = 0        # checks, the readiness gate included, that ended with a failed deployment
    # The native runner sets this when one check has to be stopped, and would then run no further check.
    abort = property(lambda self: None, lambda self, reason: None)

    def case_seeds(self, test):
        # Statistical checks retain the native canary and assertions with the declared run count.
        return super().case_seeds(test)[:test["seeds"]]

    def run(self):
        self.first_deploy = True
        return super().run()

    def run_test(self, test):
        self.deploy_error = None
        if test["entry"] == READINESS_GATE and self.readiness_error:
            return {**self._unrun(test, *self.readiness_error), "seconds": 0}
        record = super().run_test(test)
        self.rss_reason = None
        if self.deploy_error:
            self.failed_deploys += 1
            if record["status"] == "ERROR_INFRA":
                record["status"] = "FAIL"
        if record["status"] != "PASS":
            self.shared = False    # what the check left behind must not reach the next one
        return record

    def deploy(self, config, stability_s):
        if self.first_deploy:
            self.first_deploy = False
            return self._first_deploy(config, stability_s)
        self.deploy_error = None
        try:
            if not self.deployed and self.failed_deploys >= FAILED_DEPLOYS:
                raise DeployFailed("not deployed again: no earlier deployment worked")
            try:
                endpoints = super().deploy(config, stability_s)
            except (http.client.HTTPException, ValueError, OverflowError) as exc:
                raise DeployFailed(f"unusable readiness endpoint: {type(exc).__name__}: {exc}") from exc
            self.deployed = True
            return endpoints
        except DeployFailed as exc:
            self.deploy_error = str(exc)
            raise

    def _first_deploy(self, config, stability_s):
        """Judge the readiness gate. Whatever comes of it, every check gets a deployment of its own."""
        for _ in range(3):
            try:
                return self.deploy(config, stability_s)
            except DeployFailed as exc:
                self.readiness_error = "FAIL", f"the first deployment failed: {exc}"
                self.failed_deploys = 1
                break
            except Exception as exc:
                log(self.logf, f"first deployment: {type(exc).__name__}: {exc}")
        else:
            self.readiness_error = "INCONCLUSIVE", "the grader could not observe a first deployment"
        log(self.logf, self.readiness_error[1])
        self.teardown()

    def teardown(self):
        # The labels let tests/run remove what stays behind; the next deployment has new names and a new address.
        try:
            super().teardown()
        except Exception as exc:
            log(self.logf, f"teardown: {type(exc).__name__}: {exc}")

    def provision(self):
        self.deploy_n += 1
        self.cluster = StorageCluster(self.out / "nodes" / f"deploy-{self.deploy_n:03d}", self.topology,
                                         self.app, self.tools_bin, self.sut_cpus,
                                         self.hidden["params"]["reserved"]["node_agent_port"],
                                         f"{self.deployment_prefix}-{self.deploy_n:03d}")
        try:
            self.cluster.start()
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            raise InfraError(f"cannot start the node: {exc}") from exc

    def _canary(self):
        # A recorded diagnostic: without it the check around it still counts.
        try:
            return super()._canary()
        except Exception as exc:
            log(self.logf, f"canary: {type(exc).__name__}: {exc}")

    def host_requirements(self):
        available = len(os.sched_getaffinity(0))
        if available < 12:
            raise InfraError(f"12 CPUs are required, four for the node and eight for the load generators and checkers; "
                             f"{available} are available")
        for tool in ("idnode", "idload", "idcheck", "idfs"):
            if not os.access(self.tools_bin / tool, os.X_OK):
                raise InfraError(f"the F1 kit has no executable {tool}")

    def build(self):
        start = time.monotonic()
        name = f"idd-{self.deployment_prefix}-build"
        code = None
        with (self.out / "build.log").open("w") as output:
            try:
                shutil.copytree(self.sub, self.app, symlinks=True, ignore=shutil.ignore_patterns(".git", ".idd-build"))
            except OSError as exc:
                output.write(f"cannot copy the submission: {exc}\n")
                return False
            for path in [self.app, *self.app.rglob("*")]:
                os.chown(path, 1000, 1000, follow_symlinks=False)
            self._start_builder(name)
            try:
                code = int(docker("wait", name, timeout=BUILD_LIMIT_S).stdout)
            except subprocess.TimeoutExpired:
                docker("kill", name, check=False)
            subprocess.run(["docker", "logs", name], stdout=output, stderr=subprocess.STDOUT)
        (self.out / "build.json").write_text(json.dumps({"exit": code, "timeout": code is None, "image": BUILD,
                                                        "seconds": time.monotonic() - start}))
        docker("rm", "-f", name, check=False)
        return code == 0

    def _start_builder(self, name):
        for last in (False, True):
            try:
                return container(name, "builder", "--network", "none", "--user", "1000:1000", "--cpus", "4",
                                 "--memory", "4g", "--pids-limit", "1024", "--tmpfs", "/tmp:rw,exec,size=1024m",
                                 "-v", f"{self.app}:/opt/app", "-w", "/opt/app", "-e", "HOME=/tmp/home",
                                 BUILD, "bash", "-c", 'mkdir -p "$HOME" && exec bash ./deploy.sh build')
            except subprocess.SubprocessError as exc:
                if last:
                    raise InfraError(f"cannot start the build container: {exc}") from exc
                docker("rm", "-f", name, check=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--submission", type=Path)
    parser.add_argument("--bootstrap", action="store_true")
    parser.add_argument("--preflight", action="store_true",
                        help="check the host and the plan, without touching the submission")
    args = parser.parse_args()
    pkg = ROOT / "package"
    submission = args.submission or ROOT / "reference"
    affinity = sorted(os.sched_getaffinity(0))
    grader_affinity = affinity[10:18] if len(affinity) >= 18 else affinity[4:12]
    options = argparse.Namespace(task=pkg, submission=submission,
                                 out=tempfile.mkdtemp() if args.preflight else ROOT / "native", backend="containers",
                                 tools_bin=KIT / "bin", sut_cpus=",".join(map(str, affinity[:4])),
                                 grader_cpus=",".join(map(str, grader_affinity)), rss_limit_gib=16,
                                 quick=False, tests=None, suites=None, canary="record", build="docker",
                                 )
    print(f"CPU assignment: participant {options.sut_cpus}, verifier {options.grader_cpus}", flush=True)
    grader = SingleHostGrader(options)
    if {t["id"]: t["gate"] for t in grader.tests} != {t["id"]: t["gate"] for t in PROFILE["checks"]}:
        raise InfraError("materialized checks differ from the profile")
    plan = {f"{test['id']}/run-{index + 1}": seed
            for test in grader.tests for index, seed in grader.case_seeds(test)}
    if sorted(set(plan.values())) != PROFILE["seeds"] or set(plan) != set(PROFILE["coverage"]["case_ids"]):
        raise InfraError("materialized cases or seeds differ from the profile")
    if args.preflight:
        grader.host_requirements()
        return 0
    if args.bootstrap:
        try:
            if not grader.build():
                raise RuntimeError("participant build failed")
            grader.deploy({}, stability_s=3)
            print("participant build, node provisioning and readiness passed", flush=True)
            if PROFILE["task"] == "F1-D3":
                grader.shared = True
                scoped = os.environ.get("CB_F1_QUALIFY_CASES")
                selected = (scoped or "F1-D3-B-LEAF-012").split(",")
                catalog = {test["id"]: test for test in grader.tests}
                if len(set(selected)) != len(selected) or not all(case in catalog for case in selected):
                    raise ValueError("invalid native qualification check selection")
                verdicts = []
                for identity in selected:
                    verdict = grader.run_test(catalog[identity])
                    verdicts.append(verdict)
                    print(json.dumps(verdict), flush=True)
                (ROOT / "qualification.json").write_text(json.dumps(verdicts, indent=2) + "\n")
                # A scope requested explicitly is a completed evidence capture;
                # the paired reviewer reports and returns its observed verdict.
                if not scoped and any(verdict["status"] != "PASS" for verdict in verdicts):
                    raise RuntimeError("native qualification did not pass")
        finally:
            grader.teardown()
        return 0
    grader.run()    # tests/run turns native/tests.json into the result
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
