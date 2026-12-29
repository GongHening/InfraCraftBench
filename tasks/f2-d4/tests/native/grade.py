"""Single-host F2-D4 settings and observations for the shared native grader."""
import hashlib
import json
import os
import shutil
import signal
import subprocess
import threading
import time
import traceback

from cbtools.grader import results
from cbtools.grader.context import InfraError
from cbtools.grader.run import Grader as NativeGrader, LIMITS, docker_build, log, parse_cpus, run_limit
from cbtools.paths import PACKAGE_ROOT
from cbtools.runtime.namespace import AgentError
from cbtools.validation import submission as static
from cluster import Cluster, ENGINE, sample_rss

GRADE_TIMEOUT_S = 43200        # the supervisor's limit when CB_GRADE_TIMEOUT_S is not set
RESERVE_S = 1800               # of it: what comes before the first check, one deployment and the last cleanup
FAILED_DEPLOYMENTS = 3


class Grader(NativeGrader):
    engine = ENGINE
    host_commands = ("docker",)
    pair_seed = None
    pair_case = None
    redeploy_stability_s = 1
    all_seeds = True
    continue_inconclusive = True
    verifier_manifest = "hidden/verifier-manifest.json"
    deployed = False

    def prepare(self):
        """Check the host and the grading assets. Nothing of the submission is read here."""
        self.host_requirements()
        self.sources = {str(path.relative_to(PACKAGE_ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
                        for path in sorted(PACKAGE_ROOT.rglob("*.py"))}
        for name, want in json.loads((self.pkg / self.verifier_manifest).read_text()).items():
            if self.sources.get(name) != want:
                raise InfraError("verifier sources changed after materialization: " + name)

    def build_container(self, shared):
        labels = (f"org.infracraftbench.run={os.environ['CB_SINGLE_HOST_RUN']}", "org.infracraftbench.role=build")
        settings = dict(app_mount="/opt/app", shared=shared, engine=self.engine, labels=labels,
                        tmpfs_size="4g", pids_limit=512)
        if docker_build(self.sub, self.out, **settings)["exit"] == 125:
            # The status of `docker run` for a container that the engine did not start.
            shutil.rmtree(self.app)
            docker_build(self.sub, self.out, **settings)

    def case_seeds(self, t):
        # Statistical checks use the plan's repeat count and still judge the full window.
        planned = super().case_seeds(t)
        planned = planned[:t.get("seeds", len(planned))]
        selected = getattr(self.a, "selected_seeds", None)
        if selected is not None:
            wanted = selected[t["id"]]
            return [(index, seed) for index, seed in planned if seed in wanted]
        return planned[:1] if self.a.tests else planned

    def run_test(self, test):
        # One case per ID in the D4 profile. Tying randomness to this identity
        # avoids counting previous deploy failures or retries as part of a pair.
        if self.pair_seed is None or not (test["suite"] == "slo" or
                test["id"] in ("F2-D4-E2E-006", "F2-D4-OPS-003")):
            return super().run_test(test)
        [(_, seed)] = self.case_seeds(test)
        self.pair_case = f"{test['id']}:{seed}"
        try:
            return super().run_test(test)
        finally:
            self.pair_case = None

    def inference_cluster(self, *args, **kwargs):
        if self.pair_case is None:
            return Cluster(*args, **kwargs)
        # Only the trusted constructor needs the seed. Drop it before
        # cluster.start(), docker, the deployer and every workload process.
        os.environ["ICB_PAIR_SEED"] = self.pair_seed
        os.environ["ICB_PAIR_CASE"] = self.pair_case
        try:
            return Cluster(*args, **kwargs)
        finally:
            os.environ.pop("ICB_PAIR_SEED", None)
            os.environ.pop("ICB_PAIR_CASE", None)

    def load_entry(self, entry):
        check = super().load_entry(entry)

        def observed(ctx):
            with sample_rss(ctx):
                check(ctx)

        return observed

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

    def deploy(self, config, stability_s):
        try:
            endpoints = super().deploy(config, stability_s=stability_s)
        except (AgentError, subprocess.SubprocessError) as exc:
            raise InfraError(f"cannot observe the deployment: {exc}") from exc
        self.deployed = True
        return endpoints

    def teardown(self):
        cluster = self.cluster
        try:
            super().teardown()
        except Exception as exc:  # noqa: BLE001 - what is left of one check is not charged to the next
            log(self.logf, f"cleanup: {type(exc).__name__}: {exc}")
            cluster.discard()

    def _canary(self):
        try:
            return super()._canary()
        except Exception as exc:  # noqa: BLE001 - the canary describes the machine and judges nothing
            log(self.logf, f"  canary: {exc} (recorded only)")
            return None

    def checkpoint(self, records):
        temporary = self.out / "tests.json.tmp"
        temporary.write_text(json.dumps(records, indent=2, default=str) + "\n")
        temporary.replace(self.out / "tests.json")

    def grade(self, tests, records):
        """Run every check on a deployment of its own. Returns why the checks left were not run, if any."""
        end = self.began + float(os.environ.get("CB_GRADE_TIMEOUT_S") or GRADE_TIMEOUT_S) - RESERVE_S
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
            # An overrun of one check (its cleanup or the grader's memory) ends with that check.
            self.abort = self.rss_reason = None
            if not self.deployed and len(records) == FAILED_DEPLOYMENTS:
                return record["status"], f"not run: {FAILED_DEPLOYMENTS} deployments in a row did not become ready"
        return None

    def run(self):
        self.began = time.monotonic()
        tests, records = self.select(), []
        stages = dict.fromkeys(("static", "build", "deploy"), "skipped")
        extra = {"quick": self.a.quick, "filtered": bool(self.a.tests or self.a.suites),
                 "expected_tests": [test["id"] for test in self.tests],
                 "expected_check_mapping": [{"id": test["id"], "reqs": test["reqs"]} for test in self.tests],
                 "runtime_manifest": self.runtime_manifest, "grader_sources": self.sources}
        affinity = os.sched_getaffinity(0)
        # The first grader CPUs belong to the simulated devices.
        os.sched_setaffinity(0, parse_cpus(self.grader_cpus)[len(self.topology["devices"]):])
        unrun = None
        try:
            scan = extra["static"] = static.scan(self.sub, self.hidden["hidden_canary"], family=self.family)
            stages["static"] = "violation" if scan["fatal"] else "ok"
            log(self.logf, f"static: {stages['static']} {scan['violations'] or ''} flags={scan['flags']}")
            if scan["fatal"]:
                unrun = results.FAIL, f"not run: {scan['violations']}"
            else:
                stages["build"] = "ok" if self.build() else "failed"
                if stages["build"] == "failed":
                    unrun = results.FAIL, "not run: deploy.sh build failed (build.log)"
                else:
                    unrun = self.grade(tests, records)
                    stages["deploy"] = "ok" if self.deployed else "failed"
        except (Exception, KeyboardInterrupt, SystemExit) as exc:  # noqa: BLE001
            unrun = results.INCONCLUSIVE, f"not run: {type(exc).__name__}: {exc}"
            (self.out / "traceback.txt").write_text(traceback.format_exc())
        recorded = {record["id"] for record in records}
        records.extend(self._unrun(test, *unrun) for test in tests if test["id"] not in recorded)
        self.checkpoint(records)
        self.finished.set()
        self.teardown()
        os.sched_setaffinity(0, affinity)
        status, status_error = results.load_status(self.sub / "STATUS.yaml",
                                                   self.pkg / "task/interfaces/status.schema.json")
        summary = results.summarize(task=self.task, variant=self.hidden["variant"],
                                    run_id=self.deployment_prefix, stages=stages, tests=records, reqs=self.reqs,
                                    status=status, status_err=status_error, depth=self.task["depth"], extra=extra)
        (self.out / "result.json").write_text(json.dumps(summary, indent=2) + "\n")
        return summary
