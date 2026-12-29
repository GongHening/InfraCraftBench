"""Run the authored F1-D4 grader over an isolated, virtual storage transport."""
from __future__ import annotations

import gc
import http.client
import ipaddress
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from cbtools.grader import results, run
from cbtools.grader.context import InfraError, TestFailure
from cbtools.runtime import containers
from cbtools.runtime.namespace import AgentError, SignalTargetGone

NETWORK = os.environ["CB_F1_D4_NETWORK"]
RUN_ID = os.environ["CB_SINGLE_HOST_RUN"]
RECEIPT = Path(os.environ["CB_F1_D4_RECEIPT"])
native_sh = containers.sh
# The supervisor ends the whole run at its time limit. Checks that no longer fit are recorded as not run.
STOP_AT = (time.monotonic() + int(os.environ.get("CB_GRADE_TIMEOUT_S") or 43200)
           - int(os.environ.get("CB_F1_D4_ELAPSED_S") or 0))
CLOSING_S = 900         # deployment before a check, its cleanup, and the end of the run
FAILED_DEPLOYMENTS = 5  # after so many failures in a row nothing is deployed any more: each may take 10 minutes


def record(event):
    with RECEIPT.open("a") as out:
        out.write(json.dumps({"monotonic_ns": time.monotonic_ns(), **event}) + "\n")


def scoped_sh(*args, **kwargs):
    if args[:2] == ("docker", "run"):
        name = args[args.index("--name") + 1]
        role = name.rsplit("-", 1)[-1]
        args = tuple(NETWORK if arg == "idd-br" else arg for arg in args)
        args = (*args[:2], "--label", f"org.infracraftbench.run={RUN_ID}",
                "--label", f"org.infracraftbench.role={role}", *args[2:])
        response = native_sh(*args, **kwargs)
        record({"action": "start", "container": name, "id": response.stdout.strip(), "role": role})
        return response
    return native_sh(*args, **kwargs)


class VirtualStorageCluster(containers.ContainerCluster):
    parallel_node_start = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        network = ipaddress.IPv4Network(os.environ["CB_F1_D4_CIDR"])
        generation = int(self.deployment_id.rsplit("-", 1)[-1])
        # Each redeployment should have a fresh TCP endpoint set. A prior
        # deployment's TIME_WAIT sockets belong to its own grader connections.
        blocks = (network.num_addresses - 12) // len(self.nodes)
        start = 11 + (generation - 1) % blocks * len(self.nodes)
        for node in self.nodes:
            node.address = str(network[start + node.index])

    def _fault_volume(self, node):
        node.volume_dir.mkdir(parents=True)
        os.chown(node.volume_dir, 1000, 1000)
        with (node.root / "idfs.log").open("ab") as log:
            node.fs_proc = subprocess.Popen(
                [str(self.tools_bin / "idfs"), "--backing", str(node.volume_dir),
                 "--mount", str(node.data_dir), "--control", str(node.fs_sock),
                 "--token", node.fs_token, "--quota-bytes", str(node.volume_bytes), "--allow-other"],
                stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
            )
        deadline = time.monotonic() + 15
        while not (self._mounted(node.data_dir) and node.fs_sock.exists()):
            if time.monotonic() > deadline or node.fs_proc.poll() is not None:
                raise RuntimeError(f"idfs did not mount on {node.name}; see {node.root / 'idfs.log'}")
            time.sleep(0.05)

    # A broken connection to the node agent or the volume is not an answer of the submission.
    def agent(self, *args, **kwargs):
        try:
            return super().agent(*args, **kwargs)
        except (OSError, http.client.HTTPException) as exc:
            raise AgentError(f"node agent: {type(exc).__name__}: {exc}") from exc

    def fs(self, *args, **kwargs):
        try:
            return super().fs(*args, **kwargs)
        except (OSError, http.client.HTTPException) as exc:
            raise AgentError(f"virtual volume: {type(exc).__name__}: {exc}") from exc

    def slow_disk(self, name, delay_ms):
        if not 0 <= delay_ms <= 100:
            raise ValueError("disk delay must be between 0 and 100 ms")
        node = self.node(name)
        operations = ["read", "write", "fsync", "fsyncdir", "rename", "create", "unlink"]
        applied = self.fs(node, "POST", "/delay",
                          {"ops": operations, "ms": delay_ms, "duration_ms": 120_000})
        if applied["ms"] != delay_ms:
            raise RuntimeError(f"virtual volume did not confirm latency on {name}")
        node.slow_ms = delay_ms
        return self._event("slow_disk", node=name, delay_ms=delay_ms, model="idfs-request-delay")

    def stop(self):
        names = [node.container for node in self.nodes] + [self.deployer_name]
        failures = []
        for node in self.nodes:
            logs = native_sh("docker", "logs", node.container, check=False)
            node.root.mkdir(parents=True, exist_ok=True)
            (node.root / "idnode.log").write_text(logs.stdout + logs.stderr)
        native_sh("docker", "rm", "--force", *names, check=False, timeout=300)
        for node in self.nodes:
            if node.fs_proc and node.fs_proc.poll() is None:
                node.fs_proc.terminate()
                try:
                    node.fs_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    node.fs_proc.kill()
                    node.fs_proc.wait(timeout=5)
            for path in (node.data_dir, node.tmp_dir):
                if self._mounted(path):
                    native_sh("umount", "-l", str(path), check=False)
                if self._mounted(path):
                    failures.append(str(path))
        self._archive()
        record({"action": "stop", "containers": names, "mounts_remaining": failures})
        if failures:
            raise RuntimeError(f"virtual volumes remained mounted: {failures}")


class ObservedGrader(run.Grader):
    # The initial deployment still samples readiness for 30 seconds.
    redeploy_stability_s = 2
    # The profile requires observations for all cases, even after a decisive failure.
    all_seeds = True
    continue_inconclusive = True
    first_gate = None       # the 30-second gate of the first deployment: "" when it passed, or what it failed on
    failed_deployments = 0  # in a row

    def case_seeds(self, test):
        # Statistical checks retain the native canary and assertions with the declared run count.
        return super().case_seeds(test)[:test["seeds"]]

    def build_container(self, shared):
        super().build_container(shared)
        if self.engine_refused():
            run.log(self.logf, "docker did not start the build container; trying once more")
            shutil.rmtree(self.app)
            super().build_container(shared)
            if self.engine_refused():
                raise InfraError("docker did not start the build container; see native/build.log")

    def engine_refused(self):
        # `docker run` exits with 125 when the container never started, and says so itself.
        return (json.loads((self.out / "build.json").read_text())["exit"] == 125
                and b"docker: " in (self.out / "build.log").read_bytes())

    def deploy(self, config, stability_s):
        """The first deployment is only observed here: each check deploys for itself when it failed."""
        opening = self.deploy_n == 0
        if self.failed_deployments >= FAILED_DEPLOYMENTS:
            raise TestFailure(f"not deployed: the last {FAILED_DEPLOYMENTS} deployments failed")
        try:
            endpoints = self._deploy(config, self.initial_stability_s if self.first_gate is None else stability_s)
        except run.DeployFailed as exc:
            self.failed_deployments += 1
            if self.first_gate is None:
                self.first_gate = str(exc)
            if not opening:
                raise TestFailure(f"deployment failed: {exc}") from exc  # DeployFailed would be tried again
            run.log(self.logf, f"first deployment failed: {exc}")
        except InfraError as exc:
            if not opening:
                raise
            run.log(self.logf, f"first deployment: {exc}")
        else:
            self.first_gate = self.first_gate or ""
            self.failed_deployments = 0
            return endpoints
        self.teardown()

    def _deploy(self, config, stability_s):
        try:
            return super().deploy(config, stability_s)
        except http.client.HTTPException as exc:
            raise run.DeployFailed(f"/readyz did not answer in HTTP: {type(exc).__name__}: {exc}") from exc
        except (AgentError, OSError, subprocess.SubprocessError) as exc:
            raise InfraError(f"deployment: {type(exc).__name__}: {exc}") from exc

    def _deploy_cli(self, args):
        try:
            return super()._deploy_cli(args)
        except subprocess.TimeoutExpired as exc:
            raise TestFailure(f"deploy.sh {args[0]} did not finish within {exc.timeout:g} s") from exc

    def teardown(self):
        """What a removed deployment leaves behind is reported, not charged to the next check."""
        cluster = self.cluster
        try:
            super().teardown()
        except Exception as exc:
            run.log(self.logf, f"teardown, trying once more: {type(exc).__name__}: {exc}")
            try:
                cluster.stop()
                cluster.discard_data()
            except Exception as again:
                run.log(self.logf, f"teardown: {type(again).__name__}: {again}")

    def run_test(self, test):
        record = self._run_once(test)
        if record["status"] == results.INCONCLUSIVE and test["gate"] and self._time_left(test):
            # The grader could not observe the behavior: a race of its own, or a load generator that fell behind.
            run.log(self.logf, f"  no verdict, trying once more: {record['messages'][:1]}")
            record = self._run_once(test)
        return record

    def _time_left(self, test):
        return time.monotonic() + run.run_limit(test) + CLOSING_S <= STOP_AT

    def _run_once(self, test):
        if not self._time_left(test):
            return self._unrun(test, results.INCONCLUSIVE, "not run: too little of the grading time was left")
        record = super().run_test(test)
        if test["id"] == "F1-D4-B-OPS-001" and self.first_gate:
            record["status"] = results.FAIL
            record["messages"].append(f"the first deployment missed its readiness gate: {self.first_gate}")
        if record["status"] != results.PASS:
            self.shared = False  # the next check must not inherit what this one left behind
        if self.abort:
            run.log(self.logf, f"  {self.abort}; continuing on a new deployment")
            self.abort = self.rss_reason = None
            gc.collect()
        return record

    def _canary(self):
        try:
            return super()._canary()
        except OSError as exc:  # recorded only, never a verdict
            run.log(self.logf, f"  canary: {exc}")
            return None

    def load_entry(self, entry):
        predicate = super().load_entry(entry)

        def observe(ctx):
            started = time.monotonic_ns()
            deployment = ctx.cluster.deployment_id
            outcome = "RETURNED"
            try:
                return predicate(ctx)
            except AgentError as exc:
                outcome = type(exc).__name__
                if isinstance(exc, SignalTargetGone):
                    raise
                raise InfraError(f"node agent or virtual volume: {exc}") from exc
            except BaseException as exc:
                outcome = type(exc).__name__
                raise
            finally:
                identity = ctx.test["id"]
                observation = {
                    "case": f"{identity}#{ctx.run_index + 1}",
                    "check": identity,
                    "seed": ctx.seed,
                    "deployment_id": deployment,
                    "elapsed_ns": time.monotonic_ns() - started,
                    "outcome": outcome,
                }
                with (self.out / "cases.jsonl").open("a") as stream:
                    stream.write(json.dumps(observation) + "\n")

        return observe


if __name__ == "__main__":
    containers.sh = scoped_sh
    run.ContainerCluster = VirtualStorageCluster
    run.Grader = ObservedGrader
    sys.exit(run.main())
