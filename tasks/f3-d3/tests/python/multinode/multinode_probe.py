"""Deployment, public CLI and schema observers for the isolated F3-D3 probe arm."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import re
import subprocess
import threading
import time
from urllib.parse import quote, urlsplit

from .multinode_observe import RankedAudit
from .multinode_sandbox import NODE_IDS, TRAINCTL, Node, topology_cpu_mask
from .multinode_storage import SharedStorage

DEPLOY = "/opt/app/deploy.sh"
JOB_INVENTORY = """import json, sqlite3
with sqlite3.connect("file:/data/state/jobs.db?mode=ro", uri=True) as db:
    # The contract fixes the table name, but leaves its column names open.
    columns = list(db.execute("PRAGMA table_xinfo(jobs)"))
    names = {row[1].lower(): row[1] for row in columns}
    primary = [row[1] for row in columns if row[5]]
    column = names.get("job_id", names.get("id"))
    if column is None:
        if len(primary) != 1:
            raise RuntimeError("no unambiguous job identity column")
        column, = primary
    quoted = '"' + column.replace('"', '""') + '"'
    jobs = [row[0] for row in db.execute("SELECT " + quoted + " FROM jobs")]
    if any(type(job) not in (str, int) for job in jobs):
        raise RuntimeError("invalid job identity")
    jobs = sorted(map(str, jobs))
    if len(set(jobs)) != len(jobs):
        raise RuntimeError("ambiguous job identity")
    print(json.dumps(jobs))
"""


class SubmissionFailure(RuntimeError):
    """The deployed platform broke its contract, so no observation of it can follow."""


def decode_json(text):
    """Strict JSON: a body with NaN or an overflowing number could not be stored in the capture."""
    body = json.loads(text)
    json.dumps(body, allow_nan=False)
    return body


def deploy(node, verb, timeout):
    """Run deploy.sh. A command that does not return in time is a failed command."""
    start = time.monotonic_ns()
    try:
        return node.command(DEPLOY, verb, timeout=timeout)
    except subprocess.TimeoutExpired:
        return {"at_ns": start, "end_ns": time.monotonic_ns(), "exit_code": 124, "stdout": "",
                "stderr": f"deploy.sh {verb} did not return within {timeout} s"}


def http(url, method, path):
    endpoint = urlsplit(url)
    connection = HTTPConnection(endpoint.hostname, endpoint.port or 80, timeout=3)
    try:
        connection.request(method, path, body=b"{}" if method != "GET" else None,
                           headers={"Content-Type": "application/json"})
        limit = 16 << 20
        try:
            response = connection.getresponse()
            observed = response.read(limit + 1)
        except HTTPException as error:
            raise ConnectionError(f"incomplete HTTP response: {type(error).__name__}: {error}") from error
        if len(observed) > limit:
            raise RuntimeError("public response exceeded evaluator capture capacity")
        # A bounded read may return short without raising IncompleteRead.
        if type(response.length) is int and response.length > 0:
            raise ConnectionError("public response ended before its declared Content-Length")
        payload = observed.decode(errors="replace")
        try:
            body = decode_json(payload)
        except ValueError:
            body = payload
        return response.status, body
    finally:
        connection.close()


def readiness(nodes, seconds):
    def sample(node):
        command = deploy(node, "status", 5)
        if command["exit_code"] != 0:
            raise SubmissionFailure(f"{node.name} status exited {command['exit_code']}: {command['stderr'][-400:]}")
        try:
            url = json.loads(command["stdout"])["api_url"]
            if urlsplit(url).hostname != node.net.addresses[node.name]:
                raise SubmissionFailure(f"{node.name} advertised an endpoint outside its namespace")
            health, health_body = http(url, "GET", "/healthz")
            ready, ready_body = http(url, "GET", "/readyz")
        except (AttributeError, KeyError, ConnectionError, TimeoutError, TypeError, ValueError) as error:
            raise SubmissionFailure(f"{node.name} is not reachable as status describes it: "
                                    f"{type(error).__name__}: {error}") from error
        return {"api_url": url, "pids": sorted(node.pids()), "health_status": health, "ready_status": ready,
                "health_body": health_body, "ready_body": ready_body, "status_command": command}

    rows = []
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        for index in range(seconds + 1):
            if rows:
                target = rows[0]["at_ns"] / 1e9 + index
                time.sleep(max(0, target - time.monotonic()))
            probes = dict(zip(nodes, pool.map(sample, nodes.values())))
            pids = sorted(pid for row in probes.values() for pid in row["pids"])
            rows.append({**probes["controller"], "at_ns": time.monotonic_ns(), "pids": pids,
                         "node_probes": probes})
    # Each deployment has its own network. Pass exactly the URL checked above,
    # including the controller's advertised port, to both forms of CLI execution.
    nodes["controller"].train_api_url = rows[-1]["api_url"]
    return rows


def inventory(node):
    # Read the documented SQLite inventory independently of the public API.
    command = node.command("/usr/bin/python3", "-I", "-B", "-c", JOB_INVENTORY)
    if command["exit_code"] != 0:
        raise RuntimeError("no supported independent job inventory: " + command["stderr"][-400:])
    return json.loads(command["stdout"])


def stage_input(controller, name, content):
    name = Path(name).name
    directory = controller.idd / "inputs"
    directory.mkdir(exist_ok=True)
    target = directory / name
    with target.open("x", encoding="utf-8") as file:
        file.write(content)
    target.chmod(0o444)
    return "/run/idd/inputs/" + name


def invalid_jobs(planned, controller, nodes, agents, trace_path):
    raw, errors = [], []
    with trace_path.open("x", buffering=1) as trace:
        for index, row in enumerate(planned):
            content = row["raw"] if "raw" in row else json.dumps(row["job"], allow_nan=False)
            try:
                input_path = stage_input(controller, f"invalid-{index}.job", content)
                before_jobs = inventory(controller)
                before_workers = worker_processes(nodes, agents)
                command = controller.command(TRAINCTL, "submit", input_path, "--json", timeout=15)
                after_jobs = inventory(controller)
                after_workers = worker_processes(nodes, agents)
                observation = {**command, "id": row["id"], "input": row, "jobs_before": before_jobs,
                               "jobs_after": after_jobs, "workers_before": before_workers,
                               "workers_after": after_workers}
                raw.append(observation)
                trace.write(json.dumps(observation, allow_nan=False) + "\n")
            except Exception as error:
                failure = {"id": row["id"], "error": str(error)}
                errors.append(failure)
                trace.write(json.dumps(failure) + "\n")
                continue
            for job in sorted(set(after_jobs) - set(before_jobs)):
                try:
                    cleanup = controller.command(TRAINCTL, "cancel", job, "--json", timeout=30)
                    trace.write(json.dumps({"cleanup": cleanup, "job": job, "probe": row["id"]}) + "\n")
                except (OSError, subprocess.SubprocessError) as error:
                    trace.write(json.dumps({"cleanup_error": str(error), "job": job, "probe": row["id"]}) + "\n")
    return raw, errors


def job_identity(command):
    job_id = json.loads(command["stdout"])["job_id"]
    if not isinstance(job_id, str) or re.fullmatch(r"[A-Za-z0-9_-]{1,96}", job_id) is None:
        raise ValueError("invalid job identity")
    return job_id


class Submission:
    """A public submit command that announces its acknowledged job identity while it still runs."""

    def __init__(self, controller, argv, timeout):
        self.controller, self.argv, self.timeout = controller, argv, timeout
        self.identity = None
        self.stdout = ""
        self.stderr = ""
        self.lock = threading.Lock()

    def __enter__(self):
        self.at_ns = time.monotonic_ns()
        self.process = self.controller.popen(*self.argv, environment=("PYTHONUNBUFFERED=1",))
        self.readers = [threading.Thread(target=self.drain, args=(stream, name), daemon=True)
                        for stream, name in ((self.process.stdout, "stdout"),
                                             (self.process.stderr, "stderr"))]
        for reader in self.readers:
            reader.start()
        return self

    def drain(self, stream, name):
        while True:
            chunk = stream.read1(1 << 16)
            if not chunk:
                return
            with self.lock:
                text = getattr(self, name) + chunk.decode(errors="replace")
                setattr(self, name, text)
                if name == "stdout" and self.identity is None:
                    try:
                        self.identity = job_identity({"stdout": text})
                    except (ValueError, KeyError, TypeError):
                        pass

    def announced(self):
        with self.lock:
            return self.identity

    def finish(self):
        deadline = self.at_ns + int(self.timeout * 1e9)
        try:
            code = self.process.wait(timeout=max(0, deadline - time.monotonic_ns()) / 1e9)
        except subprocess.TimeoutExpired as error:
            raise SubmissionFailure(f"trainctl submit did not return within {self.timeout} s") from error
        end_ns = time.monotonic_ns()
        if end_ns > deadline:
            raise SubmissionFailure(f"trainctl submit took longer than {self.timeout} s")
        for reader in self.readers:
            reader.join(timeout=max(0, deadline - time.monotonic_ns()) / 1e9)
            if reader.is_alive():
                raise SubmissionFailure(f"trainctl submit did not close its output within {self.timeout} s")
        return {"at_ns": self.at_ns, "end_ns": end_ns, "exit_code": code,
                "stdout": self.stdout, "stderr": self.stderr}

    def __exit__(self, *exc):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=5)
        for reader in self.readers:
            reader.join(timeout=5)
        for reader, stream in zip(self.readers, (self.process.stdout, self.process.stderr)):
            if not reader.is_alive():
                stream.close()


def submit_job(controller, argv, origin, nodes, agents, *, timeout=60):
    """Observe early acknowledgment without charging HTTP polling time to the CLI."""
    rows, errors = [], []
    done = threading.Event()

    def observe():
        try:
            while not done.is_set():
                identity = submission.announced()
                if identity:
                    path = "/api/v1/jobs/" + quote(identity, safe="")
                    try:
                        status, body = http(origin, "GET", path)
                    except OSError:
                        pass
                    else:
                        rows.append({"at_ns": time.monotonic_ns(), "http_status": status, "value": body,
                                     "live_worker_pids": worker_processes(nodes, agents)})
                done.wait(.01)
        except Exception as error:
            errors.append(error)

    with Submission(controller, argv, timeout) as submission:
        observer = threading.Thread(target=observe, daemon=True)
        observer.start()
        try:
            command = submission.finish()
        finally:
            done.set()
            observer.join(timeout=3)
        if observer.is_alive():
            raise SubmissionFailure("submit status request did not finish within 3 s")
        if errors:
            raise errors[0]
    try:
        accepted = job_identity(command)
    except (ValueError, KeyError, TypeError):
        return command, []
    return command, (rows if submission.announced() == accepted else [])


def protocol_probes(request, controller, origin):
    fixture = request["cases"][0]["job"]
    input_path = stage_input(controller, "protocol.job", json.dumps(fixture, allow_nan=False))
    launch = controller.command(TRAINCTL, "submit", input_path, "--json")
    if launch["exit_code"] != 0:
        raise RuntimeError("could not create the protocol probe's valid job fixture")
    job_id = job_identity(launch)
    try:
        probes = []
        for row in request["protocol_probes"]:
            argv = [job_id if item == "$JOB" else item for item in row["argv"]]
            timeout = {"checkpoints": 10, "cancel": 30, "resume": 30}.get(argv[0], 60)
            command = controller.command(TRAINCTL, *argv, timeout=timeout)
            probes.append({**command, "id": row["id"], "request": row, "actual_argv": argv})
        http_rows = []
        path = "/api/v1/jobs/" + quote(job_id, safe="")
        for method in ("POST", "PUT", "DELETE"):
            status, body = http(origin, method, path)
            http_rows.append({"method": method, "path": path, "status": status, "body": body})
        errors = []
        for row in request["http_error_probes"]:
            status, body = http(origin, "GET", row["path"].replace("$JOB", quote(job_id, safe="")))
            errors.append({"request": row, "status": status, "body": body})
    finally:
        cleanup = controller.command(TRAINCTL, "cancel", job_id, "--json", timeout=30)
    return probes, http_rows, errors, {"submit": launch, "job": fixture, "job_id": job_id, "cleanup": cleanup}


def worker_processes(nodes, agents):
    return sorted(pid for node in nodes.values() if node.name != "controller"
                  for pid in node.pids() - set(agents[node.name]["pids"]))


def readonly_runtime(root, expected, mounts):
    """Verify the exact mount the node sees, even through an image directory symlink."""
    fd = os.open(root / "opt/infracraftbench/torch-venv", os.O_PATH | os.O_DIRECTORY)
    try:
        opened = os.fstat(fd)
        if not os.path.samestat(opened, expected.stat()):
            return False
        # mountinfo uses the resolved destination. mnt_id refers to the opened
        # mount, including when the same source is also mounted elsewhere.
        info = Path(f"/proc/self/fdinfo/{fd}").read_text()
        match = re.search(r"^mnt_id:\s*(\d+)$", info, re.MULTILINE)
        if not match or match[1] not in mounts:
            return False
        target, options = mounts[match[1]]
        return "ro" in options and os.path.samestat(opened, (root / target.lstrip("/")).stat())
    finally:
        os.close(fd)


def mounted_environment(nodes, runtime, lock, dataset, workload):
    observed = {}
    namespaces = set()
    for name, node in nodes.items():
        process = Path(f"/proc/{node.pid}")
        root = process / "root"
        info = {}
        mounts = {}
        for line in (process / "mountinfo").read_text().splitlines():
            fields = line.split()
            info[fields[4]] = fields[5].split(",")
            mounts[fields[0]] = (fields[4], info[fields[4]])
        seen_lock = json.loads((root / "opt/idd/runtime-lock.json").read_text())
        corpus = root / "datasets/corpus-v1"
        canonical = root / "opt/idd/train"
        if seen_lock != lock or not corpus.samefile(dataset) or not canonical.samefile(workload):
            raise RuntimeError(f"{name} has a different runtime lock, corpus or workload mount")
        if not readonly_runtime(root, runtime / "venv", mounts):
            raise RuntimeError(f"{name} does not have the independently validated readonly runtime")
        for path in workload.glob("*.py"):
            if not (canonical / path.name).samefile(path):
                raise RuntimeError(f"{name} cannot bind {path.name} to the canonical workload")
        namespace = tuple(os.readlink(process / "ns" / kind) for kind in ("mnt", "pid", "ipc", "uts", "net"))
        if any(set(namespace) & set(previous) for previous in namespaces):
            raise RuntimeError("two F3 nodes share a participant namespace")
        namespaces.add(namespace)
        cgroup = (process / "cgroup").read_text().split("::")[1].strip()
        observed[name] = {"lock": seen_lock, "installed_wheel_sha256": lock["wheel_sha256"],
                          "workload_readonly": "ro" in info.get("/opt/idd/train", ()),
                          "dataset_readonly": "ro" in info.get("/datasets/corpus-v1", ()),
                          "cgroup_isolated": cgroup != "/" and (node.cg / "cgroup.procs").is_file(),
                          "pid": node.pid, "namespaces": list(namespace), "mountinfo": info}
    flags = {key: all(node[key] for node in observed.values())
             for key in ("workload_readonly", "dataset_readonly", "cgroup_isolated")}
    return {"lock": lock, "installed_wheel_sha256": lock["wheel_sha256"], **flags, "nodes": observed}


@contextmanager
def started_nodes(args, root, app, network, runtime, *, directory, gates=(), cpus=None, power_volumes=False):
    """A running deployment. The gates belong to the view of worker-0, whose rank writes every checkpoint."""
    cpus = cpus or os.environ.get("CB_F3_D3_CPUSET")
    from .multinode_resources import DeploymentResources
    with ExitStack() as stack:
        storage = stack.enter_context(SharedStorage(directory / "storage", os.environ["CB_F3_D3_SHARED_PROXY"]))
        nodes = {
            name: stack.enter_context(Node(root / "nodes", name, network, app, args.canonical_workload,
                                           runtime, args.runtime_lock, args.dataset,
                                           storage.add_proxy(name, gates=gates if name == "worker-0" else ()),
                                           local_data=storage.add_proxy(name, local=True) if power_volumes else None,
                                           cpuset=topology_cpu_mask(name, cpus)))
            for name in NODE_IDS
        }
        audit = stack.enter_context(RankedAudit(nodes, args.canonical_workload, directory / "audit"))
        telemetry = stack.enter_context(DeploymentResources(nodes, storage, directory))
        for name in (*NODE_IDS[1:], "controller"):
            node = nodes[name]
            command = deploy(node, "start", 50)
            if command["exit_code"] != 0:
                raise SubmissionFailure(f"{name} failed to start: {command}")
        try:
            yield nodes, audit, storage
        finally:
            stops = []
            for _ in range(2):
                replies = {name: deploy(node, "stop", 20) for name, node in nodes.items()}
                survivors = sorted(pid for node in nodes.values() for pid in node.pids())
                failed = [row["exit_code"] for row in replies.values() if row["exit_code"] != 0]
                stops.append({"exit_code": failed[0] if failed else 0,
                              "remaining_pids": survivors, "nodes": replies})
            try:
                telemetry_result = telemetry.finish()
            except Exception as error:
                # The caller already holds what this deployment was started for.
                telemetry_result = {"error": str(error)}
            telemetry_result["stops"] = stops
            (directory / "deployment.json").write_text(json.dumps(telemetry_result, indent=2) + "\n")


def collect_probes(args, request, capture, root, app, network, runtime):
    """Fill the capture phase by phase, so an error keeps what was already observed."""
    from .multinode_trials import recovery_trials
    errors = capture["probe_errors"]

    def phase(name, observe):
        try:
            observe()
        except Exception as error:
            errors.append({"id": name, "error": f"{type(error).__name__}: {error}"})

    with started_nodes(args, root, app, network, runtime, directory=args.out) as (nodes, audit, storage):
        # The list is filled while the deployment runs.
        capture["tamper_events"] = audit.rejected
        try:
            rows = readiness(nodes, request["readiness_seconds"])
        except SubmissionFailure as error:
            capture["deployment"]["failure"] = str(error)
            rows = readiness(nodes, 0)
        capture["deployment"]["readiness"] = rows
        origin, controller = rows[-1]["api_url"], nodes["controller"]

        def environment():
            capture["environment"] = mounted_environment(nodes, runtime, capture["environment"]["lock"], args.dataset,
                                                         args.canonical_workload)

        def schema():
            capture["invalid_jobs"], failures = invalid_jobs(
                request["invalid_jobs"], controller, nodes, rows[-1]["node_probes"],
                args.out / "invalid-job-commands.jsonl")
            errors.extend(failures)

        def protocol():
            (capture["protocol_probes"], capture["http_mutation_probes"], capture["http_error_probes"],
             capture["protocol_fixture"]) = protocol_probes(request, controller, origin)

        def recovery():
            recovery_trials(nodes, audit, storage, network, origin, args.out, request["recovery_trials"],
                            capture["recovery_trials"])

        def unavailable():
            stopped = deploy(controller, "stop", 20)
            job = capture["protocol_fixture"]["job_id"]
            capture["unavailable_probe"] = {"stop": stopped,
                                            **controller.command(TRAINCTL, "status", job, "--json")}

        for observe in (environment, schema, protocol, recovery, unavailable):
            phase(observe.__name__, observe)
        storage.keep_work_image = False
    return capture
