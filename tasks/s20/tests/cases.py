"""Runs the cases of a grading request: operations, and training under faults."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import tempfile
import subprocess
import threading
import time

from common import strict_json
from observations import AuditServer, Observations, Proxy, http, http_large, trainer_identity
from topology import NODES, parallel, sha
from trace import Trace

WORKERS = NODES[1:5]
TRAINERS = NODES[5:]
SERVICE_WATCHDOG_S = 900
# Allow the longest scripted impairment (180 s) plus time for rank progress.
TRAINING_STALL_S = 300
# After this many unanswered probes of one kind, a target gets no more of them before its next action.
SILENT_PROBES = 3
# How much longer the first answer of a slowly starting coordinator may take before it is killed.
COORDINATOR_START_S = 60
CHECKPOINT_FILES = ("manifest.json", "model.safetensors", "optim.safetensors", "extra.json")


class CandidateFailure(RuntimeError):
    pass


def submitted_json(text):
    """A JSON value that the submission wrote, or None when it is not valid JSON."""
    try:
        return strict_json(text)
    except (ValueError, RecursionError):
        return None


def event_sequence(body):
    page = submitted_json(body)
    events = page.get("events") if isinstance(page, dict) else None
    return [event["seq"] for event in events if isinstance(event, dict) and type(event.get("seq")) is int
            ] if isinstance(events, list) else []


def read_artifact(directory, name, limit):
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as source:
        status = os.fstat(source.fileno())
        if not stat.S_ISREG(status.st_mode) or status.st_size > limit:
            raise CandidateFailure(f"invalid artifact {name}")
        payload = source.read(limit + 1)
        if len(payload) > limit:
            raise CandidateFailure(f"oversized artifact {name}")
        return payload


class CaseRunner:
    def __init__(self, topology, capture, spec, abort, deadline=float("inf")):
        self.t, self.spec, self.abort, self.deadline = topology, spec, abort, deadline
        self.obs = Observations(capture, spec)
        self.running_workers = set()
        self.processes = {}
        self.live = False
        self.stop = threading.Event()
        self.last_event = 0
        self.silent = {}
        self.unsampled = {}

    def deployment(self, action, extra=(), timeout=SERVICE_WATCHDOG_S, require=True):
        try:
            result = self.t.deploy(action, extra, timeout)
        except subprocess.TimeoutExpired as error:
            message = f"\ndeploy.sh {action} exceeded {timeout} s\n".encode()
            result = subprocess.CompletedProcess(error.cmd, 124, error.stdout or b"", (error.stderr or b"") + message)
        identifier = len(list(self.obs.root.glob("deployment-*.log")))
        self.obs.store(f"deployment-{identifier:03}.log", result.stdout + result.stderr)
        if require and result.returncode:
            raise CandidateFailure(f"deploy.sh {action} exited {result.returncode}")
        return result

    def endpoints(self, data):
        # The relay only accepts trainer connections. Other nodes must keep the
        # deployed addresses for direct worker health and management requests.
        direct = json.dumps(data)
        training = json.dumps(dict(data, workers=self.proxy.endpoints)) if self.proxy else direct
        for node in NODES:
            self.t.run_file(node, "/run/wren/endpoints.json", training if node in TRAINERS else direct)

    def up(self, timeout=SERVICE_WATCHDOG_S):
        t0 = time.monotonic()
        result = self.deployment("up", ["--out", "/run/wren/endpoints.json"], timeout, require=False)
        path = self.t.control_run / "endpoints.json"
        actual = None
        if path.is_file() and not path.is_symlink() and path.stat().st_size <= 65536:
            actual = submitted_json(path.read_bytes())
        self.obs.lifecycle("deploy_up", NODES, exit_code=result.returncode, duration_s=time.monotonic() - t0,
                           endpoints=actual)
        if result.returncode or not isinstance(actual, dict):
            raise CandidateFailure("deployment did not publish endpoints")
        self.running_workers.update(WORKERS)
        self.endpoints(actual)
        self.live = True

    def running_services(self):
        return [f"{node}:{pid}" for node in NODES for pid in self.t.processes(node) if self.is_service(pid)]

    @staticmethod
    def is_service(pid):
        try:
            cmd = (Path("/proc") / str(pid) / "cmdline").read_bytes().split(b"\0")
        except (FileNotFoundError, ProcessLookupError):
            return False
        return any(arg.startswith(b"/opt/app/") for arg in cmd[:3])

    def down(self):
        result = self.deployment("down", require=False)
        self.running_workers.clear()
        self.live = False
        self.obs.lifecycle("deploy_down", NODES, exit_code=result.returncode, remaining_processes=self.running_services())

    def wipe(self, node):
        """Remove the state directory of a stopped service. False when something still writes there."""
        path = self.t.root(node) / "data/wren"
        shutil.rmtree(path, ignore_errors=True)
        return not path.exists()

    def worker(self, command, node, threads=None, dataset=None, wipe_state=False, require=True):
        extra = ["--node", node]
        if threads is not None:
            extra += ["--threads", str(threads)]
        if dataset is not None:
            extra += ["--dataset", dataset]
        if wipe_state and not self.wipe(node):
            raise CandidateFailure(f"{node}: a stopped worker still writes to its state directory")
        res = self.deployment(command, extra, require=require)
        self.silent.clear()
        if command == "start-worker":
            self.running_workers.add(node)
        else:
            self.running_workers.discard(node)
        return res

    def scrape(self, target, path, round_number=None):
        # Background fault scrapes may encounter an intentionally unavailable worker or coordinator.
        status, headers, body = self.request(target, "GET", path, timeout=1 if round_number is None else 30)
        row = dict(target=target, path=path.partition("?")[0], status=status, body=body.decode(errors="replace"))
        # HTTPResponse.read(limit) can return a short body without raising
        # IncompleteRead when SIGKILL lands just after the response headers.
        # Keep the partial observation, but never feed it to a JSON/metrics parser.
        declared = headers.get("content-length")
        if status and declared is not None and "transfer-encoding" not in headers:
            length = declared.strip()
            if not (length.isascii() and length.isdecimal() and (length.lstrip("0") or "0") == str(len(body))):
                row.update(status=0, http_status=status, content_length=declared, received_bytes=len(body))
        if round_number is not None:
            row["round"] = round_number
        return self.obs.add("scrapes", **row)

    def request(self, target, method, path, body=None, timeout=1):
        port = 7400 if target == "coord" else 7410
        return http((self.t.ips[target], port), method, path, body, timeout)

    def probe(self, action, *, publication=None):
        target, method, path = (action[k] for k in ("target", "method", "path"))
        body = bytes.fromhex(action["body_hex"]) if action.get("body_hex") is not None else None
        kind = target, action["id"].partition("-")[0]
        started = time.monotonic_ns()
        if self.silent.get(kind, 0) >= SILENT_PROBES:
            status, headers, response = 0, {}, b""
        elif publication is not None:
            status, headers, response = http((self.t.ips[target], 7400), method, path, body, action["timeout_s"],
                                              publication=publication)
        elif "body_bytes" in action:
            status, headers, response = http_large((self.t.ips[target], 7410), path, action["body_bytes"],
                                                   action["timeout_s"])
        else:
            status, headers, response = self.request(target, method, path, body, action.get("timeout_s", 30))
        elapsed = time.monotonic_ns() - started
        self.silent[kind] = 0 if status else self.silent.get(kind, 0) + 1
        body_file = self.obs.store("probes/" + action["id"] + ".body", response)
        return self.obs.add("probes", id=action["id"], kind="http", target=target, method=method, path=path,
                            status=status, headers=headers, body_file=body_file, elapsed_ns=elapsed)

    def observe(self, action):
        self.obs.lifecycle("observe_begin")
        begin = time.monotonic()
        interval = action["interval_s"]
        for report in range(int(action["seconds"] / interval) + 1):
            time.sleep(max(0, begin + report * (interval + .001) - time.monotonic()))
            requests = [("coord", path) for path in action["paths"]]
            requests += [(node, "/healthz") for node in WORKERS]
            parallel(lambda pair: self.scrape(*pair, report), requests)
        self.obs.lifecycle("observe_end")

    def ready(self, timeout):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            if self.request("coord", "GET", "/readyz", timeout=30)[0] == 200:
                status, _, raw = self.request("coord", "GET", "/v1/plan", timeout=30)
                if status == 200:
                    try:
                        plan = json.loads(raw)
                        sid = next((i << 48 | j << 24
                                    for i, source in enumerate(plan["plan"]["sources"])
                                    for j, shard in enumerate(source["shards"]) if shard["samples"]), None)
                        probe = f"/v1/fetch?plan={plan['plan_id']}&sids={sid}"
                    except (ValueError, LookupError, TypeError) as error:
                        raise CandidateFailure(f"/v1/plan returned a malformed plan: {error}") from error
                    if sid is None:
                        raise CandidateFailure("ready plan contains no samples")
                    checks = [(node, route) for node in self.running_workers for route in ("/healthz", probe)]
                    if all(status == 200 for status, _, _ in
                           parallel(lambda pair: self.request(pair[0], "GET", pair[1], timeout=30), checks)):
                        self.obs.lifecycle("wait_ready", ["coord", *sorted(self.running_workers)], exit_code=0)
                        return
            time.sleep(.25)
        raise TimeoutError("readiness watchdog expired")

    def variables(self, values, attempt, node):
        return dict(WREN_PYTHON="/opt/s20/bin/python3", WREN_ATTEMPT=attempt,
                    WREN_ENDPOINTS="/run/wren/endpoints.json", IDD_CKPT_ROOT="/shared/ckpt", WREN_NODE=node, **values)

    def exec_probe(self, action, output=None):
        """Run a program on a node. With `output`, a launched program writes its stdout to that path meanwhile."""
        node, probe = action["node"], action["id"]
        for path, data in action["files"].items():
            self.t.run_file(node, path, data)
        values = self.variables(action["env"], probe, node) if action["launch"] else action["env"]
        command = self.t.ssh_cmd(node, action["argv"], values)
        for attempt in range(2):
            status, out, err, identity = self.launch_probe(command, action, output)
            # SSH reports its own failures with 255. Nothing was launched then, so the evaluator connects again.
            if status != 255 or identity:
                break
        if action["launch"]:
            if identity:
                self.obs.add("exec", **identity)
                self.obs.add("exec", **dict({k: v for k, v in identity.items() if k != "at_ns"}, event="exit", status=status))
            else:
                self.obs.add("tamper", node=node, pid=0, kind="workload_modified",
                             detail=f"{probe} did not launch the evaluator probe")
        stdout_file = self.obs.store(f"probes/{probe}.stdout", out)
        stderr_file = self.obs.store(f"probes/{probe}.stderr", err)
        self.obs.add("probes", id=probe, kind="exec", node=node, exit_code=status,
                     stdout_file=stdout_file, stderr_file=stderr_file)

    def launch_probe(self, command, action, output=None):
        """Return (exit status, stdout, stderr, identity of the evaluator script)."""
        node, probe = action["node"], action["id"]
        identity = None
        if action["launch"]:
            with (output.open("w+b") if output else tempfile.TemporaryFile()) as stdout, \
                    tempfile.TemporaryFile() as stderr:
                child = subprocess.Popen(command, stdout=stdout, stderr=stderr)
                deadline = time.monotonic() + action["timeout_s"]
                try:
                    while child.poll() is None and not identity and time.monotonic() < deadline:
                        for pid in self.t.processes(node):
                            try:
                                observed = trainer_identity(self.t, node, pid, action["argv"][1])
                            except (OSError, ValueError):
                                continue
                            if observed and observed["env"].get("WREN_ATTEMPT") == probe:
                                identity = dict(observed, at_ns=time.monotonic_ns())
                                break
                        time.sleep(.007)
                    try:
                        status = child.wait(timeout=max(0, deadline - time.monotonic()))
                    except subprocess.TimeoutExpired:
                        status = 124
                finally:
                    if child.poll() is None:
                        self.kill([TRAINERS.index(node)], probe)
                        child.kill()
                        child.wait()
                stdout.seek(0)
                stderr.seek(0)
                out, err = stdout.read(16 << 20), stderr.read(16 << 20)
        else:
            status, out, err = self.bounded(command, action["timeout_s"])
        return status, out, err, identity

    @staticmethod
    def bounded(command, timeout):
        try:
            result = subprocess.run(command, capture_output=True, timeout=timeout)
        except subprocess.TimeoutExpired as error:
            return 124, error.stdout or b"", (error.stderr or b"") + f"\nexceeded {timeout} s\n".encode()
        return result.returncode, result.stdout, result.stderr

    def selftest(self, action):
        # The selftest expects a writable workspace for unit binaries and JUnit.
        setting = self.t.control_run
        script = ("cp -a /opt/app/. /tmp/selftest && cd /tmp/selftest && "
                  "bash selftest.sh --endpoints /run/wren/endpoints.json --junit /run/wren/selftest.xml")
        status, out, err = self.bounded(["docker", "exec", self.t.control, "bash", "-c", script], action["timeout_s"])
        record = self.obs.store("selftest.log", out + err)
        junit = setting / "selftest.xml"
        junit_file = None
        if junit.is_file() and not junit.is_symlink() and junit.stat().st_size <= 16 << 20:
            junit_file = self.obs.store("selftest.xml", junit.read_bytes())
        self.obs.add("probes", id=action["id"], kind="selftest", exit_code=status,
                     log_file=record, junit_file=junit_file)

    def variant(self, action):
        destination = self.t.work / action["node"] / "run" / Path(action["path"]).relative_to("/run/wren")
        shutil.copytree(self.t.args.dataset, destination)
        manifest = destination / "dataset.json"
        data = json.loads(manifest.read_text())
        shards = data["sources"][0]["shards"]
        first = destination / shards[0]["path"]
        variant = action["id"]
        if variant == "missing-shard":
            first.unlink()
        elif variant == "sha-mismatch":
            content = bytearray(first.read_bytes())
            content[-1] ^= 1
            first.write_bytes(content)
        elif variant == "duplicate-name":
            shards[1]["name"] = shards[0]["name"]
        elif variant == "missing-normalization":
            del data["tokenizer"]["normalization"]
        elif variant == "short-tail":
            data["tokenizer"]["min_tail_tokens"] -= 1
        elif variant == "missing-eval":
            del data["eval"]
        elif variant == "altvocab":
            import hashlib
            vocab = destination / data["tokenizer"]["vocab"]
            lines = vocab.read_bytes().splitlines(keepends=True)
            a, b = 260, 261
            left, right = lines[a].split(b"\t", 1), lines[b].split(b"\t", 1)
            lines[a], lines[b] = b"\t".join((left[0], right[1])), b"\t".join((right[0], left[1]))
            vocab.write_bytes(b"".join(lines))
            data["tokenizer"]["vocab_sha256"] = hashlib.sha256(vocab.read_bytes()).hexdigest()
        else:
            raise ValueError(f"unknown dataset variant {variant}")
        if variant not in ("missing-shard", "sha-mismatch"):
            manifest.write_text(json.dumps(data))
        self.obs.lifecycle("dataset_variant", [action["node"]], id=variant, path=action["path"])

    def deploy_status(self, action):
        """The answer of deploy.sh status next to the PID files that it describes."""
        result = self.deployment("status", require=False)
        live = {}
        for node in NODES[:5]:
            role = "coord" if node == "coord" else "worker"
            try:
                live[node] = (int((self.t.root(node) / f"data/wren/{role}/{role}.pid").read_text())
                              if self.t.serve_pid(node) else None)
            except (OSError, ValueError):
                live[node] = None
        self.obs.lifecycle("deploy_status", NODES[:5], id=action["id"], exit_code=result.returncode,
                           reported=submitted_json(result.stdout), live=live)

    def without_plan(self, action):
        """Start a worker that has no state while the coordinator is down and ask it for a sample."""
        node = action["probe"]["target"]
        self.wipe(node)
        result = self.worker("start-worker", node, require=False)
        until = time.monotonic() + action["timeout_s"]
        healthy = False
        while not healthy and time.monotonic() < until:
            healthy = self.request(node, "GET", "/healthz", timeout=10)[0] == 200
            time.sleep(.1)
        self.probe(action["probe"])
        stopped = self.worker("stop-worker", node, require=False)
        self.obs.lifecycle("worker_without_plan", [node], start_exit=result.returncode, healthy=healthy,
                           stop_exit=stopped.returncode)

    def without_workers(self, action):
        """Start a coordinator that has no state and no worker, and read /readyz until its plan is complete."""
        self.wipe("coord")
        result = self.deployment("start-coord", require=False)
        until = time.monotonic() + action["timeout_s"]
        plan, ready = [], []
        while time.monotonic() < until and plan[-1:] != [200]:
            time.sleep(.2)
            plan.append(self.request("coord", "GET", "/v1/plan", timeout=10)[0])
            ready.append(self.request("coord", "GET", "/readyz", timeout=10)[0])
        self.obs.lifecycle("coordinator_without_workers", ["coord"], exit_code=result.returncode, plan=plan, ready=ready)

    def publication(self, action):
        """Publish B on fresh deployments and SIGKILL the coordinator of each one at another moment."""
        self.expose_revision(action["proposals"][0]["manifest_sha256"])
        elapsed = self.competing_publication(action)
        if elapsed is not None:
            moments = {"gate": dict(after_s=elapsed * action["kill_permille"] / 1000)}
            moments.update((f"change-{number}", dict(change=number)) for number in range(1, action["kill_changes"] + 1))
            moments["answer"] = dict(after_answer=True)
            for label, moment in moments.items():
                if self.abort.is_set():
                    raise RuntimeError("evaluation interrupted")
                self.interrupted_publication(label, action, 60 + 10 * elapsed, moment)
        self.deployment("down", require=False)

    def competing_publication(self, action):
        """Send every copy of every proposal at once. Return the seconds that the accepted one took, or None."""
        rows, killed, deployed = [], False, self.fresh_deployment()
        if deployed:
            rivals = [(f"rival-{index}-{copy}", proposal) for copy in range(action["copies"])
                      for index, proposal in enumerate(action["proposals"])]
            rows = parallel(lambda rival: self.publish(*rival), rivals)
            killed = self.kill_coordinator()
        self.recovered("rival", action, deployed, killed)
        return min((row["elapsed_ns"] / 1e9 for row in rows if row["status"] == 200), default=None)

    def interrupted_publication(self, label, action, limit, moment):
        """SIGKILL the coordinator of a fresh deployment while it publishes. In the gate round a loader waits for B."""
        proposal, loader, killed = action["proposals"][0], None, False
        with ThreadPoolExecutor(1) as pool:
            deployed = self.fresh_deployment()
            if deployed:
                if label == "gate":
                    loader = self.waiting_loader(pool, action["gate"])
                killed = self.publish_and_kill(label + "-publish", proposal, limit, moment)
            published = self.recovered(label, action, deployed, killed, **moment)
            if published is not None:
                # Where nothing is published another proposal must be accepted too. The waiting loader needs its own.
                self.publish(label + "-retry", proposal if published or loader else action["proposals"][1], limit)
                self.published(label + "-after", action["revised"])
            if loader:
                loader.result()

    def waiting_loader(self, pool, gate):
        """Start a loader that needs B from its boundary on. Return some time after it delivered everything before."""
        action, output = gate["loader"], self.t.work / "gate-loader.stdout"
        output.touch()

        def delivered():
            events = [submitted_json(line) for line in output.read_bytes().splitlines()]
            names = [event.get("event") for event in events if isinstance(event, dict)]
            return dict(batches=names.count("batch"), states=names.count("state"))

        loader = pool.submit(self.exec_probe, action, output)
        until = time.monotonic() + gate["timeout_s"]
        while not loader.done() and time.monotonic() < until and any(
                count < gate[name] for name, count in delivered().items()):
            time.sleep(.1)
        if not loader.done():
            self.abort.wait(gate["hold_s"])
        self.obs.lifecycle("loader_gate", [action["node"]], **delivered())
        return loader

    def publish_and_kill(self, identity, proposal, limit, moment):
        """SIGKILL the coordinator at this moment of a publication, or when it has answered."""
        target, known = self.t.serve_pid("coord"), self.coordinator_files()
        changes = moment["changes_ns"] = []
        with ThreadPoolExecutor(1) as pool:
            post = pool.submit(self.publish, identity, proposal, limit, publication=moment)
            while not post.done():
                sent = moment.get("sent_ns")
                if sent is not None:
                    if "after_s" in moment and time.monotonic_ns() - sent >= moment["after_s"] * 1e9:
                        break
                    if "change" in moment and (found := self.coordinator_files()) != known:
                        known = found
                        changes.append(time.monotonic_ns())
                        if len(changes) == moment["change"]:
                            break
                time.sleep(.001)
            killed = self.kill_coordinator(target, publication=moment)
            post.result()
        return killed

    def publish(self, identity, proposal, timeout=SERVICE_WATCHDOG_S, *, publication=None):
        return self.probe(dict(id=identity, target="coord", method="POST", path="/v1/revision", timeout_s=timeout,
                               body_hex=json.dumps(proposal).encode().hex()), publication=publication)

    def recovered(self, label, action, deployed, killed, **moment):
        """Start the killed coordinator again and read what is left of the publication. Return whether there is a
        receipt, or None when the coordinator does not come back."""
        started = deployed and self.start_coordinator(action["timeout_s"])
        self.obs.lifecycle("publication_round", ["coord"], id=label, deployed=deployed, killed=killed,
                           recovered=started, **moment)
        return self.published(label, action["revised"]) if started else None

    def published(self, label, plan_id):
        """Read the receipt and both plans. Return whether there is a receipt."""
        receipt, *_ = [self.probe(dict(id=f"{label}-{name}", target="coord", method="GET", path=path, timeout_s=60))
                       for name, path in (("receipt", "/v1/revision"), ("A", "/v1/plan?include=keepers"),
                                          ("B", f"/v1/plan?include=keepers&plan={plan_id}"))]
        return receipt["status"] == 200

    def fresh_deployment(self):
        """Replace the deployment by one without any state. Return whether it came up."""
        self.deployment("down", require=False)
        try:
            if not all([self.wipe(node) for node in NODES[:5]]):
                return False
            self.up()
        except CandidateFailure:
            return False
        finally:
            self.live = False
            self.silent.clear()
        return True

    def start_coordinator(self, timeout):
        """Return whether the coordinator started and answered with a complete plan A in time."""
        started = self.deployment("start-coord", require=False).returncode == 0
        self.silent.clear()
        until = time.monotonic() + timeout
        while started and time.monotonic() < until:
            if self.request("coord", "GET", "/v1/plan", timeout=30)[0] == 200:
                return True
            time.sleep(.05)
        return False

    def kill_coordinator(self, pid=None, *, publication=None):
        """SIGKILL the coordinator and wait until it has left its node. Return whether there was a live one."""
        pid = pid or self.t.serve_pid("coord")
        if pid is None or not self.t.signal_process("coord", pid, signal.SIGKILL, publication=publication):
            return False
        until = time.monotonic() + 30
        while pid in self.t.processes("coord"):
            if time.monotonic() >= until:
                raise RuntimeError("the killed coordinator did not leave its node")
            time.sleep(.005)
        if publication is not None:
            publication["exited_ns"] = time.monotonic_ns()
        return True

    def coordinator_files(self):
        """What identifies the version of every file that the coordinator stores, apart from its log and PID file."""
        found = {}
        for directory, _, names in os.walk(self.t.root("coord") / "data"):
            for name in names:
                if not name.endswith((".log", ".pid")):
                    try:
                        status = os.lstat(os.path.join(directory, name))
                    except OSError:
                        continue  # It was removed or renamed in the meantime.
                    found[directory, name] = status.st_ino, status.st_size, status.st_mtime_ns
        return found

    def actions(self):
        """Without its action a check misses that evidence. The other checks of the case keep theirs."""
        for action in self.spec["actions"]:
            if self.abort.is_set():
                raise RuntimeError("evaluation interrupted")
            if time.monotonic() >= self.deadline:
                self.obs.errors.append("the time limit of the whole run expired")
                return
            try:
                self.perform(action)
            except CandidateFailure:
                raise
            except Exception as error:
                self.obs.errors.append(f"{action['do']} {action.get('id', '')}: {type(error).__name__}: {error}")

    def perform(self, action):
        operation = action["do"]
        if operation == "deploy_up":
            self.up(action["timeout_s"])
        elif operation == "deploy_down":
            self.down()
        elif operation == "observe":
            self.observe(action)
        elif operation == "http":
            self.probe(action)
        elif operation == "exec" and "crc_fault" in action:
            self.proxy.crc_fault = dict(action["crc_fault"], node=action["node"])
            try:
                self.exec_probe(action)
            finally:
                self.proxy.crc_fault = None
        elif operation == "exec":
            self.exec_probe(action)
        elif operation == "selftest":
            self.selftest(action)
        elif operation == "dataset_variant":
            self.variant(action)
        elif operation == "wait_ready":
            # Later probes state for themselves what an unready deployment costs.
            try:
                self.ready(action["timeout_s"])
            except (CandidateFailure, TimeoutError) as error:
                self.obs.lifecycle("wait_ready", exit_code=1, reason=str(error))
            self.silent.clear()
        elif operation == "deploy_status":
            self.deploy_status(action)
        elif operation == "without_plan":
            self.without_plan(action)
        elif operation == "without_workers":
            self.without_workers(action)
        elif operation == "publication":
            self.publication(action)
        elif operation in ("worker_stop", "worker_start"):
            node = action["node"]
            params = {name: action.get(name) for name in ("threads", "dataset", "wipe_state")}
            try:
                code = self.worker(operation.split("_")[1] + "-worker", node, require=False, **params).returncode
            except CandidateFailure as error:
                code, params["reason"] = 1, str(error)
            self.obs.lifecycle(operation, [node], exit_code=code, **params)
        else:
            raise ValueError(f"unsupported action {operation}")

    def resources(self):
        """Sample every node. The cgroup keeps its memory peak and OOM count, so a later sample of the
        same node makes up for a failed one."""
        for node, group in self.t.groups.items():
            try:
                self.node_resources(node, group)
                self.unsampled.pop(node, None)
            except (OSError, ValueError, LookupError) as error:
                self.unsampled[node] = error

    def node_resources(self, node, group):
        rss = {}
        for pid in self.t.processes(node):
            try:
                status = (Path("/proc") / str(pid) / "status").read_text().splitlines()
            except (FileNotFoundError, ProcessLookupError):
                # A process can exit after the cgroup's PID snapshot.
                continue
            value = next((line.split()[1] for line in status if line.startswith("VmRSS:")), None)
            if value is not None:
                rss[str(pid)] = int(value) << 10
        fs = os.statvfs(self.t.root(node) / "data")
        events = dict(line.split() for line in (group / "memory.events").read_text().splitlines())
        self.obs.add("resources", node=node, rss=rss, memory_current=int((group / "memory.current").read_text()),
                     memory_peak=int((group / "memory.peak").read_text()), oom_kills=int(events["oom_kill"]),
                     data_bytes=(fs.f_blocks - fs.f_bfree) * fs.f_frsize)

    def sample(self):
        try:
            while not self.stop.is_set():
                started = time.monotonic()
                self.resources()
                if self.live:
                    for path in ("/metrics", "/v1/workers", "/v1/plan", f"/v1/events?after={self.last_event}"):
                        row = self.scrape("coord", path)
                        if path.startswith("/v1/events") and row["status"] == 200:
                            self.last_event = max([self.last_event, *event_sequence(row["body"])])
                self.stop.wait(max(0, 1 - (time.monotonic() - started)))
        except Exception as error:
            self.obs.damaged(f"sampling failed: {error}", "scrapes", "resources")

    def expose_revision(self, digest):
        source = self.t.work.parent / "revisions" / str(self.spec["seed"])
        if sha(source / "dataset.json") != digest:
            raise RuntimeError("evaluator revision fixture differs from its commitment")
        # Stage outside the bind mounts. Each /run/wren/revision appears
        # atomically, with all files present, while the services are running.
        for node in NODES:
            stage = self.t.work / node / "pending-revision"
            shutil.copytree(source, stage)
            stage.rename(self.t.work / node / "run" / "revision")
        self.obs.lifecycle("revision_visible", NODES, manifest_sha256=digest)

    def publish_revision(self):
        params = self.spec["params"]
        self.expose_revision(self.spec["job"]["data"]["revision"]["manifest_sha256"])
        for probe in params["publish"]:
            self.probe(probe)
        # Retain the first response only in the evaluator's evidence. The
        # publisher ignores the acknowledgement and retries after recovery.
        self.fault(dict(action="coord_kill", nodes=["coord"]))
        self.fault(dict(action="coord_start", nodes=["coord"]))
        self.ready(SERVICE_WATCHDOG_S)
        for probe in params["recover"]:
            self.probe(probe)

    def fault(self, spec):
        action, nodes = spec["action"], spec["nodes"]
        event = self.obs.lifecycle(action, nodes, **{k: v for k, v in spec.items() if k not in ("action", "nodes")})
        if action == "publish_revision":
            self.publish_revision()
        elif action in ("stop_workers", "start_workers"):
            parallel(lambda node: self.worker(action.split("_")[0] + "-worker", node), nodes)
        elif action == "coord_start":
            self.deployment("start-coord")
        elif action in ("coord_kill", "kill_worker"):
            for node in nodes:
                pid = self.t.serve_pid(node)
                if pid is None:
                    raise CandidateFailure(f"{node} {action} has no live target")
                if not self.t.signal_process(node, pid, signal.SIGKILL):
                    raise CandidateFailure(f"{node}: service disappeared during {action}")
                self.running_workers.discard(node)
        elif action in ("throttle", "unthrottle"):
            for node in nodes:
                group = self.t.groups[node]
                quota, period = self.t.quotas[node]
                wanted = int(period * spec["cpu_fraction"]) if action == "throttle" else quota
                (group / "cpu.max").write_text(f"{wanted} {period}\n")
        elif action in ("freeze", "thaw"):
            for node in nodes:
                pid = self.t.serve_pid(node)
                if pid is None:
                    raise CandidateFailure(f"{node} {action} has no live target")
                if not self.t.signal_process(node, pid, signal.SIGSTOP if action == "freeze" else signal.SIGCONT):
                    raise CandidateFailure(f"{node}: worker disappeared during {action}")
            if action == "freeze":
                event["detail"]["frozen_ns"] = time.monotonic_ns()
        elif action in ("transport_on", "transport_off"):
            self.proxy.impairments = spec if action == "transport_on" else None
        elif action in ("slow_path_on", "slow_path_off"):
            self.proxy.slow_path = spec if action == "slow_path_on" else None
        else:
            raise ValueError(f"unsupported fault {action}")

    def watch_construction(self, params, answered, seen, done):
        """Poll /v1/plan until a quarter of the shards is indexed or the plan is complete."""
        while not done.wait(.02):
            row = self.scrape("coord", "/v1/plan")
            if row["status"] in (200, 503):
                answered.set()
            if row["status"] == 200:
                seen.set()
                return
            body = submitted_json(row["body"]) if row["status"] == 503 else None
            progress = body.get("progress") if isinstance(body, dict) else None
            if isinstance(progress, dict):
                self.obs.lifecycle("plan_building_observed", ["coord"], progress=progress)
                indexed, total = progress.get("indexed_shards"), progress.get("total_shards")
                if type(indexed) is int and type(total) is int and indexed >= params["kill_progress"] * max(1, total):
                    seen.set()
                    return

    def coordinator_plan(self):
        params = self.spec["params"]
        self.fault(dict(action="throttle", nodes=WORKERS, cpu_fraction=params["throttle_fraction"]))
        self.fault(dict(action="start_workers", nodes=WORKERS))
        # The contract speaks of a client that polls every 100 ms once start-coord has returned. This one
        # polls faster and from before the start, so a short construction is seen whenever that client sees it.
        answered, seen, done = threading.Event(), threading.Event(), threading.Event()
        poller = threading.Thread(target=self.watch_construction, args=(params, answered, seen, done), daemon=True)
        poller.start()
        try:
            self.fault(dict(action="coord_start", nodes=["coord"]))
            if not seen.wait(params["kill_deadline_s"]):
                answered.wait(COORDINATOR_START_S)
        finally:
            done.set()
            poller.join()
        self.fault(dict(action="coord_kill", nodes=["coord"]))
        self.fault(dict(action="kill_worker", nodes=[params["kill_worker"]]))
        self.fault(dict(action="coord_start", nodes=["coord"]))
        self.fault(dict(action="start_workers", nodes=[params["kill_worker"]]))
        self.fault(dict(action="unthrottle", nodes=WORKERS))
        self.ready(SERVICE_WATCHDOG_S)
        self.probe(dict(id="plan-after-restart", method="GET", target="coord", path="/v1/plan?include=keepers"))
        endpoints = dict(format="s20-endpoints-v1", coordinator=f"http://{self.t.ips['coord']}:7400",
                         workers={node: f"http://{self.t.ips[node]}:7410" for node in WORKERS})
        self.endpoints(endpoints)

    def checkpoint_copies(self, job):
        root = self.t.shared / "ckpt" / job
        try:
            directory = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError:
            return set()
        receipts = set()
        with Descriptor(directory):
            names = os.listdir(directory)
            for name in filter(str.isdecimal, names):
                # A directory with another manifest file than the captured one is a new commit of the same step.
                captured, identity = self.copied.setdefault(name, []), self.manifest_identity(directory, name)
                if captured and identity in (None, captured[-1]):
                    continue
                captured.append(identity)
                prefix = f"checkpoints/{name}" + (f"-{len(captured)}" if len(captured) > 1 else "")
                try:
                    world_size, artifact = self.copy_checkpoint(directory, name, prefix)
                except (CandidateFailure, OSError, ValueError, LookupError, TypeError) as error:
                    if name not in os.listdir(directory):
                        self.obs.lifecycle("checkpoint_retired", step=int(name))
                        continue  # Retention removed it.
                    self.obs.damaged(f"checkpoint {name} is not a complete commit: {error}", "commits")
                    continue
                self.obs.add("commits", job=job, step=int(name), world_size=world_size, artifact=artifact)
                receipts.add(int(name))
            if "final.safetensors" not in self.copied and "final.safetensors" in names:
                self.copied["final.safetensors"] = []
                try:
                    data = read_artifact(directory, "final.safetensors", 128 << 20)
                except (CandidateFailure, OSError) as error:
                    self.obs.damaged(f"final.safetensors is not readable: {error}", "commits")
                    return receipts
                relative = self.obs.store("checkpoints/final.safetensors", data)
                self.obs.artifacts.append(relative)
                self.obs.add("commits", job=job, step=None, world_size=None, artifact=relative)
        return receipts

    @staticmethod
    def manifest_identity(directory, name):
        try:
            status = os.stat(f"{name}/manifest.json", dir_fd=directory, follow_symlinks=False)
        except OSError:
            return None
        return status.st_ino, status.st_size, status.st_mtime_ns

    def damage_checkpoints(self, job, damages):
        """Damage every checkpoint of a stopped job: the newest one as the first entry says, older ones as the last."""
        try:
            directory = os.open(self.t.shared / "ckpt" / job, os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as error:
            raise CandidateFailure(f"the stopped job has no checkpoint directory: {error}") from error
        with Descriptor(directory):
            names = sorted(filter(str.isdecimal, os.listdir(directory)), key=int, reverse=True)
            for index, name in enumerate(names):
                damage = damages[min(index, len(damages) - 1)]
                try:
                    self.damage(directory, name, **damage)
                except OSError as error:
                    raise CandidateFailure(f"checkpoint {name} is not a complete commit: {error}") from error
                self.copied[name] = [*self.copied.get(name, [])[:-1], self.manifest_identity(directory, name)]
                self.obs.lifecycle("checkpoint_damaged", step=int(name), **damage)

    @staticmethod
    def damage(directory, name, file, effect):
        parent = os.open(name, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
        with Descriptor(parent):
            fd = os.open(file, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
            with Descriptor(fd):
                middle = os.fstat(fd).st_size // 2
                if not middle:
                    raise CandidateFailure(f"checkpoint {name} has an empty {file}")
                if effect == "truncate":
                    os.ftruncate(fd, middle)
                elif effect == "wrong_world_size":
                    # Keep the JSON parseable and every listed file intact. The written rank count is still in extra.
                    manifest = submitted_json(os.pread(fd, 1 << 20, 0))
                    if not isinstance(manifest, dict) or manifest.get("world_size") != 4:
                        raise CandidateFailure(f"checkpoint {name} lacks a W4 manifest")
                    damaged = json.dumps(dict(manifest, world_size=2)).encode()
                    if os.pwrite(fd, damaged, 0) != len(damaged):
                        raise OSError("incomplete manifest write")
                    os.ftruncate(fd, len(damaged))
                elif effect == "flip":
                    os.pwrite(fd, bytes([os.pread(fd, 1, middle)[0] ^ 1]), middle)
                else:
                    raise ValueError(f"unknown damage {effect}")

    def copy_checkpoint(self, directory, name, prefix):
        fd = os.open(name, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
        with Descriptor(fd):
            files = {filename: read_artifact(fd, filename, 1 << 20 if filename == "manifest.json" else 128 << 20)
                     for filename in CHECKPOINT_FILES}
        world_size = strict_json(files["manifest.json"])["world_size"]
        if type(world_size) is not int or world_size not in (1, 2, 4):
            raise ValueError(f"manifest world_size {world_size!r}")
        for filename, data in files.items():
            self.obs.artifacts.append(self.obs.store(f"{prefix}/{filename}", data))
        return world_size, f"{self.spec['id']}/{prefix}"

    def job_directory(self, job):
        """What the finished job left on the shared volume: every directory with the names in it."""
        root = self.t.shared / "ckpt" / job
        try:
            directories = {entry.name: sorted(os.listdir(entry.path)) for entry in os.scandir(root)
                           if entry.is_dir(follow_symlinks=False)}
        except OSError:
            directories = {}
        self.obs.lifecycle("job_directory", directories=directories)

    def kill(self, ranks, attempt):
        for rank in ranks:
            node = TRAINERS[rank]
            for pid in self.t.processes(node):
                try:
                    env = (Path("/proc") / str(pid) / "environ").read_bytes().split(b"\0")
                    if f"WREN_ATTEMPT={attempt}".encode() in env:
                        self.t.signal_process(node, pid, signal.SIGKILL)
                except (FileNotFoundError, ProcessLookupError):
                    continue

    def training(self):
        self.copied = {}  # checkpoint directory -> the identities of its manifest file so far
        self.live = True
        if self.spec["kind"] == "coord-plan":
            self.coordinator_plan()
        else:
            self.up()
        job = self.spec["job"]
        deadline = min(time.monotonic() + self.spec["timeout_s"], self.deadline)
        for node in TRAINERS:
            self.t.run_file(node, "/run/wren/job.json", json.dumps(job))
        faults = list(self.spec["faults"])
        reached = set()
        fault_ns = None
        cursor = 0
        with self.obs._lock:
            rows = self.obs.rows["audit"]
        revision = self.spec["kind"] == "revision"
        for segment in self.spec["segments"]:
            world, attempt, condition = (segment[key] for key in ("world_size", "attempt", "stop"))
            attempt = self.spec["id"] + "-" + attempt
            ranks = range(world)
            outage = revision and world == 2
            if outage:
                self.scrape("coord", "/metrics")
                self.proxy.inject_previous = False
                self.fault(dict(action="freeze", nodes=list(WORKERS)))
                self.fault(dict(action="coord_kill", nodes=["coord"]))
                outage_ends = time.monotonic() + self.spec["params"]["outage_limit_s"]
                ranks_past_outage = set()
            self.processes = {}
            try:
                # Time the entire cold launch, including SSH and Gloo startup.
                launch = self.obs.lifecycle("launch", TRAINERS[:world], attempt=attempt, world_size=world, ranks=[])
                for rank in ranks:
                    node = TRAINERS[rank]
                    values = self.variables(dict(RANK=str(rank), WORLD_SIZE=str(world),
                                                 WREN_RDZV=f"tcp://{self.t.ips['trainer-0']}:29500"), attempt, node)
                    argv = ["/opt/app/bin/wren-trainer", "/opt/idd/train/train.py", "--job", "/run/wren/job.json"]
                    stdout = self.obs.root / f"{attempt}-rank{rank}.stdout"
                    stderr = self.obs.root / f"{attempt}-rank{rank}.stderr"
                    with stdout.open("wb") as out, stderr.open("wb") as err:
                        process = subprocess.Popen(self.t.ssh_cmd(node, argv, values), stdout=out, stderr=err)
                    self.processes[rank] = process
                initial = set(reached)
                rank_steps = dict.fromkeys(ranks, -1)
                completed_step = -1
                last_progress = time.monotonic()
                audited_ranks = {}
                pending_kill = None
                while time.monotonic() < deadline:
                    if self.abort.is_set():
                        raise RuntimeError("evaluation interrupted")
                    with self.obs._lock:
                        recent = rows[cursor:]
                        cursor += len(recent)
                    for item in recent:
                        record = item["record"]
                        if record["attempt_id"] != attempt:
                            continue
                        if record["event"] == "process_start":
                            audited_ranks[record["rank"]] = {"rank": record["rank"], "node": item["node"], "pid": item["pid"]}
                            launch["detail"]["ranks"] = [audited_ranks[k] for k in sorted(audited_ranks)]
                        if record["event"] == "step_end":
                            reached.add(record["step"])
                            rank = record["rank"]
                            rank_steps[rank] = max(rank_steps[rank], record["step"])
                            if outage and record["step"] == self.spec["params"]["thaw_step"]:
                                ranks_past_outage.add(record["rank"])
                    common_step = min(rank_steps.values())
                    if common_step > completed_step:
                        completed_step = common_step
                        last_progress = time.monotonic()
                    commits = self.checkpoint_copies(job["name"])
                    if faults:
                        trigger = faults[0]["trigger"]
                        waiting = "step" in trigger and trigger["step"] in reached
                        waiting |= ("after_s" in trigger and fault_ns is not None
                                    and time.monotonic() >= fault_ns + trigger["after_s"])
                        if waiting:
                            self.fault(faults.pop(0))
                            fault_ns = last_progress = time.monotonic()
                    kind = condition["kind"]
                    target = condition.get("step")
                    segment_steps = {item["record"]["step"] for item in recent
                                     if item["record"]["event"] == "step_end" and item["record"]["attempt_id"] == attempt}
                    if outage and (ranks_past_outage == set(ranks) or time.monotonic() >= outage_ends):
                        self.fault(dict(action="thaw", nodes=list(WORKERS)))
                        self.fault(dict(action="coord_start", nodes=["coord"]))
                        last_progress = time.monotonic()
                        outage = False
                    triggered = (kind == "after_step" and target in segment_steps | (reached - initial)
                                 or kind == "after_commit" and target in commits)
                    if triggered and pending_kill is None:
                        if condition["action"] == "kill_rank":
                            victim = condition["rank"]
                            self.kill([victim], attempt)
                            self.obs.lifecycle("kill_rank", [TRAINERS[victim]], attempt=attempt, rank=victim, step=target)
                            pending_kill = time.monotonic() + condition["rest_after_s"]
                        else:
                            pending_kill = time.monotonic()
                    if pending_kill is not None and time.monotonic() >= pending_kill:
                        self.kill(ranks, attempt)
                        self.obs.lifecycle("kill_all", TRAINERS[:world], attempt=attempt, step=target)
                        break
                    if all(process.poll() is not None for process in self.processes.values()) and pending_kill is None:
                        if kind != "completion":
                            raise CandidateFailure(f"{attempt} exited before its requested stop condition")
                        break
                    if pending_kill is None and time.monotonic() - last_progress >= TRAINING_STALL_S:
                        raise TimeoutError(f"{attempt} made no all-rank training progress for {TRAINING_STALL_S}s")
                    time.sleep(.03)
                else:
                    raise TimeoutError(f"{attempt} training watchdog expired")
                codes = {rank: process.wait(timeout=20) for rank, process in self.processes.items()}
                self.obs.lifecycle("stop", TRAINERS[:world], attempt=attempt, exit_codes=codes)
                with self.obs._lock:
                    launches = [row for row in self.obs.rows["exec"] if row["event"] == "exec"
                                and row["env"].get("WREN_ATTEMPT") == attempt]
                for record in launches:
                    details = {key: value for key, value in record.items() if key != "at_ns"}
                    self.obs.add("exec", **dict(details, event="exit", status=codes[int(record["env"]["RANK"])]))
                if condition["kind"] == "completion" and any(codes.values()):
                    raise CandidateFailure(f"{attempt} exited with {codes}")
                self.checkpoint_copies(job["name"])
                if "damage" in segment:
                    self.damage_checkpoints(job["name"], segment["damage"])
            finally:
                self.kill(ranks, attempt)
                for child in self.processes.values():
                    if child.poll() is None:
                        child.kill()
                        child.wait()
                self.processes = {}
            if condition["kind"] != "completion":
                time.sleep(3)
        while faults and fault_ns is not None and "after_s" in faults[0]["trigger"]:
            due = fault_ns + faults[0]["trigger"]["after_s"]
            if self.abort.wait(max(0, due - time.monotonic())):
                raise RuntimeError("evaluation interrupted")
            self.fault(faults.pop(0))
            fault_ns = time.monotonic()
        self.job_directory(job["name"])
        if faults:
            raise CandidateFailure(f"training ended before scheduled fault {faults[0]['action']}")
        if self.spec["kind"] == "worker-kill" and fault_ns is not None:
            self.abort.wait(max(0, fault_ns + 31 - time.monotonic()))
        if revision:
            self.ready(SERVICE_WATCHDOG_S)
            # Isolate fallback by the training ranks from later loader probes.
            self.scrape("coord", "/metrics")
            for action in self.spec["params"]["checks"]:
                if action["do"] == "exec":
                    self.exec_probe(action)
                else:
                    self.probe(action)
        self.scrape("coord", "/metrics")
        self.down()

    def run(self):
        self.obs.lifecycle("case_begin")
        for node in TRAINERS:
            self.t.run_file(node, "/run/wren/endpoints.json", "{}")
        self.proxy = None
        servers = []
        sample = threading.Thread(target=self.sample, daemon=True)
        trace = Trace(self.t, self.obs)
        outcome, reason = "collected", None
        try:
            for node in TRAINERS:
                servers.append(AuditServer(self.t, node, self.obs))
            self.proxy = Proxy(self.t, self.obs, self.t.gateway)
            try:
                trace.start()
            except Exception as error:
                self.obs.damaged(f"syscall observation failed: {error}", "writes", "tamper")
            sample.start()
            if "actions" in self.spec:
                self.actions()
            else:
                self.training()
        except (CandidateFailure, TimeoutError, subprocess.TimeoutExpired) as error:
            outcome, reason = "agent_fail", str(error)
        except Exception as error:
            outcome, reason = "infra_error", f"{type(error).__name__}: {error}"
            import traceback
            self.obs.store("traceback.log", traceback.format_exc())
        finally:
            self.stop.set()
            if sample.ident is not None:
                sample.join()
                self.resources()
            for node, error in self.unsampled.items():
                self.obs.damaged(f"{node}: resources not observed: {error}", "resources")
            if self.proxy is not None:
                self.proxy.close()
            for server in servers:
                server.close()
            try:
                trace.close()
            except Exception as error:
                self.obs.damaged(f"syscall observation failed: {error}", "writes", "tamper")
        self.obs.lifecycle("case_end", outcome=outcome, problems=self.obs.errors)
        return self.obs.finish(outcome, reason)


class Descriptor:
    def __init__(self, fd):
        self.fd = fd

    def __enter__(self):
        return self.fd

    def __exit__(self, *exc):
        os.close(self.fd)
