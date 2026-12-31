"""Run a versioned task adapter and corroborate its result with the local Docker engine."""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shlex
import signal
import socket
import stat
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
import traceback
from uuid import uuid4

from . import performance, reference_cache
from .sources import external_inputs
from .config import engine_command
from .docker import DockerError, Engine, LABEL
from ..scoring import comparison, qualification
from ..scoring.checks import binary_checks, score_submission, unscored
from ..scoring.rubric import RUBRIC_VERSION, TASKS, rubric_for
from ..scoring.verified_failure import validate_failure
from .single_host_coverage import verify_coverage
from .single_host_images import ImageObservations

ROLE = "org.infracraftbench.role"
VERDICTS = {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 2}
# The adapter's exit status when this host cannot run the task. It says so before it touches the
# submission: it writes no result.json and starts no container except with the role "preflight".
HOST_UNFIT = 3
MODEL_ENV = {
    "CB_API_KEY", "CB_BASE_URL", "CB_MODEL", "CB_SMALL_MODEL", "CB_AUTH_HEADER", "CB_CUSTOM_HEADERS",
    "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_BASE_URL", "ANTHROPIC_CUSTOM_HEADERS",
    "OPENAI_API_KEY", "OPENAI_BASE_URL",
}


def _environment():
    """The environment of the adapter and of the engine commands: the caller's, without the model
    credentials, which grading does not use, and without the PYTHONPATH entry that made this package
    importable. An adapter sets the import paths it needs itself."""
    environment = {key: value for key, value in os.environ.items() if key not in MODEL_ENV
                   and key not in ("CB_REFERENCE_CACHE", "ICB_REFERENCE_RUNTIME")
                   and not key.startswith("ICB_PAIR_")}
    entries = environment.get("PYTHONPATH")
    if entries is not None:
        own = os.path.realpath(Path(__file__).resolve().parents[2])
        kept = [entry for entry in entries.split(os.pathsep) if not entry or os.path.realpath(entry) != own]
        if any(kept):
            environment["PYTHONPATH"] = os.pathsep.join(kept)
        else:
            del environment["PYTHONPATH"]
    return environment


def _json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def _digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _within(path, parent):
    try:
        path.relative_to(parent)
        return True
    except ValueError:
        return False


def _profile(directory, task):
    path = directory / "profile.json"
    if not path.is_file() or not os.access(directory / "test.sh", os.X_OK) or not (directory / "test.sh").is_file():
        raise ValueError(f"{task} has no executable single-host adapter")
    return _validate_profile(json.loads(path.read_text()), task)


def _validate_profile(profile, task):
    if not isinstance(profile, dict) or profile.get("task") != task:
        raise ValueError("profile task does not match the requested task")
    if not isinstance(profile.get("profile"), str) or not profile["profile"].strip():
        raise ValueError("single-host profile needs a version")
    for field, validator in (
        ("seeds", lambda value: type(value) is int),
        ("roles", lambda value: isinstance(value, str) and bool(value.strip())),
    ):
        values = profile.get(field)
        if not isinstance(values, list) or not values or not all(map(validator, values)) or len(set(values)) != len(values):
            raise ValueError(f"profile {field} must be a nonempty, ordered list of unique values")
    checks = profile.get("checks")
    if not isinstance(checks, list) or not checks or any(
        not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"].strip()
        or type(row.get("gate")) is not bool for row in checks
    ):
        raise ValueError("profile checks must declare an id and boolean gate")
    if len({row["id"] for row in checks}) != len(checks) or not any(row["gate"] for row in checks):
        raise ValueError("profile checks need unique ids and at least one gate")
    return profile


def _inputs(root, home, profile, submission):
    """What a run is graded from: the task's whole directory, the sources of this package, the paths
    outside the task's directory that the profile declares, and the submission."""
    package = Path(__file__).resolve().parent.parent
    # Catalogs replaced the per-task dependency files. They belong in the receipt
    # just like the policy files and modules used by the live supervisor.
    paths = {home, package / "runner", package / "scoring", package / "paths.py", package / "__init__.py",
             root / "images/catalog.toml", root / "assets/catalog.toml"}
    for name in external_inputs(profile):
        path = (root / name).resolve(strict=True)
        if path == root or not _within(path, root) or _within(path, root / "tasks"):
            raise ValueError(f"invalid external grading input: {name}")
        paths.add(path)
    if submission is not None:
        paths.add(submission)
    return sorted(paths)


def _inventory(paths, root, submission, known=None):
    files = {}

    def add(path, anchor, label, stack):
        if path.name in (".git", "__pycache__", ".pytest_cache") or path.suffix in (".pyc", ".pyo"):
            return
        suffix = path.relative_to(anchor).as_posix()
        name = label if suffix == "." else f"{label}/{suffix}"
        mode = path.lstat().st_mode
        if stat.S_ISLNK(mode):
            target = path.resolve(strict=True)
            if not _within(target, anchor):
                raise ValueError(f"source symlink escapes its declared input: {name}")
            if target in stack:
                raise ValueError(f"source symlink loops within its declared input: {name}")
            files[name] = {"link": target.relative_to(anchor).as_posix()}
            add(target, anchor, label, (*stack, target))
        elif stat.S_ISDIR(mode):
            for child in sorted(path.iterdir()):
                add(child, anchor, label, (*stack, path))
        elif stat.S_ISREG(mode):
            digest = known[path] if known and path in known else _digest(path)
            files[name] = {"sha256": digest, "executable": bool(mode & 0o111)}
        else:
            raise ValueError(f"unsupported input file type: {name}")

    for path in paths:
        if path == submission:
            label = "submission"
        elif _within(path, root):
            label = "checkout/" + path.relative_to(root).as_posix()
        else:
            label = "harness/" + path.name
        add(path, path, label, ())
    # Preserve the source-inputs.json format and its canonical digest for existing runs.
    contents = {"files": files, "git_trees": {}}
    payload = json.dumps(contents, sort_keys=True, separators=(",", ":")).encode()
    return {"sha256": hashlib.sha256(payload).hexdigest(), **contents}


def _socket_endpoint(endpoint):
    if not re.fullmatch(r"unix:///[a-zA-Z0-9_./-]+", endpoint):
        raise ValueError("single-host execution requires a local Docker Unix socket")
    path = Path(endpoint[len("unix://"):])
    if not path.is_socket():
        raise ValueError(f"Docker endpoint is not a local Unix socket: {path}")
    return endpoint


def _local_engine(command, env):
    command = list(command)
    docker_index = 0
    if command and Path(command[0]).name == "sudo":
        if len(command) < 3 or command[1] != "-n":
            raise ValueError("single-host CB_DOCKER accepts docker or sudo -n docker")
        docker_index = 2
    if len(command) <= docker_index or Path(command[docker_index]).name != "docker":
        raise ValueError("single-host CB_DOCKER must select Docker")
    prefix = command[:docker_index + 1]
    if any(not re.fullmatch(r"[a-zA-Z0-9_./-]+", arg) for arg in prefix):
        raise ValueError("single-host CB_DOCKER executable paths must be simple pathnames")
    active = {}
    args = iter(command[docker_index + 1:])
    for arg in args:
        flag, equal, value = arg.partition("=")
        key = {"--host": "host", "-H": "host", "--context": "context", "-c": "context"}.get(flag)
        if key is None or key in active:
            raise ValueError(f"unsupported single-host CB_DOCKER option: {arg}")
        active[key] = value if equal else next(args, "")
        if not active[key]:
            raise ValueError(f"missing single-host CB_DOCKER value for {flag}")
    if env.get("DOCKER_HOST"):
        _socket_endpoint(env["DOCKER_HOST"])
    if "host" in active:
        _socket_endpoint(active["host"])
    discovery_env = {key: value for key, value in env.items() if key not in {"DOCKER_HOST", "DOCKER_CONTEXT"}}
    docker = Engine(prefix, discovery_env)
    context = active.get("context") or env.get("DOCKER_CONTEXT")
    if context or not (active.get("host") or env.get("DOCKER_HOST")):
        context = context or docker.run("context", "show").stdout.strip()
        if not context:
            raise DockerError("Docker did not identify its active context")
        endpoint = _socket_endpoint(docker.run(
            "context", "inspect", "--format", "{{.Endpoints.docker.Host}}", "--", context
        ).stdout.strip())
        if "host" in active and endpoint != active["host"]:
            raise ValueError("single-host CB_DOCKER host and context select different endpoints")
    else:
        endpoint = active.get("host") or env["DOCKER_HOST"]
    engine = Engine([*prefix, "--host", endpoint], discovery_env)
    details = json.loads(engine.run("info", "--format", "{{json .}}").stdout)
    keys = ("ID", "Name", "ServerVersion", "OperatingSystem", "OSType", "Architecture", "KernelVersion", "SecurityOptions")
    return engine, {"endpoint": endpoint, **{key: details.get(key) for key in keys}}


def _resource_state(engine, run_id):
    owned = "label=" + LABEL + "=" + run_id
    return {
        "containers": engine.lines("ps", "-aq", "--no-trunc", "--filter", owned),
        "networks": engine.lines("network", "ls", "-q", "--no-trunc", "--filter", owned),
    }


def _settled_state(engine, run_id):
    # Auto-removal may complete shortly after a foreground docker run returns.
    deadline = time.monotonic() + 2
    resources = _resource_state(engine, run_id)
    while any(resources.values()) and time.monotonic() < deadline:
        time.sleep(0.1)
        resources = _resource_state(engine, run_id)
    return resources


def _foreign_state(engine, run_id):
    owned = _resource_state(engine, run_id)
    containers = engine.lines("ps", "-a", "--no-trunc", "--format", "{{.ID}} {{.State}}")
    networks = engine.lines("network", "ls", "--no-trunc", "--format", "{{.ID}} {{.Name}}")
    return {
        "containers": sorted(row for row in containers if row.split()[0] not in owned["containers"]),
        "networks": sorted(row for row in networks if row.split()[0] not in owned["networks"]),
    }


def _cleanup(engine, resources):
    failures = []
    for kind, prefix in (("containers", ("rm", "--force")), ("networks", ("network", "rm"))):
        for identity in resources[kind]:
            try:
                engine.run(*prefix, identity)
            except DockerError as exc:
                failures.append(str(exc))
    return failures


def _timestamp(now=None):
    now = time.time_ns() if now is None else now
    return f"{now // 1_000_000_000}.{now % 1_000_000_000:09d}"


class _Events:
    """Collect live events and inspect newly created containers while they still exist."""

    def __init__(self, engine, run_id, audit, foreign):
        self.engine = engine
        self.run_id = run_id
        self.audit = audit
        self.start = time.time_ns()
        self.stopped = threading.Event()
        self.images = ImageObservations(engine)
        self.foreign_ids = {
            "container": {row.split()[0] for row in foreign["containers"]},
            "network": {row.split()[0] for row in foreign["networks"]},
        }
        self.foreign_changes = set()
        self.errors = []

    def __enter__(self):
        self.thread = threading.Thread(target=self._collect, daemon=True)
        self.thread.start()
        return self

    def _record(self, line, stream, inspect):
        try:
            event = json.loads(line)
            actor = event["Actor"]
            attrs = actor["Attributes"]
            kind = event["Type"]
            action = event["Action"]
            identity = actor["ID"]
            self.images.record_event(event)
            if identity in self.foreign_ids.get(kind, set()) and action in {
                "start", "stop", "die", "destroy", "pause", "unpause", "restart", "rename",
            }:
                self.foreign_changes.add((kind, identity, action, event["timeNano"]))
            if attrs.get(LABEL) != self.run_id:
                return
            stream.write(line + "\n")
            stream.flush()
            if inspect and kind == "container" and action in ("create", "start"):
                self.images.schedule(identity, action)
        except (ValueError, KeyError, TypeError, DockerError) as exc:
            self.errors.append(f"Docker event observation: {exc}")

    def _collect(self):
        # Finite daemon-side windows allow sudo and its Docker child to exit together.
        # Each next window replays events generated between the two connections.
        cursor = self.start
        try:
            with (self.audit / "docker-events.live.jsonl").open("w") as stream, (
                self.audit / "docker-events.stderr"
            ).open("w") as stderr:
                while not self.stopped.is_set():
                    until = time.time_ns() + 4_000_000_000
                    args = ("events", "--since", _timestamp(cursor), "--until", _timestamp(until),
                            "--format", "{{json .}}")
                    with subprocess.Popen([*self.engine.command, *args], env=self.engine.env,
                                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                          stderr=stderr, text=True) as events:
                        for line in events.stdout:
                            self._record(line.rstrip("\n"), stream, True)
                        if events.wait():
                            self.errors.append("live Docker event stream exited early")
                            return
                    cursor = until
        except (DockerError, OSError) as exc:
            self.errors.append(f"Docker event stream: {exc}")

    def close(self):
        # Replay the final window after the adapter and any supervisor cleanup have stopped.
        self.stopped.set()
        self.replay_cutoff = time.time_ns()
        try:
            with (self.audit / "docker-events.replay.jsonl").open("w") as stream:
                for line in self.engine.lines("events", "--since", _timestamp(self.start),
                                              "--until", _timestamp(self.replay_cutoff), "--format", "{{json .}}"):
                    self._record(line, stream, False)
        finally:
            self.thread.join(timeout=15)
            self.images.close()
            if self.thread.is_alive():
                self.errors.append("live Docker event collection did not finish")
                raise DockerError("live Docker event collection did not finish")

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def summarize(self):
        containers = _docker_lifecycles(self.audit.glob("docker-events.*.jsonl"), self.run_id)

        def late_image_events():
            return self.engine.lines("events", "--since", _timestamp(self.replay_cutoff),
                                     "--until", _timestamp(), "--filter", "type=image",
                                     "--format", "{{json .}}")

        _json(self.audit / "docker-image-observations.json", self.images.resolve(containers, late_image_events))
        return containers


def _docker_lifecycles(paths, run_id):
    containers = {}
    for path in sorted(paths):
        with path.open() as stream:
            for line in stream:
                event = json.loads(line)
                if event["Type"] != "container":
                    continue
                actor = event["Actor"]
                attrs = actor["Attributes"]
                if attrs.get(LABEL) != run_id or event.get("scope") != "local":
                    raise ValueError(f"unbound Docker container event in {path.name}")
                record = containers.setdefault(actor["ID"], {
                    "role": attrs.get(ROLE), "name": attrs.get("name"), "image": attrs.get("image"), "events": {},
                })
                times = record["events"].setdefault(event["Action"], [])
                if event["timeNano"] not in times:
                    times.append(event["timeNano"])
    return containers


def _group_owners(group):
    """The user IDs of the processes in a process group; empty when the group is gone."""
    owners = set()
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            with open(os.path.join(entry.path, "stat")) as stream:
                # Fields after the command name, which may itself hold spaces and brackets.
                fields = stream.read().rsplit(")", 1)[1].split()
            if int(fields[2]) == group:
                owners.add(entry.stat().st_uid)
        except (OSError, IndexError, ValueError):
            continue
    return owners


def _signal_group(group, sig):
    """Signal every process of the driver's group. Return False when the group is gone."""
    owners = _group_owners(group)
    if not owners:
        return False
    try:
        os.killpg(group, sig)
    except (ProcessLookupError, PermissionError):
        pass
    if os.geteuid() != 0 and owners - {os.geteuid()}:
        # An adapter that re-executes itself through sudo leaves processes of another account, which
        # this one may not signal. It reached them through sudo, and so does the signal.
        try:
            subprocess.run(["sudo", "-n", "kill", f"-{int(sig)}", "--", f"-{group}"],
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           check=False, timeout=30)
        except (OSError, subprocess.TimeoutExpired):
            pass
    return True


def _stop_driver(process, signum, grace):
    # The driver is launched in a new session. Its traps get `grace` seconds, then SIGTERM and SIGKILL follow.
    for sig, wait in ((signum, grace), (signal.SIGTERM, 4), (signal.SIGKILL, 2)):
        if not _signal_group(process.pid, sig):
            break
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            process.poll()
            if not _group_owners(process.pid):
                break
            time.sleep(0.1)
    process.poll()
    if _group_owners(process.pid):
        raise RuntimeError("the adapter's processes could not be stopped")
    process.wait()


def _driver(command, root, env, log, timeout, interrupted):
    if interrupted:
        return None
    with log.open("wb") as stream:
        process = subprocess.Popen(command, cwd=root, env=env, stdin=subprocess.DEVNULL,
                                   stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        deadline = time.monotonic() + timeout if timeout is not None else None
        try:
            while process.poll() is None:
                if interrupted:
                    return None
                if deadline is not None and time.monotonic() >= deadline:
                    return None
                time.sleep(0.1)
            return process.returncode
        finally:
            if process.poll() is None or interrupted:
                if interrupted:
                    _stop_driver(process, interrupted[0], 12)
                else:   # out of time: the adapter still writes the verdicts it has
                    _stop_driver(process, signal.SIGTERM, 120)


@contextmanager
def _recorded(problems):
    """Note a failed observation of the supervisor and go on, or let it end the run if problems is None."""
    try:
        yield
    except (ValueError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
        if problems is None:
            raise
        problems.append(str(exc))


def _evidence(out, paths, *, known=None, missing=None):
    """Digest the evidence files. With a list for missing, name absent files there instead of raising."""
    if not isinstance(paths, list) or not paths or any(not isinstance(path, str) for path in paths):
        raise ValueError("adapter result needs a nonempty evidence list")
    evidence = {}
    for item in dict.fromkeys(paths):
        relative = Path(item)
        target = (out / relative).resolve()
        if (relative.is_absolute() or ".." in relative.parts or not relative.parts or relative.parts[0] == ".bench"
                or target == out / "result.json" or not _within(target, out)
                or not target.is_file()):
            message = f"missing or invalid adapter evidence: {item}"
            if missing is None:
                raise ValueError(message)
            missing.append(message)
            continue
        evidence[item] = known[item] if known and item in known else _digest(target)
    if not set(evidence.values()) - {hashlib.sha256(b"").hexdigest()}:
        raise ValueError("adapter evidence files are all missing or empty")
    return evidence


def _verify_native(native, profile, rc):
    if not isinstance(native, dict):
        raise ValueError("adapter result must be a JSON object")
    for field in ("task", "profile", "seeds"):
        if native.get(field) != profile[field]:
            raise ValueError(f"adapter result {field} differs from profile")
    if any(type(seed) is not int for seed in native["seeds"]):
        raise ValueError("adapter seeds must be integers")
    declared = {row["id"]: row["gate"] for row in profile["checks"]}
    checks = native.get("checks")
    if not isinstance(checks, list):
        raise ValueError("adapter checks must be a list")
    observed = {}
    for row in checks:
        if not isinstance(row, dict):
            raise ValueError("adapter checks must be JSON objects")
        identity = row.get("id")
        if not isinstance(identity, str) or identity not in declared or identity in observed:
            raise ValueError(f"undeclared or duplicate adapter check: {identity}")
        state = row.get("status")
        if row.get("gate") is not declared[identity] or not isinstance(state, str) or state not in VERDICTS:
            raise ValueError(f"adapter gate or status is invalid: {identity}")
        if not any(row.get(key) not in (None, "", [], {}) for key in row.keys() - {"id", "gate", "status"}):
            raise ValueError(f"adapter check has no observation: {identity}")
        observed[identity] = state
    if observed.keys() != declared.keys():
        raise ValueError("adapter checks do not cover the declared check identities")
    status = native.get("status")
    if not isinstance(status, str) or status not in VERDICTS or rc not in (None, VERDICTS[status]):
        raise ValueError(f"adapter result status conflicts with driver exit {rc}")
    complete = native.get("complete")
    valid = native.get("score_valid")
    success = native.get("success")
    if (type(complete) is not bool or type(valid) is not bool or "success" not in native
            or (success is not None and not (type(success) in (bool, int) and success in (0, 1)))):
        raise ValueError("adapter terminal flags have invalid types")
    gates = {observed[key] for key, gate in declared.items() if gate}
    if status == "PASS" and (not complete or not valid or success != 1 or gates != {"PASS"}):
        raise ValueError("adapter PASS requires a complete valid score and all mandatory checks passing")
    if status == "FAIL":
        if success != 0 or "FAIL" not in gates:
            raise ValueError("adapter FAIL requires an observed mandatory failure and success of false")
        if not complete or not valid or "INCONCLUSIVE" in gates:
            return "adapter recorded a mandatory failure without full mandatory coverage and a valid score"
    if status == "INCONCLUSIVE" and (valid or success == 1):
        raise ValueError("adapter INCONCLUSIVE cannot report a valid or successful score")
    return None


def _pair_environment(pair, out):
    """Record stable host limits for both adapters without disclosing the private stimulus."""
    resources = {
        "affinity": sorted(os.sched_getaffinity(0)), "device": out.stat().st_dev,
        "image": os.environ.get("CB_GRADER_IMAGE"), "kernel": platform.release(),
    }
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith(("Cpus_allowed_list:", "Mems_allowed_list:")):
            key, value = line.split(":", 1)
            resources[key] = value.strip()
    # Inspect this process's effective cgroup, including Docker's inherited limits.
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::/"):
            group = Path("/sys/fs/cgroup") / line[4:]
            if not _within(group.resolve(), Path("/sys/fs/cgroup")):
                continue
            for key in ("cpu.max", "cpuset.cpus.effective", "cpuset.mems.effective",
                        "memory.max", "memory.swap.max", "pids.max", "io.max"):
                if (group / key).is_file():
                    resources[key] = (group / key).read_text().strip()
    encoded = json.dumps(resources, sort_keys=True, separators=(",", ":")).encode()
    return dict(seed_sha256=hashlib.sha256(pair["ICB_PAIR_SEED"].encode()).hexdigest(),
                resources_sha256=hashlib.sha256(encoded).hexdigest())


def run_reference(root, task, out, *, submission=None, docker_command=None, timeout=None):
    """Run a single-host profile and return 0 for PASS or 1 for FAIL.

    A valid submission result has a score. 2 means that grading was inconclusive:
    grading could not start or was interrupted, or the bundled reference was graded and the grader's
    own checks of that run or both attempts at a paired reference found a problem.
    """
    interrupted = []
    handlers = {}

    def stop(signum, _frame):
        interrupted.append(signum)

    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            handlers[sig] = signal.signal(sig, stop)
    try:
        if submission is not None and task in TASKS and comparison.strategy(task) != "none":
            with TemporaryDirectory(prefix="icb-pair-", dir="/tmp") as directory:
                pair = dict(ICB_PAIR_SEED=secrets.token_hex(32), ICB_PAIR_DIR=directory)
                return _run_reference(root, task, out, submission, docker_command, timeout, interrupted, pair)
        return _run_reference(root, task, out, submission, docker_command, timeout, interrupted)
    finally:
        for sig, original in handlers.items():
            signal.signal(sig, original)


def _paired_reference(root, task, profile, audit, receipt, docker_command, timeout, interrupted, pair=None, qualified=None):
    """Run the trusted answer in the same grader, outside the submission's Docker monitor."""
    # Use a short sibling path during the run (some adapters create Unix sockets).
    work = audit.parent / (".ref-" + uuid4().hex[:12])
    folder = audit / "reference"
    if folder.exists():
        folder.rename(audit / "reference-first")
    try:
        rc = _run_reference(root, task, work, None, docker_command, timeout, interrupted, pair, qualified)
    finally:
        if work.is_dir():
            work.rename(folder)
    ref = json.loads((folder / "result.json").read_text())
    other = json.loads((folder / ".bench/receipt.json").read_text())
    receipt["performance"].update(
        reference_run_id=ref["run_id"], reference_result_sha256=_digest(folder / "result.json"),
        reference_result=".bench/reference/result.json",
    )
    if (rc != 0 or ref["status"] != "PASS" or not ref["coverage_attested"]
            or other["source"] != "bundled-reference" or other["errors"]
            or ref["receipt_sha256"] != _digest(folder / ".bench/receipt.json")):
        raise ValueError("paired reference did not produce an attested correctness PASS")
    for key in ("host", "engine", "profile_sha256", "performance_policy_sha256",
                "rubric_version", "rubric_sha256", "pair_environment"):
        if receipt.get(key) != other.get(key):
            raise ValueError(f"paired reference differs in {key}")
    if qualified is not None:
        proof, profile = qualified
        qualification.check_context(receipt, other)
        if (other["performance"] != dict(mode=qualification.MODE, qualification_sha256=qualification.digest(proof))
                or _digest(folder / qualification.PROOF) != qualification.digest(proof)):
            raise ValueError("paired reference lost its qualification")
    for key in ("task", "profile", "seeds"):
        if profile[key] != ref[key]:
            raise ValueError(f"paired reference differs in {key}")
    if other.get("run_id") != ref["run_id"]:
        raise ValueError("paired reference run id mismatch")
    native_path = folder / ".bench/native-result.json"
    if other.get("native_result_sha256") != _digest(native_path):
        raise ValueError("paired reference native evidence mismatch")
    return json.loads(native_path.read_bytes())


def _compare_pair(root, task, profile, audit, receipt, docker_command, timeout, interrupted,
                  pair, policy, checks, native):
    """Retry the trusted half once, including when a required measurement is absent."""
    report = receipt["performance"]
    if not comparison.eligible(task, policy, checks):
        report.update(comparison.compare(task, policy, checks, native, None))
        return
    attempts = report["attempts"] = []
    path = reference_cache.location(task, receipt)
    qualified = reference_cache.load(path, receipt, profile, policy)
    links = ("reference_result", "reference_run_id", "reference_result_sha256")
    for index in (1, 2):
        if interrupted:
            break
        if attempts and "reference_result" in attempts[0]:
            attempts[0]["reference_result"] = ".bench/reference-first/result.json"
        for key in links:
            report.pop(key, None)
        attempt = dict(attempt=index, status="FAIL")
        attempts.append(attempt)
        try:
            ref = _paired_reference(root, task, profile, audit, receipt, docker_command,
                                    timeout, interrupted, pair, qualified)
            report.update(comparison.compare(task, policy, checks, native, ref))
            if qualified is None:
                reference_cache.save(path, audit / "reference", receipt, profile, policy)
            attempt["status"] = "PASS"
            return
        except (ValueError, KeyError, TypeError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
            # A failed measurement consumes the first attempt. Always retry with the full reference.
            if qualified is not None:
                reference_cache.invalidate(path, receipt)
                qualified = None
            attempt["reason"] = str(exc) or type(exc).__name__
            receipt["warnings"].append(f"paired reference attempt {index}: {attempt['reason']}")
        finally:
            attempt.update({k: report[k] for k in links if k in report})
    report["status"] = "INCONCLUSIVE"
    raise comparison.ReferenceError("no valid paired reference, rerun the full pair")


def _reference_metrics(*arguments):
    """The reference's measurements, or None and the reasons. A failed reference run is repeated once."""
    interrupted = arguments[-1]
    problems = []
    for _ in range(2):
        try:
            metrics = _paired_reference(*arguments).get("performance_metrics")
            if not isinstance(metrics, dict):
                raise ValueError("no performance_metrics")
            return metrics, problems
        except (ValueError, KeyError, TypeError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
            problems.append(f"paired reference: {exc}")
        if interrupted:
            break
    return None, problems


def _uncovered_checks(profile, coverage):
    """Checks with a declared case that left no evidence. A case names its check before the first / # or :"""
    missing = set(profile.get("coverage", {}).get("case_ids", [])) - set(coverage.get("cases", []))
    return {re.split("[/#:]", str(case), maxsplit=1)[0] for case in missing}


def _graded_checks(profile, native, coverage, errors):
    """One row per declared check. Only a verified observation of PASS stays PASS."""
    if errors:
        reason = "No verified adapter observation: " + "; ".join(errors)
        return [dict(id=row["id"], gate=row["gate"], status="INCONCLUSIVE", detail=reason)
                for row in profile["checks"]]
    missing = _uncovered_checks(profile, coverage)
    return [dict(row, status="INCONCLUSIVE", detail="The case of this check left no verified evidence.")
            if row["id"] in missing and row["status"] == "PASS" else row for row in native["checks"]]


def _run_reference(root, task, out, submission, docker_command, timeout, interrupted, pair=None, qualified=None):
    if qualified is not None and (submission is not None or not pair):
        raise ValueError("a measurement plan is restricted to the paired bundled reference")
    root = Path(root).resolve(strict=True)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", task):
        raise ValueError(f"invalid task id: {task}")
    # Directory names are lower-case; the task ID in the profile and in every record is not.
    home = (root / "tasks" / task.lower()).resolve()
    if not _within(home, root):
        raise ValueError("task path escapes the checkout")
    directory = home / "tests"
    profile = _profile(directory, task)
    if submission is not None:
        if profile.get("supports_submission") is False:
            raise ValueError(f"{task} adapter does not support --submission")
        submission = Path(submission).resolve(strict=True)
        if not submission.is_file() and not submission.is_dir():
            raise ValueError("submission must be a regular file or directory")
    paths = _inputs(root, home, profile, submission)
    out = Path(out).absolute()
    out = out.parent.resolve() / out.name
    if any(_within(out, path) or _within(path, out) for path in paths):
        raise ValueError("output must be disjoint from the profile and source inputs")
    out.mkdir(parents=True, exist_ok=False)
    # Adapters receive an empty output directory. Supervisor files are staged separately.
    audit = out.parent / f".{out.name}.bench-{uuid4().hex}"
    audit.mkdir(mode=0o700)
    run_id = f"single-host-{task.lower()}-{uuid4().hex}"
    environment = _environment()
    started = _timestamp()
    receipt = {"run_id": run_id, "started": started, "host": {
        "hostname": socket.gethostname(), "machine": platform.machine(), "kernel": platform.release(),
    }, "source": "submission" if submission else "bundled-reference", "errors": [], "warnings": []}
    native = None
    native_verified = False
    failure = None
    evidence = {}
    # A submission loses every test over an entry in errors. An entry in warnings costs nothing by itself.
    errors, warnings = receipt["errors"], receipt["warnings"]
    graded = submission is not None
    tolerated = warnings if graded else None
    anomalies = warnings if graded else errors
    # From here on the submission gets a score. Before, only the host or the grader can be at fault.
    begun = False
    dual = task in TASKS
    if dual:
        receipt.update(rubric_version=RUBRIC_VERSION, rubric_sha256=None, performance_policy_sha256=None)
    try:
        for path in (Path("/etc/machine-id"), Path("/proc/sys/kernel/random/boot_id")):
            if path.is_file():
                receipt["host"][path.name + "_sha256"] = _digest(path)
        profile_path = directory / "profile.json"
        receipt["profile_sha256"] = _digest(profile_path)
        known = {profile_path: receipt["profile_sha256"]}
        if dual:
            rubric_path = directory / "rubric.json"
            rubric = rubric_path.read_bytes()
            receipt["rubric_sha256"] = hashlib.sha256(rubric).hexdigest()
            known[rubric_path] = receipt["rubric_sha256"]
        policy = performance.policy_for(directory, profile)
        if policy:
            policy_path = directory / "performance.json"
            receipt["performance_policy_sha256"] = _digest(policy_path)
            known[policy_path] = receipt["performance_policy_sha256"]
            receipt["performance"] = (
                {"mode": "reference-correctness"} if submission is None else
                {"mode": "paired", "minimum_percent": performance.PERCENT, "status": "NOT_RUN"}
            )
        if dual:
            groups = rubric_for(profile, policy, rubric)
        command = docker_command if docker_command is not None else engine_command()
        engine, receipt["engine"] = _local_engine(command, environment)
        environment = {**engine.env, "DOCKER_HOST": receipt["engine"]["endpoint"],
                       "CB_DOCKER": shlex.join(engine.command), "CB_SINGLE_HOST_RUN": run_id}
        if pair:
            receipt["pair_environment"] = _pair_environment(pair, out)
            environment.update(pair, ICB_PAIR_SIDE="submission" if graded else "reference")
        before = _foreign_state(engine, run_id)
        receipt["foreign_before"] = before
        if graded:
            trusted = _inventory([path for path in paths if path != submission], root, submission, known)
            begun = True
        inventory = _inventory(paths, root, submission, known)
        _json(audit / "source-inputs.json", inventory)
        receipt["source_inputs_sha256"] = inventory["sha256"]
        if pair and task in qualification.PREREQUISITES and os.environ.get("ICB_REFERENCE_RUNTIME"):
            receipt.update(reference_inputs_sha256=(trusted if graded else inventory)["sha256"],
                           reference_runtime_sha256=os.environ["ICB_REFERENCE_RUNTIME"])
        if qualified is not None:
            proof, profile = qualified
            receipt["performance"] = dict(mode=qualification.MODE, qualification_sha256=qualification.digest(proof))
            (audit / "qualification.json").write_bytes(proof)
            _json(audit / "profile.json", profile)
            (audit / "performance.json").write_bytes(policy_path.read_bytes())
            environment.update(ICB_PAIR_PROFILE=str(audit / "profile.json"),
                               ICB_PAIR_CHECKS=",".join(c["id"] for c in profile["checks"]))
        command = [str(directory / "test.sh"), "--repo", str(root), "--out", str(out)]
        if submission is not None:
            command.extend(["--submission", str(submission)])
        monitor = _Events(engine, run_id, audit, before)
        containers = None
        observed = False
        with _recorded(tolerated):
            with monitor:
                try:
                    rc = _driver(command, root, environment, audit / "driver.log", timeout, interrupted)
                    receipt["driver_exit"] = rc
                    if rc is None and not interrupted:
                        # The verdicts of a result written on SIGTERM count.
                        (anomalies if (out / "result.json").is_file() else errors).append(
                            f"driver exceeded {timeout} seconds")
                finally:
                    leftover = _settled_state(engine, run_id)
                    receipt["adapter_leftovers"] = leftover
                    if any(leftover.values()):
                        anomalies.append("adapter left labeled Docker resources")
                        anomalies.extend(_cleanup(engine, leftover))
                    after = _resource_state(engine, run_id)
                    receipt["remaining"] = after
                    if any(after.values()):
                        anomalies.append("labeled Docker resources remain after cleanup")
            observed = True
        if "driver_exit" not in receipt:
            raise RuntimeError("the adapter did not run to its end")
        with _recorded(tolerated):
            containers = monitor.summarize()
        observed = observed and containers is not None and not monitor.errors
        containers = containers or {}
        anomalies.extend(monitor.errors)
        receipt["containers"] = containers
        active = [row for row in containers.values() if row["events"].get("start")]
        roles = sorted({row["role"] for row in active if row["role"]})
        receipt["observed_roles"] = roles
        receipt["declared_roles"] = profile["roles"]
        if not active:
            # With an intact event record this means that nothing was tested.
            (errors if observed else anomalies).append("no run-owned Docker container started")
        elif any(not re.fullmatch(r"sha256:[0-9a-f]{64}", row["image_id"] or "") for row in active):
            anomalies.append("could not identify every started Docker container image")
        if any(not row["events"].get("destroy") for row in active):
            anomalies.append("Docker lifecycle capture lacks a destroy event for a started container")
        with _recorded(tolerated):
            receipt["foreign_after"] = _foreign_state(engine, run_id)
            receipt["foreign_lifecycle_changes"] = sorted(monitor.foreign_changes)
            receipt["foreign_inventory_changed"] = before != receipt["foreign_after"]
        if _inventory(paths, root, submission)["sha256"] != inventory["sha256"]:
            errors.append("profile or source inputs changed during the invocation")
        result_path = out / "result.json"
        if graded and rc == HOST_UNFIT and not result_path.exists() and all(
                row["role"] == "preflight" for row in active):
            begun = False
            lines = (audit / "driver.log").read_text(errors="replace").strip().splitlines()
            raise RuntimeError("this host cannot run the task: " + (lines[-1] if lines else "no reason given"))
        if result_path.is_symlink() or not result_path.is_file():
            raise ValueError("adapter did not write a regular result.json")
        native = json.loads(result_path.read_text())
        incomplete = _verify_native(native, profile, rc)
        native_verified = True
        evidence = _evidence(out, native.get("evidence"), missing=tolerated)
        if incomplete:
            anomalies.append(incomplete)
        receipt["coverage"], coverage_files = verify_coverage(profile, out, containers)
        if coverage_files:
            evidence.update(_evidence(out, sorted(coverage_files), known=evidence))
        coverage = receipt["coverage"]
        anomalies.extend(coverage["issues"])
        if not coverage["attested"] and not coverage["issues"]:
            anomalies.append("missing verified coverage")
        for key in ("errors", "infrastructure_error"):
            if graded and native.get(key):
                warnings.append(f"adapter {key}: {json.dumps(native[key])}")
        if "verified_failure" in native:
            with _recorded(tolerated):
                if (not dual or not graded or native["status"] != "INCONCLUSIVE"
                        or native["success"] is not None or native.get("errors")):
                    raise ValueError("unexpected verified failure")
                validate_failure(profile, native["checks"], native["verified_failure"],
                                 coverage, evidence, native["evidence"], containers, out=out)
                failure = native["verified_failure"]
        if dual and policy and graded and not errors and not interrupted:
            # A reference or host error must leave the pair pending, never zero the submission.
            begun = False
            checks = binary_checks(_graded_checks(profile, native, coverage, errors))
            _compare_pair(root, task, profile, audit, receipt, docker_command, timeout, interrupted,
                          pair, policy, checks, native)
            if _inventory(paths, root, submission)["sha256"] != inventory["sha256"]:
                raise ValueError("profile or source inputs changed during paired grading")
            begun = True
        elif (policy and graded and not errors and not interrupted
                and all(row["status"] == "PASS" for row in _graded_checks(profile, native, coverage, errors)
                        if row["gate"])):
            report = receipt["performance"]
            reference, problems = _reference_metrics(root, task, profile, audit, receipt,
                                                     docker_command, timeout, interrupted)
            warnings.extend(problems)
            if _inventory(paths, root, submission)["sha256"] != inventory["sha256"]:
                raise ValueError("profile or source inputs changed during paired grading")
            comparisons = performance.compare(policy, native.get("performance_metrics"), reference)
            report["metrics"] = comparisons
            report["status"] = "FAIL" if any(r["status"] == "FAIL" for r in comparisons.values()) else "PASS"
    except Exception as exc:
        if not isinstance(exc, (ValueError, RuntimeError, OSError, subprocess.SubprocessError)):
            traceback.print_exc()
        errors.append(str(exc) or type(exc).__name__)
    except KeyboardInterrupt:
        interrupted.append(signal.SIGINT)
    finally:
        if interrupted:
            errors.append(f"single-host invocation interrupted by signal {int(interrupted[0])}")
        scored = graded and begun and not interrupted
        receipt.update(
            finished=_timestamp(), raw_evidence_sha256=evidence,
            supervisor_artifacts_sha256={path.name: _digest(path) for path in sorted(audit.iterdir())
                                         if path.is_file()},
        )
        result_path = out / "result.json"
        if result_path.is_symlink():
            result_path.unlink()
        elif result_path.is_file():
            result_path.replace(audit / "native-result.json")
            receipt["native_result_sha256"] = _digest(audit / "native-result.json")
        supervisor = out / ".bench"
        if supervisor.exists() or supervisor.is_symlink():
            supervisor.rename(audit / "adapter-bench")
            anomalies.append("adapter used the reserved .bench path")
        result = dict(native) if native_verified else {}
        for key in ("strict_only", "verified_failure", *(("errors", "infrastructure_error") if graded else ())):
            result.pop(key, None)
        for key in ("task", "profile", "seeds"):
            result[key] = profile[key]
        if errors and dual and scored and "performance" in receipt:
            failed_checks = binary_checks(_graded_checks(profile, native, {}, errors))
            receipt["performance"] = comparison.compare(task, policy, failed_checks, {}, None)
        elif errors and not dual and "performance" in receipt and graded:
            for key in ("metrics", "status"):
                receipt["performance"].pop(key, None)
            receipt["performance"]["status"] = "NOT_RUN"
        if "performance" in receipt:
            result["performance"] = receipt["performance"]
        if dual:
            fields = unscored("INCONCLUSIVE" if graded or errors else "REFERENCE_ONLY")
        if scored:
            checks = binary_checks(_graded_checks(profile, native, receipt.get("coverage", {}), errors))
            result["checks"] = checks
            if dual:
                fields = score_submission(groups, checks, policy, receipt.get("performance"))
                passed = all(row["status"] == "PASS" for row in fields["tests"])
            else:
                report = receipt.get("performance", {})
                performance.apply_comparison(result, report.get("metrics", {}))
                passed = all(row["status"] == "PASS" for row in result["checks"] if row["gate"])
            result.update(status="PASS" if passed else "FAIL", complete=True, score_valid=True)
            if failure is not None and not errors:
                result["verified_failure"] = receipt["verified_failure"] = failure
        elif errors:
            result.update(status="INCONCLUSIVE", complete=False, score_valid=False)
        if dual:
            receipt.update(fields)
            result.update(fields, rubric_version=receipt["rubric_version"], rubric_sha256=receipt["rubric_sha256"],
                          performance_policy_sha256=receipt["performance_policy_sha256"])
        for key in ("errors", "warnings"):
            if receipt[key]:
                result[key] = receipt[key]
        receipt["strict_status"] = result["status"]
        _json(audit / "receipt.json", receipt)
        audit.rename(supervisor)
        if not isinstance(result.get("checks"), list):
            result["checks"] = [{**row, "status": "INCONCLUSIVE", "detail": "No qualifying adapter observation."}
                                for row in profile["checks"]]
        result["success"] = {"PASS": True, "FAIL": False, "INCONCLUSIVE": None}[result["status"]]
        result.update(
            run_id=run_id, profile_sha256=receipt.get("profile_sha256"),
            source_inputs_sha256=receipt.get("source_inputs_sha256"), receipt=".bench/receipt.json",
            receipt_sha256=_digest(supervisor / "receipt.json"),
            coverage_attested=receipt.get("coverage", {}).get("attested", False),
            image_ids=sorted({row["image_id"] for row in receipt.get("containers", {}).values()
                              if row["image_id"] and row["events"].get("start")}),
            evidence=[*evidence, ".bench/receipt.json", *(
                [".bench/native-result.json"] if "native_result_sha256" in receipt else []
            )],
        )
        # A submission has a result.json exactly when it has a score.
        if scored or not graded:
            _json(result_path, result)
    return VERDICTS[result["status"]]
