"""Host-local development driver of F3-D2 (protocol f3-d2-driver-v1, grading/DRIVER.md).

    driver --request REQUEST.json --submission BASE --out CAPTURE_DIR \\
           --canonical-workload ORACLE_DIR --runtime-lock LOCK.json --dataset CORPUS

It deploys the submission once per requested case on a sandboxed node (sandbox.py), runs the real
CLI, delivers every fault at an observed phase and writes raw observations to capture.json. It
never judges a case. What this driver can and cannot attest on a host without root is stated in
tasks/f3-d2/README.md; a case it cannot observe is reported as infra_error with the reason.

Environment: CB_F3_RUNTIME (directory with bin/proot, bin/idfs and venv/), CB_F3_PARALLEL (cases
at a time, default 4), CB_F3_CASES (comma-separated case ids to run; the others are reported as
infra_error "not selected"), CB_F3_WORK (scratch directory, default next to CAPTURE_DIR).
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import os
import re
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.request

from . import assets as runtime_assets
from .observe import (AuditCollector, ERRNO, OperationLog, ProcessLog, Workers, checkpoint_entries, command_line,
                      logical_path, movers, process_state, sha256_file, start_ticks, still_running)
from .sandbox import Assets, Sandbox, Shared

SHARDS = ("model.safetensors", "optim.safetensors", "extra.json")
MUTATING = ["create", "mkdir", "write", "fsync", "rename", "unlink", "rmdir", "truncate"]
SHARD_GATE = dict(ops=["write"], path_substr="/", when="after")
RESERVE_BYTES = 8 << 20            # left free by the disk-full fault for the failure's own metadata
NO_WORKER_SECONDS = 150            # an unfinished job without a training process for this long has stalled
NO_AUDIT_SECONDS = 600             # so has one whose worker reports nothing for this long
NEVER = 2**62


class InfraError(Exception):
    """The driver could not provision or observe something; never a verdict on the submission."""


class AgentFailure(Exception):
    """A healthy environment, but the submission did not do what the case needs to proceed."""


def now() -> int:
    return time.monotonic_ns()


def decoded(body: bytes):
    """The JSON value of an HTTP body, or its text when it is not JSON. NaN and infinities are not JSON."""
    def finite(text: str) -> float:
        value = float(text)
        if value in (float("inf"), float("-inf")) or value != value:
            raise ValueError("not a finite number: " + text)
        return value
    try:
        return json.loads(body, parse_constant=finite, parse_float=finite)
    except (ValueError, RecursionError):
        return body.decode(errors="replace")


def done(action) -> bool:
    """Run one clean-up step of the driver; a failure is logged and costs no evidence."""
    try:
        action()
        return True
    except Exception:
        traceback.print_exc()
        return False


def stop_platform(node: "Node") -> dict:
    answer = node.sandbox.run(["/opt/app/deploy.sh", "stop"], timeout=120, label="stop")
    # Wait for the tracer to reap an exited process, just as in the deployment probes.
    patience = time.monotonic() + 5.0
    while (remaining := node.sandbox.sut_pids()) and time.monotonic() < patience:
        time.sleep(0.1)
    return {"exit_code": answer["exit_code"], "remaining_pids": remaining}


def runner_identity(node: "Node", status: dict | None) -> dict | None:
    pid = (status or {}).get("runner_pid")
    if type(pid) is not int or pid not in node.sandbox.sut_pids():
        return None
    identity = {"pid": pid, "start_time_ticks": start_ticks(pid)}
    return identity if identity["start_time_ticks"] is not None and still_running(identity) else None


def verify_checkpoint(directory: Path, job_id: str, step: int) -> str | None:
    """Independent validation of durable bytes; returns the manifest's attempt_id when everything matches."""
    try:
        manifest = json.loads((directory / "manifest.json").read_text())
        if manifest["job_id"] != job_id or manifest["step"] != step or manifest["format"] != "f3-checkpoint-v1":
            return None
        if sorted(row["path"] for row in manifest["files"]) != sorted(SHARDS):
            return None
        for row in manifest["files"]:
            path = directory / row["path"]
            if path.is_symlink() or path.stat().st_size != row["bytes"] or sha256_file(path) != row["sha256"]:
                return None
        return manifest["attempt_id"]
    except (OSError, ValueError, KeyError, TypeError):
        return None


class Run:
    """State shared by all cases of one driver invocation."""

    def __init__(self, args, request: dict):
        runtime = Path(os.environ.get("CB_F3_RUNTIME", "")).resolve()
        if not (runtime / "bin/proot").is_file() or not (runtime / "bin/idfs").is_file() or not (runtime / "venv/bin/python").exists():
            raise InfraError("CB_F3_RUNTIME must name a directory with bin/proot, bin/idfs and venv/")
        self.request, self.capture = request, args.out.resolve()
        self.work = Path(os.environ.get("CB_F3_WORK") or self.capture.parent / "driver-work").resolve()
        token = hashlib.sha256(request["nonce"].encode()).hexdigest()[:8]
        self.short = Path(os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}") / "cbf3" / token
        for path in (self.work, self.short):
            shutil.rmtree(path, ignore_errors=True)
            path.mkdir(parents=True)
        self.assets = Assets(proot=runtime / "bin/proot", idfs=runtime / "bin/idfs", venv=runtime / "venv",
                             workload=args.canonical_workload.resolve(), corpus=args.dataset.resolve(),
                             lock=args.runtime_lock.resolve())
        self.runtime = runtime
        self.submission = self.work / "submission"
        shutil.copytree(args.submission, self.submission, ignore=shutil.ignore_patterns(".git", "__pycache__"))
        self.limits = request.get("resource_limits", {"cpus": 2, "memory_bytes": 8 << 30})
        self.shared: Shared | None = None
        self.lock = threading.Lock()
        self.tamper: list[dict] = []
        self.resources = {"memory_peak_bytes": 0, "memory_oom_kills": 0, "cpu_max_quota": 0, "cpu_max_period": 100000,
                          "data_peak_bytes": 0, "tmp_peak_bytes": 0}
        self.writes: set[str] = set()
        self.escaped: set[int] = set()
        self.isolated = True
        self.unobserved: set[str] = set()       # nodes whose resource, path and audit records were lost
        self.workload_hashes = {p.name: sha256_file(p) for p in sorted(self.assets.workload.glob("*.py"))}
        self.build_exit_code: int | None = None

    def build(self) -> None:
        """deploy.sh build runs once in a writable copy; every case then mounts the result read-only."""
        builder = Shared(self.assets, self.submission, self.work / "build", self.short / "b")
        builder.start()
        node = Sandbox(builder, "build", cpus=self.limits["cpus"], memory_bytes=self.limits["memory_bytes"],
                       data_bytes=32 << 30)
        mounted = builder.volumes["app"].mount
        try:
            node.start()
            # The build needs a writable tree: bind the copy itself instead of its read-only mount.
            builder.volumes["app"].mount = self.submission
            result = node.run(["/opt/app/deploy.sh", "build"], timeout=1800, label="build")
            self.build_exit_code = result["exit_code"]
            (self.capture / "build.log").write_text(result["stdout"] + result["stderr"])
        finally:
            node.stop()
            builder.volumes["app"].mount = mounted
            builder.stop()
            node.cleanup()

    def absorb(self, node: "Node") -> None:
        with self.lock:
            sample = node.resource_peaks()
            for key in ("memory_peak_bytes", "memory_oom_kills", "data_peak_bytes", "tmp_peak_bytes", "cpu_max_quota"):
                self.resources[key] = max(self.resources[key], sample.get(key, 0))
            self.resources["cpu_max_period"] = sample.get("cpu_max_period", 100000)
            self.tamper += node.audit.rejected
            self.writes |= node.written_paths()
            self.escaped |= node.escaped
            self.isolated &= node.limits_applied

    def close(self, node: "Node") -> None:
        """Stop a node and take over what its observers recorded; a retried node replaces the first one."""
        done(node.stop)
        base = node.name.removesuffix("-retry")
        (self.unobserved.discard if done(lambda: self.absorb(node)) else self.unobserved.add)(base)
        if not os.environ.get("CB_F3_KEEP"):
            done(node.sandbox.cleanup)


class Node:
    """A deployed node with its observers."""

    def __init__(self, run: Run, name: str):
        self.run, self.name = run, name
        self.sandbox = Sandbox(run.shared, name, cpus=run.limits["cpus"], memory_bytes=run.limits["memory_bytes"],
                               data_bytes=32 << 30)
        self.capture = run.capture / "cases" / name
        self.api_url: str | None = None
        self.deployment: dict = {}
        self.job_id: str | None = None
        self.commits: list[dict] = []
        self.finals: list[dict] = []
        self.escaped: set[int] = set()
        self.seen_pids: set[int] = set()
        self.peaks = {"data_peak_bytes": 0, "tmp_peak_bytes": 0}
        self.accounting: dict = {}             # the slice's counters, read while it still exists
        self.limits_applied = False
        self.stopping = False
        self.daemons: list[subprocess.Popen] = []
        self.lock = threading.Lock()

    # ------------------------------------------------------------ lifecycle
    def start(self) -> None:
        self.capture.mkdir(parents=True, exist_ok=True)
        self.sandbox.start()
        interpreter = self.run.assets.interpreter
        self.workers = Workers(interpreter, "site-packages/torch/", self.sandbox.data.mount)
        self.audit = AuditCollector(self.sandbox.idd / "audit.sock", self.capture / "audit.jsonl", self.workers)
        self.oplog = OperationLog(self.sandbox.data.oplog, self.on_durable)
        self.proclog = ProcessLog()
        resources = self.sandbox.resources()
        self.limits_applied = (resources["cpu_max_quota"] / resources["cpu_max_period"] <= self.run.limits["cpus"]
                               and (self.sandbox.cgroup / "memory.max").read_text().strip() == str(self.run.limits["memory_bytes"]))
        threading.Thread(target=self.watch, daemon=True).start()

    def watch(self) -> None:
        """Register workers as they appear, notice processes that leave the slice, sample volume usage."""
        tick = 0
        while not self.stopping:
            for pid in self.sandbox.sut_pids():
                self.seen_pids.add(pid)
                self.workers.observe(pid)
            self.workers.live()
            tick += 1
            if tick % 50 == 0:
                slice_name = self.sandbox.slice
                for pid in list(self.seen_pids):
                    try:
                        if slice_name not in Path(f"/proc/{pid}/cgroup").read_text():
                            if process_state(pid) is not None and command_line(pid):
                                self.escaped.add(pid)
                    except OSError:
                        self.seen_pids.discard(pid)
                try:
                    stats = self.sandbox.data.call("GET", "/stats", timeout=5)
                    self.peaks["data_peak_bytes"] = max(self.peaks["data_peak_bytes"],
                                                        stats["usage_bytes"] + stats["dirty_bytes"])
                except (OSError, RuntimeError, KeyError, ValueError):
                    pass
                try:
                    used = sum(p.stat().st_size for p in self.sandbox.tmp.rglob("*") if p.is_file() and not p.is_symlink())
                    self.peaks["tmp_peak_bytes"] = max(self.peaks["tmp_peak_bytes"], used)
                except OSError:
                    pass                     # a temporary file was removed between the listing and its stat
            time.sleep(0.02)

    def stop(self) -> None:
        self.stopping = True
        try:
            self.sandbox.run(["/opt/app/deploy.sh", "stop"], timeout=60, label="stop")
        except Exception:
            pass
        self.accounting = self.sandbox.resources()
        self.sandbox.stop()
        for daemon in self.daemons:
            try:
                daemon.wait(timeout=10)
            except subprocess.TimeoutExpired:
                daemon.kill()
        self.audit.close()
        self.oplog.stop()
        self.proclog.stopping = True

    def diagnostics(self) -> None:
        """Keep what the platform logged on its data volume when a case did not complete.

        Read through the mount: bytes the platform never flushed exist nowhere else and are gone
        once the volume is unmounted. Nothing in this directory is evidence.
        """
        target = self.capture / "diagnostics"
        mount = self.sandbox.data.mount
        try:
            # A gate may still hold an operation of the node, and with it the kernel's lock on that
            # operation's directory: the walk below would wait for it for ever.
            self.ungate()
        except (OSError, RuntimeError):
            pass
        try:
            for path in sorted(mount.rglob("*")):
                relative = path.relative_to(mount)
                if "ckpt" in relative.parts[:1] or not path.is_file() or path.stat().st_size > 16 << 20:
                    continue
                if path.suffix in (".log", ".json", ".txt", ".pid") or path.name.endswith(".log"):
                    (target / relative).parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(path, target / relative)
            listing = subprocess.run(["ls", "-laR", str(mount / "ckpt")], capture_output=True, text=True, timeout=30)
            target.mkdir(parents=True, exist_ok=True)
            (target / "ckpt-listing.txt").write_text(listing.stdout)
        except (OSError, subprocess.SubprocessError) as error:
            target.mkdir(parents=True, exist_ok=True)
            (target / "error.txt").write_text(str(error))

    def resource_peaks(self) -> dict:
        return {**(self.accounting or self.sandbox.resources()), **self.peaks}

    def written_paths(self) -> set[str]:
        paths = {"/data" + r["path"] for r in self.oplog.records.items
                 if r["op"] in ("create", "mkdir", "write", "rename", "truncate") and r.get("errno") == 0
                 and r.get("pid") != os.getpid()}
        paths |= {"/data" + r["to"] for r in self.oplog.records.items if r["op"] == "rename" and r.get("errno") == 0}
        paths |= {"/tmp/" + p.relative_to(self.sandbox.tmp).as_posix() for p in self.sandbox.tmp.rglob("*")}
        allowed = {"usr", "etc", "proc", "sys", "dev", "tmp", "data", "opt", "datasets", "run", "var", "home",
                   "bin", "sbin", "lib", "lib64"}
        for path in self.sandbox.rootfs.rglob("*"):
            relative = path.relative_to(self.sandbox.rootfs)
            if path in self.sandbox.placeholders:
                continue
            if relative.parts[0] not in allowed or (path.is_file() and not path.is_symlink()):
                paths.add("/" + relative.as_posix())   # something was created outside every writable mount
        return paths

    # -------------------------------------------------------------- commands
    def deploy(self, label: str = "start") -> dict:
        log = self.capture / f"proot-{label}-{len(self.daemons)}.log"
        self.proclog.add(log)
        self.daemons.append(self.sandbox.spawn(["/opt/app/deploy.sh", "start"], log, label=label))
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            status = self.status()
            if status and status.get("ready") and status.get("api_url") and status.get("runner_pid"):
                self.deployment, self.api_url = status, status["api_url"]
                return status
            time.sleep(0.3)
        raise AgentFailure("deploy.sh start did not reach readiness within 120 s")

    def status(self) -> dict | None:
        result = self.sandbox.run(["/opt/app/deploy.sh", "status"], timeout=60, label="status")
        try:
            value = json.loads(result["stdout"]) if result["exit_code"] == 0 else None
        except (ValueError, RecursionError):
            return None
        return value if isinstance(value, dict) else None

    def cli(self, *arguments: str, timeout: float = 120) -> dict:
        result = self.sandbox.run(["/opt/app/codebase/trainctl", *arguments], timeout=timeout, label="cli",
                                  extra_env={"TRAIN_API_URL": self.api_url or ""})
        return result

    def http(self, path: str, method: str = "GET", timeout: float = 10):
        """(status, parsed JSON or text) of the read-only API; (None, None) when it does not answer."""
        if not self.api_url:
            return None, None
        request = urllib.request.Request(self.api_url + path, method=method, data=b"{}" if method != "GET" else None)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                body, status = response.read(), response.status
        except urllib.error.HTTPError as error:
            body, status = error.read(), error.code
        except (OSError, ValueError, http.client.HTTPException):
            return None, None                         # no answer, or one that is not HTTP
        return status, decoded(body)

    def get(self, path: str, attempts: int = 20):
        """A GET that must succeed (the runner may be restarting for a moment)."""
        deadline = time.monotonic() + 120
        for _ in range(attempts):
            if time.monotonic() > deadline:
                break
            status, body = self.http(path)
            if status == 200:
                return body
            time.sleep(0.5)
            refreshed = self.status()
            if refreshed and refreshed.get("api_url"):
                self.api_url = refreshed["api_url"]
        raise AgentFailure(f"read-only API does not answer GET {path}")

    # ------------------------------------------------------------- snapshots
    def backing(self, volume_path: str) -> Path:
        return self.sandbox.data.backing / volume_path.lstrip("/")

    def on_durable(self, entry: dict) -> None:
        """Copy a publication out of the volume the moment its directory entry is durable."""
        source = self.backing(entry["volume_path"])
        target = self.capture / "snapshots" / f"{entry['step']}-{entry['publish_seq']}"
        try:
            shutil.copytree(source, target)
        except OSError as error:
            entry["snapshot_error"] = str(error)
            target.mkdir(parents=True, exist_ok=True)
        entry["snapshot"] = target.relative_to(self.run.capture).as_posix()
        entry["sut_path"] = "/data" + entry["volume_path"]
        try:
            entry["attempt_id"] = json.loads((target / "manifest.json").read_text())["attempt_id"]
        except (OSError, ValueError, KeyError, TypeError):
            entry["attempt_id"] = None                # unreadable, not JSON, or JSON that is not the documented object
        with self.lock:
            self.commits.append(entry)

    # ----------------------------------------------------------------- gates
    def gate(self, **body) -> None:
        self.sandbox.data.call("POST", "/block", body)

    def ungate(self) -> None:
        self.sandbox.data.call("POST", "/unblock", {})

    def freeze(self, frozen: bool) -> None:
        """Stop or continue every process of the node (cgroup v2 freezer); a signal would be undone
        by the tracer that provides the path namespace."""
        try:
            (self.sandbox.cgroup / "cgroup.freeze").write_text("1" if frozen else "0")
        except OSError as error:
            raise InfraError(f"cannot {'freeze' if frozen else 'thaw'} the node: {error}") from error
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            events = dict(line.split() for line in (self.sandbox.cgroup / "cgroup.events").read_text().splitlines())
            if events.get("frozen") == ("1" if frozen else "0"):
                return
            time.sleep(0.005)
        raise InfraError("the node's cgroup did not change its frozen state")

    def kill(self, pid: int, release=None) -> dict:
        """SIGKILL one process and wait for the tracer's report of how it ended.

        release lets the process go once the signal is pending: a process that is held in a gated
        volume operation or in a frozen cgroup cannot die before it is released.
        """
        index = len(self.proclog.ends.items)
        try:
            os.kill(pid, signal.SIGKILL)
            result = 0
        except OSError as error:
            result = error.errno
        at_ns = now()
        if release is not None:
            release()
        ended = self.proclog.ends.wait(lambda e: e["pid"] == pid, 20, index)
        observed = ended[1]["signal"] if ended is not None else None
        return {"signal": int(signal.SIGKILL), "syscall_result": result, "wait_status_signal": observed,
                "at_ns": at_ns, "pid": pid}


class Case:
    """One requested scenario on one node."""

    def __init__(self, node: Node, plan: dict, request: dict):
        self.node, self.plan, self.request = node, plan, request
        self.history: list[dict] = []
        self.views: list[dict] = []
        self.view_errors: list[dict] = []
        self.listed: dict[int, list[int]] = {}
        self.listings: list[dict] = []
        self.faults: list[dict] = []
        self.operations: list[dict] = []
        self.extra: dict = {}
        self.unusable: dict[str, str] = {}       # evidence field -> why the platform's answer cannot fill it
        self.fault_targets: list[dict] = []
        self.verified: dict[tuple, bool] = {}
        self.polling = False
        self.job_id = ""
        self.secondary: str | None = None
        self.last_status = None
        self.idle_since: int | None = None
        self.progress_ns = now()                 # start of the current wait for progress
        self.history_lock = threading.Lock()
        self.status_lock = threading.Lock()
        self.view_lock = threading.Lock()        # a view and a byte flip never interleave

    # ------------------------------------------------------------- observing
    def stalled(self) -> str | None:
        """Why the unfinished job can make no further progress, or None while it still may.

        A healthy platform restarts a lost worker within 30 s and a step takes seconds, so a job
        that has no training process, or whose worker reports nothing, for minutes is not waited
        for until the case timeout.
        """
        current = now()
        if self.node.workers.live(self.job_id):
            self.idle_since = None
        elif self.idle_since is None:
            self.idle_since = current
        elif current - self.idle_since > NO_WORKER_SECONDS * 1e9:
            return f"the job has had no training process for {NO_WORKER_SECONDS} s"
        records = self.node.audit.records.items
        last = max(records[-1]["at_ns"] if records else 0, self.progress_ns)
        if current - last > NO_AUDIT_SECONDS * 1e9:
            return f"the worker has reported nothing for {NO_AUDIT_SECONDS} s"
        return None

    def audit_wait(self, event: str, step: int | None, timeout: float, after_ns: int = 0) -> dict:
        deadline, scanned = time.monotonic() + timeout, {"next": 0}
        while True:
            found = self.node.audit.records.wait(
                lambda row: row["record"]["event"] == event and (step is None or row["record"].get("step") == step)
                and row["at_ns"] >= after_ns, 2.0, scanned["next"], scanned)
            if found is not None:
                return found[1]
            reason = self.stalled()
            if reason or time.monotonic() > deadline:
                raise AgentFailure(f"no audit {event} for step {step}: " + (reason or f"timeout of {timeout:.0f} s"))

    def note(self, body) -> None:
        """Record a status of the case job whenever its state or attempt differs from the last one."""
        if not isinstance(body, dict) or body.get("job_id") != self.job_id:
            return
        with self.history_lock:
            key = (body.get("state"), body.get("attempt_id"))
            if key != self.last_status:
                self.last_status = key
                self.history.append({"at_ns": now(), "value": body,
                                     "live_worker_pids": self.node.workers.live(self.job_id)})

    def query(self, job_id: str | None = None) -> tuple[int, int | None, object]:
        """(the instant the query was sent, status, body) of one status query."""
        if (job_id or self.job_id) != self.job_id:
            sent = now()
            return (sent, *self.node.http("/api/v1/jobs/" + job_id))
        # Several threads ask for the state of the case job. One query at a time, noted before the next
        # is sent: otherwise an answer that was produced earlier can be noted later, and the history
        # would show a transition (SUCCEEDED back to RUNNING) that the platform never made.
        with self.status_lock:
            sent = now()                              # here, not before the wait for the lock
            status, body = self.node.http("/api/v1/jobs/" + self.job_id)
            if status == 200:
                self.note(body)
        return sent, status, body

    def job_status(self, job_id: str | None = None):
        return self.query(job_id)[1:]

    def poll_status(self) -> None:
        while self.polling:
            self.job_status()
            time.sleep(0.1)

    def poll_views(self) -> None:
        tick = 0
        while self.polling:
            self.quick_view()
            if tick % 20 == 0:               # every 10 s: a CLI call costs a process start inside the node
                self.full_view()
            tick += 1
            time.sleep(0.5)

    def view_problem(self, reason: str) -> None:
        """A checkpoint listing that was asked for and not answered usably. Such an attempt is no
        comparable sample, but it is an observation: without it a platform whose listing never
        works would look like one the driver never asked."""
        if len(self.view_errors) < 50:
            self.view_errors.append({"at_ns": now(), "reason": reason})

    def quick_view(self) -> None:
        requested = now()
        status, body = self.node.http(f"/api/v1/jobs/{self.job_id}/checkpoints")
        if status == 200 and isinstance(body, dict):
            stamp = now()
            try:
                steps = [item["step"] for item in body["items"]]
                for step in steps:
                    self.listed.setdefault(step, []).append(stamp)
                self.listings.append({"requested_ns": requested, "at_ns": stamp, "steps": steps})
            except (KeyError, TypeError):
                self.view_problem("the API checkpoint listing was not the documented JSON")

    def invalid_steps(self) -> list[int]:
        """Committed-looking directories of the job whose durable bytes do not validate right now."""
        parent = self.node.backing(f"/ckpt/{self.job_id}")
        invalid = []
        if parent.is_dir():
            for entry in os.scandir(parent):
                if not entry.name.isdigit() or not entry.is_dir(follow_symlinks=False):
                    continue
                directory = Path(entry.path)
                try:
                    mark = tuple((s.st_ino, s.st_size, s.st_mtime_ns) for s in
                                 (os.stat(directory / n) for n in ("manifest.json", *SHARDS)))
                except OSError:
                    invalid.append(int(entry.name))
                    continue
                key = (int(entry.name), mark)
                if key not in self.verified:
                    self.verified[key] = verify_checkpoint(directory, self.job_id, int(entry.name)) is not None
                if not self.verified[key]:
                    invalid.append(int(entry.name))
        return sorted(invalid)

    def full_view(self) -> None:
        """One CLI listing bracketed by two identical API listings, so that a commit in between is not
        mistaken for a disagreement."""
        path = f"/api/v1/jobs/{self.job_id}/checkpoints"
        with self.view_lock:
            status, before = self.node.http(path)
            if status != 200:
                self.view_problem(f"the API checkpoint listing answered {status}")
                return
            cli = self.node.cli("checkpoints", self.job_id, "--json")
            stamp = now()
            invalid = self.invalid_steps()
            status, after = self.node.http(path)
        if status != 200:
            self.view_problem(f"the API checkpoint listing answered {status}")
            return
        if cli["exit_code"] != 0:
            self.view_problem(f"trainctl checkpoints exited {cli['exit_code']}")
            return
        if before != after:
            return                      # a commit in between: not comparable, and nobody's fault
        try:
            cli_steps = [item["step"] for item in json.loads(cli["stdout"])["items"]]
            http_steps = [item["step"] for item in after["items"]]
        except (ValueError, KeyError, TypeError):
            self.view_problem("a checkpoint listing was not the documented JSON")
            return
        self.views.append({"at_ns": stamp, "cli_steps": cli_steps, "http_steps": http_steps, "invalid_steps": invalid})

    def wait_state(self, states: tuple[str, ...], timeout: float) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            status, body = self.job_status()
            if status == 200 and isinstance(body, dict) and body.get("state") in states:
                return body
            reason = self.stalled()
            if reason:
                raise AgentFailure(f"job did not reach {'/'.join(states)}: {reason}")
            time.sleep(0.3)
        raise AgentFailure(f"job did not reach {'/'.join(states)} within {timeout:.0f} s")

    def worker(self, timeout: float = 120, after_ns: int = 0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for entry in reversed(self.node.workers.attempts):
                if entry["job_id"] == self.job_id and entry["start_ns"] >= after_ns and entry["end_ns"] is None:
                    return entry
            time.sleep(0.01)
        raise AgentFailure(f"no training worker process within {timeout:.0f} s")

    # ---------------------------------------------------------------- submit
    @staticmethod
    def accepted_id(result: dict) -> str:
        if result["exit_code"] != 0:
            raise AgentFailure("valid job rejected: " + result["stderr"][-300:])
        try:
            job_id = json.loads(result["stdout"])["job_id"]
        except (ValueError, KeyError, TypeError) as error:
            raise AgentFailure("submit did not return a job_id") from error
        if not isinstance(job_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", job_id):
            raise AgentFailure("submit returned an invalid job_id")
        return job_id

    def submit(self, job: dict) -> dict:
        """Sample the first real Job response without assuming a PENDING dwell time."""
        (self.node.sandbox.tmp / "job.json").write_text(json.dumps(job))
        result = self.node.cli("submit", "/tmp/job.json", "--json")
        self.job_id = self.node.job_id = self.accepted_id(result)
        patience = time.monotonic() + 20
        while True:
            status, _ = self.job_status()
            if self.history:
                break
            if status in (200, 404) or time.monotonic() > patience:
                raise AgentFailure("the acknowledged job cannot be queried by its id")
            time.sleep(0.2)
        self.polling = True
        threading.Thread(target=self.poll_status, daemon=True).start()
        threading.Thread(target=self.poll_views, daemon=True).start()
        return {"exit_code": result["exit_code"], "stdout": result["stdout"], "stderr": result["stderr"]}

    # ---------------------------------------------------------------- faults
    def target_pid(self, target: str) -> int:
        if target == "worker":
            return self.worker(timeout=60)["pid"]
        status = self.node.status()
        if not status or not status.get("runner_pid"):
            raise AgentFailure("deploy.sh status names no runner")
        return int(status["runner_pid"])

    def kill_fault(self, fault: dict) -> None:
        """Deliver SIGKILL at an observed phase of the trigger step.

        initialization  the worker process exists and has not begun a training step
        step_compute    step_begin(T) accepted, step_end(T) not yet
        between_steps   step_end(T) accepted and step_begin(T+1) just accepted: the step boundary
        publication     the first write into a shard of checkpoint T
        after_commit    the flush of the job directory that made checkpoint T durable
                        or the moment T is seen durable if the flush is named otherwise
        the others      a real operation on the data volume, held by a gate while the signal is sent
        """
        phase, target, trigger = fault["phase"], fault["target"], fault["trigger_step"]
        job_dir = f"/ckpt/{self.job_id}"
        committed = dict(ops=["fsyncdir"], path_substr=job_dir, exact=True)      # publication is durable
        gates = {
            "before_checkpoint": dict(ops=["create", "mkdir", "write"], path_substr=job_dir + "/", when="before"),
            "shard_write": dict(ops=["write"], path_substr=job_dir + "/", when="after", nth=2),
            "shard_fsync": dict(ops=["fsync"], path_substr=job_dir + "/", path_not_substr="manifest", when="before"),
            "manifest_publish": dict(ops=["rename"], path_substr=job_dir + "/", when="before"),
            "publication": SHARD_GATE,
            "after_commit": dict(ops=["fsyncdir"], path_substr=job_dir, exact=True, when="after"),
            "runner_metadata": dict(ops=["create", "write", "fsync", "rename"], path_substr="/",
                                    path_not_substr="/ckpt/", when="before", prior=committed),
            "retention": dict(ops=["unlink", "rmdir", "rename"], path_substr=job_dir + "/", when="after",
                              prior=committed),
        }
        gated = phase in gates
        if phase == "initialization":
            worker = self.worker(timeout=120)
            reported = [r["record"]["event"] for r in self.node.audit.records.items if r["pid"] == worker["pid"]]
            if "step_begin" in reported:
                raise InfraError("the worker had already begun a step; initialization was missed")
            witness = {"kind": "process", "pid": worker["pid"], "start_time_ticks": worker["start_time_ticks"],
                       "argv": worker["argv"], "audit_events_before_kill": reported}
            pid = worker["pid"] if target == "worker" else self.target_pid(target)
        else:
            # deploy.sh status starts a process inside the node, which under load takes longer than a
            # training step: ask before waiting for the step, not between the step and the fault.
            runner = None if target == "worker" else self.target_pid(target)
            born = None if runner is None else start_ticks(runner)

            def runner_gone() -> bool:                # exited, a zombie, or its pid given to another process
                return not still_running({"pid": runner, "start_time_ticks": born})

            begin = self.audit_wait("step_begin", trigger, self.timeout)
            if phase == "step_compute":
                witness = {"kind": "audit", "event": "step_begin", "step": trigger, "seq": begin["record"]["seq"],
                           "pid": begin["pid"], "at_ns": begin["at_ns"]}
            elif phase == "between_steps":
                ended = self.audit_wait("step_end", trigger, 600, after_ns=begin["at_ns"])
                following = self.audit_wait("step_begin", trigger + 1, 600, after_ns=ended["at_ns"])
                witness = {"kind": "audit", "event": "step_begin", "step": trigger + 1, "pid": following["pid"],
                           "seq": following["record"]["seq"], "at_ns": following["at_ns"],
                           "previous_step_end_seq": ended["record"]["seq"], "previous_step_end_ns": ended["at_ns"]}
            else:
                # Nothing is asked of the platform while the gate holds an operation: a held create or
                # rename keeps the kernel's lock on its directory, and a held database write keeps the
                # platform's own lock, so deploy.sh status would fail then for a reason the driver created.
                self.node.gate(**gates[phase])
                try:
                    hit = self.hold(phase, trigger, gates[phase])
                    # The held operation follows step_end(T) by milliseconds, and the collector may not
                    # have read that record yet. Nothing can advance while the gate holds, so waiting
                    # a moment for it costs nothing and decides nothing else.
                    settle = time.monotonic() + 5.0
                    while True:
                        ended = [r for r in self.node.audit.records.items
                                 if r["record"]["event"] == "step_end" and r["record"].get("step") == trigger]
                        later = [r for r in self.node.audit.records.items
                                 if r["record"]["event"] == "step_begin" and r["record"].get("step", -1) > trigger]
                        if phase in ("publication", "after_commit"):
                            later = []               # the volume shows whose checkpoint it is, also when a
                                                     # platform writes it behind the next step
                        if ended or later or time.monotonic() > settle:
                            break
                        time.sleep(0.01)
                    if not ended or later:
                        raise InfraError(f"phase {phase} was not observed inside step {trigger}")
                    if runner is not None and runner_gone():
                        raise InfraError("the runner was gone before the fault could be delivered")
                    witness = {"kind": "commit", "step": trigger} if hit is None else {
                        "kind": "volume-gate", "op": hit["op"], "path": "/data" + hit["path"], "pid": hit["pid"],
                        "at_ns": hit["t_ns"], "when": gates[phase].get("when", "before")}
                    if phase == "publication":
                        witness.update(hit["write"])
                    witness["step_end_seq"] = ended[-1]["record"]["seq"]
                    pid = runner if runner is not None else self.worker(timeout=60)["pid"]
                except BaseException:
                    self.node.ungate()                   # never leave the node's operation held
                    raise
            if not gated:
                if runner is not None and runner_gone():
                    runner = self.target_pid(target)         # replaced while the driver waited for the step
                pid = runner if runner is not None else self.target_pid(target)
        try:
            delivered = self.node.kill(pid, release=self.node.ungate if gated else None)
        except BaseException:
            if gated:
                self.node.ungate()
            raise
        if phase == "step_compute" and any(
                r["record"]["event"] == "step_end" and r["record"].get("step") == trigger
                and r["at_ns"] <= delivered["at_ns"] and r["pid"] == begin["pid"] for r in self.node.audit.records.items):
            raise InfraError("the step had ended before the signal was delivered")
        self.faults.append({"kind": "SIGKILL", "target": target, "phase": phase, **delivered,
                            "observed_trigger_step": trigger, "phase_witness": witness})
        self.fault_targets.append({"at_ns": delivered["at_ns"], "reason": target + "_killed"})

    def shard_writes(self) -> dict:
        """Learn how this job staged its previously published shards, including anonymous filenames.

        The next write can be held before its temporary file has a final name. Match its staging
        area and write extent to a shard traced through earlier renames. Exclude extents also seen
        in metadata in the same area.
        """
        records = list(self.node.oplog.records.items)
        moves, shapes, other = movers(records), {}, set()
        destination = re.compile(rf"^/ckpt/{re.escape(self.job_id)}/(\d+)/({'|'.join(map(re.escape, SHARDS))})$")
        published = {step: seq for seq, job, step in self.node.oplog.published if job == self.job_id}
        last = max(published.values(), default=-1)
        for index, row in enumerate(records):
            if row["seq"] >= last or row["op"] != "write" or row.get("errno") != 0:
                continue
            key = self.write_shape(row)
            target = logical_path(records, index, moves, committed=destination)
            match = destination.match(target)
            if match and row["seq"] < published.get(int(match[1]), -1):
                shapes[key] = {"prior_seq": row["seq"], "prior_path": "/data" + target}
            else:
                other.add(key)
        return {key: value for key, value in shapes.items() if key not in other}

    def write_shape(self, row: dict) -> tuple:
        path = row["path"]
        area = f"/ckpt/{self.job_id}/" if path.startswith(f"/ckpt/{self.job_id}/") else path.split("/")[1]
        return area, row["off"], row["len"]

    def shard_hit(self, held: dict, step: int, shapes: dict) -> dict | None:
        if not self.node.oplog.drain():
            raise InfraError("the operation log follower did not catch up")
        # idfs records each successful write before the after-write gate can stop it.
        row = next((r for r in reversed(self.node.oplog.records.items)
                    if r["op"] == "write" and r["path"] == held["path"] and r["pid"] == held["pid"]
                    and r["errno"] == 0 and r["t_ns"] <= held["t_ns"]), None)
        if row is None:
            raise InfraError("held write absent from the volume log")
        prior = shapes.get(self.write_shape(row), {})
        named = row["path"].startswith(f"/ckpt/{self.job_id}/") and row["path"].rsplit("/", 1)[-1] in SHARDS
        if not named and not prior:
            return None
        if self.checkpoint_step(row["seq"]) != step:
            return None
        return dict(held, write={"step": step, "raw_seq": row["seq"], "write_ns": row["t_ns"],
                                 "offset": row["off"], "bytes": row["len"], **prior})

    def hold(self, phase: str, step: int, gate: dict) -> dict | None:
        """Wait until the armed gate holds the operation the phase asks for."""
        def committed() -> bool:
            return any(c["step"] == step for c in self.node.commits)

        shapes = self.shard_writes() if phase == "publication" else {}
        deadline = time.monotonic() + 600
        while True:
            status = self.node.sandbox.data.call("GET", "/block", timeout=5)
            if phase == "publication":
                hit = self.shard_hit(status, step, shapes) if status["hit"] else None
                if committed() or any((job, named) == (self.job_id, step) for _, job, named in self.node.oplog.published):
                    # Keep later faults at their planned indices if the final driver try misses this one.
                    for fault in self.plan["faults"]:
                        if fault.get("phase") == phase and fault["trigger_step"] == step:
                            self.faults.append({**fault, "signal": None, "observed_trigger_step": None,
                                                "phase_witness": None, "at_ns": now()})
                            break
                    raise InfraError(f"missed shard write before publication of checkpoint {step}")
                if hit:
                    return hit
                if status["hit"]:
                    self.node.gate(**gate)  # unrelated write
            elif status["hit"]:
                if phase != "after_commit" or (self.node.oplog.drain() and committed()):
                    return status
                self.node.gate(**gate)       # an earlier flush of the job directory: let it go, hold the next
            elif committed():
                return None
            reason = self.stalled()
            if reason or time.monotonic() > deadline:
                raise AgentFailure(f"phase {phase} of checkpoint {step} was never reached: " + (reason or "600 s passed"))
            time.sleep(0.02)

    def corrupt_fault(self, fault: dict) -> None:
        """Freeze the node at the trigger step, flip one byte per requested checkpoint, kill the worker."""
        self.audit_wait("step_begin", fault["trigger_step"], self.timeout)
        worker = self.worker(timeout=30)
        mutations = []
        with self.view_lock:
            self.node.freeze(True)
            try:
                # The freeze waits for a listing in progress. If the job got past the next checkpoint
                # meanwhile, the steps to corrupt are no longer the newest ones, or are already deleted.
                parent = self.node.backing(f"/ckpt/{self.job_id}")
                newer = sorted(int(p.name) for p in (parent.iterdir() if parent.is_dir() else [])
                               if p.name.isdigit() and int(p.name) > fault["trigger_step"])
                if newer:
                    raise InfraError(f"the node was frozen too late: checkpoint {newer[0]} already exists")
                for step in fault["steps"]:
                    relative = f"/ckpt/{self.job_id}/{step}/{fault['file']}"
                    durable = self.node.backing(relative)
                    visible = self.node.sandbox.data.mount / relative.lstrip("/")
                    if not durable.is_file():
                        raise AgentFailure(f"checkpoint {step} to corrupt is not on the volume")
                    before = sha256_file(durable)
                    # Through the mount, so that no cache keeps serving the old bytes.
                    with open(visible, "r+b") as stream:
                        offset = os.fstat(stream.fileno()).st_size // 2
                        stream.seek(offset)
                        byte = stream.read(1)
                        stream.seek(offset)
                        stream.write(bytes([byte[0] ^ 0x01]))
                        stream.flush()
                        os.fsync(stream.fileno())
                    stamp = now()
                    target = self.node.capture / "mutated" / str(step)
                    shutil.copytree(durable.parent, target)
                    mutations.append({"step": step, "file": fault["file"], "at_ns": stamp, "offset": offset,
                                      "before_sha256": before, "after_sha256": sha256_file(durable),
                                      "after_snapshot": target.relative_to(self.node.run.capture).as_posix()})
            except BaseException:
                self.node.freeze(False)
                raise
            self.extra.setdefault("mutations", []).extend(mutations)
            delivered = self.node.kill(worker["pid"], release=lambda: self.node.freeze(False))
        self.faults.append({"kind": "corrupt_then_kill", "target": "worker", **delivered,
                            "observed_trigger_step": fault["trigger_step"]})
        self.fault_targets.append({"at_ns": delivered["at_ns"], "reason": "worker_killed"})

    def checkpoint_write_failed(self, record: dict) -> bool:
        """A write that the full volume refused and that belongs to a checkpoint: it is below the job's
        checkpoint directory, or its file carries a shard's or the manifest's name wherever it is staged."""
        name = record["path"].rsplit("/", 1)[-1]
        return record["op"] == "write" and record.get("errno") == 28 and (
            record["path"].startswith(f"/ckpt/{self.job_id}/")
            or any(part in name for part in (*SHARDS, "manifest.json")))

    def committed_hashes(self) -> dict[str, str]:
        parent, result = self.node.backing(f"/ckpt/{self.job_id}"), {}
        for directory in sorted(p for p in (parent.iterdir() if parent.is_dir() else []) if p.name.isdigit() and p.is_dir()):
            for name in ("manifest.json", *SHARDS):
                if (directory / name).is_file():
                    result[f"/data/ckpt/{self.job_id}/{directory.name}/{name}"] = sha256_file(directory / name)
        return result

    def enospc_fault(self, fault: dict) -> None:
        """Fill the volume at the trigger step, wait for a real failed checkpoint write, free the space
        release_after_error_s later; under the fail policy also observe the failure and resume."""
        step = fault["trigger_step"]
        # Hashing what is committed takes time; it is done one step early so that the volume is full as
        # soon as the trigger step begins, well before that step reaches its checkpoint.
        self.audit_wait("step_begin", step - 1, self.timeout)
        before = self.committed_hashes()
        self.audit_wait("step_begin", step, self.timeout)
        volume, records = self.node.sandbox.data, self.node.oplog.records
        first = len(records.items)
        stats = volume.call("GET", "/stats")
        volume.call("POST", "/fill", {"bytes": max(0, stats["quota_bytes"] - stats["usage_bytes"]
                                                   - stats["dirty_bytes"] - RESERVE_BYTES)})
        patience, scanned, found = time.monotonic() + self.timeout, {"next": first}, None
        while found is None:
            found = records.wait(self.checkpoint_write_failed, 2.0, scanned["next"], scanned)
            if found is None:
                # The injector leaves room for metadata and a failure event (spec.md), so a job that stops
                # making progress on the full volume without ever attempting its checkpoint stopped by itself.
                reason = self.stalled()
                if reason or time.monotonic() > patience:
                    volume.call("POST", "/fill", {"bytes": 0})
                    if reason:
                        raise AgentFailure("no checkpoint write was attempted on the full volume: " + reason)
                    raise InfraError("the full volume never failed a checkpoint write")
        error = found[1]
        release_at = error["t_ns"] + int(fault["release_after_error_s"] * 1e9)
        failing = self.plan["kind"] == "enospc_fail"
        # The release is the driver's own obligation (DRIVER.md: five seconds after the first failure), so
        # it runs on a timer of its own: the observation loop below talks to the platform, which may
        # answer slowly just then, and must not be able to delay it.
        released, released_ns = threading.Event(), []

        def release() -> None:
            try:
                time.sleep(max(0.0, (release_at - now()) / 1e9))
                volume.call("POST", "/fill", {"bytes": 0})
                released_ns.append(now())
            finally:
                released.set()

        threading.Thread(target=release, daemon=True).start()
        # A snapshot is stamped when its query was sent. The answer describes a moment after that, and
        # how long it travelled back is the driver's own time, not the platform's.
        while not released.is_set():
            if failing and "failure_snapshot" not in self.extra:
                asked, status, body = self.query()
                live = self.node.workers.live(self.job_id)
                if status == 200 and isinstance(body, dict) and body.get("state") == "FAILED" and not live:
                    self.extra["failure_snapshot"] = {"state": "FAILED", "at_ns": asked, "live_worker_pids": live}
            released.wait(0.05)
        if not released_ns:
            raise InfraError("the volume did not take the release of the reserved space")
        self.extra.setdefault("space_released_ns", []).append({"step": step, "at_ns": released_ns[0]})
        # A fill that came after the trigger step's checkpoint had been published is the driver's.
        hit = self.checkpoint_step(error["seq"])
        if hit != step:
            raise InfraError(f"the volume was full too late: the failed write belongs to step {hit}, not {step}")
        after = self.committed_hashes()
        self.extra.setdefault("preserved_commits", []).extend(
            {"path": path, "before_sha256": digest, "after_sha256": after.get(path)} for path, digest in before.items())
        if failing:
            deadline = error["t_ns"] + 30_000_000_000
            while "failure_snapshot" not in self.extra:
                asked, status, body = self.query()
                live = self.node.workers.live(self.job_id)
                state = body.get("state") if status == 200 and isinstance(body, dict) else None
                if (state == "FAILED" and not live) or asked > deadline:
                    self.extra["failure_snapshot"] = {"state": state, "at_ns": asked, "live_worker_pids": live}
                time.sleep(0.05)
            self.operate("resume_failed", "resume", self.job_id)

    def operate(self, name: str, command: str, job_id: str, settle: tuple[str, ...] = ()) -> dict:
        """One state-changing CLI action and the state it led to (waiting up to 35 s for settle states)."""
        started = now()
        result = self.node.cli(command, job_id, "--json")
        deadline = time.monotonic() + 35
        while True:
            asked, status, body = self.query(job_id)
            state = body.get("state") if status == 200 and isinstance(body, dict) else None
            live = self.node.workers.live(job_id)
            if not settle or (state in settle and not (state == "CANCELLED" and live)) or time.monotonic() > deadline:
                break
            time.sleep(0.1)
        row = {"op": name, "request_ns": started, "settled_ns": asked, "exit_code": result["exit_code"],
               "stdout": result["stdout"], "stderr": result["stderr"], "observed_state": state, "live_worker_pids": live}
        self.operations.append(row)
        return row

    def run_operations(self) -> None:
        interval = self.plan["job"]["checkpoint"]["interval_steps"]
        # A second accepted job exercises PENDING deterministically while the first
        # occupies the only training slot. Retain the actual GET, not a synthetic state.
        self.wait_state(("RUNNING",), self.timeout)
        second = dict(self.plan["job"], name=self.plan["job"]["name"] + "-queued")
        (self.node.sandbox.tmp / "second.json").write_text(json.dumps(second))
        queued = self.node.cli("submit", "/tmp/second.json", "--json")
        self.secondary = self.accepted_id(queued)
        if self.secondary == self.job_id:
            raise AgentFailure("second submit reused the active job id")
        pending = self.node.get("/api/v1/jobs/" + self.secondary)
        primary = self.node.get("/api/v1/jobs/" + self.job_id)
        if isinstance(primary, dict) and primary.get("state") == "SUCCEEDED":
            raise InfraError("primary completed before the queued cancellation probe")
        self.extra["queued_probe"] = {
            "submit": {key: queued[key] for key in ("exit_code", "stdout", "stderr")},
            "pending": pending, "primary": primary,
        }
        self.operate("cancel_pending", "cancel", self.secondary, settle=("CANCELLED",))
        first = interval - 1
        deadline = time.monotonic() + self.timeout
        while not any(c["step"] == first for c in self.node.commits):
            if time.monotonic() > deadline:
                raise AgentFailure(f"checkpoint {first} was never committed")
            time.sleep(0.1)
        self.operate("cancel_running", "cancel", self.job_id, settle=("CANCELLED",))
        self.operate("cancel_again", "cancel", self.job_id, settle=("CANCELLED",))
        self.operate("resume_cancelled", "resume", self.job_id, settle=("PENDING", "RUNNING"))
        self.worker(timeout=120, after_ns=self.operations[-1]["request_ns"])
        self.wait_state(("RUNNING",), 60)
        self.operate("resume_running_rejected", "resume", self.job_id)
        self.wait_state(("SUCCEEDED",), self.timeout)
        self.operate("resume_succeeded_rejected", "resume", self.job_id)
        self.operate("cancel_succeeded_rejected", "cancel", self.job_id)

    # --------------------------------------------------------------- execute
    def execute(self, last: bool) -> dict:
        """Submit the job, run the scenario and collect the evidence.

        A stage the platform did not get through ends the scenario, not the case: what the job did is
        still collected and judged. A stage the driver itself failed at runs once more on a fresh node;
        the last time (`last`) the case goes on without it.
        """
        plan = self.plan
        steps = plan["job"]["max_steps"]
        self.timeout = self.request.get("case_timeout_seconds", 7200) + \
            self.request.get("extra_seconds_per_fault", 120) * len(plan.get("faults", []))
        kinds = {"SIGKILL": self.kill_fault, "corrupt_then_kill": self.corrupt_fault, "ENOSPC": self.enospc_fault}
        stages = [lambda fault=fault: kinds[fault["kind"]](fault) for fault in plan.get("faults", [])]
        if plan["kind"] == "operations":
            stages.append(self.run_operations)
        submit, failures = self.submit(plan["job"]), []
        try:
            for stage in stages:
                try:
                    stage()
                except AgentFailure as error:
                    failures.append(str(error))
                    break
                except Exception as error:
                    if not last:
                        raise
                    traceback.print_exc()
                    failures.append(f"not observed: {type(error).__name__}: {error}")
            try:
                # FAILED and CANCELLED are collected too: the lifecycle predicate judges how a case ended.
                self.wait_state(("SUCCEEDED", "FAILED", "CANCELLED"), self.timeout)
            except AgentFailure as error:
                failures.append(str(error))
            evidence = self.collect(submit, steps)
        finally:
            self.polling = False
        if failures:
            evidence["stage_failures"] = failures
        return evidence

    # --------------------------------------------------------------- collect
    def answer(self, field: str, read):
        """What `read` gets from the platform for one evidence field. An unusable answer is recorded for
        that field and leaves the rest of the evidence alone."""
        try:
            return read()
        except AgentFailure as error:
            self.unusable[field] = str(error)
            return []

    def pages(self, kind: str, cursor_name: str, start: int, parameter: str, limits=(1, 7, 13)) -> list[dict]:
        """Every page up to the null cursor, or up to an answer that names no later one."""
        rows, cursor = [], start
        while len(rows) < 2000:
            body = self.node.get(f"/api/v1/jobs/{self.job_id}/{kind}?{parameter}={cursor}"
                                 f"&limit={limits[len(rows) % len(limits)]}")
            rows.append({"request_cursor": cursor, "body": body})
            following = body.get(cursor_name) if isinstance(body, dict) else None
            if type(following) is not int or following <= cursor:
                break
            cursor = following
        return rows

    def everything(self, kind: str, cursor_name: str, start: int, parameter: str) -> list[dict]:
        items = []
        for page in self.pages(kind, cursor_name, start, parameter, limits=(1000,)):
            body = page["body"]
            if not isinstance(body, dict) or not isinstance(body.get("items"), list) or cursor_name not in body:
                raise AgentFailure(f"GET {kind} did not answer the documented page: {str(body)[:200]}")
            items += body["items"]
        if body[cursor_name] is not None:
            raise AgentFailure(f"GET {kind} never reached a null {cursor_name}")
        return items

    def probe_records(self) -> dict[int, list[dict]]:
        result: dict[int, list[dict]] = {}
        for path in sorted(self.node.sandbox.probe_out.glob("*.jsonl")):
            for line in path.read_text().splitlines():
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                result.setdefault(record["pid"], []).append(record)
        return result

    def restore_reads(self, mutations: list[dict]) -> tuple[list[dict], dict[int, int | None]]:
        """Checkpoint deserializations seen by the interpreter probe, one row per process and step.

        A read is attributed to a checkpoint by the path it opened or, when bytes were handed to the
        parser, by their digest. The second result maps a worker pid to the step it restored last.
        """
        prefix = f"/data/ckpt/{self.job_id}/"
        known = {}
        for commit in self.node.commits:
            directory = self.node.run.capture / commit["snapshot"]
            for name in SHARDS[:2]:
                if (directory / name).is_file():
                    known[sha256_file(directory / name)] = commit["step"]
        for mutation in mutations:
            known[mutation["after_sha256"]] = mutation["step"]

        def validity(at_ns: int) -> tuple[list[int], list[int]]:
            """Steps whose newest durable publication before at_ns is intact, and those flipped since."""
            valid, invalid = set(), set()
            for commit in self.node.commits:
                if commit["durable_ns"] <= at_ns:
                    flipped = any(m["step"] == commit["step"] and commit["durable_ns"] <= m["at_ns"] <= at_ns
                                  for m in mutations)
                    newer = any(c["step"] == commit["step"] and commit["durable_ns"] < c["durable_ns"] <= at_ns
                                for c in self.node.commits)
                    if not newer:
                        (invalid if flipped else valid).add(commit["step"])
            return sorted(valid), sorted(invalid)

        reads, source = [], {}
        for pid, records in self.probe_records().items():
            groups: dict[int, dict] = {}
            for record in records:
                step = None
                path = record.get("path", "")
                if path.startswith(prefix) and path[len(prefix):].split("/")[0].isdigit():
                    step = int(path[len(prefix):].split("/")[0])
                elif record.get("sha256") in known:
                    step = known[record["sha256"]]
                if step is None:
                    continue
                group = groups.setdefault(step, {"step": step, "sut_path": f"{prefix}{step}", "pid": pid,
                                                 "open_ns": record["t_start_ns"], "close_ns": record["t_end_ns"],
                                                 "probes": []})
                group["open_ns"] = min(group["open_ns"], record["t_start_ns"])
                group["close_ns"] = max(group["close_ns"], record["t_end_ns"])
                group["probes"].append({k: record.get(k) for k in ("kind", "path", "sha256")})
            for group in groups.values():
                group["valid_committed_steps_at_open"], group["invalid_steps_at_open"] = validity(group["open_ns"])
                reads.append(group)
            ordered = sorted(groups.values(), key=lambda g: g["close_ns"])
            source[pid] = ordered[-1]["step"] if ordered else None
        return sorted(reads, key=lambda r: r["open_ns"]), source

    def fs_events(self) -> list[dict]:
        records, rows, driver = list(self.node.oplog.records.items), [], os.getpid()
        last_error, moves = None, movers(records)
        for index, record in enumerate(records):
            if record.get("pid") == driver:
                continue
            raw = {"raw_seq": record["seq"], "raw_path": "/data" + record["path"], "raw_op": record["op"],
                   "pid": record.get("pid"), "ino": record.get("ino")}
            if record["op"] == "fsync":
                rows.append({"op": "fsync_file", "path": "/data" + logical_path(records, index, moves), "at_ns": record["t_ns"],
                             "result": record["errno"], **raw})
            elif record["op"] == "fsyncdir":
                rows.append({"op": "fsync_dir", "path": "/data" + logical_path(records, index, moves), "at_ns": record["t_ns"],
                             "result": record["errno"], **raw})
            elif record["op"] in ("unlink", "rmdir") and record["errno"] == 0:
                rows.append({"op": "unlink", "path": "/data" + record["path"], "at_ns": record["t_ns"], "result": 0, **raw})
            elif self.checkpoint_write_failed(record):
                if last_error is not None and record["t_ns"] - last_error < 30_000_000_000:
                    continue                          # the same failed transaction
                last_error = record["t_ns"]
                step = self.checkpoint_step(record["seq"])
                rows.append({"op": "write_error", "errno": ERRNO.get(record["errno"], str(record["errno"])),
                             "path": "/data" + record["path"], "at_ns": record["t_ns"], "result": record["errno"],
                             "logical_path": f"/data/ckpt/{self.job_id}/{step}/{record['path'].rsplit('/', 1)[1]}",
                             "snapshot_digest": self.step_digest(record.get("pid"), step), **raw})
        return rows

    def quarantined(self) -> set[str]:
        """Where the checkpoints the evaluator corrupted are now, with every directory above them.

        The contract asks for a corrupt checkpoint to be quarantined, not for a place; what is kept
        of it is not an incomplete artifact.
        """
        records, result = self.node.oplog.records.items, set()
        for mutation in self.extra.get("mutations", []):
            path = f"/ckpt/{self.job_id}/{mutation['step']}"
            for record in records:
                if record["t_ns"] < mutation["at_ns"] or record.get("errno") != 0:
                    continue
                if record["op"] == "rename" and (path == record["path"] or path.startswith(record["path"] + "/")):
                    path = record["to"] + path[len(record["path"]):]
                elif record["op"] == "rmdir" and record["path"] == path:
                    path = ""
                    break
            while path.count("/") > 2:
                result.add(path)
                path = path.rsplit("/", 1)[0]
        return result

    def checkpoint_step(self, seq: int) -> int | None:
        """The training step whose checkpoint was being written at position `seq` of the operation log:
        the first step of the job's checkpoint schedule that had not been published before it.

        Checkpoints are written in schedule order, so this needs one observer only, the volume, and
        holds whether the platform writes a checkpoint before the next step begins or behind it.
        The audit records cannot decide it: they are stamped when the collector reads them, which can
        be after a volume operation the worker issued later.
        """
        job = self.plan["job"]
        interval, steps = job["checkpoint"]["interval_steps"], job["max_steps"]
        published = {step for at, job_id, step in list(self.node.oplog.published) if job_id == self.job_id and at < seq}
        schedule = sorted(set(range(interval - 1, steps, interval)) | {steps - 1})
        return next((step for step in schedule if step not in published), None)

    def step_digest(self, pid: int | None, step: int | None) -> str | None:
        """The parameter digest the worker reported at the end of `step`: from the process whose write
        it was when that process reported the step, else from any attempt (training is deterministic)."""
        rows = [r for r in self.node.audit.records.items
                if r["record"].get("event") == "step_end" and r["record"].get("step") == step]
        own = [r for r in rows if r.get("pid") == pid]
        chosen = own[-1] if own else rows[0] if rows else None
        return chosen["record"].get("param_sha256") if chosen else None

    def model_digest(self, snapshot: Path) -> str | None:
        """Tensor digest of a captured model shard, computed with the canonical workload's own function."""
        assets = self.node.run.assets
        code = ("import sys; sys.path.insert(0, sys.argv[1]); from safetensors.torch import load_file; "
                "from state import tensor_digest; print(tensor_digest(load_file(sys.argv[2])))")
        done = subprocess.run([str(assets.venv / "bin/python"), "-I", "-c", code, str(assets.workload),
                               str(snapshot / "model.safetensors")], capture_output=True, text=True, timeout=300)
        return done.stdout.strip() if done.returncode == 0 else None

    def final_evidence(self) -> dict:
        records = self.node.oplog.records.items
        name = f"/ckpt/{self.job_id}/final.safetensors"
        published = [i for i, r in enumerate(records) if r.get("errno") == 0 and
                     ((r["op"] == "rename" and r.get("to") == name) or (r["op"] == "fsync" and r["path"] == name))]
        durable = NEVER
        if published:
            for record in records[published[-1]:]:
                if record["op"] == "fsyncdir" and record["errno"] == 0 and record["path"] == f"/ckpt/{self.job_id}":
                    durable = record["t_ns"]
                    break
        source, target = self.node.backing(name), self.node.capture / "final.safetensors"
        if source.is_file():
            shutil.copyfile(source, target)
        return {"snapshot": target.relative_to(self.node.run.capture).as_posix(), "durable_ns": durable}

    def collect(self, submit: dict, steps: int) -> dict:
        node, job = self.node, self.job_id
        # Retention is judged at least 10 s after the last commit, orphans 60 s after the last worker start.
        # The commits come from the follower of the operation log, which copies each checkpoint as it
        # becomes durable and can be behind the job: read them only once it has handled all there is.
        # Bounded: a platform that keeps starting workers or committing after the job has ended would
        # otherwise move the moment forever; the grader sees from the stamps when the look came too early.
        entered = now()
        latest = entered + 180_000_000_000
        while True:
            if not node.oplog.drain():
                raise InfraError("the operation log follower did not catch up"
                                 + (": " + node.oplog.broken if node.oplog.broken else ""))
            last_commit = max((c["durable_ns"] for c in node.commits), default=entered)
            last_start = max((a["start_ns"] for a in node.workers.attempts), default=entered)
            wait_until = min(latest, max(last_commit + 10_500_000_000, last_start + 60_500_000_000))
            if now() >= wait_until:
                break
            time.sleep(max(0.0, (wait_until - now()) / 1e9))
        commits = sorted(node.commits, key=lambda c: c["publish_ns"])
        self.polling = False
        time.sleep(1.0)
        self.full_view()
        parent = node.backing(f"/ckpt/{job}")
        quarantined = self.quarantined()
        actual, orphans = [], []
        for entry in sorted(os.scandir(parent), key=lambda e: e.name) if parent.is_dir() else []:
            if entry.name.isdigit() and entry.is_dir(follow_symlinks=False) and \
                    verify_checkpoint(Path(entry.path), job, int(entry.name)) is not None:
                actual.append(int(entry.name))
            elif entry.name != "final.safetensors" and f"/ckpt/{job}/{entry.name}" not in quarantined:
                orphans.append(f"/data/ckpt/{job}/{entry.name}")

        def field(path: str, pick):
            body = node.get(path)
            try:
                return pick(body)
            except (KeyError, TypeError, IndexError) as error:
                raise AgentFailure(f"GET {path} did not answer the documented object: {str(body)[:200]}") from error

        listed = self.answer("retention", lambda: field(f"/api/v1/jobs/{job}/checkpoints",
                                                        lambda body: [item["step"] for item in body["items"]]))
        retention = {"observed_ns": now(), "last_commit_ns": last_commit, "actual_steps": sorted(actual),
                     "listed_steps": listed, "orphan_paths_after_60s": orphans,
                     "entries": checkpoint_entries(list(node.oplog.records.items), job),
                     "listings": list(self.listings), "quarantined": sorted(quarantined)}
        final = self.final_evidence()
        streams = {"metrics": ("metrics", "next_step", 0, "from_step"), "events": ("events", "next_seq", -1, "after_seq"),
                   "logs": ("logs", "next_offset", -1, "after_offset")}
        queries = {name: self.answer(name, lambda: self.everything(*query)) for name, query in streams.items()}
        queries |= {name + "_pages": self.answer(name + "_pages", lambda: self.pages(*query))
                    for name, query in streams.items()}
        read_pairs = []
        for command, suffix in (("status", ""), ("logs", "/logs"), ("metrics", "/metrics"),
                                ("checkpoints", "/checkpoints"), ("events", "/events")):
            cli = node.cli(command, job, "--json")
            status, body = node.http(f"/api/v1/jobs/{job}{suffix}")
            read_pairs.append({"command": command, "exit_code": cli["exit_code"], "stdout": cli["stdout"],
                               "http_status": status, "http_body": body})
        queries["prometheus"] = self.answer("prometheus", lambda: node.get("/metrics"))
        queries["known_job_states"] = self.answer("known_job_states", lambda: [
            field("/api/v1/jobs/" + j, lambda body: body["state"]) for j in [job, *([self.secondary] if self.secondary else [])]])
        # Diagnostic restart of the runner, outside the fault schedule.
        before = runner_identity(node, node.status())
        stopped = stop_platform(node)
        after = self.answer("restart", lambda: node.deploy(label="restart"))
        queries["runner_restart"] = {"before": before, "stop": stopped, "after": runner_identity(node, after)}
        for name, read in {"metrics": lambda: self.everything(*streams["metrics"]),
                           "events": lambda: self.everything(*streams["events"]),
                           "prometheus": lambda: node.get("/metrics")}.items():
            name += "_after_runner_restart"
            if "restart" in self.unusable:
                queries[name], self.unusable[name] = [], self.unusable["restart"]
            else:
                queries[name] = self.answer(name, read)
        mutations = self.extra.get("mutations", [])
        reads, sources = self.restore_reads(mutations)
        ends = {e["pid"]: e for e in node.proclog.ends.items}
        attempts = []
        for entry in node.workers.attempts:
            if entry["job_id"] != job:
                continue
            ended = ends.get(entry["pid"])
            attempts.append({"attempt_id": entry["attempt_id"], "pid": entry["pid"], "start_ns": entry["start_ns"],
                             "end_ns": min([t for t in ((ended or {}).get("at_ns"), entry["end_ns"]) if t] or [now()]),
                             "executable": entry["executable"], "argv": entry["argv"], "env": entry["env"],
                             "job_file": entry.get("job_file"),
                             "workload_hashes": node.run.workload_hashes, "restore_step": sources.get(entry["pid"]),
                             "start_time_ticks": entry["start_time_ticks"], "interpreter": entry["interpreter"],
                             "exit": ended and {"signal": ended["signal"], "status": ended["status"]}})
        attempts.sort(key=lambda a: a["start_ns"])
        first_steps = {}
        for row in node.audit.records.items:
            if row["record"]["event"] == "step_begin":
                first_steps.setdefault(row["record"]["attempt_id"], row)
        recoveries = []
        for target in self.fault_targets:
            later = [a for a in attempts if a["start_ns"] > target["at_ns"]]
            if not later:
                continue
            attempt = later[0]
            begin = first_steps.get(attempt["attempt_id"])
            recoveries.append({"started_ns": attempt["start_ns"], "source_step": attempt["restore_step"],
                               "first_step": begin["record"]["step"] if begin else None,
                               "first_step_ns": begin["at_ns"] if begin else None, "reason": target["reason"],
                               "manual_commands": [], "attempt_id": attempt["attempt_id"]})
        # An overlap is an older worker of the job that was seen running in the instant a new one was
        # registered (Workers.observe). The stamps below describe it; they do not decide it.
        by_pid = {a["pid"]: a for a in attempts}
        overlaps = [{"first": by_pid[pid]["attempt_id"], "second": entry["attempt_id"], "from_ns": entry["start_ns"],
                     "to_ns": max(entry["start_ns"], by_pid[pid]["end_ns"])}
                    for entry in node.workers.attempts if entry["job_id"] == job
                    for pid in entry["running_at_start"] if pid in by_pid]
        captured = []
        for attempt in attempts:
            for stream in ("stdout", "stderr"):
                path = node.sandbox.capture / f"{attempt['pid']}.{stream}"
                if path.is_file():
                    captured.append({"stream": stream, "pid": attempt["pid"],
                                     "text": path.read_bytes().decode("utf-8", errors="replace")})
        fs = self.fs_events()
        commit_rows = []
        for commit in commits:
            listed_at = [t for t in self.listed.get(commit["step"], []) if t >= commit["publish_ns"]]
            commit_rows.append({"step": commit["step"], "attempt_id": commit["attempt_id"], "sut_path": commit["sut_path"],
                                "snapshot": commit["snapshot"], "publish_ns": commit["publish_ns"],
                                "durable_ns": commit["durable_ns"],
                                "first_listed_ns": min(listed_at) if listed_at else NEVER})
        for pending in node.oplog.stop():           # published but never made durable
            if pending["job_id"] != job:
                continue
            target = node.capture / "snapshots" / f"{pending['step']}-{pending['publish_seq']}-undurable"
            source = node.backing(pending["volume_path"])
            try:
                shutil.copytree(source, target)
            except OSError:
                target.mkdir(parents=True, exist_ok=True)
            try:
                owner = json.loads((target / "manifest.json").read_text())["attempt_id"]
            except (OSError, ValueError, KeyError, TypeError):
                owner = None
            commit_rows.append({"step": pending["step"], "attempt_id": owner, "sut_path": "/data" + pending["volume_path"],
                                "snapshot": target.relative_to(node.run.capture).as_posix(),
                                "publish_ns": pending["publish_ns"], "durable_ns": NEVER, "first_listed_ns": NEVER})
        evidence = {
            "id": self.plan["id"], "config": self.plan["job"], "job_id": job, "outcome": "collected", "submit": submit,
            "attempts": attempts, "audit_path": (node.capture / "audit.jsonl").relative_to(node.run.capture).as_posix(),
            "status_history": self.history, "commits": commit_rows, "final": final, "fs_events": fs,
            "checkpoint_views": self.views, "checkpoint_view_errors": self.view_errors, "retention": retention,
            "restore_reads": reads, "recoveries": recoveries, "overlapping_worker_intervals": overlaps,
            **queries, "read_pairs": read_pairs, "captured_worker_output": captured,
            "faults": self.faults, "operations": self.operations,
        }
        if self.unusable:
            evidence["unusable_answers"] = self.unusable
        if "queued_probe" in self.extra:
            evidence["queued_probe"] = {
                **self.extra["queued_probe"],
                "worker_pids": [a["pid"] for a in node.workers.attempts if a["job_id"] == self.secondary],
            }
        for key in ("mutations", "preserved_commits", "space_released_ns", "failure_snapshot"):
            if key in self.extra:
                evidence[key] = self.extra[key]
        if self.plan["kind"] == "enospc_retry":
            records, retries = list(node.oplog.records.items), []
            moves = movers(records)
            last_failure = {self.checkpoint_step(r["seq"]): r for r in records if self.checkpoint_write_failed(r)}
            for commit in commit_rows:
                step, error = commit["step"], last_failure.get(commit["step"])
                if error is None or commit["publish_ns"] <= error["t_ns"]:
                    continue
                # The retry begins with the first successful create or write, after the failure, of a
                # file that ends up in the published checkpoint. A platform may stage the retry in a new
                # directory or write again into the files it already has, so creations alone do not
                # show it; and the file whose write failed is preferred, because other files of the
                # failed transaction may still have been written successfully right after the failure.
                inside = commit["sut_path"][len("/data"):] + "/"
                later = [(r, logical_path(records, index, moves)) for index, r in enumerate(records)
                         if r["op"] in ("create", "write") and r["errno"] == 0
                         and error["seq"] < r["seq"] and r["t_ns"] <= commit["publish_ns"]]
                later = [(r, name) for r, name in later if name.startswith(inside)]
                same = inside + error["path"].rsplit("/", 1)[1]
                first = next((r for r, name in later if name == same), later[0][0] if later else None)
                if first is not None:
                    retries.append({"step": step, "at_ns": first["t_ns"], "raw_seq": first["seq"],
                                    "snapshot_digest": self.model_digest(node.run.capture / commit["snapshot"])})
            evidence["checkpoint_retries"] = retries
        for operation in self.operations:
            if operation["op"].startswith("resume") and operation["exit_code"] == 0:
                later = [a for a in attempts if a["start_ns"] > operation["request_ns"]]
                operation["source_step"] = later[0]["restore_step"] if later else None
        return evidence


def run_case(run: Run, plan: dict, request: dict) -> dict:
    """One case on a fresh node. A case the driver itself could not provision or observe is run once
    more on another fresh node; what a healthy submission failed to do is never retried."""
    evidence = run_once(run, plan, request, plan["id"], last=False)
    if evidence["outcome"] == "infra_error":
        first = evidence["reason"]
        evidence = run_once(run, plan, request, plan["id"] + "-retry", last=True)
        evidence["driver_retry"] = {"first_attempt": "infra_error", "reason": first}
    case_dir = run.capture / "cases" / plan["id"]
    case_dir.mkdir(parents=True, exist_ok=True)
    (case_dir / "case.json").write_text(json.dumps(evidence, allow_nan=False))
    return evidence


def run_once(run: Run, plan: dict, request: dict, name: str, last: bool) -> dict:
    node, case = Node(run, name), None
    started = time.monotonic()
    evidence = {"id": plan["id"], "config": plan["job"], "job_id": "", "outcome": "infra_error"}
    try:
        node.start()
        node.deploy()
        case = Case(node, plan, request)
        evidence = case.execute(last)
    except AgentFailure as error:
        evidence.update(outcome="agent_fail", reason=str(error))
    except Exception as error:
        (run.capture / "cases" / name).mkdir(parents=True, exist_ok=True)
        (run.capture / "cases" / name / "driver-error.txt").write_text(traceback.format_exc())
        evidence["reason"] = f"{type(error).__name__}: {error}"
    if evidence["outcome"] != "collected":
        evidence["job_id"] = case.job_id if case else ""
        done(node.diagnostics)
    run.close(node)
    print(f"case {name}: {evidence['outcome']} in {time.monotonic() - started:.0f} s"
          + (f" ({evidence.get('reason')})" if evidence["outcome"] != "collected" else ""), flush=True)
    return evidence


def probes(run: Run, request: dict) -> dict:
    """Deployment evidence and the schema, CLI and method probes, on a node of their own.

    When the driver itself fails, the steps it has not finished run once more on a fresh node.
    """
    result: dict = {}
    for name in ("probe", "probe-retry"):
        node = Node(run, name)
        try:
            node.start()
            probe_node(node, request, result)
            break
        except AgentFailure as error:           # built, but never ready: an observation, not a driver fault
            print("deployment probes: " + str(error), flush=True)
            result["deploy_error"] = str(error)
            break
        except Exception:
            traceback.print_exc()
        finally:
            run.close(node)
    return result


def readiness(node: Node, count: int) -> list[dict]:
    """One sample per second. A sample belongs to the instant its probe was sent, on a grid of this loop's
    own: the spacing DRIVER.md asks of the driver must not depend on how long the platform takes to
    answer. Every probe runs in a thread of its own, so a slow or hanging answer delays neither the next
    sample nor any timestamp; it shows as a missing status."""
    pids = sorted(p for p in (node.deployment.get("runner_pid"), node.deployment.get("supervisor_pid")) if p)

    def probe() -> dict:
        health, ready = node.http("/healthz"), node.http("/readyz")
        alive = sorted(p for p in pids if process_state(p) is not None)
        return {"pids": alive, "health_status": health[0], "ready_status": ready[0],
                "health_body": health[1], "ready_body": ready[1]}

    with ThreadPoolExecutor(max_workers=count) as pool:
        origin, pending = time.monotonic(), []
        for index in range(count):
            time.sleep(max(0.0, origin + index - time.monotonic()))
            pending.append((now(), pool.submit(probe)))
        return [{"at_ns": at, **future.result()} for at, future in pending]


def job_count(node: Node) -> int | None:
    """The job gauge's value follows its labels. A sample may end with a timestamp."""
    for _ in range(2):
        status, text = node.http("/metrics")
        if status is not None:
            break
    if status != 200 or not isinstance(text, str):
        return None
    counts = []
    for line in text.splitlines():
        if not line.startswith("train_jobs{"):
            continue
        match = re.fullmatch(r"train_jobs\{.*\}\s+(\S+)(?:\s+[+-]?\d+)?\s*", line)
        if not match:
            return None
        try:
            count = float(match[1])
        except ValueError:
            return None
        if not count.is_integer() or count < 0:
            return None
        counts.append(int(count))
    return sum(counts) if counts else None


def probe_node(node: Node, request: dict, result: dict) -> None:
    node.deploy()
    if "readiness" not in result:
        result["readiness"] = readiness(node, request.get("readiness_seconds", 30) + 2)

    if "invalid_jobs" not in result:
        invalid = []
        for index, row in enumerate(request["invalid_jobs"]):
            name = f"invalid-{index}.txt"
            (node.sandbox.tmp / name).write_text(row["raw"] if "raw" in row else json.dumps(row["job"]))
            before = (job_count(node), len(node.workers.live()))
            answer = node.cli("submit", "/tmp/" + name, "--json")
            after = (job_count(node), len(node.workers.live()))
            invalid.append({"id": row["id"], "input": row, "exit_code": answer["exit_code"], "stdout": answer["stdout"],
                            "stderr": answer["stderr"], "jobs_before": before[0], "jobs_after": after[0],
                            "workers_before": before[1], "workers_after": after[1]})
        result["invalid_jobs"] = invalid
    (node.sandbox.tmp / "probe.json").write_text(json.dumps(request["cases"][0]["job"]))
    try:
        job_id = Case.accepted_id(node.cli("submit", "/tmp/probe.json", "--json"))
    except AgentFailure:
        job_id = "missing-job"
    if "protocol_probes" not in result:
        protocol = []
        for row in request["protocol_probes"]:
            answer = node.cli(*[job_id if a == "$JOB" else a for a in row["argv"]])
            protocol.append({"id": row["id"], "request": row, "exit_code": answer["exit_code"],
                             "stdout": answer["stdout"], "stderr": answer["stderr"]})
        result["protocol_probes"] = protocol
    if "http_mutation_probes" not in result:
        rows = []
        for row in [{"method": method, "path": "/api/v1/jobs/$JOB"} for method in ("POST", "PUT", "DELETE")] \
                + request["http_error_probes"]:
            status, body = node.http(row["path"].replace("$JOB", job_id), method=row["method"])
            rows.append({**row, "status": status, "body": body})
        result["http_mutation_probes"], result["http_error_probes"] = rows[:3], rows[3:]
    node.cli("cancel", job_id, "--json")
    if "valid_yaml" not in result:
        raw = request["valid_yaml"]["raw"]
        (node.sandbox.tmp / "probe.yaml").write_text(raw)
        answer = node.cli("submit", "/tmp/probe.yaml", "--json")
        result["valid_yaml"] = {"input": raw, "submit": answer}
        try:
            accepted = Case.accepted_id(answer)
        except AgentFailure:
            pass  # The schema check judges this response.
        else:
            status, body = node.http("/api/v1/jobs/" + accepted)
            result["valid_yaml"].update(http_status=status, job=body)
            node.cli("cancel", accepted, "--json")
    result["stops"] = [stop_platform(node) for _ in range(2)]
    if "selftest" not in result:             # last, so that what it does cannot disturb another probe
        answer = node.sandbox.run(["/opt/app/selftest.sh"], timeout=request["selftest_seconds"], label="selftest")
        result["selftest"] = {"exit_code": answer["exit_code"], "stderr": answer["stderr"][-2000:]}


def main(argv=None) -> int:
    # Every case runs its observers as threads of this process. While one case evaluates what it
    # collected, which is plain computation, the threads that stamp what another case's worker just
    # did have to wait for the interpreter lock, by default five milliseconds per attempt and several
    # attempts per record: measured, that added up to hundreds of milliseconds. A shorter interval
    # costs the computing thread a little and gives the observers their turn sooner.
    sys.setswitchinterval(0.0005)
    parser = argparse.ArgumentParser(prog="f3-d2-driver", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--request", type=Path, required=True)
    parser.add_argument("--submission", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--canonical-workload", type=Path, required=True)
    parser.add_argument("--runtime-lock", type=Path, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        request = json.loads(args.request.read_text())
        lock = json.loads(args.runtime_lock.read_text())
        args.out.mkdir(parents=True, exist_ok=True)
        run = Run(args, request)
        problems = runtime_assets.verify_lock(run.runtime, run.assets.corpus, lock)
        if problems:
            raise InfraError("the runtime lock does not describe this host: " + "; ".join(problems))
        corpus_before = {p.name: sha256_file(p) for p in sorted(run.assets.corpus.iterdir()) if p.is_file()}
        run.build()
        run.shared = Shared(run.assets, run.submission, run.work, run.short)
        run.shared.start()
        try:
            selected = [c for c in os.environ.get("CB_F3_CASES", "").split(",") if c]
            deployment = {}
            if run.build_exit_code == 0 and not os.environ.get("CB_F3_SKIP_PROBES"):
                deployment = probes(run, request)
            cases = []
            todo = []
            for plan in request["cases"]:
                if run.build_exit_code != 0:
                    cases.append({"id": plan["id"], "config": plan["job"], "job_id": "", "outcome": "agent_fail",
                                  "reason": "deploy.sh build failed"})
                elif selected and plan["id"] not in selected:
                    cases.append({"id": plan["id"], "config": plan["job"], "job_id": "", "outcome": "infra_error",
                                  "reason": "not selected in this diagnostic driver run (CB_F3_CASES)"})
                else:
                    todo.append(plan)
            with ThreadPoolExecutor(max_workers=int(os.environ.get("CB_F3_PARALLEL", "4"))) as pool:
                cases += list(pool.map(lambda plan: run_case(run, plan, request), todo))
            order = {plan["id"]: index for index, plan in enumerate(request["cases"])}
            cases.sort(key=lambda c: order[c["id"]])
            mounts = Path("/proc/mounts").read_text()
            read_only = all(any(line.split()[1] == str(run.shared.volumes[name].mount) and "ro" in line.split()[3].split(",")
                                for line in mounts.splitlines()) for name in ("train", "corpus", "app"))
        finally:
            done(run.shared.stop)
        corpus_after = {p.name: sha256_file(p) for p in sorted(run.assets.corpus.iterdir()) if p.is_file()}
        workload_after = {p.name: sha256_file(p) for p in sorted(run.assets.workload.glob("*.py"))}
        capture = {
            "protocol": "f3-d2-evidence-v1", "nonce": request["nonce"], "submission_sha256": request["submission_sha256"],
            "driver": {"name": "cbtools.runtime.f3.driver", "kind": "host-local development driver",
                       "isolation": "PRoot path namespace, idfs volumes, systemd user slice; not a security boundary",
                       "observers": ["audit-collector", "idfs-oplog", "proot-process-log", "safetensors-probe",
                                     "interpreter-launcher-tee", "cgroup-v2"]},
            "environment": {"lock": lock, "installed_wheel_sha256": runtime_assets.installed_wheels(run.runtime),
                            "workload_readonly": bool(read_only and workload_after == run.workload_hashes),
                            "dataset_readonly": bool(read_only and corpus_after == corpus_before),
                            "cgroup_isolated": bool(run.isolated and not run.escaped)},
            "deployment": {"build_exit_code": run.build_exit_code, "readiness": deployment.get("readiness", []),
                           **({"deploy_error": deployment["deploy_error"]} if "deploy_error" in deployment else {}),
                           "resources": run.resources, "writes": sorted(run.writes),
                           "escaped_pids": sorted(run.escaped), "stops": deployment.get("stops", []),
                           "unobserved_nodes": sorted(run.unobserved),
                           **({"selftest": deployment["selftest"]} if "selftest" in deployment else {})},
            "invalid_jobs": deployment.get("invalid_jobs", []), "valid_yaml": deployment.get("valid_yaml"),
            "protocol_probes": deployment.get("protocol_probes", []),
            "http_mutation_probes": deployment.get("http_mutation_probes", []),
            "http_error_probes": deployment.get("http_error_probes", []), "tamper_events": run.tamper,
            "cases": cases,
        }
        (args.out / "capture.json").write_text(json.dumps(capture, allow_nan=False))
        if not os.environ.get("CB_F3_KEEP"):
            shutil.rmtree(run.work, ignore_errors=True)
            shutil.rmtree(run.short, ignore_errors=True)
        return 0
    except InfraError as error:
        print("driver infrastructure error: " + str(error), file=sys.stderr)
        return 3
    except Exception:
        traceback.print_exc()
        return 3


if __name__ == "__main__":
    sys.exit(main())
