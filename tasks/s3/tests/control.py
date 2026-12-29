"""Launch evaluator timing controls in four independent rank containers."""
import json
from pathlib import Path
import subprocess
import time

from cluster import Cluster, DOCKER, PY_ROOT


class ControlCluster(Cluster):
    def run_control(self, case):
        reference = case["role"] == "reference"
        self.job = "control-" + case["id"]
        self.steps = case["job"]["max_steps"]
        self.blob.scope = self.job
        for fault in case["faults"]:
            if fault["kind"] == "blob_503":
                self.blob.arm_first_shard_503(fault["trigger_step"], fault["duration_seconds"])
        self.submitted_ns = time.monotonic_ns()
        selected, attempts, terminal = None, [], None
        for attempt_index in range(5):
            attempt = f"{self.job}-a{attempt_index}"
            attempts.append({"attempt_id": attempt, "resume_step": selected})
            self.current_attempt = attempt
            self.trace.record(op="control_launch", attempt=attempt, selected=selected, role=case["role"])
            children = []
            if reference:
                epoch = self.blob.grant(self.job, attempt)
            for rank in range(4):
                role = f"worker-{rank}"
                storage = self.storage[role]
                relative = Path("jobs") / self.job / "job.json"
                spec = storage / relative
                spec.parent.mkdir(parents=True, exist_ok=True)
                spec.write_text(json.dumps(case["job"]))
                spec.chmod(0o644)
                env = {
                    "IDTRAIN_JOB_ID": self.job, "IDTRAIN_ATTEMPT_ID": attempt, "IDTRAIN_RANK": str(rank),
                    "IDTRAIN_WORLD_SIZE": "4", "IDTRAIN_RESUME_STEP": "" if selected is None else str(selected),
                    "IDTRAIN_JOB_SPEC": f"/data/{relative}",
                    "IDTRAIN_RENDEZVOUS": f"tcp://worker-0:{29600+attempt_index}",
                    "PYTHONPATH": "/opt/compare:/opt/idd/train",
                }
                if reference:
                    env["COMPARISON_WRITE_EPOCH"] = str(epoch)
                command = [*DOCKER, "exec", *[arg for k, v in env.items() for arg in ("--env", f"{k}={v}")],
                           self.containers[role], PY_ROOT + "/bin/python", "/opt/idd/train/train.py",
                           "--job", f"/data/{relative}"]
                with (storage / f"{attempt}.log").open("wb") as stream:
                    children.append(subprocess.Popen(command, stdout=stream, stderr=stream))
            timeout = time.monotonic() + case["timeout_seconds"]
            while time.monotonic() < timeout:
                status = [proc.poll() for proc in children]
                if all(code == 0 for code in status):
                    terminal = "COMPLETED"
                    break
                if any(code not in (0, None) for code in status):
                    self.fence_control(attempt)
                    break
                time.sleep(.05)
            else:
                self.fence_control(attempt)
                for proc in children:
                    proc.wait(timeout=20)
                raise TimeoutError(f"{self.job}: timing control watchdog expired")
            for proc in children:
                proc.wait(timeout=20)
            if terminal:
                break
            committed = [int(p.name) for p in (self.shared / "comparison").glob("[0-9]*")
                         if (p / "manifest.json").is_file()]
            selected = max(committed, default=None)
        self.terminal_ns = time.monotonic_ns()
        return {"state": terminal or "FAILED", "spec": case["job"], "attempts": attempts}

    def fence_control(self, attempt):
        import os
        import signal
        for group, role in list(self.groups.items()):
            if not role.startswith("worker"):
                continue
            cgroup = self.cgroups[role]
            for pid in (cgroup / "cgroup.procs").read_text().split():
                try:
                    env = (Path("/proc") / pid / "environ").read_bytes().split(b"\0")
                    if ("IDTRAIN_ATTEMPT_ID=" + attempt).encode() in env:
                        os.kill(int(pid), signal.SIGKILL)
                except (FileNotFoundError, ProcessLookupError):
                    continue
