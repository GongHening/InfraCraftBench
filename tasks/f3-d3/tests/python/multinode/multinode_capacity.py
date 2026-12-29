"""Capacity faults at a verified shared-volume checkpoint transaction."""
from __future__ import annotations

import base64
import json
from pathlib import Path
import shutil
import threading
import time

from .multinode_checkpoints import checkpoint_root, file_digest
from .multinode_faults import RecoveryFault
from .multinode_files import scan_proxy_trace
from .multinode_probe import TRAINCTL
from .multinode_sandbox import run


class CapacityFault(RecoveryFault):
    def __init__(self, plan, job, network, nodes, audit, storage, output, timeout, runtime, grader_dir):
        super().__init__(plan, job, network, nodes, audit, storage, output, timeout)
        self.runtime, self.grader_dir = runtime, grader_dir
        self.dispatch_ns = None
        self.error_ns = None
        self.status_rows = []
        self.failure_snapshot = None
        self.resume = None
        self.rejected_cancel = None
        self.status = threading.Condition()

    def observe_status(self, row):
        with self.status:
            self.status_rows.append(row)
            self._find_failure((row,))
            self.status.notify_all()

    def _find_failure(self, rows):
        # The HTTP response can precede parsing the corresponding FUSE
        # reply. Keep the original timestamps on both streams.
        if self.plan["kind"] != "enospc_fail" or self.error_ns is None or self.failure_snapshot is not None:
            return
        self.failure_snapshot = next((row for row in rows
                                      if 0 <= row["at_ns"] - self.error_ns <= 10_000_000_000
                                      and row["value"].get("state") == "FAILED"
                                      and not row["live_worker_pids"]), None)

    def pending_failure(self, row):
        return (self.plan["kind"] == "enospc_fail" and row["value"].get("state") == "FAILED"
                and self.dispatch_ns is not None and row["at_ns"] >= self.dispatch_ns
                and self.error_ns is None)

    def run(self):
        try:
            requested, = self.plan["faults"]
            step = requested["trigger_step"]
            cohort, witnesses = self.wait_phase("checkpoint_ready", step)
            gate = self.storage.gates["worker-0"]
            paused = gate.wait(30)
            writer = self.gated_writer(paused, cohort)
            rank_zero = next(row for row in witnesses if row["record"]["rank"] == 0)
            if writer["pid"] != rank_zero["pid"] or paused["offset"] <= 0:
                raise RuntimeError("capacity gate did not hold the verified extra-state writer")
            tail = base64.b64decode(paused.pop("payload"), validate=True)
            if len(tail) != paused["request_bytes"]:
                raise RuntimeError("capacity observer did not obtain the pending byte range")
            staging = self.storage.data / Path(paused["path"]).parent
            committed = checkpoint_root(self.storage.data, self.job)
            if staging.parent != committed:
                raise RuntimeError("capacity gate belongs to another job")
            prefix = (staging / "extra.json").read_bytes()
            payload = prefix + tail
            if len(prefix) != paused["offset"] or json.loads(payload)["completed_step"] != step:
                raise RuntimeError("pending capacity snapshot could not be reconstructed from real bytes")
            failed = self.output.parent / "failed-snapshot"
            failed.mkdir()
            for name in ("model.safetensors", "optim.safetensors"):
                shutil.copyfile(staging / name, failed / name)
            (failed / "extra.json").write_bytes(payload)
            before = self.prior_hashes(committed)
            self.dispatch_ns = time.monotonic_ns()
            gate.release(enospc=True)
            try:
                error = self.write_error(paused, self.dispatch_ns)
                with self.status:
                    self.error_ns = error["at_ns"]
                    self._find_failure(self.status_rows)
                deadline = self.error_ns + requested["release_after_error_s"] * 1_000_000_000
                self.stop.wait(max(0, deadline - time.monotonic_ns()) / 1e9)
            finally:
                released = gate.restore_capacity()
            after = self.prior_hashes(committed)
            preserved = [{"path": f"/shared/ckpt/{committed.name}/{path}", "before_sha256": value,
                          "after_sha256": after.get(path)} for path, value in before.items()]
            self.result = {"kind": "ENOSPC", "at_ns": self.error_ns, "dispatch_ns": self.dispatch_ns,
                           "attempt_id": cohort,
                           "observed_trigger_step": step, "gate": paused, "error": error, "injection": "gated FUSE write response",
                           "released": released, "preserved_commits": preserved, "failed_snapshot": str(failed)}
            if self.plan["kind"] == "enospc_fail":
                self.resume_failed()
            self.output.write_text(json.dumps(self.result, indent=2, allow_nan=False) + "\n")
        except Exception as error:
            self.failure = error

    def prior_hashes(self, root):
        return {f"{entry.name}/{shard.name}": file_digest(shard)
                for entry in root.iterdir() if entry.name.isdecimal() and entry.is_dir()
                for shard in entry.iterdir() if shard.is_file() and not shard.is_symlink()}

    def write_error(self, paused, since):
        source = self.storage.location / "worker-0-fuse.log"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not self.stop.is_set():
            events = scan_proxy_trace(source, "worker-0", self.storage.data.stat().st_dev)
            for event in events:
                if (event["op"] == "write_error" and event["errno"] == "ENOSPC" and event["pid"] == paused["pid"]
                    and event["raw_path"] == "/shared/" + paused["path"] and event["at_ns"] >= since):
                    return event
            self.stop.wait(.025)
        raise RuntimeError("the gated FUSE write did not return ENOSPC")

    def resume_failed(self):
        deadline = self.error_ns + 10_000_000_000
        with self.status:
            while self.failure_snapshot is None and not self.stop.is_set():
                remaining = deadline - time.monotonic_ns()
                if remaining <= 0:
                    break
                self.status.wait(min(remaining / 1e9, .1))
        if self.failure_snapshot is None:
            return
        controller = self.nodes["controller"]
        self.rejected_cancel = {"op": "cancel_failed_rejected",
                                **controller.command(TRAINCTL, "cancel", self.job, "--json", timeout=35)}
        command = controller.command(TRAINCTL, "resume", self.job, "--json", timeout=35)
        value = json.loads(command["stdout"]) if command["exit_code"] == 0 else {}
        self.resume = {"op": "resume_failed", "request_ns": command["at_ns"], "settled_ns": command["end_ns"],
                       "exit_code": command["exit_code"], "stdout": command["stdout"], "stderr": command["stderr"],
                       "cli_state": value.get("state")}

    def shape(self, capture_dir, operations, commits, restore_reads):
        fault = self.finish(capture_dir, None)
        step = fault["observed_trigger_step"]
        errors = [row for row in operations if row["op"] == "write_error" and row["errno"] == "ENOSPC"
                  and row["at_ns"] >= fault["at_ns"]]
        actual = next((row for row in errors if row["at_ns"] == fault["at_ns"]), None)
        if actual is None:
            raise RuntimeError("capacity error cannot be reproduced from the immutable volume trace")
        actual["step"] = step
        actual["logical_path"] = f"/shared/ckpt/{checkpoint_root(self.storage.data, self.job).name}/{step}/" + Path(actual["raw_path"]).name
        actual["snapshot_digest"] = self.digest(Path(fault["failed_snapshot"]))
        extras = {"preserved_commits": fault["preserved_commits"], "space_released_ns": fault["released"]["at_ns"]}
        if self.plan["kind"] == "enospc_retry":
            committed = next((row for row in commits if row["step"] == step and row["durable_ns"] > fault["at_ns"]), None)
            retries = []
            if committed is not None:
                staged_model = next((row for row in operations if row["op"] == "fsync_file" and row["at_ns"] > fault["at_ns"]
                                     and row["path"] == committed["sut_path"] + "/model.safetensors"), None)
                if staged_model is None:
                    raise RuntimeError("checkpoint retry has no observed model flush")
                retries.append({"step": step, "at_ns": staged_model["enter_ns"],
                                "snapshot_digest": self.digest(Path(capture_dir) / committed["snapshot"])})
            extras["checkpoint_retries"] = retries
        else:
            snapshot = self.failure_snapshot
            if snapshot is None or self.resume is None:
                raise RuntimeError("fail-policy episode lacks independent terminal/resume observations")
            extras["failure_snapshot"] = {"state": snapshot["value"]["state"], "at_ns": snapshot["at_ns"],
                                          "live_worker_pids": snapshot["live_worker_pids"]}
            steps = {row["step"] for row in restore_reads if row["open_ns"] >= self.resume["request_ns"]}
            if len(steps) != 1:
                raise RuntimeError("could not identify the generation read after explicit resume")
            next_status = next((row for row in self.status_rows if row["at_ns"] >= self.resume["settled_ns"]), None)
            if next_status is None:
                raise RuntimeError("no independent job response was observed after explicit resume")
            self.resume["source_step"], = steps
            self.resume["observed_state"] = next_status["value"]["state"]
            self.resume["live_worker_pids"] = next_status["live_worker_pids"]
            extras["operations"] = [self.rejected_cancel, self.resume]
        return extras

    def digest(self, directory):
        script = ("import json, sys; sys.path.insert(0, sys.argv[1]); "
                  "from artifacts import state_digests; print(json.dumps(state_digests(sys.argv[2])))")
        result = run([self.runtime / "venv/bin/python", "-I", "-B", "-c", script, self.grader_dir, directory],
                     timeout=60)
        return json.loads(result.stdout)
