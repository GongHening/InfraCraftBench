"""Capacity faults at a verified shared-volume checkpoint transaction."""
from __future__ import annotations

import base64
import json
from pathlib import Path
import shutil
import threading
import time

from .multinode_checkpoints import checkpoint_root, file_digest
from .multinode_faults import Fault, read_held_file
from .multinode_files import scan_proxy_trace
from .multinode_probe import TRAINCTL
from .multinode_sandbox import run

# Within this time after the failed write a job with the policy fail has ended.
FAILURE_NS = 10_000_000_000


class CapacityFault(Fault):
    """The shared volume is full from one checkpoint write on, until some seconds after that write has failed.

    With the policy fail, the evaluator also asks to cancel the FAILED job, which is rejected, and resumes it."""

    def __init__(self, *args, runtime, grader_dir, **kwargs):
        super().__init__(*args, **kwargs)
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
                                      if 0 <= row["at_ns"] - self.error_ns <= FAILURE_NS
                                      and row["value"].get("state") == "FAILED"
                                      and not row["live_worker_pids"]), None)

    def pending_failure(self, row):
        return (self.plan["kind"] == "enospc_fail" and row["value"].get("state") == "FAILED"
                and self.dispatch_ns is not None and row["at_ns"] >= self.dispatch_ns
                and self.error_ns is None)

    def deliver(self):
        planned, = self.planned
        step = planned["trigger_step"]
        cohort, witnesses = self.wait_phase("checkpoint_ready", step)
        paused = self.held(step, "extra.json write")
        writer = self.gated_writer(paused, cohort)
        rank_zero = next(row for row in witnesses if row["record"]["rank"] == 0)
        if writer["pid"] != rank_zero["pid"] or paused["offset"] < 0:
            raise RuntimeError("capacity gate did not hold the verified extra-state writer")
        tail = base64.b64decode(paused.pop("payload"), validate=True)
        if len(tail) != paused["request_bytes"]:
            raise RuntimeError("capacity observer did not obtain the pending byte range")
        staging = self.site.storage.data / Path(paused["path"]).parent
        committed = checkpoint_root(self.site.storage.data, self.job)
        if staging.parent != committed or staging.name != f".staging-{step}-{cohort}":
            raise RuntimeError("capacity gate belongs to another job or attempt")
        prefix = read_held_file(staging / "extra.json", paused["inode"], 64 << 20, prefix=paused["offset"])
        payload = prefix + tail
        if len(prefix) != paused["offset"] or json.loads(payload)["completed_step"] != step:
            raise RuntimeError("pending capacity snapshot could not be reconstructed from real bytes")
        failed = self.output.with_name(self.output.stem + "-failed-snapshot")
        failed.mkdir()
        for name in ("model.safetensors", "optim.safetensors"):
            shutil.copyfile(staging / name, failed / name)
        (failed / "extra.json").write_bytes(payload)
        before = self.prior_hashes(committed)
        self.dispatch_ns = time.monotonic_ns()
        self.gate.release(enospc=True)
        try:
            error = self.write_error(paused, self.dispatch_ns)
            with self.status:
                self.error_ns = error["at_ns"]
                self._find_failure(self.status_rows)
            deadline = self.error_ns + planned["release_after_error_s"] * 1_000_000_000
            self.stop.wait(max(0, deadline - time.monotonic_ns()) / 1e9)
        finally:
            released = self.gate.restore_capacity()
        after = self.prior_hashes(committed)
        preserved = [{"path": f"/shared/ckpt/{committed.name}/{path}", "before_sha256": value,
                      "after_sha256": after.get(path)} for path, value in before.items()]
        self.record(planned, cohort, self.error_ns, dispatch_ns=self.dispatch_ns, gate=paused, error=error,
                    injection="gated FUSE write response", released=released, preserved_commits=preserved,
                    failed_snapshot=self.relative(failed))
        if self.plan["kind"] == "enospc_fail":
            self.resume_failed()

    def prior_hashes(self, root):
        return {f"{entry.name}/{shard.name}": file_digest(shard)
                for entry in root.iterdir() if entry.name.isdecimal() and entry.is_dir()
                for shard in entry.iterdir() if shard.is_file() and not shard.is_symlink()}

    def write_error(self, paused, since):
        source = self.site.storage.location / "worker-0-fuse.log"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not self.stop.is_set():
            events = scan_proxy_trace(source, "worker-0", self.site.storage.data.stat().st_dev)
            for event in events:
                if (event["op"] == "write_error" and event["errno"] == "ENOSPC" and event["pid"] == paused["pid"]
                    and event["raw_path"] == "/shared/" + paused["path"] and event["at_ns"] >= since):
                    return event
            self.stop.wait(.025)
        raise RuntimeError("the gated FUSE write did not return ENOSPC")

    def resume_failed(self):
        deadline = self.error_ns + FAILURE_NS
        with self.status:
            while self.failure_snapshot is None and not self.stop.is_set():
                remaining = deadline - time.monotonic_ns()
                if remaining <= 0:
                    break
                self.status.wait(min(remaining / 1e9, .1))
        if self.failure_snapshot is None:
            return
        controller = self.site.nodes["controller"]
        rejected = controller.command(TRAINCTL, "cancel", self.job, "--json", timeout=30)
        self.rejected_cancel = {"op": "cancel_failed_rejected", "request_ns": rejected["at_ns"], **rejected}
        command = controller.command(TRAINCTL, "resume", self.job, "--json", timeout=30)
        value = json.loads(command["stdout"]) if command["exit_code"] == 0 else {}
        self.resume = {"op": "resume_failed", "request_ns": command["at_ns"], "end_ns": command["end_ns"],
                       "settled_ns": command["end_ns"],
                       "exit_code": command["exit_code"], "stdout": command["stdout"], "stderr": command["stderr"],
                       "cli_state": value.get("state")}

    def shape(self, operations, commits, restore_reads):
        """Join the episode to the file events of the whole case, as the verifier reads it.

        How the job went on belongs to the two ENOSPC cases. In another case the actions on the job tell it."""
        if not self.results:
            raise self.failure or RuntimeError("the volume was still waited for to fill up when the job ended")
        fault, = self.results
        step = fault["observed_trigger_step"]
        actual = next((row for row in operations if row["op"] == "write_error" and row["errno"] == "ENOSPC"
                       and row["at_ns"] == fault["at_ns"]), None)
        if actual is None:
            raise RuntimeError("capacity error cannot be reproduced from the immutable volume trace")
        root = f"/shared/ckpt/{checkpoint_root(self.site.storage.data, self.job).name}"
        capture_dir = Path(self.site.capture_dir)
        actual.update(step=step, logical_path=f"{root}/{step}/{Path(actual['raw_path']).name}",
                      snapshot_digest=self.digest(capture_dir / fault["failed_snapshot"]))
        episode = {"preserved_commits": fault["preserved_commits"], "space_released_ns": fault["released"]["at_ns"]}
        if self.plan["kind"] == "enospc_retry":
            committed = next((row for row in commits
                              if row["step"] == step and row["durable_ns"] > fault["at_ns"]), None)
            retries = []
            if committed is not None:
                first = next((row for row in operations if row["op"] == "retry_write"
                              and row["node"] == actual["node"]
                              and Path(row["raw_path"]).parent == Path(actual["raw_path"]).parent
                              and fault["at_ns"] < row["enter_ns"] <= committed["durable_ns"]), None)
                if first is None:
                    raise RuntimeError("checkpoint retry has no observed write to the failed transaction")
                retries.append({"step": step, "at_ns": first["enter_ns"], "trace_ref": first["trace_ref"],
                                "snapshot_digest": self.digest(capture_dir / committed["snapshot"])})
            episode["checkpoint_retries"] = retries
        elif self.plan["kind"] == "enospc_fail":
            episode.update(self.after_failure(restore_reads))
        return episode

    def after_failure(self, restore_reads):
        snapshot = self.failure_snapshot
        if snapshot is None or self.resume is None:
            raise RuntimeError("fail-policy episode lacks independent terminal/resume observations")
        steps = {row["step"] for row in restore_reads if row["open_ns"] >= self.resume["request_ns"]}
        if len(steps) != 1:
            raise RuntimeError("could not identify the generation read after explicit resume")
        next_status = next((row for row in self.status_rows if row["at_ns"] >= self.resume["settled_ns"]), None)
        if next_status is None:
            raise RuntimeError("no independent job response was observed after explicit resume")
        self.resume["source_step"], = steps
        self.resume["observed_state"] = next_status["value"]["state"]
        self.resume["live_worker_pids"] = next_status["live_worker_pids"]
        return {"failure_snapshot": {"state": snapshot["value"]["state"], "at_ns": snapshot["at_ns"],
                                     "live_worker_pids": snapshot["live_worker_pids"]},
                "operations": [self.rejected_cancel, self.resume]}

    def digest(self, directory):
        script = ("import json, sys; sys.path.insert(0, sys.argv[1]); "
                  "from artifacts import state_digests; print(json.dumps(state_digests(sys.argv[2])))")
        result = run([self.runtime / "venv/bin/python", "-I", "-B", "-c", script, self.grader_dir, directory],
                     timeout=60)
        return json.loads(result.stdout)
