"""Public F3-D3 lifecycle actions with independent status and worker observations."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import threading
import time
from urllib.parse import quote

from .multinode_probe import TRAINCTL, SubmissionFailure, http, job_identity, stage_input


class OperationTrial:
    def __init__(self, plan, primary, nodes, audit, origin, output, timeout):
        self.plan, self.primary = plan, primary
        self.nodes, self.audit, self.origin = nodes, audit, origin
        self.output = Path(output)
        self.timeout = timeout
        self.stop = threading.Event()
        self.rows = []
        self.failure = None
        self.resume = None

    def __enter__(self):
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()
        return self

    def status(self, job):
        code, body = http(self.origin, "GET", "/api/v1/jobs/" + quote(job, safe=""))
        if code != 200:
            raise SubmissionFailure(f"operational probe could not observe job {job}: HTTP {code}")
        with self.audit.lock:
            pids = sorted(row["pid"] for row in self.audit.attempts.values() if row["job_id"] == job
                          and row["pid"] in self.nodes[row["node"]].pids())
        return {"at_ns": time.monotonic_ns(), "value": body, "live_worker_pids": pids}

    def wait(self, job, wanted, timeout):
        until = time.monotonic() + timeout
        while not self.stop.is_set() and time.monotonic() < until:
            row = self.status(job)
            if row["value"]["state"] in wanted:
                return row
            self.stop.wait(.05)
        raise SubmissionFailure(f"operational probe did not observe {sorted(wanted)} for {job}")

    def execute(self, op, verb, job):
        try:
            command = self.nodes["controller"].command(TRAINCTL, verb, job, "--json", timeout=35)
        except subprocess.TimeoutExpired as error:
            raise SubmissionFailure(f"trainctl {verb} did not return within {error.timeout} s") from error
        observed = self.status(job)
        row = {"op": op, "job": job, "request_ns": command["at_ns"], "settled_ns": observed["at_ns"],
               "exit_code": command["exit_code"], "stdout": command["stdout"], "stderr": command["stderr"],
               "observed_state": observed["value"]["state"], "live_worker_pids": observed["live_worker_pids"],
               "actual_status": observed}
        self.rows.append(row)
        return row

    def run(self):
        try:
            deadline = time.monotonic() + self.timeout
            controller = self.nodes["controller"]
            self.wait(self.primary, {"RUNNING"}, 90)
            secondary_spec = {**self.plan["job"], "name": self.plan["job"]["name"] + "-queued"}
            input_path = stage_input(controller, "queued-operation.job",
                                     json.dumps(secondary_spec, allow_nan=False))
            alternate = controller.command(TRAINCTL, "submit", input_path, "--json")
            if alternate["exit_code"] != 0:
                raise SubmissionFailure("operational fixture could not enqueue a second valid job")
            secondary = job_identity(alternate)
            before = self.wait(secondary, {"PENDING"}, 10)
            cancelled = self.execute("cancel_pending", "cancel", secondary)
            cancelled["queued_submit"] = alternate
            cancelled["queued_status"] = before
            if cancelled["observed_state"] != "CANCELLED" or cancelled["live_worker_pids"]:
                raise SubmissionFailure("queued fixture did not settle as a cancelled job")

            checkpoint_step = self.plan["job"]["checkpoint"]["interval_steps"] - 1
            witness = None
            while not self.stop.is_set() and time.monotonic() < deadline:
                try:
                    witness = self.audit.wait(lambda row: row["record"]["event"] == "checkpoint_done"
                                              and row["record"]["job_id"] == self.primary
                                              and row["record"]["rank"] == 0
                                              and row["record"]["step"] == checkpoint_step, .25)
                    break
                except TimeoutError:
                    continue
            if witness is None:
                raise RuntimeError(f"operation at checkpoint {checkpoint_step} had no workload witness")
            stopped = self.execute("cancel_running", "cancel", self.primary)
            stopped["checkpoint_witness"] = witness
            self.execute("cancel_again", "cancel", self.primary)
            self.resume = self.execute("resume_cancelled", "resume", self.primary)
            if self.resume["exit_code"] != 0:
                raise SubmissionFailure("resume of the cancelled operational fixture was rejected")
            self.wait(self.primary, {"RUNNING"}, 60)
            self.execute("resume_running_rejected", "resume", self.primary)
            self.wait(self.primary, {"SUCCEEDED"}, deadline - time.monotonic())
            self.execute("resume_succeeded_rejected", "resume", self.primary)
            self.execute("cancel_succeeded_rejected", "cancel", self.primary)
            self.output.write_text(json.dumps(self.rows, indent=2, allow_nan=False) + "\n")
        except Exception as error:
            self.failure = error
            self.output.write_text(json.dumps(self.rows, indent=2, allow_nan=False) + "\n")

    def finish(self, restore_reads):
        self.thread.join(timeout=10)
        if self.failure:
            raise self.failure
        if self.thread.is_alive():
            raise RuntimeError("operation timeline was unfinished when the case became terminal")
        for record in self.rows:
            if record["op"] == "resume_cancelled":
                steps = {read["step"] for read in restore_reads if read["open_ns"] >= record["request_ns"]}
                if len(steps) != 1:
                    raise SubmissionFailure("resume did not expose a unique parser-verified source")
                record["source_step"], = steps
        return self.rows

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join()
