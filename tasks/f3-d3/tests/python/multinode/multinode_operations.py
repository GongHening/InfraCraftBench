"""Public F3-D3 lifecycle actions with independent status and worker observations."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import threading
import time

from .multinode_probe import TRAINCTL, SubmissionFailure, job_identity, stage_input
from .multinode_queries import job_status

ACTION_SECONDS = {"submit": 60, "cancel": 30, "resume": 30}


class JobActions:
    """trainctl actions on the jobs of one deployment, and what a client sees of a job right after each."""

    def __init__(self, nodes, audit, origin):
        self.nodes, self.audit, self.origin = nodes, audit, origin
        self.rows = []
        self.current = None

    def live_workers(self, job):
        with self.audit.lock:
            return sorted(row["pid"] for row in self.audit.attempts.values() if row["job_id"] == job
                          and row["pid"] in self.nodes[row["node"]].pids())

    def status(self, job):
        body = job_status(self.origin, job)
        return {"at_ns": time.monotonic_ns(), "value": body, "live_worker_pids": self.live_workers(job)}

    def command(self, *argv):
        seconds = ACTION_SECONDS[argv[0]]
        try:
            return self.nodes["controller"].command(TRAINCTL, *argv, "--json", timeout=seconds)
        except subprocess.TimeoutExpired as error:
            raise SubmissionFailure(f"trainctl {argv[0]} did not return within {seconds} s") from error

    def queue(self, spec):
        """Submit a second job of the same shape. The first one holds the slots, so it has to wait."""
        path = stage_input(self.nodes["controller"], "queued-operation.job",
                           json.dumps({**spec, "name": spec["name"] + "-queued"}, allow_nan=False))
        command = self.command("submit", path)
        if command["exit_code"] != 0:
            raise SubmissionFailure("a second valid job was rejected while the first one ran")
        try:
            return command, job_identity(command)
        except (KeyError, TypeError, ValueError) as error:
            raise SubmissionFailure("the submission of a second job returned no job identity") from error

    def execute(self, op, verb, job):
        self.current = op
        command = self.command(verb, job)
        # Check rank exit immediately. A later HTTP round trip can hide an early cancel reply.
        pids = self.live_workers(job)
        observed = self.status(job)
        row = {"op": op, "job": job, "request_ns": command["at_ns"], "end_ns": command["end_ns"],
               "settled_ns": observed["at_ns"],
               "exit_code": command["exit_code"], "stdout": command["stdout"], "stderr": command["stderr"],
               "observed_state": observed["value"]["state"], "live_worker_pids": sorted(set(pids + observed["live_worker_pids"])),
               "actual_status": observed}
        self.rows.append(row)
        return row


class OperationTrial(JobActions):
    """The planned actions on one job, one after another. capacity is the fault that comes in between."""

    def __init__(self, plan, primary, nodes, audit, origin, output, timeout, capacity):
        super().__init__(nodes, audit, origin)
        self.plan, self.primary, self.capacity = plan, primary, capacity
        self.output = Path(output)
        self.timeout = timeout
        self.stop = threading.Event()
        self.failure = None
        self.resumed = []

    def __enter__(self):
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()
        return self

    def wait(self, job, wanted, timeout):
        until = time.monotonic() + timeout
        while not self.stop.is_set() and time.monotonic() < until:
            row = self.status(job)
            if row["value"]["state"] in wanted:
                return row
            self.stop.wait(.05)
        raise SubmissionFailure(f"job {job} did not become {' or '.join(sorted(wanted))}")

    def checkpoint_done(self, step, until):
        while not self.stop.is_set() and time.monotonic() < until:
            try:
                return self.audit.wait(lambda row: row["record"]["event"] == "checkpoint_done"
                                       and row["record"]["job_id"] == self.primary and row["record"]["rank"] == 0
                                       and row["record"]["step"] == step, .25)
            except TimeoutError:
                continue
        raise RuntimeError(f"operation at checkpoint {step} had no workload witness")

    def resume(self, op):
        row = self.execute(op, "resume", self.primary)
        if row["exit_code"] != 0:
            raise SubmissionFailure(f"{op}: the resume of a {self.rows[-2]['observed_state']} job was rejected")
        self.resumed.append(row)

    def wait_capacity(self):
        """Wait until the volume has filled up during a checkpoint and has room again."""
        while not self.capacity.done.wait(.1):
            if self.stop.is_set():
                raise RuntimeError("the case ended before the volume had filled up")
        if not self.capacity.results:
            raise self.capacity.failure or RuntimeError("the volume did not fill up")

    def run(self):
        try:
            until = time.monotonic() + self.timeout
            self.wait(self.primary, {"RUNNING"}, 90)
            submitted, second = self.queue(self.plan["job"])
            waiting, primary = self.wait(second, {"PENDING"}, 10), self.status(self.primary)
            cancelled = self.execute("cancel_pending", "cancel", second)
            cancelled.update(queued_submit=submitted, queued_status=waiting, primary_status=primary)
            if cancelled["observed_state"] != "CANCELLED" or cancelled["live_worker_pids"]:
                raise SubmissionFailure("the waiting job did not settle as a cancelled job")

            witness = self.checkpoint_done(self.plan["job"]["checkpoint"]["interval_steps"] - 1, until)
            self.execute("cancel_running", "cancel", self.primary)["checkpoint_witness"] = witness
            self.execute("cancel_again", "cancel", self.primary)
            self.resume("resume_cancelled")
            self.wait(self.primary, {"RUNNING"}, 60)
            self.execute("resume_running_rejected", "resume", self.primary)

            self.wait_capacity()
            self.execute("cancel_blocked", "cancel", self.primary)
            # A cancellation that takes longer than it may is on record. The job goes on either way.
            self.wait(self.primary, {"CANCELLED", "FAILED"}, 120)
            self.resume("resume_blocked")
            self.wait(self.primary, {"SUCCEEDED"}, until - time.monotonic())
            self.execute("resume_succeeded_rejected", "resume", self.primary)
            self.execute("cancel_succeeded_rejected", "cancel", self.primary)
        except Exception as error:
            self.failure = error
        self.output.write_text(json.dumps(self.rows, indent=2, allow_nan=False) + "\n")

    def awaits_resume(self, state, now_ns):
        """Whether a job that is CANCELLED or FAILED is about to be resumed, so that the case goes on."""
        if state == "FAILED" and self.current not in ("cancel_blocked", "resume_blocked"):
            return False
        return len(self.resumed) < 2 or now_ns <= self.resumed[-1]["settled_ns"]

    def finish(self, restore_reads):
        # After success the trial still sends two commands, each followed by a status request.
        self.thread.join(timeout=2 * (ACTION_SECONDS["cancel"] + 3))
        if self.failure:
            raise self.failure
        if self.thread.is_alive():
            raise RuntimeError("the actions were unfinished when the case became terminal")
        for index, row in enumerate(self.rows):
            if row in self.resumed:
                # Until the next action that ends the job, its ranks read what this resume restored.
                until = next((later["request_ns"] for later in self.rows[index + 1:]
                              if later["op"].startswith("cancel_")), float("inf"))
                steps = {read["step"] for read in restore_reads if row["request_ns"] <= read["open_ns"] < until}
                if len(steps) != 1:
                    raise SubmissionFailure(f"{row['op']}: the ranks restored {sorted(steps)}, not one checkpoint")
                row["source_step"], = steps
        return self.rows

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join()
