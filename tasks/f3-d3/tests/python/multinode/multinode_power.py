"""A loss of power on all nodes of a deployment, and the start that follows it."""
from __future__ import annotations

import json
import os
from pathlib import Path, PurePosixPath
import shutil
import signal
import time
from urllib.parse import quote

from .multinode_checkpoints import checkpoint_root
from .multinode_faults import Fault
from .multinode_files import COMMITTED, scan_proxy_trace
from .multinode_observe import identity
from .multinode_operations import JobActions
from .multinode_probe import SubmissionFailure, deploy, readiness
from .multinode_queries import PAGES, http_all, job_status, public_query, query_items
from .multinode_sandbox import NODE_IDS

CUT_SECONDS = 20


def held_rename(row, held):
    """Which reply completes the in-progress publication from worker zero."""
    return (row["op"] == "rename" and row["node"] == "worker-0"
            and row["pid"] == held["pid"] and row["inode"] == held["inode"]
            and row["raw_path"] == "/shared/" + held["source"] and row["destination"] == "/shared/" + held["path"]
            and row["enter_ns"] <= held["at_ns"] <= row["at_ns"])


def unflushed_names(operations, directories, *, held=None):
    """The publications and creations in these directories that no flush of the directory followed, newest first.

    A flush counts if it was requested on any node after the change had taken effect. A checkpoint that was renamed
    out of the way stays there: the directory would come back without the files that were deleted since."""
    def effective_at(row):
        # The gated rename took effect before it waited for our reply. A different node may have
        # flushed the directory during that wait, before the proxy could log the rename's reply.
        if held and held_rename(row, held):
            return held["at_ns"]
        return row["at_ns"]

    flushed, changes = {}, []
    for row in operations:
        if row["result"] != 0:
            continue
        if row["op"] == "fsync_dir":
            flushed[row["path"]] = max(row["enter_ns"], flushed.get(row["path"], 0))
        elif row["op"] == "create" or row["op"] == "rename" and COMMITTED.fullmatch(row["destination"]):
            changes.append((str(PurePosixPath(row.get("destination", row["raw_path"])).parent), row))
    return sorted((row for parent, row in changes if parent in directories and effective_at(row) > flushed.get(parent, 0)),
                  key=effective_at, reverse=True)


def take_back(changes, volume, lost):
    """Undo changes of names on the backing volume, in the given order, where they still can be undone.

    What had been created moves to the directory lost, which no node can see. Returns the changes undone."""
    def local(path):
        return volume / PurePosixPath(path).relative_to("/shared")

    undone = []
    for change in changes:
        renamed = change["op"] == "rename"
        current = local(change["destination"] if renamed else change["raw_path"])
        former = local(change["raw_path"]) if renamed else lost / f"{change['inode']}-{current.name}"
        try:
            if current.lstat().st_ino != change["inode"] or os.path.lexists(former):
                continue
            current.rename(former)
        except (FileNotFoundError, NotADirectoryError):
            continue  # It was removed since, or lies in a directory that is lost itself.
        # A taken-back rename must put the same directory back under its staging name.
        restored = former.lstat()
        if restored.st_ino != change["inode"] or os.path.lexists(current):
            raise RuntimeError("could not confirm the rollback of a shared-volume name")
        undone.append({**change, "restored_inode": restored.st_ino, "undone_ns": time.monotonic_ns()})
    return undone


class PowerLoss(Fault):
    """One loss of power, and deploy.sh start on every node.

    Every process ends at once, /tmp is empty afterwards, and new names in the checkpoint directories that no
    flush followed are taken back. Each /data file returns to its last observed flush, under its current name."""

    def __init__(self, *args, queue_job=False, **kwargs):
        super().__init__(*args, **kwargs)
        self.queue_job = queue_job  # Whether a second job is submitted right before the cut, and cancelled after it.
        self.operations = []
        self.killed_by_node = {}

    def deliver(self):
        planned, = self.planned
        site = self.site
        actions = JobActions(site.nodes, site.audit, site.origin)
        queued = None
        if planned["phase"] == "step_compute":
            # Leave the CLI and the reads outside the computation we want to interrupt.
            # No other checkpoint is due between this one and the target step.
            step, interval = planned["trigger_step"], self.plan["job"]["checkpoint"]["interval_steps"]
            previous = step // interval * interval - 1
            prepared, _ = self.wait_phase("checkpoint_done", previous)
            shown = self.shown()
            if self.queue_job:
                queued = actions.queue(self.plan["job"])
            try:
                cohort, witness = self.moment(planned)
                with site.audit.lock:
                    if cohort != prepared or self.step_ended(cohort, step):
                        raise RuntimeError(f"missed the computation of step {step} before the power cut")
            except Exception:
                if queued:
                    actions.execute("cancel_pending", "cancel", queued[1])
                raise
        else:
            # The FUSE reply keeps rank zero inside the publication while the client reads.
            cohort, witness = self.moment(planned)
            shown = self.shown()
        site.dark.set()
        self.broken = True  # Until every node is ready again.
        cut_ns, killed = self.cut()
        row = self.record(planned, cohort, cut_ns, signal=9, killed=killed, killed_by_node=self.killed_by_node,
                          shown=shown, phase_witness=witness)
        for node in site.nodes.values():
            self.empty(Path(f"/proc/{node.pid}/root/tmp"))
        row["local_volumes"] = {name: site.storage.restore_local(name) for name in site.nodes}
        row["undone"] = self.undo()
        if self.gate is not None and not any(held_rename(change, self.gate.witness) for change in row["undone"]):
            # A flushed or untraceable publication was not rolled back. Do not judge recovery from that state.
            raise RuntimeError("the held checkpoint publication could not be rolled back")
        row["start_ns"] = time.monotonic_ns()
        try:
            row["ready_ns"] = self.start()
        except SubmissionFailure as error:
            row["deploy_error"] = str(error)
            raise
        self.broken = False
        if queued:
            submitted, job = queued
            before, primary = actions.status(job), actions.status(self.job)
            cancelled = actions.execute("cancel_pending", "cancel", job)
            cancelled.update(queued_submit=submitted, queued_status=before, primary_status=primary)
            self.operations = actions.rows

    def shown(self):
        """What a client can read of the job right before the cut."""
        root, at_ns = "/api/v1/jobs/" + quote(self.job, safe=""), time.monotonic_ns()
        status = job_status(self.site.origin, self.job)
        description = "checkpoint query before the loss of power"
        checkpoints = query_items(public_query(self.site.origin, root + "/checkpoints", description), description)
        if any(type(row.get("step")) is not int or not isinstance(row.get("attempt_id"), str)
               for row in checkpoints):
            raise SubmissionFailure("invalid checkpoint identity before the loss of power")
        pages = {kind: http_all(self.site.origin, root, kind, stopped=self.stop) for kind in PAGES}
        for row in pages["logs"]:
            if (not isinstance(row.get("attempt_id"), str) or type(row.get("rank")) is not int
                    or row.get("stream") not in ("stdout", "stderr") or not isinstance(row.get("text"), str)):
                raise SubmissionFailure("invalid log record before the loss of power")
        return {"at_ns": at_ns, "end_ns": time.monotonic_ns(), "status": status, "checkpoints": checkpoints, **pages}

    def cut(self):
        """SIGKILL every process of the platform on all nodes. They are frozen, so none sees another one end.

        A process inside a held operation freezes only when the operation returns, which is not waited for. A fatal
        signal ends a frozen process of cgroup v2."""
        nodes = self.site.nodes
        freezers = [node.cg / "cgroup.freeze" for node in nodes.values()]
        killed = {name: {} for name in nodes}
        until = time.monotonic() + CUT_SECONDS
        try:
            for freezer in freezers:
                freezer.write_text("1")
            cut_ns = time.monotonic_ns()
            while alive := {pid: name for name, node in nodes.items() for pid in node.pids()}:
                if time.monotonic() > until:
                    raise RuntimeError(f"processes survived the loss of power: {sorted(alive)}")
                for pid, name in alive.items():
                    try:
                        fd = os.pidfd_open(pid)
                        try:
                            if pid not in nodes[name].pids():
                                continue
                            try:
                                ticks = identity(pid)
                            except FileNotFoundError:
                                continue
                            signal.pidfd_send_signal(fd, signal.SIGKILL)
                            killed[name].setdefault(pid, {"pid": pid, "start_time_ticks": ticks,
                                                         "at_ns": time.monotonic_ns()})
                        finally:
                            os.close(fd)
                    except ProcessLookupError:
                        pass
                if self.gate is not None and self.gate.pending:
                    self.gate.release()
                time.sleep(.005)
        finally:
            for freezer in freezers:
                freezer.write_text("0")
        self.killed_by_node = {name: [tasks[pid] for pid in sorted(tasks)] for name, tasks in killed.items()}
        return cut_ns, sorted(set().union(*killed.values()))

    @staticmethod
    def empty(directory):
        for path in directory.iterdir():
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
            else:
                path.unlink()

    def undo(self):
        # The proxies log a reply before they send it, so with no process left the logs are complete.
        storage = self.site.storage
        device = storage.data.stat().st_dev
        operations = []
        for name in self.site.nodes:
            log = storage.location / f"{name}-fuse.log"
            operations += scan_proxy_trace(log, name, device, trace_name=self.relative(log), include_created=True)
        directories = {"/shared", "/shared/ckpt", f"/shared/ckpt/{checkpoint_root(storage.data, self.job).name}"}
        lost = storage.mount / "lost"
        lost.mkdir(exist_ok=True)
        held = self.gate.witness if self.gate is not None else None
        return take_back(unflushed_names(operations, directories, held=held), storage.data, lost)

    def start(self):
        """deploy.sh start on each node, in the order of the first start."""
        nodes, agents = self.site.nodes, self.site.agents
        for name in (*NODE_IDS[1:], "controller"):
            if name == "controller":
                # From the first launch on, the ranks have to be followed as before.
                self.site.training.follow_agents()
            reply = deploy(nodes[name], "start", 50)
            if reply["exit_code"] != 0:
                raise SubmissionFailure(f"start on {name} after the loss of power exited {reply['exit_code']}: "
                                        + reply["stderr"][-400:])
            agents[name] = {**agents[name], "pids": sorted(nodes[name].pids())}
        # The last start command ends the outage. The readiness probes must not extend the recovery budget.
        last_start_ns = reply["end_ns"]
        self.site.dark.clear()
        probes = readiness(nodes, 0)[-1]["node_probes"]
        for name, probe in probes.items():
            if probe["api_url"] != agents[name]["api_url"]:
                raise SubmissionFailure(f"the api_url of {name} changed after the loss of power")
            if (not probe["pids"] or json.loads(probe["status_command"]["stdout"]).get("ready") is not True
                    or probe["health_status"] != 200 or probe["ready_status"] != 200
                    or probe["health_body"] != {"ok": True} or probe["ready_body"] != {"ok": True}):
                raise SubmissionFailure(f"{name} was not ready after the loss of power")
        return last_start_ns
