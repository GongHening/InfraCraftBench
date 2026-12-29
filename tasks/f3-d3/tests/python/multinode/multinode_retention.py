"""Attribute a gated post-publication directory scan independently of public polling."""
from __future__ import annotations

from contextlib import contextmanager, ExitStack
import json
from pathlib import Path
import select
import threading
import time

from .multinode_checkpoints import checkpoint_root, publication_trace, validate_checkpoint
from .multinode_files import scan_proxy_trace
from .multinode_observe import identity
from .multinode_queries import _host_pid


def verify_publication(fault, commits, operations):
    """Do not credit a scan of a still-undurable or unrelated generation."""
    scan = fault["phase_witness"]["filesystem"]
    step = fault["observed_trigger_step"]
    destination = f"/shared/{scan['path']}/{step}"
    published = [row for row in commits if row["step"] == step and row["attempt_id"] == fault["attempt_id"]
                 and row["sut_path"] == destination and row["durable_ns"] <= scan["at_ns"] <= fault["at_ns"]]
    if len(published) != 1 or not any(
            row["op"] == "rename" and row["destination"] == destination and row["result"] == 0
            and row["inode"] == scan["commit_inode"] and row["at_ns"] == published[0]["publish_ns"]
            for row in operations):
        raise RuntimeError("retention witness does not bind to a durable checkpoint publication")


class RetentionScans:
    def __init__(self, storage, nodes, baseline, directory):
        self.storage = storage
        self.nodes = nodes
        self.directory = directory
        self.lock = threading.Lock()
        self.requests = []
        self.skipped = []
        status = json.loads(baseline["controller"]["status_command"]["stdout"])
        self.pid = _host_pid(nodes["controller"], status["runner_pid"])
        self.ticks = identity(self.pid)

    @contextmanager
    def polling(self, kind):
        with self.lock:
            row = {"kind": kind, "start_ns": time.monotonic_ns(), "end_ns": None}
            self.requests.append(row)
        try:
            yield
        finally:
            with self.lock:
                row["end_ns"] = time.monotonic_ns()

    def overlaps(self, when):
        with self.lock:
            return any(row["start_ns"] <= when and (row["end_ns"] is None or when <= row["end_ns"])
                       for row in self.requests)

    def disarm(self):
        # Also release an unused gate on the other node. It could already be
        # waiting in the kernel or reach its first scan after the signal.
        with ExitStack() as cleanup:
            for gate in self.storage.gates.values():
                cleanup.callback(gate.disarm_scan)

    def close(self):
        self.disarm()
        with self.lock:
            data = {"controller_pid": self.pid, "controller_ticks": self.ticks,
                    "observer_requests": self.requests, "skipped": self.skipped}
            (self.directory / "retention-scans.json").write_text(json.dumps(data) + "\n")

    def wait(self, job, cohort, step, writer, stop, timeout=30):
        gates = self.storage.gates
        links = {gates[node].link: node for node in ("worker-0", "controller")}
        until = time.monotonic() + timeout
        while not stop.is_set() and time.monotonic() < until:
            readable, _, _ = select.select(list(links), [], [], .1)
            for link in readable:
                node = links[link]
                gate = gates[node]
                scan = dict(gate.wait(3), node=node)
                if scan["op"] != "readdir" or scan["commit"] != step or scan.get("entry") != str(step):
                    raise RuntimeError("unexpected retention gate operation")
                pid, ticks = ((self.pid, self.ticks) if node == "controller"
                              else (writer["pid"], writer["start_time_ticks"]))
                root = checkpoint_root(self.storage.data, job)
                # A FUSE request can identify the calling thread. Only accept
                # a thread shown by the kernel to belong to the verified process.
                caller = scan["pid"]
                owned = caller == pid or Path(f"/proc/{pid}/task/{caller}").is_dir()
                if (scan["path"] != f"ckpt/{root.name}" or not owned
                        or (node == "controller" and self.overlaps(scan["at_ns"]))):
                    self.skipped.append(scan)
                    gate.rearm_scan()
                    continue
                generation = root / str(step)
                if generation.is_symlink() or generation.stat().st_ino != scan["commit_inode"]:
                    raise RuntimeError("retention gate observed a different checkpoint generation")
                # A visible renamed directory may still lack its parent flush.
                # Never block the operation needed to make the generation durable,
                # or attribute a later flush to an earlier controller scan.
                trace = self.storage.location / "worker-0-fuse.log"
                events = scan_proxy_trace(trace, "worker-0", self.storage.data.stat().st_dev)
                evidence = publication_trace(events, f"/shared/{scan['path']}/{step}",
                                             scan["commit_inode"], through=scan["at_ns"])
                if evidence is None:
                    self.skipped.append(dict(scan, reason="publication not durable at scan"))
                    gate.rearm_scan()
                    continue
                publish, flush = evidence
                scan.update(publish_ns=publish["at_ns"], durable_ns=flush["at_ns"],
                            publication_trace=publish["trace_ref"], flush_trace=flush["trace_ref"])
                manifest = validate_checkpoint(generation, job, step)
                if (manifest["attempt_id"] != cohort or writer["attempt_id"] != cohort
                        or manifest["world_size"] != writer["world_size"]):
                    raise RuntimeError("retention scan belongs to a different cohort")
                if pid not in self.nodes[node].pids() or identity(pid) != ticks:
                    raise RuntimeError("retention scanner changed before injection")
                scan.update(process_pid=pid, start_time_ticks=ticks,
                            observation_log=f"{self.directory.name}/retention-scans.json")
                for other in gates.values():
                    if other is not gate:
                        other.disarm_scan()
                return gate, scan
        raise TimeoutError("no attributable post-publication checkpoint scan")
