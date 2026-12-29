"""Measure cgroup usage, live checkpoint inventory and process state."""
import os
from pathlib import Path
import re
import stat
import threading
import time

from cluster import ClockTrace


# Logs, job records and small metadata a node may keep outside the checkpoint accounts.
NODE_ALLOWANCE = 4 << 20
SMALL_FILE = 65536


def regular_files(root):
    """Regular files below root. The platform may remove entries during the walk."""
    for directory, _, names in os.walk(root):
        for name in names:
            path = Path(directory, name)
            try:
                stamp = path.lstat()
            except OSError:
                continue
            if stat.S_ISREG(stamp.st_mode):
                yield path, stamp


def count_files(*roots):
    return sum({(stamp.st_dev, stamp.st_ino): stamp.st_size
                for root in roots for _, stamp in regular_files(root)}.values())


def occupancy(cluster):
    """Checkpoint bytes of both tiers, the transaction metadata, and staging anywhere else on the nodes."""
    metadata = cluster.storage["io"] / "transactions"
    total = count_files(cluster.shared, cluster.blob.objects, cluster.blob.uploads, metadata)
    for role, data in cluster.storage.items():
        other = count_files(data, cluster.tmp[role]) - (count_files(metadata) if role == "io" else 0)
        total += max(0, other - NODE_ALLOWANCE)
    return total


class Sampler:
    def __init__(self, cluster):
        self.cluster = cluster
        self.stop = threading.Event()
        self.trace = ClockTrace(cluster.out / "samples.jsonl")
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def sample(self):
        while not self.stop.is_set():
            cluster = self.cluster
            try:
                memory = {}
                for role, group in cluster.cgroups.items():
                    memory[role] = {"current": int((group / "memory.current").read_text()),
                                    "peak": int((group / "memory.peak").read_text()) if (group / "memory.peak").exists() else None,
                                    "events": dict((field, int(value)) for field, value in
                                                   (line.split() for line in (group / "memory.events").read_text().splitlines())),
                                    "cpu": dict((field, int(value)) for field, value in
                                                (line.split() for line in (group / "cpu.stat").read_text().splitlines()))}
                self.trace.record(op="sample", memory=memory, storage_bytes=occupancy(cluster))
            except Exception as error:
                self.trace.record(op="sample_error", error=repr(error))
            self.stop.wait(.10)

    def close(self):
        self.stop.set()
        self.thread.join()
        self.trace.out.close()


def generation_inventory(cluster):
    store = cluster.shared / "ckpt" / cluster.job
    with cluster.blob.lock:
        remote = dict(cluster.blob.index)
        uploads = dict(cluster.blob.active)
    local = sorted(str(path.relative_to(store)) for path, _ in regular_files(store))
    stage = [file for file in local if file.startswith(".")]
    # Whatever is neither part of a generation nor the final model is abandoned, unless it is small metadata.
    owned = re.compile(re.escape(cluster.job) + r"/(final\.safetensors|[0-9]+/(manifest\.json|rank-[0-3]/"
                       r"(model\.safetensors|optim\.safetensors|extra\.json|padding\.bin)))")
    files = [(str(path.relative_to(cluster.shared)), stamp.st_size) for path, stamp in regular_files(cluster.shared)]
    files += [("ckpt/" + key, row["bytes"]) for key, row in remote.items()]
    abandoned = sorted({name for name, size in files if size > SMALL_FILE
                        and not (name.startswith("ckpt/") and owned.fullmatch(name.removeprefix("ckpt/")))})
    return {"local": local, "remote": sorted(remote), "uploads": sorted(uploads), "stage": stage,
            "abandoned": abandoned}


def verify_processing(cluster, terminal):
    statuses = [cluster.call("/worker/status", role=f"worker-{rank}")[1] for rank in range(4)]
    return {"terminal": terminal["state"], "worker_status": statuses,
            "all_stopped": not any(worker.get("running") for worker in statuses)}


class CatalogSampler:
    """Observe catalog visibility while writes, recovery and retention are active."""

    def __init__(self, cluster):
        self.cluster = cluster
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def sample(self):
        while not self.stop.is_set():
            try:
                self.cluster.call(f"/api/v1/jobs/{self.cluster.job}/checkpoints")
            except Exception as error:
                self.cluster.trace.record(op="catalog_error", error=repr(error))
            self.stop.wait(.5)

    def close(self):
        self.stop.set()
        self.thread.join()
