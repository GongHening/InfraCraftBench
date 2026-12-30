"""Independent checkpoint artifacts and concurrent public-list observations."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait
import hashlib
from http.client import IncompleteRead
import os
import json
from pathlib import Path
import shutil
import subprocess
import threading
import time
from urllib.parse import quote

from .multinode_probe import TRAINCTL, SubmissionFailure, http

SHARDS = ("model.safetensors", "optim.safetensors", "extra.json")


def file_digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def fingerprints(path):
    wanted = ("manifest.json", *SHARDS)
    observed = []
    for name in wanted:
        file = path / name
        if file.is_symlink() or not file.is_file():
            raise ValueError(f"checkpoint lacks regular {name}")
        info = file.stat()
        observed.append((info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns))
    return tuple(observed)


def validate_checkpoint(path, job, step):
    manifest_path = path / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    if (manifest["format"], manifest["job_id"], manifest["step"]) != ("f3-checkpoint-v2", job, step):
        raise ValueError("published checkpoint identity differs from its manifest")
    files = manifest["files"]
    if {entry["path"] for entry in files} != set(SHARDS) or len(files) != len(SHARDS):
        raise ValueError("published manifest does not describe the three required shards")
    for record in files:
        shard = path / record["path"]
        if shard.stat().st_size != record["bytes"] or file_digest(shard) != record["sha256"]:
            raise ValueError(f"published shard failed independent validation: {shard.name}")
    return manifest


def archive_blob(path, store, digest):
    """Deduplicate independently verified copies without changing archived bytes."""
    store.mkdir(mode=0o700, exist_ok=True)
    backing = store / digest
    try:
        os.link(path, backing)
        path.chmod(0o400)
    except FileExistsError:
        if backing.is_symlink() or backing.stat().st_size != path.stat().st_size:
            raise RuntimeError("an evaluator snapshot hash refers to a different file")
        alternate = path.with_suffix(path.suffix + ".dedup")
        os.link(backing, alternate)
        alternate.replace(path)


def checkpoint_root(backing, job):
    """The job- prefix may be part of the ID or added by the storage layout."""
    base = Path(backing) / "ckpt"
    candidates = [base / job, base / ("job-" + job)]
    if base.is_symlink() or any(path.is_symlink() for path in candidates):
        raise RuntimeError("linked checkpoint root")
    present = [path for path in candidates if path.is_dir()]
    if len(present) > 1:
        raise RuntimeError("ambiguous checkpoint roots for the same job")
    return present[0] if present else candidates[0]


class CheckpointSurvey:
    def __init__(self, controller, origin, backing, job, out, *, interval=.2, blob_store=None):
        self.controller = controller
        self.origin = origin
        self.backing = backing
        self.job = job
        self.out = Path(out)
        self.interval = interval
        self.blob_store = Path(blob_store) if blob_store is not None else None
        self.stop = threading.Event()
        self.seen = {}
        self.copies = 0
        self.snapshots = {}
        self.listed = {}
        self.views = []
        self.failure = None

    def __enter__(self):
        self.out.mkdir()
        (self.out / "snapshots").mkdir()
        self.record = (self.out / "checkpoint-views.jsonl").open("x", buffering=1)
        self.thread = threading.Thread(target=self.monitor, daemon=True)
        self.thread.start()
        return self

    @property
    def source(self):
        # The controller may create the directory after submit returns.
        return checkpoint_root(self.backing, self.job)

    def inspect(self):
        actual, invalid = [], []
        source = self.source
        if not source.is_dir():
            return actual, invalid
        for path in sorted(source.iterdir(), key=lambda item: item.name):
            if not path.name.isdecimal() or path.is_symlink() or not path.is_dir():
                continue
            step = int(path.name)
            try:
                signature = fingerprints(path)
                checked = self.seen.get(step)
                if checked is None or checked[0] != signature:
                    manifest = validate_checkpoint(path, self.job, step)
                    version = (step, signature[0][1], signature[0][-2], signature[0][-1])
                    if version not in self.snapshots:
                        # A copy during which the checkpoint disappeared leaves its directory behind.
                        snapshot = self.out / "snapshots" / f"{step}-{self.copies}"
                        self.copies += 1
                        snapshot.mkdir()
                        for name in ("manifest.json", *SHARDS):
                            shutil.copyfile(path / name, snapshot / name)
                        validate_checkpoint(snapshot, self.job, step)
                        if self.blob_store:
                            for record in manifest["files"]:
                                archive_blob(snapshot / record["path"], self.blob_store, record["sha256"])
                        self.snapshots[version] = {
                            "step": step, "attempt_id": manifest["attempt_id"], "source": str(path),
                            "directory_inode": path.stat().st_ino, "snapshot": str(snapshot.relative_to(self.out)),
                            "copied_ns": time.monotonic_ns(),
                        }
                    self.seen[step] = signature, version
                actual.append(step)
            except (FileNotFoundError, KeyError, TypeError, ValueError):
                invalid.append(step)
        return sorted(actual), sorted(invalid)

    def _query(self, path, raw):
        raw["before"] = http(self.origin, "GET", path)
        raw["cli"] = self.controller.command(TRAINCTL, "checkpoints", self.job, "--json", timeout=10)
        raw["after"] = http(self.origin, "GET", path)
        raw["at_ns"] = time.monotonic_ns()

    def _sample(self, pool, path):
        actual, invalid = self.inspect()
        raw = {"start_ns": time.monotonic_ns(), "actual_steps": actual, "invalid_steps": invalid}
        query = pool.submit(self._query, path, raw)
        # Keep collecting immutable copies while docker exec or either HTTP
        # request is stalled. Only this monitor thread ever updates snapshots.
        while not wait([query], timeout=self.interval).done:
            self.inspect()
        try:
            query.result()
        except (OSError, IncompleteRead, subprocess.TimeoutExpired) as error:
            stage = next(key for key in ("before", "cli", "after") if key not in raw)
            raw.update(at_ns=time.monotonic_ns(), stage=stage, transport_error=str(error),
                       error_type=type(error).__name__)
            self.record.write(json.dumps(raw, allow_nan=False) + "\n")
            self._note_listed(raw)
            return error

        self.record.write(json.dumps(raw, allow_nan=False) + "\n")
        self._note_listed(raw)
        before_code, before = raw["before"]
        after_code, after = raw["after"]
        cli, at_ns = raw["cli"], raw["at_ns"]
        # A controller that ends within a response leaves text that is no JSON behind the status line.
        if before_code == after_code == 200 and cli["exit_code"] == 0 and before == after and isinstance(after, dict):
            http_steps = [row["step"] for row in after["items"]]
            cli_steps = [row["step"] for row in json.loads(cli["stdout"])["items"]]
            self.views.append({"at_ns": at_ns, "http_steps": http_steps, "cli_steps": cli_steps,
                               "invalid_steps": invalid})
        return None

    def _note_listed(self, raw):
        # One complete HTTP reply shows that a commit is public, also when the list changed before
        # the second reply or that reply was lost. The end of the sample bounds its time.
        for stage in ("before", "after"):
            code, body = raw.get(stage, (None, None))
            if code == 200 and isinstance(body, dict):
                for item in body["items"]:
                    self.listed.setdefault((item["step"], item["attempt_id"]), raw["at_ns"])

    def monitor(self):
        try:
            path = "/api/v1/jobs/" + quote(self.job, safe="") + "/checkpoints"
            with ThreadPoolExecutor(max_workers=1) as pool:
                interrupted = None
                while not self.stop.is_set():
                    count = len(self.views)
                    error = self._sample(pool, path)
                    if error is not None:
                        interrupted = error
                    elif len(self.views) > count:
                        interrupted = None
                    self.stop.wait(self.interval)
                # If shutdown raced an interruption, try one complete new
                # triplet. Never reuse partial responses or a stale view.
                if interrupted is not None:
                    count = len(self.views)
                    error = self._sample(pool, path)
                    if len(self.views) == count:
                        raise error or interrupted
        except Exception as error:
            self.failure = error

    def finish(self):
        self.stop.set()
        self.thread.join()
        if self.failure:
            raise RuntimeError(f"continuous checkpoint observation was interrupted: "
                               f"{type(self.failure).__name__}: {self.failure}") from self.failure
        return {"snapshots": list(self.snapshots.values()), "views": self.views}

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join()
        self.record.close()


def publication(operations, destination, inode, copied_ns):
    """The rename that published the directory a copy was taken from: the last one before the copy."""
    published = [row for row in operations if row["op"] == "rename" and row["result"] == 0
                 and row["destination"] == destination and row["inode"] == inode and row["enter_ns"] <= copied_ns]
    return max(published, key=lambda row: row["enter_ns"], default=None)


def removal_ns(operations, path, since_ns):
    """When a published directory lost its name or its first file, or None."""
    return min((row["at_ns"] for row in operations if row["result"] == 0 and row["at_ns"] > since_ns
                and (row["op"] == "rename" and row["raw_path"] == path
                     or row["op"] == "unlink" and row["raw_path"].startswith(path + "/"))), default=None)


def directory_flushes(operations, rename):
    """The flushes of the parent directory that followed a rename: those of the thread that renamed, and all."""
    parent = str(Path(rename["destination"]).parent)
    flushes = sorted((row for row in operations if row["op"] == "fsync_dir" and row["result"] == 0
                      and row["path"] == parent and row["enter_ns"] >= rename["at_ns"]), key=lambda row: row["at_ns"])
    return [row for row in flushes if (row["node"], row["pid"]) == (rename["node"], rename["pid"])], flushes


def attach_durability(survey, operations, *, relative_prefix="", returned=frozenset(), undone=()):
    """Match immutable copies to a real rename and its parent-directory flush.

    The thread that renamed owes this flush. If its process ended first, the publication was interrupted: it is
    a commit from the first later flush on, whoever made it, and none at all if it was removed before that.
    returned names the (attempt, step) whose checkpoint call came back to the workload, undone the renames that a
    loss of power took back. first_listed_ns is None for a commit that no public list showed, and removed_ns for
    one that was never removed."""
    lost = {(row["node"], row["trace_ref"]["request_line"]) for row in undone}
    published = []
    for copy in survey.snapshots.values():
        step, attempt = copy["step"], copy["attempt_id"]
        destination = f"/shared/ckpt/{survey.source.name}/{step}"
        rename = publication(operations, destination, copy["directory_inode"], copy["copied_ns"])
        if rename is None:
            raise SubmissionFailure(f"checkpoint {step} was not published by a rename")
        if (rename["node"], rename["trace_ref"]["request_line"]) in lost:
            continue
        own, flushes = directory_flushes(operations, rename)
        removed = removal_ns(operations, destination, rename["at_ns"])
        interrupted = not own and (attempt, step) not in returned
        durable = next(iter(flushes if interrupted else own), None)
        if interrupted and removed is not None and (durable is None or removed < durable["at_ns"]):
            continue
        if durable is None:
            raise SubmissionFailure(f"no directory flush followed the publication of checkpoint {step}")
        published.append({"step": step, "attempt_id": attempt,
                          "sut_path": destination, "snapshot": relative_prefix + copy["snapshot"],
                          "publish_ns": rename["at_ns"], "durable_ns": durable["at_ns"], "removed_ns": removed,
                          "interrupted": interrupted, "first_listed_ns": survey.listed.get((step, attempt)),
                          "publish_trace_ref": rename["trace_ref"],
                          "durable_trace_ref": durable["trace_ref"]})
    return sorted(published, key=lambda row: row["publish_ns"])
