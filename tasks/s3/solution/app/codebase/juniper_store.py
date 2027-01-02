# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Transactional two-tier storage for Juniper's four checkpoint producers.

One journal per job records the cohort that may write, the generation in flight, the committed
generations and those being erased. Space is reserved and a removal is recorded before any file
changes, and a commit is recorded after its files. A restarted service can therefore finish or undo
whatever the last one left.
"""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import decimal
import errno
import fcntl
import functools
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import threading
import traceback
import urllib.parse
import uuid

from device import observe

# The profile of single-host.md keeps less padding than the original scale.
PAD_BYTES = (16 if os.environ.get("IDD_CHECKPOINT_PROFILE") == "juniper-single-host-v4" else 1536) * 1024 * 1024
RANK_BYTES = PAD_BYTES // 4
CHUNK = 64 * 1024
MAX_FILE_BYTES = 512 * 1024 * 1024
# What the quota rule in measurements.md adds to the shards of a new generation.
MANIFEST_BYTES = 64 * 1024
JOURNAL_BYTES = 1024 * 1024
# A reader gives up its lock without notice, so a generation it holds is tried again.
READER_POLL_SECONDS = .25
ROLES = {"model.safetensors": "model", "optim.safetensors": "optimizer",
         "extra.json": "extra", "padding.bin": "padding"}
IDENTITY = re.compile(r"[A-Za-z0-9_-]{1,96}\Z")


def encoded(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + "." + uuid.uuid4().hex)
    try:
        with temporary.open("xb") as out:
            out.write(encoded(value))
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def measure(stream, sink=None):
    """Length and SHA-256 of a stream, which is copied to sink on the way."""
    digest, size = hashlib.sha256(), 0
    while block := stream.read(CHUNK):
        digest.update(block)
        size += len(block)
        if sink is not None:
            sink.write(block)
    return size, digest.hexdigest()


def measure_file(path):
    with path.open("rb") as stream:
        return measure(stream)


def intact(path, expected):
    """Whether the file can be read and has the expected length and SHA-256."""
    try:
        return measure_file(path) == expected
    except OSError:
        return False


def stamp(path):
    # Without the change time: linking the final model updates it although no byte changes.
    stat = path.stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns]


def blocks(stream, size):
    """The next size bytes of a producer's connection."""
    while size:
        block = stream.read(min(CHUNK, size))
        if not block:
            raise OSError("producer disconnected before the declared length")
        size -= len(block)
        yield block


@contextlib.contextmanager
def pins(directory, operation):
    """Hold a flock on a generation directory. Readers share it and an erasure excludes them."""
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, operation)
        yield
    finally:
        os.close(fd)


def inventory(manifest):
    """Length and SHA-256 of each of a generation's 17 files."""
    raw = encoded(manifest)
    return {"manifest.json": (len(raw), hashlib.sha256(raw).hexdigest()),
            **{row["path"]: (row["bytes"], row["sha256"]) for row in manifest["files"]}}


def footprint(record):
    return 2 * sum(size for size, _ in inventory(record["manifest"]).values())


def declared(transaction):
    return 2 * sum(sum(sizes.values()) for sizes in transaction["ranks"].values())


def required(state, key, journal_bytes):
    """Both tiers, the resident journals and room for atomic metadata replacements."""
    transaction = state["transactions"][key]
    total = declared(transaction) + 2 * MANIFEST_BYTES + journal_bytes + max(JOURNAL_BYTES, 2 * journal_bytes)
    if int(key) + 1 == state["spec"]["max_steps"]:
        total += 2 * transaction["ranks"]["0"]["model.safetensors"]
    return total


def quota(state):
    return int(decimal.Decimal(str(state["spec"]["ckpt_quota_gb"])) * 1_000_000_000)


def shortfall(state, key, journal_bytes):
    """Quota bytes the generation in flight lacks once everything being erased is gone."""
    return required(state, key, journal_bytes) + sum(map(footprint, state["commits"].values())) - quota(state)


def waits_for_space(state, journal_bytes):
    """Whether the active cohort can only write its next generation once a committed one is gone."""
    return state["active"] is not None and any(
        len(transaction["ranks"]) == 4 and not transaction["ready"] and shortfall(state, key, journal_bytes) > 0
        for key, transaction in state["transactions"].items())


def unwanted(state, key, steps, journal_bytes):
    """Whether a generation is to be erased. steps lists the valid commits, whose newest always stays."""
    if key not in state["commits"]:
        return key in state["removing"]
    if sum(step > int(key) for step in steps) >= state["spec"]["checkpoint"]["keep_last"]:
        return True
    if int(key) in steps:
        return int(key) != steps[-1] and waits_for_space(state, journal_bytes)
    # The next switch reports a damaged generation, so it stays while a cohort is active.
    return state["active"] is None or waits_for_space(state, journal_bytes)


def withdraw(state, key):
    """Take a commit out of the catalog. Its bytes count until they are erased."""
    state["removing"][key] = footprint(state["commits"].pop(key))


class Fenced(Exception):
    pass


class Blob:
    def __init__(self, endpoint, token):
        self.target = urllib.parse.urlsplit(endpoint)
        self.headers = {"Authorization": "Bearer " + token}

    def request(self, method, key="", body=None, size=None, *, prefix=None, epoch=None, sink=None):
        """One exchange. HEAD and GET return an object's length and SHA-256, or None if it is absent."""
        target = self.target
        kind = http.client.HTTPSConnection if target.scheme == "https" else http.client.HTTPConnection
        path = target.path.rstrip("/") + ("/epochs" if method == "POST" else "/objects")
        if prefix is not None:
            path += "?" + urllib.parse.urlencode({"prefix": prefix})
        else:
            path += "/" + urllib.parse.quote(key, safe="/")
        connection = kind(target.hostname, target.port, timeout=90, blocksize=CHUNK)
        headers = self.headers.copy()
        if method == "POST":
            headers["Content-Type"] = "application/json"
        if method in ("PUT", "DELETE"):
            headers["X-Write-Epoch"] = str(epoch)
        if size is not None:
            headers["Content-Length"] = str(size)
        try:
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            if response.status == 404 and method in ("HEAD", "GET"):
                return None
            if response.status == 409:
                raise Fenced("BlobStore rejected an obsolete writer")
            if not 200 <= response.status < 300:
                raise OSError("BlobStore %s %s returned %d" % (method, key, response.status))
            if method == "POST":
                return json.loads(response.read())["epoch"]
            if prefix is not None:
                return json.loads(response.read())["objects"]
            length = response.getheader("Content-Length")
            if method == "HEAD":
                return int(length), response.getheader("ETag").strip('"')
            received = measure(response, sink)
            if method == "GET" and received[0] != int(length):
                # An interrupted transfer says nothing about the object.
                raise OSError("BlobStore ended %s early" % key)
            return received
        finally:
            connection.close()

    def claim(self, job, attempt):
        epoch = self.request("POST", job, body=encoded({"attempt_id": attempt}))
        if type(epoch) is not int or epoch < 1:
            raise OSError("invalid BlobStore write epoch")
        return epoch

    def fetch(self, key, sink=None):
        """Length and SHA-256 of the bytes stored now. HEAD only repeats what was uploaded."""
        return self.request("GET", key, sink=sink)

    def upload(self, key, path, epoch):
        with path.open("rb") as source:
            self.request("PUT", key, body=source, size=path.stat().st_size, epoch=epoch)

    def mirror(self, key, path, expected, epoch):
        """Upload a file unless an earlier try already did."""
        if self.request("HEAD", key) != expected:
            self.upload(key, path, epoch)

    def stage(self, key, chunks, size, epoch):
        # An earlier try can leave a complete object that no reply confirmed. Remove it first,
        # because the reservation covers one copy.
        if self.request("HEAD", key) is not None:
            self.request("DELETE", key, epoch=epoch)
        self.request("PUT", key, body=chunks, size=size, epoch=epoch)

    def download(self, key, path, expected):
        """Replace a damaged or missing local file with the object's content."""
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".rebuild")
        try:
            with temporary.open("wb") as out:
                if self.fetch(key, out) != expected:
                    raise OSError("BlobStore copy changed during a rebuild: " + key)
                out.flush()
                os.fsync(out.fileno())
            os.replace(temporary, path)
            sync_directory(path.parent)
        finally:
            temporary.unlink(missing_ok=True)

    def remove_prefix(self, prefix, epoch):
        for row in self.request("GET", prefix=prefix):
            self.request("DELETE", row["key"], epoch=epoch)


class Store:
    """Checkpoint transactions of all jobs.

    cv guards the journals and is held only for short steps. A job's owner lock serializes the
    changes of its cohort with erasures, and is always taken before cv.
    """

    def __init__(self, root, data, blob, cohort=None):
        self.root, self.data, self.blob = Path(root), Path(data) / "transactions", blob
        self.root.mkdir(parents=True, exist_ok=True)
        self.data.mkdir(parents=True, exist_ok=True)
        self.cv = threading.Condition(threading.RLock())
        self.inflight, self.operations = {}, {}
        self.cohort = cohort
        # Jobs for the janitor to look at, at first every job that the last service left.
        self.sweep = {path.parent.name for path in self.data.glob("*/state.json")}

    def state(self, job):
        path = self.data / job / "state.json"
        if path.exists():
            return json.loads(path.read_bytes())
        return {"active": None, "epoch": None, "spec": None, "selection": None,
                "transactions": {}, "commits": {}, "removing": {}}

    def save(self, job, state):
        atomic_json(self.data / job / "state.json", state)

    def journal_bytes(self):
        """Count actual transaction files, including any shadow left by a crashed writer."""
        files = {}
        for path in self.data.rglob("*"):
            if path.is_file():
                stamp = path.stat()
                files[stamp.st_dev, stamp.st_ino] = stamp.st_size
        return sum(files.values())

    def wake(self, job):
        """Let the janitor and all waiting requests look at the journal again. The caller holds cv."""
        self.sweep.add(job)
        self.cv.notify_all()

    def active(self, job, attempt):
        state = self.state(job)
        if state["active"] != attempt:
            raise Fenced("attempt no longer owns this job")
        return state

    @contextlib.contextmanager
    def lease(self, job, attempt):
        with self.cv:
            # Keep the original epoch even if a switch occurs mid-stream.
            epoch = self.active(job, attempt)["epoch"]
            self.inflight[job] = self.inflight.get(job, 0) + 1
        try:
            yield epoch
        finally:
            with self.cv:
                self.inflight[job] -= 1
                if not self.inflight[job]:
                    self.cv.notify_all()

    def exclusive(self, job, name):
        """The lock for one kind of work on a job. Only one generation is in flight at a time."""
        with self.cv:
            return self.operations.setdefault((job, name), threading.Lock())

    def stage(self, job, attempt, key):
        return self.root / job / (".stage-%s-%s" % (attempt, key))

    @staticmethod
    def manifest(job, key, transaction):
        files = transaction["files"]
        return {"format": "s3-sharded-v1", "job_id": job, "attempt_id": transaction["attempt"],
                "step": int(key), "world_size": 4, "pad_bytes": PAD_BYTES,
                "files": [files[path] for path in sorted(files)]}

    @staticmethod
    def record(directory, manifest):
        return {"manifest": manifest, "stamps": {rel: stamp(directory / rel) for rel in inventory(manifest)}}

    def sync_names(self, directory):
        """Make a generation directory and the path to it durable."""
        for path in (directory, directory.parent, self.root):
            sync_directory(path)

    def valid(self, job, key, record):
        """Whether every file has an intact copy. An unchanged local file is not read again."""
        for rel, expected in inventory(record["manifest"]).items():
            path = self.root / job / key / rel
            with contextlib.suppress(OSError):
                if stamp(path) == record["stamps"][rel]:
                    continue
            if not intact(path, expected) and self.blob.fetch("%s/%s/%s" % (job, key, rel)) != expected:
                return False
        return True

    def catalog(self, job):
        with self.cv:
            commits = self.state(job)["commits"]
        return sorted(int(key) for key, record in commits.items() if self.valid(job, key, record))

    def reconcile(self, job, key, manifest, directory, epoch):
        """Compare the content of both tiers and rebuild each bad copy from the other tier.

        Intact copies stay untouched. Raise ValueError if a file has no intact copy.
        """
        expected = inventory(manifest)
        remote = "%s/%s/" % (job, key)

        def compare(rel):
            return intact(directory / rel, expected[rel]), self.blob.fetch(remote + rel) == expected[rel]

        with ThreadPoolExecutor(max_workers=4) as pool:
            copies = dict(zip(expected, pool.map(compare, expected)))
        lost = [rel for rel, copy in copies.items() if not any(copy)]
        if lost:
            raise ValueError("no intact copy of " + ", ".join(lost))
        # One file at a time, so that a rebuild needs little space beside the generations.
        for rel, (local, mirrored) in copies.items():
            if not local:
                self.blob.download(remote + rel, directory / rel, expected[rel])
            if not mirrored:
                self.blob.upload(remote + rel, directory / rel, epoch)
        self.sync_names(directory)
        return self.record(directory, manifest)

    def recover(self, job, key, transaction, epoch):
        """Finish a publication whose remote manifest was installed. Return None if it was not.

        The service that sent the manifest may have died before the reply. Only the inventory
        that this transaction recorded says what the files must contain.
        """
        if len(transaction["files"]) != 16 or self.blob.request("HEAD", "%s/%s/manifest.json" % (job, key)) is None:
            return None
        stage, dest = self.stage(job, transaction["attempt"], key), self.root / job / key
        directory = dest if dest.exists() else stage
        record = self.reconcile(job, key, self.manifest(job, key, transaction), directory, epoch)
        if directory == stage:
            os.rename(stage, dest)
            sync_directory(dest.parent)
        return record

    def retire(self, job, successor):
        """End the cohort's authority, first in BlobStore and then here. The caller holds the owner lock."""
        epoch = self.blob.claim(job, successor)
        with self.cv:
            state = self.state(job)
            state.update(active=None, epoch=epoch)
            self.save(job, state)
            # Waiting requests of the old cohort now fail and give up their leases.
            self.cv.notify_all()
        return epoch

    def end(self, job):
        """Revoke the write authority of a job that gets no further cohort."""
        with self.exclusive(job, "owner"):
            # A controller that dies before it records the end starts another cohort, and BlobStore
            # never accepts a superseded ID again. So every end needs an ID of its own.
            self.retire(job, "%s-end-%s" % (job, uuid.uuid4().hex))
        return {"ended": True}

    def switch(self, job, attempt=None, spec=None):
        """Settle what the last cohort left and hand the job to a new one, if there is one."""
        with self.exclusive(job, "owner"):
            with self.cv:
                state = self.state(job)
            if attempt and state["active"] == attempt:
                return state["selection"]
            # A dead I/O process can leave a PUT running on the server. It has to be fenced
            # there before anything is inspected. Without a successor, end has already done so.
            epoch = self.retire(job, attempt) if attempt else state["epoch"]
            with self.cv:
                self.cv.wait_for(lambda: not self.inflight.get(job))
                state = self.state(job)
            # Nothing else changes this journal until it is saved below. The old cohort is
            # fenced and has left, and the janitor needs the owner lock.
            rejected, verified = [], set()

            def reject(key, error):
                rejected.append({"step": int(key), "reason": str(error)})

            for key, transaction in state["transactions"].items():
                record = None
                try:
                    record = self.recover(job, key, transaction, epoch)
                except ValueError as error:
                    reject(key, error)
                if record:
                    state["commits"][key] = record
                    verified.add(key)
                else:
                    state["removing"][key] = state["removing"].get(key, 0) + declared(transaction)
            selected = None
            for key in sorted(state["commits"], key=int, reverse=True) if attempt else ():
                try:
                    if key not in verified:
                        state["commits"][key] = self.reconcile(
                            job, key, state["commits"][key]["manifest"], self.root / job / key, epoch)
                    selected = int(key)
                    break
                except ValueError as error:
                    reject(key, error)
                    withdraw(state, key)
            selection = {"resume_step": selected, "rejected": rejected}
            state.update(active=attempt, spec=spec or state["spec"], selection=selection, transactions={})
            with self.cv:
                self.save(job, state)
                self.wake(job)
            return selection

    def wait_step(self, job, attempt, key, ready):
        """Wait up to two seconds until the generation is committed or ready(journal). The caller holds cv."""
        state = None

        def reached():
            # Read the journal on every wake. The cohort can be replaced during the wait.
            nonlocal state
            state = self.active(job, attempt)
            if key in state["commits"]:
                if state["commits"][key]["manifest"]["attempt_id"] != attempt:
                    raise Fenced("generation already published")
                return True
            return ready(state)

        self.cv.wait_for(reached, timeout=2)
        return state

    def admit(self, job, key, state):
        """Reserve the space of the generation in flight as soon as it is free. The caller holds cv."""
        transaction, commits = state["transactions"][key], state["commits"]
        if transaction["ready"]:
            return True
        if len(transaction["ranks"]) < 4:
            return False
        kept = footprint(commits[max(commits, key=int)]) if commits else 0
        journals = self.journal_bytes()
        if required(state, key, journals) + kept > quota(state) and len(commits) <= 1 and not state["removing"]:
            raise OSError(errno.ENOSPC, "the quota cannot hold this generation beside the newest commit")
        # The remains of an earlier cohort's try at this step have the same remote names.
        if key in state["removing"] or shortfall(state, key, journals) + sum(state["removing"].values()) > 0:
            return False
        observe("reservation", job=job, attempt=transaction["attempt"], step=int(key), ranks=transaction["ranks"],
                terminal=int(key) + 1 == state["spec"]["max_steps"])
        transaction["ready"] = True
        self.save(job, state)
        self.cv.notify_all()
        return True

    def declare(self, job, attempt, step, rank, sizes):
        """Record the lengths of one rank's files and wait for the generation's reservation."""
        if set(sizes) != ROLES.keys() or any(
                type(size) is not int or not 1 <= size <= MAX_FILE_BYTES for size in sizes.values()):
            raise ValueError("invalid rank file lengths")
        if sizes["padding.bin"] != RANK_BYTES:
            raise ValueError("incorrect padding range")
        key, producer = str(step), str(rank)
        with self.cv:
            state = self.active(job, attempt)
            if key not in state["commits"]:
                transaction = state["transactions"].setdefault(
                    key, {"attempt": attempt, "ranks": {}, "files": {}, "ready": False})
                if len(state["transactions"]) != 1:
                    raise ValueError("previous generation still in flight")
                if producer not in transaction["ranks"]:
                    transaction["ranks"][producer] = sizes
                    self.save(job, state)
                    self.wake(job)
                elif transaction["ranks"][producer] != sizes:
                    raise ValueError("rank declaration changed")
            state = self.wait_step(job, attempt, key, functools.partial(self.admit, job, key))
            if key in state["commits"]:
                return {"ready": True, "committed": True}
            transaction = state["transactions"][key]
            return {"ready": transaction["ready"], "committed": False, "files": sorted(transaction["files"])}

    def put(self, job, attempt, step, rank, name, size, stream):
        """Store one declared shard in both tiers."""
        key, rel = str(step), "rank-%d/%s" % (rank, name)
        with self.lease(job, attempt) as epoch, self.exclusive(job, rel):
            with self.cv:
                state = self.active(job, attempt)
                committed, transaction = state["commits"].get(key), state["transactions"].get(key)
            if committed:
                if committed["manifest"]["attempt_id"] != attempt:
                    raise Fenced("generation already published")
                previous = next(row for row in committed["manifest"]["files"] if row["path"] == rel)
            elif transaction and transaction["ready"] and transaction["ranks"][str(rank)][name] == size:
                previous = transaction["files"].get(rel)
            else:
                raise ValueError("unreserved shard")
            digest = hashlib.sha256()
            if previous:
                # The producer lost the reply. Publication relies on the bytes stored for the first
                # request, so the repeated ones only have to be the same.
                for block in blocks(stream, size):
                    digest.update(block)
                if (size, digest.hexdigest()) != (previous["bytes"], previous["sha256"]):
                    raise ValueError("acknowledged shard changed")
                return previous
            target = self.stage(job, attempt, key) / rel
            temporary = target.with_name(name + ".tmp")
            report = functools.partial(observe, job=job, attempt=attempt, step=step, rank=rank,
                                       path=str(temporary))
            target.parent.mkdir(parents=True, exist_ok=True)
            # A crash can leave a copy that the journal does not know. The reservation covers only one.
            target.unlink(missing_ok=True)
            try:
                report("local_shard_open", role=name, expected_bytes=size)
                with temporary.open("wb") as out:
                    def chunks():
                        written = 0
                        for block in blocks(stream, size):
                            out.write(block)
                            digest.update(block)
                            written += len(block)
                            if name == "padding.bin" and written in (size // 4, size):
                                out.flush()
                                phase = "before_fsync" if written == size else "padding_write_25_percent"
                                report(phase, bytes=written)
                            yield block
                        out.flush()
                        os.fsync(out.fileno())
                        # The pages count against this node's memory until they are dropped.
                        os.posix_fadvise(out.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                        report("shard_fsync", role=name)

                    self.blob.stage("%s/%s/%s" % (job, key, rel), chunks(), size, epoch)
                os.replace(temporary, target)
                sync_directory(target.parent)
            finally:
                temporary.unlink(missing_ok=True)
            row = {"rank": rank, "role": ROLES[name], "path": rel, "bytes": size, "sha256": digest.hexdigest()}
            if name == "padding.bin":
                row["pad_offset"] = rank * RANK_BYTES
            with self.cv:
                state = self.active(job, attempt)
                files = state["transactions"][key]["files"]
                files[rel] = row
                self.save(job, state)
                if len(files) == 16:
                    self.cv.notify_all()
            return row

    def progress(self, job, attempt, step):
        """Wait for the commit that rank zero requests."""
        with self.cv:
            state = self.wait_step(job, attempt, str(step), lambda state: False)
            return {"committed": str(step) in state["commits"]}

    def publish(self, job, attempt, step):
        """Commit the generation in flight once its 16 shards are durable."""
        key = str(step)
        with self.lease(job, attempt) as epoch, self.exclusive(job, "manifest.json"):
            with self.cv:
                state = self.wait_step(job, attempt, key,
                                       lambda state: len(state["transactions"][key]["files"]) == 16)
                if key in state["commits"]:
                    return {"committed": True}
                transaction = state["transactions"][key]
            if len(transaction["files"]) != 16:
                return {"committed": False}
            stage, dest = self.stage(job, attempt, key), self.root / job / key
            if stage.exists():
                manifest = self.manifest(job, key, transaction)
                path = stage / "manifest.json"
                if not path.exists():
                    observe("all_files_synced_before_manifest", job=job, attempt=attempt, step=step,
                            path=str(stage))
                    atomic_json(path, manifest)
                self.sync_names(stage)
                # Once the remote manifest is installed the generation counts, even if no reply
                # arrives. A cohort that lost a rank may not get there.
                if self.cohort and not self.cohort(job, attempt):
                    raise Fenced("cohort exited before generation publication")
                expected = inventory(manifest)["manifest.json"]
                self.blob.mirror("%s/%s/manifest.json" % (job, key), path, expected, epoch)
                os.rename(stage, dest)
                sync_directory(dest.parent)
                record = self.record(dest, manifest)
            else:
                # The last service renamed the directory and died before it recorded the commit.
                record = self.recover(job, key, transaction, epoch)
                if record is None:
                    raise OSError("missing durable generation")
            with self.cv:
                state = self.active(job, attempt)
                state["commits"][key] = record
                del state["transactions"][key]
                self.save(job, state)
                self.wake(job)
                # Under cv, so neither the catalog nor the janitor is ahead of the report.
                observe("manifest_durable", job=job, attempt=attempt, step=step, path=str(dest))
            return {"committed": True}

    def final(self, job, attempt):
        """Publish rank zero's terminal model as the final model in both tiers."""
        rel = "rank-0/model.safetensors"
        with self.lease(job, attempt) as epoch, self.exclusive(job, "final"):
            with self.cv:
                state = self.active(job, attempt)
            key = str(state["spec"]["max_steps"] - 1)
            expected = inventory(state["commits"][key]["manifest"])[rel]
            source, target = self.root / job / key / rel, self.root / job / "final.safetensors"
            self.blob.mirror(job + "/final.safetensors", source, expected, epoch)
            # Another name for the durable model file takes no space. If an earlier try already
            # made it, the rename does nothing and leaves the temporary name.
            temporary = target.with_suffix(".tmp")
            temporary.unlink(missing_ok=True)
            os.link(source, temporary)
            os.replace(temporary, target)
            temporary.unlink(missing_ok=True)
            sync_directory(target.parent)
            return {"durable": True}

    def erase(self, job, key):
        """Remove a generation from the catalog, then from both tiers. The caller holds the owner lock."""
        with self.cv:
            state = self.state(job)
            if key in state["commits"]:
                withdraw(state, key)
                self.save(job, state)
        self.blob.remove_prefix("%s/%s/" % (job, key), state["epoch"])
        directory = self.root / job
        for remains in (directory / key, *directory.glob(".stage-*-" + key)):
            if remains.exists():
                shutil.rmtree(remains)
                sync_directory(directory)
        with self.cv:
            state = self.state(job)
            del state["removing"][key]
            self.save(job, state)
            self.cv.notify_all()

    def collect(self, job):
        """Erase what the job no longer needs. Return whether a reader still holds some of it."""
        held = False
        with self.cv:
            state = self.state(job)
        for key in sorted({*state["commits"], *state["removing"]}, key=int):
            directory = self.root / job / key
            with self.exclusive(job, "owner"), contextlib.ExitStack() as pin:
                steps = self.catalog(job)
                with self.cv:
                    if not unwanted(self.state(job), key, steps, self.journal_bytes()):
                        continue
                try:
                    if directory.exists():
                        pin.enter_context(pins(directory, fcntl.LOCK_EX | fcntl.LOCK_NB))
                except BlockingIOError:
                    held = True
                    continue
                self.erase(job, key)
        return held

    def janitor(self):
        """Erase unwanted generations of all jobs for as long as the service runs."""
        later = set()
        while True:
            with self.cv:
                self.cv.wait_for(lambda: self.sweep, timeout=READER_POLL_SECONDS if later else None)
                jobs, self.sweep, later = self.sweep | later, set(), set()
            for job in jobs:
                try:
                    if self.collect(job):
                        later.add(job)
                except Exception:
                    # Nobody else would erase anything, so a failed try is repeated.
                    traceback.print_exc()
                    later.add(job)
