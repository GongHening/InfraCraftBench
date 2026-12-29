# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Transactional two-tier storage for Juniper's four checkpoint producers."""
import contextlib
import decimal
import fcntl
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import threading
import urllib.parse
import uuid

CHUNK = 1024 * 1024
PAD_BYTES = 1536 * CHUNK
RANK_BYTES = PAD_BYTES // 4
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


def digest_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for part in iter(lambda: stream.read(CHUNK), b""):
            digest.update(part)
    return digest.hexdigest()


def stamp(path):
    stat = path.stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def pins(directory, operation):
    @contextlib.contextmanager
    def hold():
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, operation)
            yield
        finally:
            os.close(fd)
    return hold()


class Fenced(Exception):
    pass


class Blob:
    def __init__(self, endpoint, token):
        self.target = urllib.parse.urlsplit(endpoint)
        self.headers = {"Authorization": "Bearer " + token}

    def request(self, method, key="", body=None, size=None, prefix=None, *, epoch=None):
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
            if type(epoch) is not int or epoch < 1:
                raise Fenced("missing write epoch")
            headers["X-Write-Epoch"] = str(epoch)
        try:
            if size is not None:
                headers["Content-Length"] = str(size)
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            if method == "HEAD" and response.status == 404:
                return None
            if response.status == 409:
                raise Fenced("BlobStore rejected an obsolete writer")
            if not 200 <= response.status < 300:
                raise OSError("BlobStore %s %s returned %d" % (method, key, response.status))
            if method == "HEAD":
                return int(response.getheader("Content-Length")), response.getheader("ETag", "").strip('"')
            if method == "POST":
                return json.loads(response.read())["epoch"]
            if prefix is not None:
                return json.loads(response.read())["objects"]
            response.read()
        finally:
            connection.close()

    def claim(self, job, attempt):
        epoch = self.request("POST", job, body=encoded({"attempt_id": attempt}))
        if type(epoch) is not int or epoch < 1:
            raise OSError("invalid BlobStore write epoch")
        return epoch

    def mirror(self, key, path, checksum, epoch):
        existing = self.request("HEAD", key)
        if existing and existing[0] == path.stat().st_size and existing[1] in (checksum, "sha256-" + checksum):
            return
        if existing:
            self.request("DELETE", key, epoch=epoch)
        with path.open("rb") as source:
            self.request("PUT", key, body=source, size=path.stat().st_size, epoch=epoch)

    def stage(self, key, chunks, size, epoch):
        # A previous attempt can leave a complete but unadvertised remote
        # version. Remove it before starting another upload under its reservation.
        if self.request("HEAD", key) is not None:
            self.request("DELETE", key, epoch=epoch)
        self.request("PUT", key, body=chunks, size=size, epoch=epoch)

    def remove_prefix(self, prefix, epoch):
        for row in self.request("GET", prefix=prefix):
            if row["key"].startswith(prefix):
                self.request("DELETE", row["key"], epoch=epoch)


class Store:
    def __init__(self, root, data, blob, cohort=None):
        self.root, self.data, self.blob = Path(root), Path(data) / "transactions", blob
        self.root.mkdir(parents=True, exist_ok=True)
        self.data.mkdir(parents=True, exist_ok=True)
        self.cv = threading.Condition(threading.RLock())
        self.inflight, self.operations = {}, {}
        self.cohort = cohort

    def state(self, job):
        path = self.data / job / "state.json"
        if path.exists():
            return json.loads(path.read_bytes())
        return {"active": None, "commits": {}, "transactions": {}}

    def save(self, job, state):
        atomic_json(self.data / job / "state.json", state)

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

    def locked_file(self, job, step, rel):
        with self.cv:
            return self.operations.setdefault((job, step, rel), threading.Lock())

    def stage(self, job, attempt, step):
        return self.root / job / (".stage-%s-%d" % (attempt, step))

    def remove(self, job, step, epoch):
        directory = self.root / job / str(step)
        with pins(directory, fcntl.LOCK_EX) if directory.exists() else contextlib.nullcontext():
            self.blob.remove_prefix("%s/%d/" % (job, step), epoch)
            if directory.exists():
                shutil.rmtree(directory)
                sync_directory(directory.parent)

    @staticmethod
    def manifest(job, step, transaction):
        files = transaction["files"]
        return {"format": "s3-sharded-v1", "job_id": job, "attempt_id": transaction["attempt"],
                "step": step, "world_size": 4, "pad_bytes": PAD_BYTES,
                "files": [files[p] for p in sorted(files)]}

    def check_generation(self, job, step, record, full=False, *, directory=None):
        if directory is None:
            directory = self.root / job / str(step)
        manifest = record["manifest"]
        if (manifest["job_id"], manifest["step"], manifest["format"], manifest["world_size"],
            manifest["pad_bytes"]) != (job, step, "s3-sharded-v1", 4, PAD_BYTES):
            raise ValueError("unexpected generation identity")
        expected = {"rank-%d/%s" % (rank, name) for rank in range(4) for name in ROLES}
        if len(manifest["files"]) != 16 or {row["path"] for row in manifest["files"]} != expected:
            raise ValueError("incomplete shard inventory")
        raw = encoded(manifest)
        checks = [("manifest.json", len(raw), hashlib.sha256(raw).hexdigest())]
        checks.extend((row["path"], row["bytes"], row["sha256"]) for row in manifest["files"])
        for rel, size, checksum in checks:
            path = directory / rel
            current = stamp(path)
            if full or current != record["stamps"].get(rel):
                if current[2] != size or digest_file(path) != checksum:
                    raise ValueError("checksum or length mismatch: " + rel)
                if full:
                    remote = self.blob.request("HEAD", "%s/%d/%s" % (job, step, rel))
                    if not remote or remote[0] != size or remote[1] not in (checksum, "sha256-" + checksum):
                        raise ValueError("remote checksum or length mismatch: " + rel)

    def catalog(self, job):
        with self.cv:
            state = self.state(job)
            result = []
            for key, record in state["commits"].items():
                try:
                    self.check_generation(job, int(key), record)
                except (FileNotFoundError, ValueError):
                    continue
                result.append(int(key))
            return sorted(result)

    def recover(self, job, step, transaction, stage):
        # Both manifests can be durable even if the initiating process never
        # received a reply. Trust only the inventory journaled by this attempt.
        dest = self.root / job / str(step)
        source = dest if dest.exists() else stage
        if not transaction["ready"] or len(transaction["files"]) != 16:
            return None
        if not (source / "manifest.json").is_file():
            return None
        if self.blob.request("HEAD", "%s/%d/manifest.json" % (job, step)) is None:
            return None
        record = self.record(source, self.manifest(job, step, transaction))
        self.check_generation(job, step, record, full=True, directory=source)
        if source == stage:
            os.rename(stage, dest)
        sync_directory(dest.parent)
        return record

    def switch(self, job, attempt=None, spec=None):
        # Serialize switches even while wait_for releases the condition lock.
        # A dead I/O process can leave a PUT running on the server. Fence it
        # there before inspecting objects or cleaning up this job's old keys.
        with self.locked_file(job, -1, "switch"), self.cv:
            state = self.state(job)
            if attempt is not None and state["active"] == attempt:
                return state["selection"]
            if attempt is not None:
                state["epoch"] = self.blob.claim(job, attempt)
            state["active"] = None
            self.save(job, state)
            # Release any old publisher waiting for a missing shard before
            # draining its lease. It must observe the fence, never a new epoch.
            self.cv.notify_all()
            self.cv.wait_for(lambda: not self.inflight.get(job, 0))
            state = self.state(job)
            rejected, verified = [], set()
            for key, transaction in list(state["transactions"].items()):
                step = int(key)
                stage = self.stage(job, transaction["attempt"], step)
                if key not in state["commits"]:
                    try:
                        record = self.recover(job, step, transaction, stage)
                    except (FileNotFoundError, ValueError) as error:
                        rejected.append({"step": step, "reason": str(error)})
                        record = None
                    if record is None:
                        self.remove(job, step, state["epoch"])
                    else:
                        state["commits"][key] = record
                        verified.add(key)
                if stage.exists():
                    shutil.rmtree(stage)
                    sync_directory(stage.parent)
                del state["transactions"][key]
            selected = None
            if attempt is not None:
                for key in sorted(state["commits"], key=int, reverse=True):
                    try:
                        if key not in verified:
                            self.check_generation(job, int(key), state["commits"][key], full=True)
                        selected = int(key)
                        break
                    except (FileNotFoundError, ValueError) as error:
                        self.remove(job, int(key), state["epoch"])
                        rejected.append({"step": int(key), "reason": str(error)})
                        del state["commits"][key]
                for old in sorted(state["commits"], key=int)[:-spec["checkpoint"]["keep_last"]]:
                    self.remove(job, int(old), state["epoch"])
                    del state["commits"][old]
            selection = {"resume_step": selected, "rejected": rejected}
            state.update(active=attempt, spec=spec, selection=selection)
            self.save(job, state)
            return selection

    @staticmethod
    def record(directory, manifest):
        paths = [row["path"] for row in manifest["files"]] + ["manifest.json"]
        return {"manifest": manifest, "stamps": {p: stamp(directory / p) for p in paths}}

    def wait_step(self, job, attempt, key, ready):
        # Caller holds cv. wait_for releases it while producers make progress.
        # Read the durable journal again on each wake, including timeout and
        # attempt replacement. Never carry a mutable transaction across waits.
        state = None

        def reached():
            nonlocal state
            state = self.active(job, attempt)
            if key in state["commits"]:
                if state["commits"][key]["manifest"]["attempt_id"] != attempt:
                    raise Fenced("generation already published")
                return True
            return ready(state["transactions"][key])

        self.cv.wait_for(reached, timeout=2)
        return state

    def declare(self, job, attempt, step, rank, sizes):
        if set(sizes) != ROLES.keys() or any(type(v) != int or not 1 <= v <= 512 * CHUNK for v in sizes.values()):
            raise ValueError("invalid rank file lengths")
        if sizes["padding.bin"] != RANK_BYTES:
            raise ValueError("incorrect padding range")
        key = str(step)
        with self.cv:
            s = self.active(job, attempt)
            if key in s["commits"]:
                if s["commits"][key]["manifest"]["attempt_id"] != attempt:
                    raise Fenced("generation already published")
                return {"ready": True, "committed": True}
            txn = s["transactions"].setdefault(key, {"attempt": attempt, "ranks": {}, "files": {}, "ready": False})
            if len(s["transactions"]) != 1 or txn["attempt"] != attempt:
                raise ValueError("previous generation still in flight")
            if str(rank) in txn["ranks"] and txn["ranks"][str(rank)] != sizes:
                raise ValueError("rank declaration changed")
            new_rank = str(rank) not in txn["ranks"]
            txn["ranks"][str(rank)] = sizes
            if len(txn["ranks"]) == 4 and not txn["ready"]:
                reserved = 2 * (sum(sum(r.values()) for r in txn["ranks"].values()) + 65536)
                if step + 1 == s["spec"]["max_steps"]:
                    reserved += 2 * txn["ranks"]["0"]["model.safetensors"]
                limit = int(decimal.Decimal(str(s["spec"]["ckpt_quota_gb"])) * 1000000000)
                def usage():
                    return sum(2 * (len(encoded(row["manifest"])) + sum(f["bytes"] for f in row["manifest"]["files"]))
                               for row in s["commits"].values())
                while usage() + reserved > limit and len(s["commits"]) > 1:
                    oldest = min(s["commits"], key=int)
                    self.remove(job, int(oldest), s["epoch"])
                    del s["commits"][oldest]
                if usage() + reserved > limit:
                    raise OSError("quota cannot preserve last good generation")
                txn["ready"] = True
            if new_rank:
                self.save(job, s)
                if txn["ready"]:
                    self.cv.notify_all()
            if not txn["ready"]:
                s = self.wait_step(job, attempt, key, lambda row: row["ready"])
                if key in s["commits"]:
                    return {"ready": True, "committed": True}
                txn = s["transactions"][key]
            return {"ready": txn["ready"], "committed": False, "files": sorted(txn["files"])}

    def put(self, job, attempt, step, rank, name, size, stream):
        rel = "rank-%d/%s" % (rank, name)
        key = str(step)
        with self.lease(job, attempt) as epoch, self.locked_file(job, step, rel):
            with self.cv:
                state = self.active(job, attempt)
                committed = state["commits"].get(key)
                txn = state["transactions"].get(key)
                if committed:
                    manifest = committed["manifest"]
                    if manifest["attempt_id"] != attempt:
                        raise Fenced("generation already published")
                    previous = next(row for row in manifest["files"] if row["path"] == rel)
                elif txn and txn["ready"] and txn["ranks"][str(rank)][name] == size:
                    previous = txn["files"].get(rel)
                else:
                    raise ValueError("unreserved shard")
            if previous is not None:
                # The sender may have lost the original response. Consume the retry
                # without changing the shard that publication already relies on.
                if previous["bytes"] != size:
                    raise ValueError("acknowledged shard length changed")
                digest = hashlib.sha256()
                remaining = size
                while remaining:
                    block = stream.read(min(CHUNK, remaining))
                    if not block:
                        raise OSError("producer disconnected before declared length")
                    remaining -= len(block)
                    digest.update(block)
                if digest.hexdigest() != previous["sha256"]:
                    raise ValueError("acknowledged shard bytes changed")
                with self.cv:
                    self.active(job, attempt)
                return previous
            stage = self.stage(job, attempt, step)
            target = stage / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha256()
            temporary = target.with_name(name + ".tmp")
            # A crash can leave a local copy before its transaction row was saved.
            # Keep the original reservation sufficient for the retry.
            target.unlink(missing_ok=True)
            try:
                with temporary.open("wb") as out:
                    def chunks():
                        remaining = size
                        while remaining:
                            data = stream.read(min(CHUNK, remaining))
                            if not data:
                                raise OSError("producer disconnected before declared length")
                            out.write(data)
                            digest.update(data)
                            remaining -= len(data)
                            yield data
                        out.flush()
                        os.fsync(out.fileno())

                    self.blob.stage("%s/%s/%s" % (job, step, rel), chunks(), size, epoch)
                checksum = digest.hexdigest()
                with self.cv:
                    self.active(job, attempt)
                os.replace(temporary, target)
                sync_directory(target.parent)
                with target.open("rb") as synced:
                    os.posix_fadvise(synced.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                row = {"rank": rank, "role": ROLES[name], "path": rel, "bytes": size, "sha256": checksum}
                if name == "padding.bin":
                    row["pad_offset"] = rank * RANK_BYTES
                with self.cv:
                    s = self.active(job, attempt)
                    files = s["transactions"][key]["files"]
                    files[rel] = row
                    self.save(job, s)
                    if len(files) == 16:
                        self.cv.notify_all()
            finally:
                temporary.unlink(missing_ok=True)
            return row

    def progress(self, job, attempt, step):
        with self.cv:
            key = str(step)
            s = self.wait_step(job, attempt, key, lambda row: False)
            return {"committed": key in s["commits"], "files": sorted(s["transactions"].get(key, {}).get("files", {}))}

    def publish(self, job, attempt, step):
        key = str(step)
        with self.lease(job, attempt) as epoch, self.locked_file(job, step, "manifest.json"):
            with self.cv:
                s = self.wait_step(job, attempt, key, lambda row: len(row["files"]) == 16)
                if key in s["commits"]:
                    return {"committed": True}
                txn = s["transactions"][key]
                if len(txn["files"]) != 16:
                    return {"committed": False}
                manifest = self.manifest(job, step, txn)
            stage = self.stage(job, attempt, step)
            dest = self.root / job / key
            if stage.exists() and not (stage / "manifest.json").exists():
                atomic_json(stage / "manifest.json", manifest)
            if stage.exists():
                if (stage / "manifest.json").read_bytes() != encoded(manifest):
                    raise ValueError("staged manifest differs from the transaction")
                sync_directory(stage)
                sync_directory(stage.parent)
                # A successful mirror can be recovered without a client ACK.
                # Check authority before crossing that durability boundary.
                if self.cohort and not self.cohort(job, attempt):
                    raise Fenced("cohort exited before generation publication")
                with self.cv:
                    self.active(job, attempt)
                self.blob.mirror("%s/%d/manifest.json" % (job, step), stage / "manifest.json",
                                 hashlib.sha256(encoded(manifest)).hexdigest(), epoch)
                with self.cv:
                    self.active(job, attempt)
                    os.rename(stage, dest)
                sync_directory(dest.parent)
                record = self.record(dest, manifest)
            else:
                # Retry after a crash between rename and catalog persistence.
                record = self.recover(job, step, txn, stage)
                if record is None:
                    raise OSError("missing durable generation")
            with self.cv:
                s = self.active(job, attempt)
                s["commits"][key] = record
                del s["transactions"][key]
                self.save(job, s)
                for old in sorted(s["commits"], key=int)[:-s["spec"]["checkpoint"]["keep_last"]]:
                    self.remove(job, int(old), epoch)
                    del s["commits"][old]
                    self.save(job, s)
                self.cv.notify_all()
            return {"committed": True}

    def final(self, job, attempt):
        with self.lease(job, attempt) as epoch, self.locked_file(job, -1, "final"):
            with self.cv:
                state = self.active(job, attempt)
                step = state["spec"]["max_steps"] - 1
                terminal = state["commits"][str(step)]
            source = self.root / job / str(step) / "rank-0/model.safetensors"
            target = self.root / job / "final.safetensors"
            checksum = next(r["sha256"] for r in terminal["manifest"]["files"] if r["path"] == "rank-0/model.safetensors")
            self.blob.mirror(job + "/final.safetensors", source, checksum, epoch)
            # A hard link adds a name for the already synced canonical model bytes.
            temporary = target.with_suffix(".tmp")
            temporary.unlink(missing_ok=True)
            os.link(source, temporary)
            os.replace(temporary, target)
            sync_directory(target.parent)
            return {"durable": True}
