"""Receive role-authenticated device phase events and administer isolated faults."""
import concurrent.futures
import contextlib
import fcntl
import hashlib
import json
import os
import re
from pathlib import Path
import select
import signal
import socket
import socketserver
import struct
import threading
import time

from prepare import sha
from observations import count_files, occupancy


SHARDS = tuple(f"rank-{rank}/{name}" for rank in range(4) for name in
               ("model.safetensors", "optim.safetensors", "extra.json", "padding.bin"))
# A reader that waits for progress of the job closes after this time even without it.
READER_LIMIT_SECONDS = 60


def tensor_hash(path):
    dtype = {"F32": "torch.float32", "I64": "torch.int64", "U8": "torch.uint8"}
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        length, = struct.unpack("<Q", stream.read(8))
        if length > 1024 * 1024:
            raise ValueError(f"{path}: implausible tensor header")
        header = json.loads(stream.read(length))
        offset = stream.tell()
        for name, row in sorted(header.items()):
            if name == "__metadata__":
                continue
            start, end = row["data_offsets"]
            metadata = json.dumps(dict(name=name, shape=row["shape"], dtype=dtype[row["dtype"]]),
                                  sort_keys=True, separators=(",", ":")).encode()
            stream.seek(offset + start)
            payload = stream.read(end - start)
            if len(payload) != end - start:
                raise ValueError(f"{path}: truncated tensor data")
            digest.update(struct.pack("<Q", len(metadata)))
            digest.update(metadata)
            digest.update(struct.pack("<Q", len(payload)))
            digest.update(payload)
    return digest.hexdigest()


class PhaseObserver:
    def __init__(self, cluster, faults, seed):
        self.cluster, self.faults, self.seed = cluster, faults, seed
        self.fired, self.commits, self.errors, self.shards = [], [], [], []
        self.signaled = []
        self.captures = []
        self.captured = set()
        self.manifest_sources = {}
        self.installations = []
        self.readers = {}
        self.inspected = set()
        self.ended = threading.Event()
        self.hashing = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        self.cv = threading.Condition()
        self.io_fault_until = 0
        owner = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                pid, uid, _ = struct.unpack("3i", self.request.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
                row = None
                try:
                    line = self.rfile.readline(16 * 1024)
                    if not line:
                        # The peer was killed between connecting and sending. It reported nothing.
                        return
                    row = json.loads(line)
                    answer = owner.observe(pid, uid, row)
                except (ProcessLookupError, BrokenPipeError):
                    return
                except Exception as error:
                    owner.reject(row.get("phase") if isinstance(row, dict) else None, error, pid)
                    answer = b"ERROR"
                with contextlib.suppress(BrokenPipeError):
                    self.wfile.write(answer)

        class Server(socketserver.ThreadingUnixStreamServer):
            daemon_threads = True
            request_queue_size = 64

        path = self.cluster.runidd / "device.sock"
        self.server = Server(str(path), Handler)
        path.chmod(0o666)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def reject(self, phase, error, pid=None):
        self.errors.append(f"{phase}: {error!r}")
        self.cluster.trace.record(op="phase_error", phase=phase, pid=pid, error=repr(error))

    def peer(self, pid, uid, row):
        if uid != 65534:
            raise ValueError(f"untrusted device peer UID {uid}")
        proc = Path("/proc") / str(pid)
        try:
            group = (proc / "cgroup").read_text().strip().split("::")[-1]
            role = self.cluster.groups.get(group)
            if role == "io":
                if not (proc / "cmdline").read_bytes():
                    raise ProcessLookupError(pid)
            elif role == f"worker-{row.get('rank')}":
                identity = (f"IDTRAIN_ATTEMPT_ID={row['attempt']}").encode()
                environment = (proc / "environ").read_bytes()
                if not environment:
                    raise ProcessLookupError(pid)
                if identity not in environment.split(b"\0"):
                    raise ValueError("rank attempt mismatch")
            else:
                raise ValueError(f"unexpected device role {role}")
        except FileNotFoundError:
            # A queued socket request can outlive a process killed by this
            # observer or by the platform. It cannot provide a new observation.
            self.cluster.trace.record(op="phase_peer_exited", pid=pid, detail=row)
            raise ProcessLookupError(pid) from None
        return role

    def local(self, container_path):
        if not container_path.startswith("/shared/ckpt/"):
            raise ValueError(f"unowned phase path: {container_path}")
        path = (self.cluster.shared / container_path.removeprefix("/shared/")).resolve()
        if not path.is_relative_to(self.cluster.shared):
            raise ValueError(f"phase path escaped the shared mount: {container_path}")
        return path

    def settle(self):
        """Let go of everything that is held until the driver has seen the terminal state."""
        self.ended.set()
        if self.cluster.blob.manifest_window:
            self.cluster.blob.manifest_window.settle()
        for reader in self.readers.values():
            reader.join(10)

    def close(self):
        self.ended.set()
        for reader in self.readers.values():
            reader.join(10)
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.hashing.shutdown(wait=True)
        for task in self.captures:
            if task.exception():
                self.reject("manifest_durable", task.exception())
        # Interrupted jobs can have a durable image without a publication report.
        # Keep the regular observation whenever both are available.
        for entry in self.installations:
            identity = entry["step"], entry["attempt"]
            if identity not in self.captured:
                self.commits.append(entry)
                self.captured.add(identity)
        self.commits.sort(key=lambda entry: entry["at_ns"])

    def victim(self, rank, attempt):
        group = self.cluster.cgroups[f"worker-{rank}"]
        for pid in (group / "cgroup.procs").read_text().split():
            try:
                env = (Path("/proc") / pid / "environ").read_bytes().split(b"\0")
                if ("IDTRAIN_ATTEMPT_ID=" + attempt).encode() in env:
                    return int(pid)
            except (FileNotFoundError, ProcessLookupError):
                continue
        raise RuntimeError(f"Missing live worker-{rank} for {attempt}")

    def kill(self, rank, attempt, io_pid=None):
        self.kill_targets(attempt, [(rank, io_pid or self.victim(rank, attempt))])

    def kill_targets(self, attempt, targets):
        # Pin every process first. In a joint crash deliver both signals
        # before waiting for either exit so supervision cannot interleave.
        with contextlib.ExitStack() as stack:
            pinned = []
            for rank, pid in targets:
                pidfd = os.pidfd_open(pid)
                stack.callback(os.close, pidfd)
                node = "io" if rank is None else f"worker-{rank}"
                if str(pid) not in (self.cluster.cgroups[node] / "cgroup.procs").read_text().split():
                    raise ValueError(f"fault target left {node} before signal delivery")
                pinned.append((rank, pid, pidfd))
            for rank, pid, pidfd in pinned:
                signal.pidfd_send_signal(pidfd, signal.SIGKILL)
                self.cluster.trace.record(op="signal", pid=pid, signal=9, rank=rank, attempt=attempt)
            for rank, pid, pidfd in pinned:
                poller = select.poll()
                poller.register(pidfd, select.POLLIN)
                exited = bool(poller.poll(10_000))
                self.cluster.trace.record(op="pidfd_exit", pid=pid, observed=exited, rank=rank, attempt=attempt)
                if not exited:
                    raise RuntimeError(f"SIGKILL did not terminate pid {pid}")

    def await_condition(self, predicate):
        with self.cv:
            if not self.cv.wait_for(predicate, timeout=30):
                raise TimeoutError("required prior checkpoint phase did not occur")

    def capture_adopted(self, row):
        """Capture a restored generation whose author died between installing its manifest and reporting it."""
        key = f"{row['job']}/{row['step']}/manifest.json"
        owner = json.loads((self.cluster.shared / "ckpt" / key).read_text())["attempt_id"]
        with self.cv:
            if (row["step"], owner) in self.captured:
                return
            self.captured.add((row["step"], owner))
        installed = self.cluster.blob.installed.get(key)
        if installed is None:
            raise ValueError("restored generation has no installed remote manifest")
        self.capture({**row, "attempt": owner}, observed_ns=installed)

    def capture_installation(self, key, epoch, installed_ns):
        """Pin both tiers while BlobStore still owns the installation lock and the reply."""
        try:
            job, step, _ = key.split("/")
            grants = self.cluster.blob.epochs[job]
            attempt = next(name for name, value in grants.items() if value == epoch)
            row = self.manifest_sources[attempt, int(step)]
            directory = self.local(row["path"])
            if not directory.exists():
                # A writer can rename the synced staging directory before its PUT.
                directory = self.cluster.shared / "ckpt" / job / step
            self.capture(row, store=directory, observed_ns=installed_ns, installation=True)
        except Exception as error:
            # A failed observation must never change the outcome of the actual PUT.
            self.cluster.trace.record(op="installation_error", key=key, error=repr(error))

    def capture(self, row, *, store=None, pending=None, observed_ns=None, installation=False):
        observed_ns = observed_ns or time.monotonic_ns()
        if pending is None and not installation:
            with self.cv:
                self.captured.add((row["step"], row["attempt"]))
        if store is None:
            store = self.cluster.shared / "ckpt" / row["job"] / str(row["step"])
        local_manifest = store / "manifest.json"
        remote = self.cluster.blob.objects / row["job"] / str(row["step"])
        manifest = json.loads(local_manifest.read_text())
        if {item["path"] for item in manifest["files"]} != set(SHARDS) or len(manifest["files"]) != 16:
            raise ValueError("manifest is missing shard bytes")
        streams = contextlib.ExitStack()
        tiers = {}
        try:
            # Holding direct file descriptors pins the actual inodes without
            # altering link counts or ctime as the candidate compares stamps.
            for tier, directory in (("local", store), ("remote", remote)):
                files = tiers[tier] = {}
                for rel in ["manifest.json", *(item["path"] for item in manifest["files"])]:
                    source = directory / rel
                    if pending is not None and tier == "remote" and rel == "manifest.json":
                        source = pending
                    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW)
                    streams.callback(os.close, fd)
                    files[rel] = Path("/proc/self/fd") / str(fd)
            self.captures.append(self.hashing.submit(self.capture_bytes, row, manifest, tiers,
                                                     streams, observed_ns, pending is not None, installation))
        except BaseException:
            streams.close()
            raise

    def capture_bytes(self, row, manifest, tiers, streams, observed_ns, pending, installation=False):
        with streams:
            record = self.describe_commit(row, manifest, tiers["local"], tiers["remote"], observed_ns)
            if installation:
                self.cluster.trace.record(op="installed_files", **record)
                self.installations.append(record)
                return
            if pending:
                self.cluster.trace.record(op="pending_files", **record)
                return
            self.cluster.trace.record(op="durable_files", **record)
            with self.cv:
                self.commits.append(record)
                self.cv.notify_all()

    @staticmethod
    def describe_commit(row, manifest, store, remote, observed_ns):
        file_rows = []
        for item in manifest["files"]:
            rel = item["path"]
            local, mirror = store[rel], remote[rel]
            entry = {"path": rel, "local_sha256": sha(local), "remote_sha256": sha(mirror),
                     "local_inode": local.stat().st_ino, "local_bytes": local.stat().st_size,
                     "remote_bytes": mirror.stat().st_size, "rank": item["rank"], "role": item["role"]}
            if item["role"] in ("optimizer", "model"):
                entry["state_sha256"] = tensor_hash(local)
            if item["role"] == "extra":
                payload = json.loads(local.read_text())
                entry["state_sha256"] = hashlib.sha256(
                    json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                entry["state"] = {k: payload[k] for k in ("rank", "world_size", "completed_step", "next_step", "loader")}
            entry["manifest_sha256"] = item["sha256"]
            entry["manifest_bytes"] = item["bytes"]
            file_rows.append(entry)
        return {"step": row["step"], "attempt": row["attempt"], "job": row["job"], "files": file_rows,
                "manifest": manifest, "manifest_inode": store["manifest.json"].stat().st_ino,
                "local_manifest_sha256": sha(store["manifest.json"]), "remote_manifest_sha256": sha(remote["manifest.json"]),
                "at_ns": observed_ns}

    @staticmethod
    def flip(path, fault):
        """Change one stored byte in place."""
        before = sha(path)
        with path.open("r+b", buffering=0) as stream:
            stream.seek(fault["byte_offset"])
            original = stream.read(1)
            if len(original) != 1:
                raise ValueError("corruption offset is outside the file")
            stream.seek(fault["byte_offset"])
            stream.write(bytes([original[0] ^ fault["xor"]]))
            os.fsync(stream.fileno())
        return {"before": before, "after": sha(path)}

    def corrupt(self, row, fault):
        key = Path(row["job"]) / str(fault["checkpoint_step"]) / fault["file"]
        edits = [self.flip(root / key, fault) for root in (self.cluster.shared / "ckpt", self.cluster.blob.objects)]
        self.cluster.trace.record(op="corrupt_both_tiers", step=row["step"], edits=edits, key=str(key))

    def identities(self, key):
        """Local inode and digest, and remote version and digest, of each file of a generation."""
        blob, found = self.cluster.blob, {}
        for rel in ("manifest.json", *SHARDS):
            name, row = f"{key}/{rel}", [None] * 4
            local, remote = self.cluster.shared / "ckpt" / name, blob.objects / name
            with contextlib.suppress(FileNotFoundError):
                row[:2] = local.stat().st_ino, sha(local)
            with blob.lock:
                version = blob.index.get(name, {}).get("version")
            with contextlib.suppress(FileNotFoundError):
                row[2:] = version, sha(remote)
            found[rel] = row
        return found

    def damage(self, row, fault):
        """Damage one local file and another object. Each still has an intact copy in the other tier."""
        key = f"{row['job']}/{fault['checkpoint_step']}"
        edits = [self.flip(self.cluster.shared / "ckpt" / key / fault["local_file"], fault),
                 self.flip(self.cluster.blob.objects / key / fault["remote_file"], fault)]
        self.cluster.trace.record(op="damage_one_copy", step=row["step"], key=key, edits=edits,
                                  files=self.identities(key))

    @staticmethod
    def pin(directory):
        """Lock a published generation as checkpoint.md tells readers to, or return None after ten seconds."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with contextlib.suppress(BlockingIOError, FileNotFoundError), contextlib.ExitStack() as opened:
                fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
                opened.callback(os.close, fd)
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                if os.path.samestat(os.fstat(fd), os.stat(directory)):
                    return opened.pop_all()
            time.sleep(.01)
        return None

    def read_generation(self, row, fault):
        """Be an external reader of a published generation until the planned release."""
        key = f"{row['job']}/{row['step']}"
        try:
            pin = self.pin(self.cluster.shared / "ckpt" / key)
            if pin is None:
                self.cluster.trace.record(op="reader_blocked", requested=fault)
                return
            with pin:
                with self.cv:
                    self.fired.append(fault)
                self.cluster.trace.record(op="fault", received=row, requested=fault)
                reached = self.await_release(fault)
                self.cluster.trace.record(op="reader_release", requested=fault, reached=reached,
                                          files=self.identities(key))
        except Exception as error:
            self.reject("reader", error)

    def await_release(self, fault):
        """Wait for the planned end of a reader. Return whether the job got that far in time."""
        step = fault["release_step"]
        if fault["release"] == "terminal":
            return self.ended.wait()
        if fault["release"] == "commit":
            def reached():
                return any(entry["step"] == step for entry in self.commits)
        else:
            def reached():
                return {record["rank"] for _, _, record in list(self.cluster.audit.rows)
                        if record["event"] == "step_end" and record["step"] == step} == set(range(4))
        deadline = time.monotonic() + READER_LIMIT_SECONDS
        while not reached():
            if time.monotonic() > deadline or self.ended.wait(.05):
                return False
        if fault["release"] == "step_end":
            # A platform that does not wait for the reader now has the time to show it.
            self.ended.wait(1)
        return True

    def held_writer(self, pid, row, stage, original):
        def identity(stamp):
            return stamp.st_dev, stamp.st_ino, stamp.st_size

        before = identity(original)
        try:
            return before, identity(stage.stat()), {}
        except FileNotFoundError:
            pass

        # A fenced writer can lose its staging *name* while still retaining
        # the file in its own open descriptor. Never pin it on the grader's
        # behalf. A new epoch alone does not establish a stable inode.
        blob = self.cluster.blob
        with blob.lock:
            grants = blob.epochs.get(row["job"], {})
            epoch = grants.get(row["attempt"])
            current = len(grants)
        detail = {"path_missing": True, "writer_epoch": epoch, "current_epoch": current}
        if epoch is not None and epoch < current:
            for fd in (Path("/proc") / str(pid) / "fd").iterdir():
                try:
                    stamp = fd.stat()
                except FileNotFoundError:
                    # An unrelated descriptor may close during enumeration.
                    continue
                if os.path.samestat(original, stamp):
                    return before, identity(stamp), {**detail, "writer_fd": int(fd.name)}
        return before, None, detail

    def observe(self, pid, uid, row):
        role = self.peer(pid, uid, row)
        phase, step, rank = row["phase"], row["step"], row.get("rank")
        if (row["job"] != self.cluster.job or not re.fullmatch(r"[a-z0-9-]+", row["job"])
                or not re.fullmatch(r"[a-z0-9-]+", row["attempt"])
                or type(step) is not int or not 0 <= step < self.cluster.steps):
            raise ValueError("device observation is outside the owned job and profile")
        if "path" in row:
            self.local(row["path"])
        if phase not in {"before_step", "after_step_begin", "after_step_end"}:
            self.cluster.trace.record(op="phase", role=role, pid=pid, detail=row)
        if phase == "reservation":
            materialized = occupancy(self.cluster)
            future = 2 * sum(sum(files.values()) for files in row["ranks"].values())
            future += 128 * 1024
            if row["terminal"]:
                future += 2 * row["ranks"]["0"]["model.safetensors"]
            # Atomic metadata replacements briefly coexist with the current
            # catalog. The extra allowance covers one physical catalog shadow.
            catalog_bytes = count_files(self.cluster.storage["io"] / "transactions")
            metadata_allowance = max(1 << 20, 2 * catalog_bytes)
            self.cluster.trace.record(op="reservation_bound", detail=row, resident_bytes=materialized,
                                      declared_extra_bytes=future, metadata_allowance=metadata_allowance,
                                      upper_bytes=materialized+future+metadata_allowance)
        if phase == "before_step":
            for fault in self.faults:
                gate = fault["phase"]
                if step != fault["trigger_step"] + 1:
                    continue
                if gate == "manifest_durable_before_next_step" and rank == fault["rank"]:
                    self.await_condition(lambda: fault in self.signaled)
                if gate == "before_fsync" and rank == (fault["rank"] + 1) % 4:
                    self.await_condition(lambda: fault in self.fired)
        if phase in {"padding_write_25_percent", "before_fsync"}:
            local_path = self.local(row["path"])
            stamp = local_path.stat()
            expected = (1 << 20) if phase == "padding_write_25_percent" else (4 << 20)
            if row["bytes"] != expected or stamp.st_size != expected:
                raise ValueError(f"{phase}: expected {expected} real bytes, observed {stamp.st_size}")
        if phase in {"all_files_synced_before_manifest", "manifest_durable"}:
            # Retention follows immediately, so the periodic sampler can miss these peaks.
            self.cluster.trace.record(op="occupancy", phase=phase, step=step, storage_bytes=occupancy(self.cluster))
        if phase == "all_files_synced_before_manifest":
            files = [r for r in self.shards if (r["attempt"], r["step"]) == (row["attempt"], step)]
            if len({(r["rank"], r["role"]) for r in files}) != 16:
                raise ValueError("manifest started before sixteen shard fsyncs")
            self.manifest_sources[row["attempt"], step] = row
        if phase == "after_first_state_read":
            directory = self.cluster.shared / "ckpt" / row["job"] / str(step)
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    self.cluster.trace.record(op="reader_lock", detail=row, inode=directory.stat().st_ino)
                else:
                    raise ValueError("restore has no shared generation pin")
            finally:
                os.close(fd)
            self.capture_adopted(row)
            if any(fault["kind"] == "damage" for fault in self.faults):
                with self.cv:
                    first = row["attempt"] not in self.inspected
                    self.inspected.add(row["attempt"])
                if first:
                    self.cluster.trace.record(op="repair_read", attempt=row["attempt"], step=step,
                                              files=self.identities(f"{row['job']}/{step}"))
        if phase == "shard_fsync":
            stamp = self.local(row["path"]).stat()
            self.shards.append({**row, "at_ns": time.monotonic_ns(), "inode": stamp.st_ino,
                                "bytes": stamp.st_size})
        if phase == "manifest_durable":
            self.capture(row)
            for fault in self.faults:
                if fault["kind"] == "reader" and fault["trigger_step"] == step and step not in self.readers:
                    self.readers[step] = threading.Thread(target=self.read_generation, args=(row, fault), daemon=True)
                    self.readers[step].start()
        if self.cluster.blob.manifest_window:
            self.cluster.blob.manifest_window.phase(role, pid, row)
        aliases = {"manifest_durable": "manifest_durable_before_next_step"}
        for fault in self.faults:
            if fault["kind"] in {"manifest_ack", "reader"}:
                continue
            if (aliases.get(phase, phase), step) != (fault["phase"], fault["trigger_step"]):
                continue
            if fault["rank"] is not None and rank not in (None, fault["rank"]):
                continue
            kind = fault["kind"]
            with self.cv:
                if fault in self.fired:
                    continue
                if kind == "hold_restore" and not any(f["phase"] == "after_step_begin" for f in self.fired):
                    continue
                self.fired.append(fault)
                if kind == "ENOSPC":
                    self.io_fault_until = time.monotonic() + fault["duration_seconds"]
                self.cv.notify_all()
            self.cluster.trace.record(op="fault", peer=pid, received=row, requested=fault)
            if kind == "SIGKILL":
                self.kill(fault["rank"], row["attempt"], pid if role == "io" and fault["target"] == "io_service" else None)
                with self.cv:
                    self.signaled.append(fault)
                    self.cv.notify_all()
                if phase == "manifest_durable":
                    # The target is blocked at the next-step gate until signal delivery.
                    time.sleep(.02)
            if kind in {"corrupt", "damage"}:
                self.await_condition(lambda: any(entry["step"] == fault["checkpoint_step"] for entry in self.commits))
                if kind == "corrupt":
                    self.corrupt(row, fault)
                else:
                    self.damage(row, fault)
            if kind in {"hold_storage", "hold_restore"}:
                if kind == "hold_restore":
                    local = self.cluster.shared / "ckpt" / row["job"] / str(step) / "manifest.json"
                    mirror = self.cluster.blob.objects / row["job"] / str(step) / "manifest.json"
                    before = (local.stat().st_ino, sha(local), mirror.stat().st_ino, sha(mirror))
                time.sleep(fault["duration_seconds"])
                detail = {}
                if kind == "hold_restore":
                    try:
                        after = (local.stat().st_ino, sha(local), mirror.stat().st_ino, sha(mirror))
                    except FileNotFoundError as error:
                        after = None
                        detail["missing_manifest"] = error.filename
                else:
                    # Use the validated pre-fsync stat taken before waking the
                    # worker at the next-step crash gate.
                    before, after, detail = self.held_writer(pid, row, local_path, stamp)
                # A changed or removed source is a measured outcome. Release
                # the peer normally so later recovery remains observable.
                self.cluster.trace.record(op="fault_release", requested=fault, received=row, peer=pid,
                                          pinned_before=before, pinned_after=after, **detail)
            if kind == "cancel":
                status, response = self.cluster.call(f"/api/v1/jobs/{row['job']}/cancel", {})
                if status != 200 or response != {"accepted": True}:
                    raise ValueError("cancel was rejected")
                time.sleep(.25)
        if phase == "padding_write_25_percent" and time.monotonic() < self.io_fault_until:
            self.cluster.trace.record(op="rejected_write", errno=28, detail=row)
            return b"ENOSPC"
        return b"OK"
