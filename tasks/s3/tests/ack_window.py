# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Stop the producer on either side of BlobStore's manifest replacement."""
import json
import threading
import time

from prepare import sha


class ManifestWindow:
    def __init__(self, observer, fault):
        self.observer, self.cluster, self.fault = observer, observer.cluster, fault
        self.step = fault["trigger_step"]
        self.before = fault["phase"] == "manifest_before_install"
        # The job is cancelled at the cut, so no other cohort replaces the held manifest.
        self.ending = fault.get("cancel_job", False)
        if (fault["rank"] != (None if self.ending else 0) or not fault["kill_io_service"] or
                self.ending and not self.before or
                fault["release_after_replacement"] != (self.before and not self.ending) or
                fault["phase"] not in {"manifest_before_install", "manifest_after_install"}):
            raise ValueError("inconsistent manifest fault plan")
        self.transfer = self.writer = None
        self.release, self.finished = threading.Event(), threading.Event()
        self.cancelled = False
        self.deaths = set()

    def claim(self, key, transfer):
        if key != f"{self.cluster.job}/{self.step}/manifest.json":
            return False
        with self.observer.cv:
            if self.transfer is not None:
                return False
            self.transfer = transfer
            return True

    def close(self):
        if self.transfer and not self.finished.is_set():
            self.cancelled = True
            self.release.set()
            self.finished.wait(5)

    def killed(self, attempt):
        with self.observer.cv:
            self.deaths.add(attempt)
            self.observer.cv.notify_all()

    def cut(self, received, epoch):
        # Called by the HTTP handler after the last upload byte has been
        # synced. No success reply goes to the I/O process in either case.
        obs = self.observer
        try:
            if not self.writer:
                raise ValueError("no authenticated I/O writer before manifest PUT")
            pid, row = self.writer
            directory = obs.local(row["path"])
            manifest = directory / "manifest.json"
            if manifest.is_symlink() or max(manifest.stat().st_size, received.stat().st_size) > 65536:
                raise ValueError("unsafe or oversized manifest")
            pending = received if self.before else None
            obs.capture(row, store=directory, pending=pending)
            attempt = row["attempt"]
            self.cluster.trace.record(op="ack_cut", io_pid=pid, transfer=self.transfer,
                                      epoch=epoch, step=self.step, attempt=attempt,
                                      local_sha256=sha(manifest), received_sha256=sha(received),
                                      phase=self.fault["phase"])
            self.cluster.trace.record(op="fault", peer=pid, received=row, requested=self.fault)
            obs.kill_targets(attempt, [(None, pid)] + ([] if self.ending else [(0, obs.victim(0, attempt))]))
            with obs.cv:
                obs.fired.append(self.fault)
            self.killed(attempt)
            if self.ending:
                status, reply = self.cluster.call(f"/api/v1/jobs/{row['job']}/cancel", {})
                if status != 200 or reply != {"accepted": True}:
                    raise ValueError("cancel was rejected")
            if not self.before:
                return True
            # No timer publishes the old request. Only B's actual durable
            # replacement or the reported end of the job can unblock this
            # server-side continuation. Case teardown cancels the wait if the
            # job watchdog expires.
            self.release.wait()
            if self.cancelled:
                self.cluster.trace.record(op="ack_cancelled", transfer=self.transfer)
                return False
            return True
        except Exception as error:
            if isinstance(error, TimeoutError):
                obs.errors.append(repr(error))
            self.cluster.trace.record(op="ack_window_error", transfer=self.transfer, error=repr(error))
            return False

    def before_grant(self, job, attempt):
        """Delay the epoch that ends a cancelled job.

        A platform that reports the terminal state before it has this epoch is then sure to be
        without it when the driver releases the held upload.
        """
        blob = self.cluster.blob
        with blob.lock:
            known = attempt in blob.epochs.get(job, {})
        if self.ending and self.deaths and not known:
            time.sleep(1)

    def settle(self):
        """Release the held upload now that the driver has seen the terminal state."""
        if self.ending and self.transfer and not self.release.is_set():
            self.cluster.blob.event("manifest_release", transfer=self.transfer, step=self.step)
            self.release.set()
            self.finished.wait(5)

    def phase(self, role, pid, row):
        obs, blob = self.observer, self.cluster.blob
        phase, step, attempt = row["phase"], row["step"], row["attempt"]
        if phase == "before_step" and step == self.step + 1 and row["rank"] == 0:
            # The next-step gate never holds an I/O thread. It keeps rank
            # zero alive until the designated writer reaches each crash cut.
            needed = 2 if self.before else 1
            obs.await_condition(lambda: attempt in self.deaths or len(self.deaths) >= needed)
        if phase == "after_first_state_read":
            key = f"{row['job']}/{step}/manifest.json"
            path = obs.local("/shared/ckpt/" + key)
            with blob.lock:
                version = blob.index.get(key, {}).get("version")
            # The generation is under a separately verified reader pin.
            self.cluster.trace.record(op="ack_read", pid=pid, attempt=attempt, rank=row["rank"],
                                      step=step, inode=path.stat().st_ino, version=version,
                                      local_sha256=sha(path), remote_sha256=sha(blob.objects / key),
                                      owner=json.loads(path.read_bytes())["attempt_id"])
            if row["rank"] == 0:
                # Re-open the real image under the reader pin. A matching
                # manifest alone cannot prove that staging was adopted intact.
                files = {}
                for rank in range(4):
                    for name in ("model.safetensors", "optim.safetensors", "extra.json", "padding.bin"):
                        rel = f"rank-{rank}/{name}"
                        source = f"{row['job']}/{step}/{rel}"
                        local = obs.local("/shared/ckpt/" + source)
                        files[rel] = [local.stat().st_ino, sha(local), sha(blob.objects / source)]
                status, reply = self.cluster.call(f"/api/v1/jobs/{row['job']}/checkpoints")
                self.cluster.trace.record(op="ack_catalog", attempt=attempt, status=status, reply=reply,
                                          files=files)
        if step != self.step or role != "io":
            return
        if phase == "all_files_synced_before_manifest":
            with obs.cv:
                if self.writer is None:
                    self.writer = pid, row
        if (phase == "manifest_durable" and self.before and not self.ending and self.writer and
                self.writer[1]["attempt"] != attempt and not self.release.is_set()):
            # capture() has opened both live manifests and every shard. Wait
            # for independent hashing before racing the original request.
            obs.captures[-1].result(timeout=10)
            blob.event("manifest_release", transfer=self.transfer, replacement=attempt, step=step)
            self.release.set()
            if not self.finished.wait(5):
                raise TimeoutError("detached upload did not finish")
            obs.kill(0, attempt)
            self.killed(attempt)
