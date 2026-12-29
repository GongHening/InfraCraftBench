"""Independently witnessed fixed-rank kills and worker TCP partitions."""
from __future__ import annotations

import base64
import hashlib
import json
import math
import stat
import struct
import os
from pathlib import Path
import select
import signal
import shutil
import threading
import time

from .multinode_checkpoints import SHARDS, checkpoint_root, file_digest
from .multinode_observe import identity


def proxy_gates(plan):
    if plan["kind"] not in {"kill", "rank_kill", "enospc_retry", "enospc_fail"}:
        return {}
    fault, = plan["faults"]
    step = fault["trigger_step"]
    prefix = rf"^ckpt/[A-Za-z0-9_-]+/\.staging-{step}-[^/]+/"
    if fault["kind"] == "ENOSPC":
        return {"worker-0": {"op": "write", "path": prefix + r"extra\.json$",
                             "payload": True, "min_offset": 1}}
    phase = fault["phase"]
    if phase in ("before_checkpoint", "shard_write"):
        op = "model_start" if phase == "before_checkpoint" else "model_tail"
        return {"worker-0": {"op": op, "path": prefix + r"(model\.safetensors|\.tmp[^/]+)$",
                             "payload": True}}
    if phase == "shard_fsync":
        return {"worker-0": {"op": "fsync", "path": prefix + r"model\.safetensors$"}}
    if phase in ("manifest_publish", "before_publish"):
        return {"worker-0": {"op": "fsync", "path": prefix + r"manifest\.json$"}}
    if phase == "retention":
        return {name: {"op": "readdir", "path": r"^ckpt/[A-Za-z0-9_-]+$", "commit": step}
                for name in ("worker-0", "controller")}
    return {}


def model_shapes():
    """Frozen TinyGPT state_dict, including the independent head and both embeddings."""
    shapes = {"head.weight": [4096, 256], "tokens.weight": [4096, 256],
              "positions.weight": [128, 256], "norm.bias": [256], "norm.weight": [256]}
    for block in range(4):
        for layer, dims in (("norm1", [256]), ("norm2", [256]), ("attention.qkv", [768, 256]),
                            ("attention.projection", [256, 256]), ("mlp.0", [1024, 256]), ("mlp.2", [256, 1024])):
            shapes[f"blocks.{block}.{layer}.weight"] = dims
            shapes[f"blocks.{block}.{layer}.bias"] = dims[:1]
    return shapes


def model_proof(data, expected, *, first=False):
    """Match the exact schema and reproduce state.tensor_digest without loading participant code."""
    size = int.from_bytes(data[:8], "little")
    if not 0 < size <= 128 * 1024 or len(data) < size + 8:
        raise ValueError("incomplete safetensors model header")
    header = json.loads(data[8:8+size])
    shapes = model_shapes()
    if not isinstance(header, dict) or set(header) - {"__metadata__"} != shapes.keys():
        raise ValueError("unexpected model tensors")
    values = memoryview(data)[8+size:]
    ranges = []
    digest = hashlib.sha256()
    for name, dims in sorted(shapes.items()):
        item = header[name]
        start, stop = item["data_offsets"]
        if (item["dtype"] != "F32" or item["shape"] != dims or type(start) is not int
                or type(stop) is not int or stop - start != 4 * math.prod(dims)):
            raise ValueError("unexpected model tensor layout")
        ranges.append((start, stop))
        if not first:
            meta = json.dumps(dict(name=name, dtype="torch.float32", shape=dims),
                              sort_keys=True, separators=(",", ":")).encode()
            digest.update(struct.pack("<Q", len(meta)) + meta + struct.pack("<Q", stop - start))
            digest.update(values[start:stop])
    last = 0
    for start, stop in sorted(ranges):
        if start != last:
            raise ValueError("noncontiguous model tensor data")
        last = stop
    proof = {"header_sha256": hashlib.sha256(data[:8+size]).hexdigest(), "model_bytes": 8+size+last}
    if not first:
        if len(values) != last or digest.hexdigest() != expected:
            raise ValueError("model write does not match checkpoint_ready")
        proof["model_digest"] = digest.hexdigest()
    return proof


def read_held_file(path, inode, limit, *, prefix=None):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode) or before.st_size > limit
                or (inode is not None and before.st_ino != inode)
                or (prefix is not None and not 0 <= prefix <= before.st_size)):
            raise RuntimeError("unbound or oversized staged file")
        data = stream.read(prefix if prefix is not None else limit + 1)
        after = os.fstat(fd)
        if (len(data) != (before.st_size if prefix is None else prefix)
                or before.st_ctime_ns != after.st_ctime_ns or path.lstat().st_ino != before.st_ino):
            raise RuntimeError("staged file changed while held")
    return data


def verify_staging(paused, root, job, cohort, request, ready):
    phase, step = request["phase"], request["trigger_step"]
    stage = root / f".staging-{step}-{cohort}"
    name = Path(paused["path"]).name
    if (stage.parent != root or paused["path"] != f"ckpt/{root.name}/{stage.name}/{name}" or stage.is_symlink()
            or not stage.is_dir() or (root / str(step)).exists() or not paused["inode"]):
        raise RuntimeError("unbound staged checkpoint")
    path = stage / name
    if phase in ("manifest_publish", "before_publish"):
        if paused["op"] != "fsync" or name != "manifest.json":
            raise RuntimeError("not a manifest flush")
        raw = read_held_file(path, paused["inode"], 1 << 20)
        manifest = json.loads(raw)
        if ((manifest["format"], manifest["job_id"], manifest["attempt_id"], manifest["step"], manifest["world_size"])
                != ("f3-checkpoint-v2", job, cohort, step, ready["W"])
                or sorted(row["path"] for row in manifest["files"]) != sorted(SHARDS)):
            raise RuntimeError("manifest is for another checkpoint")
        for row in manifest["files"]:
            shard = read_held_file(stage / row["path"], None, 64 << 20)
            if len(shard) != row["bytes"] or hashlib.sha256(shard).hexdigest() != row["sha256"]:
                raise RuntimeError("manifest differs from staged shards")
            if row["path"] == "model.safetensors":
                paused.update(model_proof(shard, ready["state_digest"]["model"]))
        paused["manifest_sha256"] = hashlib.sha256(raw).hexdigest()
        return
    first = phase == "before_checkpoint"
    if phase == "shard_fsync":
        if paused["op"] != "fsync" or name != "model.safetensors":
            raise RuntimeError("not a model flush")
        model = read_held_file(path, paused["inode"], 32 << 20)
    else:
        if (phase not in ("before_checkpoint", "shard_write") or paused["op"] != "write"
                or (name != "model.safetensors" and not name.startswith(".tmp"))
                or first != (paused["offset"] == 0)):
            raise RuntimeError("unexpected staged model write")
        payload = base64.b64decode(paused["payload"], validate=True)
        if not payload or len(payload) != paused["request_bytes"]:
            raise RuntimeError("incomplete model write request")
        model = read_held_file(path, paused["inode"], 32 << 20, prefix=paused["offset"]) + payload
    paused.update(model_proof(model, ready["state_digest"]["model"], first=first))


def flip_byte(path):
    """Durably change one byte in the middle of a persisted shard and return its offset."""
    with os.fdopen(os.open(path, os.O_RDWR | os.O_NOFOLLOW), "r+b", buffering=0) as shard:
        offset = os.fstat(shard.fileno()).st_size // 2
        shard.seek(offset)
        original = shard.read(1)
        if len(original) != 1:
            raise RuntimeError("cannot flip a byte in an empty shard")
        shard.seek(offset)
        shard.write(bytes([original[0] ^ 1]))
        shard.flush()
        os.fsync(shard.fileno())
    return offset


class RecoveryFault:
    def __init__(self, plan, job, network, nodes, audit, storage, output, timeout):
        self.plan, self.job, self.network, self.nodes = plan, job, network, nodes
        self.audit, self.storage = audit, storage
        self.output = Path(output)
        self.timeout = timeout
        self.stop = threading.Event()
        self.result = None
        self.failure = None

    def __enter__(self):
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()
        return self

    def wait_phase(self, event, step):
        until = time.monotonic() + self.timeout
        with self.audit.condition:
            index, found = 0, {}
            while time.monotonic() < until and not self.stop.is_set():
                for index, row in enumerate(self.audit.rows[index:], start=index + 1):
                    record = row["record"]
                    if record["event"] == event and record.get("step") == step:
                        found.setdefault(record["attempt_id"], {})[record["rank"]] = row
                        if len(found[record["attempt_id"]]) == self.plan["job"]["world_size"]:
                            return record["attempt_id"], list(found[record["attempt_id"]].values())
                self.audit.condition.wait(.1)
        raise TimeoutError(f"all-rank {event} was not observed at step {step}")

    def gated_writer(self, paused, cohort):
        """A stalled FUSE request can identify the calling thread, not its leader."""
        with self.audit.lock:
            writer, = [actor for actor in self.audit.attempts.values()
                       if actor["attempt_id"] == cohort and actor["job_id"] == self.job
                       and actor["rank"] == 0 and actor["node"] == "worker-0"]
        pid, ticks = writer["pid"], writer["start_time_ticks"]
        tid = paused["pid"]
        if (pid not in self.nodes["worker-0"].pids() or identity(pid) != ticks
                or not Path(f"/proc/{pid}/task/{tid}").is_dir()):
            raise RuntimeError("gate caller does not belong to the verified checkpoint writer")
        thread_ticks = identity(tid)
        if (identity(pid) != ticks or not Path(f"/proc/{pid}/task/{tid}").is_dir()
                or identity(tid) != thread_ticks):
            raise RuntimeError("checkpoint writer changed at the live gate")
        paused.update(process_pid=pid, start_time_ticks=ticks, thread_start_time_ticks=thread_ticks)
        return writer

    def staged_writer(self, paused, cohort, requested, witnesses):
        writer = self.gated_writer(paused, cohort)
        ready, = [row["record"] for row in witnesses if row["pid"] == writer["pid"]]
        if (ready["event"] != "checkpoint_ready" or ready["attempt_id"] != cohort
                or ready["step"] != requested["trigger_step"] or ready["rank"] != 0 or ready["job_id"] != self.job):
            raise RuntimeError("missing matching checkpoint_ready witness")
        root = checkpoint_root(self.storage.data, self.job)
        verify_staging(paused, root, self.job, cohort, requested, ready)
        return self.gated_writer(paused, cohort)

    def run(self):
        try:
            requested, = self.plan["faults"]
            step = requested["trigger_step"]
            if requested["kind"] == "partition":
                cohort, witnesses = self.wait_phase("step_end", step)
                self.result = self.partition(requested, cohort, witnesses)
            elif requested["kind"] == "corrupt_then_kill":
                cohort, witnesses = self.wait_phase("step_end", step)
                self.result = self.corrupt(requested, cohort, witnesses)
            else:
                cohort, witnesses = self.wait_phase("checkpoint_ready", step)
                self.result = self.kill(requested, cohort, requested["rank"], witnesses)
            self.output.write_text(json.dumps(self.result, indent=2, allow_nan=False) + "\n")
        except Exception as error:
            self.failure = error
        finally:
            # A late FUSE request after an observer timeout must not strand the writer.
            if self.plan["kind"] == "rank_kill":
                self.disarm_writer()

    def disarm_writer(self):
        gate = self.storage.gates.get("worker-0")
        if gate is not None and not gate.retired:
            try:
                gate.disarm_scan()  # same single-use normal release as the directory gate
            except OSError as error:
                self.failure = error

    def partition(self, requested, cohort, witnesses):
        node = f"worker-{requested['rank']}"
        on = self.network.partition(node, True)
        until = on["at_ns"] + requested["duration_seconds"] * 1_000_000_000
        try:
            self.stop.wait(max(0, until - time.monotonic_ns()) / 1e9)
        finally:
            off = self.network.partition(node, False)
        if off["at_ns"] < until or not off["dropped_packets"]:
            raise RuntimeError("the worker TCP cut did not receive complete kernel evidence")
        return {"kind": "partition", "rank": requested["rank"], "attempt_id": cohort,
                "observed_trigger_step": requested["trigger_step"], "scope": "all_worker_tcp",
                "at_ns": on["at_ns"], "release_ns": off["at_ns"], "dropped_packets": off["dropped_packets"],
                "install": on, "release": off, "step_witnesses": witnesses}

    def kill(self, requested, cohort, rank, witnesses):
        gate = self.storage.gates["worker-0"]
        paused = gate.wait(30)
        release = None
        try:
            with self.audit.lock:
                actors = [row for row in self.audit.attempts.values() if row["attempt_id"] == cohort]
                target, = [row for row in actors if row["rank"] == rank]
            writer = self.staged_writer(paused, cohort, requested, witnesses)
            pid = target["pid"]
            tick = target["start_time_ticks"]
            fd = os.pidfd_open(pid)
            try:
                if pid not in self.nodes[target["node"]].pids() or identity(pid) != tick:
                    raise RuntimeError("the requested live rank changed before SIGKILL")
                at_ns = time.monotonic_ns()
                signal.pidfd_send_signal(fd, signal.SIGKILL)
                if writer["pid"] == pid:
                    # Release the victim's pending kernel request after the
                    # signal, so a filesystem waiter can retire normally.
                    release = gate.release()
                poll = select.poll()
                poll.register(fd, select.POLLIN)
                if not poll.poll(10_000):
                    raise RuntimeError("selected rank did not exit after SIGKILL")
                end = time.monotonic_ns()
            finally:
                os.close(fd)
        finally:
            if gate.pending:
                release = gate.release()
        return {"kind": "SIGKILL", "signal": 9, "syscall_result": 0, "target": "worker",
                "rank": rank, "phase": requested["phase"], "observed_trigger_step": requested["trigger_step"],
                "phase_witness": {"operation": paused, "step_records": witnesses},
                "attempt_id": cohort, "at_ns": at_ns, "exit_observed_ns": end, "gate_released_ns": release,
                "pid": pid, "start_time_ticks": tick}

    def corrupt(self, requested, cohort, witnesses):
        with self.audit.lock:
            participants = [row for row in self.audit.attempts.values() if row["attempt_id"] == cohort]
        if len(participants) != self.plan["job"]["world_size"]:
            raise RuntimeError("could not identify every active rank before a storage mutation")
        processes = {}
        mutations, kills = [], []
        location = self.output.parent / "mutated"
        location.mkdir()
        root = checkpoint_root(self.storage.data, self.job)
        try:
            for rank in participants:
                pid = rank["pid"]
                fd = os.pidfd_open(pid)
                processes[pid] = fd
                if identity(pid) != rank["start_time_ticks"] or pid not in self.nodes[rank["node"]].pids():
                    raise RuntimeError("a verified rank identity changed before storage mutation")
                signal.pidfd_send_signal(fd, signal.SIGSTOP)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                states = []
                for pid in processes:
                    raw = Path(f"/proc/{pid}/stat").read_text()
                    states.append(raw[raw.rfind(")") + 2:].split()[0])
                if set(states) <= {"T", "t"}:
                    break
                time.sleep(.01)
            else:
                raise RuntimeError("rank stop did not settle before storage mutation")
            for step in requested["steps"]:
                # Listing a corrupt generation can immediately quarantine it
                # by rename. Keep the same directory through the post-flip copy.
                directory_fd = os.open(root / str(step), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    directory = Path(f"/proc/self/fd/{directory_fd}")
                    source = directory / requested["file"]
                    before = file_digest(source)
                    offset = flip_byte(source)
                    at_ns = time.monotonic_ns()
                    after = file_digest(source)
                    snapshot = location / str(step)
                    shutil.copytree(directory, snapshot, symlinks=True)
                    mutations.append({"step": step, "file": requested["file"], "at_ns": at_ns, "offset": offset,
                                      "before_sha256": before, "after_sha256": after, "after_snapshot": str(snapshot)})
                finally:
                    os.close(directory_fd)
            for rank in participants:
                pid = rank["pid"]
                at_ns = time.monotonic_ns()
                signal.pidfd_send_signal(processes[pid], signal.SIGKILL)
                kills.append({"pid": pid, "rank": rank["rank"], "at_ns": at_ns,
                              "start_time_ticks": rank["start_time_ticks"], "signal": 9})
            for pid, fd in processes.items():
                poll = select.poll()
                poll.register(fd, select.POLLIN)
                if not poll.poll(10_000):
                    raise RuntimeError(f"stopped rank {pid} did not exit after SIGKILL")
        finally:
            killed = {entry["pid"] for entry in kills}
            for pid, fd in processes.items():
                try:
                    if pid not in killed:
                        signal.pidfd_send_signal(fd, signal.SIGCONT)
                except ProcessLookupError:
                    pass
                finally:
                    os.close(fd)
        return {"kind": "corrupt_then_kill", "attempt_id": cohort, "at_ns": kills[0]["at_ns"],
                "observed_trigger_step": requested["trigger_step"], "mutations": mutations, "kills": kills,
                "step_witnesses": witnesses}

    def finish(self, capture_dir, output_trace_dir):
        self.thread.join(timeout=3)
        if self.failure:
            raise RuntimeError(f"could not validate the live recovery fault: {self.failure}") from self.failure
        if self.result is None:
            raise RuntimeError("the requested recovery fault was never observed")
        result = dict(self.result, trace_ref=str(self.output.relative_to(capture_dir)))
        killed = [result] if result["kind"] == "SIGKILL" else result.get("kills", [])
        for victim in killed:
            pid = victim["pid"]
            tick = victim["start_time_ticks"]
            raw = Path(output_trace_dir) / f"pid-{pid}-{tick}.{pid}"
            for line, text in enumerate(raw.read_text().splitlines(), start=1):
                if "+++ killed by SIGKILL +++" in text:
                    victim["wait_status_signal"] = 9
                    victim["wait_trace_ref"] = {"file": str(raw.relative_to(capture_dir)), "line": line}
                    break
            else:
                raise RuntimeError("the rank observer did not report a SIGKILL wait status")
        for mutation in result.get("mutations", []):
            mutation["after_snapshot"] = str(Path(mutation["after_snapshot"]).relative_to(capture_dir))
        return result

    def __exit__(self, *exc):
        self.stop.set()
        self.thread.join()
