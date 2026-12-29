# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Bounded asynchronous sharded saves and validated, range-based restores."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import time

import torch
import torch.distributed as dist
from osprey_format import parity, shards
from osprey_format.common import Invalid, manifest_at
from osprey_format.layout import BLOCK, BYTES, SECTIONS, read_plan
from osprey_format.legacy import Legacy
from . import control


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def encoded(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def write_file(path, parts):
    """Retry a failed uncommitted file from offset zero, preserving the transaction bytes."""
    for attempt in range(3):
        try:
            digest = hashlib.sha256()
            with path.open("wb") as stream:
                for data in (parts() if callable(parts) else parts):
                    digest.update(data)
                    stream.write(data)
                size = stream.tell()
                stream.flush()
                os.fsync(stream.fileno())
                if hasattr(os, "posix_fadvise"):
                    os.posix_fadvise(stream.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            return dict(file=path.name, bytes=size, sha256=digest.hexdigest())
        except OSError as error:
            if attempt == 2 or error.errno not in (errno.EIO, errno.EINTR):
                raise


def step_number(directory):
    match = re.fullmatch(r"step-(\d{8})", directory.name)
    return int(match.group(1)) if match else -1


class Snapshots:
    def __init__(self, engine):
        self.engine, self.ctx = engine, engine.ctx
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="checkpoint")
        self.future = None
        self.last = None
        self.root = self.ctx.job_dir
        if not re.fullmatch(r"j-[0-9a-f]{12}", self.ctx.job_id):
            raise ValueError("invalid job id")
        self.root.mkdir(parents=True, exist_ok=True)
        self.lease = self.root.parent / (".attempt-" + self.ctx.job_id)

    @contextmanager
    def guard(self):
        with self.lease.open("r") as stream:
            fcntl.flock(stream, fcntl.LOCK_SH)
            if stream.read().strip() != self.ctx.attempt_id:
                raise RuntimeError("attempt has been fenced")
            yield

    def finish(self):
        if self.future is not None:
            self.future.result()
            self.future = None

    def save(self, step):
        self.finish()
        e = self.engine
        states = [None] * e.world
        local = [n.state_dict() for n in e.noise.values()]
        choice = secrets.token_hex(16) if e.rank == 0 else None
        dist.all_gather_object(states, (local, choice))
        txn = states[0][1]
        noise = sorted((s for local, _ in states for s in local), key=lambda s: s["slot"])
        state = dict(format="osprey-jobstate-v2", job_id=self.ctx.job_id, step=step, transaction_id=txn,
                     world_size=e.world, seed=self.ctx.seed, max_steps=self.ctx.max_steps, model=e.job["model"],
                     optimizer=dict(e.counters), data_cursor=48 * (step + 1), slot_noise=noise,
                     eval_rng=dict(format="torch-cpu-generator-v1", state_hex=e.rng.get_state().numpy().tobytes().hex()))
        arrays = (e.params[e.first:e.end].clone(), e.avg.clone(), e.square.clone())
        self.future = self.pool.submit(self.persist, state, arrays, time.monotonic())
        self.last = step

    def persist(self, state, arrays, started):
        e, txn, step = self.engine, state["transaction_id"], state["step"]
        directory = self.root / f"step-{step:08d}"
        directory.mkdir(exist_ok=True)
        first = e.first // BLOCK
        count = (e.end - e.first) // BLOCK
        filename = f"shard-{e.rank:05d}-of-{e.world:05d}.{txn}.osd"
        data = [memoryview(section.numpy()).cast("B") for section in arrays]
        index = b"".join(hashlib.sha256(section[lo:lo + BYTES]).digest()
                         for section in data for lo in range(0, len(section), BYTES))
        header = shards.pack_header(e.desc, first, count, e.world, e.rank, step, state["optimizer"], txn)
        info = write_file(directory / filename, [header, index, *data])
        info.update(rank=e.rank, first_block=first, block_count=count)
        fmt = shards.save_format(e.job["checkpoint"])
        if fmt == parity.FORMAT:
            info["prefix_sha256"] = hashlib.sha256(header + index).hexdigest()
        receipt = directory / f".tmp-receipt-{txn}-{e.rank}"
        temp = receipt.with_suffix(".writing")
        temp.write_bytes(encoded(info))
        temp.rename(receipt)
        if e.rank:
            return
        entries = []
        for rank in range(e.world):
            path = directory / f".tmp-receipt-{txn}-{rank}"
            while not path.exists():
                with self.guard():
                    time.sleep(0.01)
            entries.append(json.loads(path.read_bytes()))
            path.unlink()
        with self.guard():
            state_entry = write_file(directory / f"job-state.{txn}.json", [encoded(state)])
            manifest = dict(format=fmt, job_id=self.ctx.job_id, step=step, attempt_id=self.ctx.attempt_id,
                            transaction_id=txn, world_size=e.world,
                            layout={k: v for k, v in e.desc.items() if k != "params"},
                            optimizer=state["optimizer"], shards=entries, job_state=state_entry,
                            created_unix_ms=time.time_ns() // 1_000_000)
            size = sum(entry["bytes"] for entry in entries) + state_entry["bytes"]
            if fmt == parity.FORMAT:
                # Each receipt follows the corresponding shard fsync. Reopen those immutable
                # bytes on each retry so an EIO cannot silently drop earlier parity stripes.
                checkfile = write_file(directory / f"parity.{txn}.xor", lambda: parity.encode(directory, entries))
                manifest["parity"] = dict(scheme=parity.SCHEME, **checkfile)
                size += checkfile["bytes"]
            temp = directory / f".tmp-manifest.{txn}.json"
            write_file(temp, [encoded(manifest)])
            sync_dir(directory)
            sync_dir(self.root)
            final = directory / "manifest.json"
            if final.exists():
                raise RuntimeError("step already committed")
            temp.rename(final)
            sync_dir(directory)
            control.push_event(self.ctx, "checkpoint_committed",
                               dict(step=step, world_size=e.world, transaction_id=txn,
                                    bytes=size, seconds=time.monotonic() - started))
            self.prune()

    def candidates(self):
        return sorted((p for p in self.root.iterdir() if step_number(p) >= 0 and p.is_dir()
                       and (p / "manifest.json").is_file()), key=step_number, reverse=True)

    def prune(self):
        keep = self.engine.job["checkpoint"]["keep_last"]
        for directory in self.candidates()[keep:]:
            shutil.rmtree(directory)

    def clear_abandoned(self):
        for directory in self.root.iterdir():
            if directory.is_dir() and (directory.name.startswith(".quarantine-")
                                       or step_number(directory) >= 0 and not (directory / "manifest.json").exists()):
                shutil.rmtree(directory)

    def restore(self):
        e = self.engine
        if e.rank == 0:
            with self.guard():
                self.clear_abandoned()
            dirs = [str(d) for d in self.candidates()]
        else:
            dirs = None
        value = [dirs]
        dist.broadcast_object_list(value, src=0)
        source = e.job.get("init_from")
        choices = [(Path(name), False) for name in value[0]]
        if source:
            choices.append((Path(source["path"]), True))
        for path, is_import in choices:
            try:
                m = manifest_at(path)
                if is_import and m.get("format") != source["format"]:
                    raise Invalid("invalid_manifest", "import format mismatch")
                if is_import and m.get("format") == "osprey-ckpt-v1":
                    self.import_legacy(path, m)
                else:
                    self.restore_shards(path, m)
                e.synchronize_parameters()
                return m["step"]
            except Invalid as error:
                if is_import:
                    if e.rank == 0:
                        control.push_event(self.ctx, "import_rejected", dict(reason=error.code))
                    # A peer exiting first could otherwise trigger a restart before rank zero reports the error.
                    dist.barrier()
                    raise
                if e.rank == 0:
                    with self.guard():
                        try:
                            transaction = manifest_at(path).get("transaction_id")
                        except Invalid:
                            transaction = None
                        target = self.root / (".quarantine-" + secrets.token_hex(16))
                        path.rename(target)
                        sync_dir(self.root)
                        control.push_event(self.ctx, "checkpoint_rejected",
                                           dict(step=step_number(path), reason=error.code, transaction_id=transaction))
                        shutil.rmtree(target)
                dist.barrier()
        return -1

    def apply_state(self, optimizer, rng, noise):
        e = self.engine
        e.counters = dict(optimizer)
        if e.rank == 0:
            e.rng.set_state(torch.frombuffer(bytearray.fromhex(rng), dtype=torch.uint8))
        for slot in e.slots:
            e.noise[slot].load_state_dict(noise[slot])

    def match_job(self, obj):
        if any(self.engine.job[k] != obj[k] for k in ("seed", "max_steps", "model")):
            raise Invalid("job_state_invalid", "checkpoint training configuration differs")

    def restore_shards(self, path, manifest):
        _, state = shards.metadata(path, manifest)
        self.match_job(state)
        if manifest["format"] == parity.FORMAT:
            self.restore_protected(path, manifest)
        else:
            self.restore_v2(path, manifest)
        self.apply_state(state["optimizer"], state["eval_rng"]["state_hex"], state["slot_noise"])

    def restore_protected(self, path, manifest):
        e = self.engine
        # A stripe crosses old rank boundaries. Verify all stripes before touching any
        # tensor and broadcast just the repair coordinates, never a replica of the state.
        result = [None, None]
        if e.rank == 0:
            try:
                result[0] = shards.verify_files(path, manifest)
            except Invalid as error:
                result[1] = (error.code, str(error))
        dist.broadcast_object_list(result, src=0)
        repairs, failure = result
        if failure:
            raise Invalid(*failure)
        views = {name: memoryview(tensor.numpy()).cast("B") for name, tensor in
                 zip(SECTIONS, (e.params[e.first:e.end], e.avg, e.square))}
        first, end = e.first // BLOCK, e.end // BLOCK
        for name, block, data in parity.blocks(path, manifest, repairs, first, end):
            offset = (block - first) * BYTES
            views[name][offset:offset + BYTES] = data

    def restore_v2(self, path, manifest):
        e = self.engine
        error = None
        for i, piece in enumerate(manifest["shards"]):
            if i % e.world == e.rank:
                try:
                    shards.verify_shard(path, manifest, piece)
                except Invalid as exc:
                    error = (i, exc.code, str(exc))
                    break
        errors = [None] * e.world
        dist.all_gather_object(errors, error)
        errors = sorted(x for x in errors if x is not None)
        if errors:
            _, code, detail = errors[0]
            raise Invalid(code, detail)
        target = dict(zip(SECTIONS, (e.params[e.first:e.end], e.avg, e.square)))
        for item in read_plan(manifest, e.world)["ranks"][e.rank]["reads"]:
            pos = item["first_block"] * BLOCK - e.first
            with (path / item["file"]).open("rb") as stream:
                stream.seek(item["offset"])
                view = memoryview(target[item["section"]].numpy()).cast("B")
                begin = pos * 4
                if stream.readinto(view[begin:begin + item["length"]]) != item["length"]:
                    raise Invalid("shard_size_mismatch", item["file"])

    def import_legacy(self, path, manifest):
        e = self.engine
        legacy = Legacy(path, manifest)
        self.match_job(legacy.meta)
        for section, tensor in zip(SECTIONS, (e.params[e.first:e.end], e.avg, e.square)):
            view = memoryview(tensor.numpy()).cast("B")
            pos = 0
            for raw in legacy.chunks(section, e.first, e.end):
                view[pos:pos + len(raw)] = raw
                pos += len(raw)
        self.apply_state(legacy.optimizer, legacy.rng, legacy.noise)
