# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Asynchronous sharded saves, and restores that read no more than the blocks that a rank owns."""
from concurrent.futures import ThreadPoolExecutor
import errno
import hashlib
import json
import os
import secrets
import time

import torch
import torch.distributed as dist

from osprey_format import parity, shards
from osprey_format.common import manifest_at, sync_directory
from osprey_format.layout import BLOCK, BYTES, SECTIONS
from osprey_format.legacy import Legacy
from . import control


def encoded(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def write_file(path, content):
    """Write what content() yields and fsync it. Returns the entry of the file for a manifest.

    After an error the whole file is written again: an fsync that succeeds later says nothing about data that an
    earlier one failed to store.
    """
    for remaining in (2, 1, 0):
        try:
            digest = hashlib.sha256()
            with path.open("wb") as stream:
                for data in content():
                    digest.update(data)
                    stream.write(data)
                size = stream.tell()
                stream.flush()
                os.fsync(stream.fileno())
                # Cached pages would count towards the memory of the node.
                os.posix_fadvise(stream.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            return dict(file=path.name, bytes=size, sha256=digest.hexdigest())
        except OSError as error:
            if not remaining or error.errno not in (errno.EIO, errno.EINTR):
                raise


class Snapshots:
    def __init__(self, engine):
        self.engine, self.ctx = engine, engine.ctx
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="checkpoint")
        self.group = dist.new_group()       # the savers talk to each other while the engines do
        self.running = None

    def tensors(self):
        """The owned blocks of each section."""
        e = self.engine
        return dict(zip(SECTIONS, (e.flat[e.first:e.end], e.avg, e.square)))

    def save(self, step):
        """Save the state after this step in the background. Training only waits for a copy of it, and for the
        previous save if that is still in flight."""
        called = time.monotonic()
        self.finish()
        e = self.engine
        state = dict(format="osprey-jobstate-v2", job_id=self.ctx.job_id, step=step, world_size=e.world,
                     seed=self.ctx.seed, max_steps=self.ctx.max_steps, model=e.job["model"],
                     optimizer=dict(e.counters), data_cursor=48 * (step + 1),
                     eval_rng=dict(format="torch-cpu-generator-v1",
                                   state_hex=e.rng.get_state().numpy().tobytes().hex()))
        noise = [stream.state_dict() for stream in e.noise.values()]
        copies = [tensor.clone() for tensor in self.tensors().values()]
        self.running = self.pool.submit(self.persist, state, noise, copies, called)

    def finish(self):
        """Wait for the save in flight and raise the error that stopped it."""
        if self.running:
            self.running.result()
            self.running = None

    def persist(self, state, noise, copies, called):
        # The others wait here until rank 0 has committed the previous save.
        transaction = [secrets.token_hex(16)]
        dist.broadcast_object_list(transaction, src=0, group=self.group)
        state["transaction_id"] = transaction[0]
        directory = self.ctx.job_dir / f"step-{state['step']:08d}"
        directory.mkdir(exist_ok=True)
        gathered = [None] * self.engine.world
        dist.all_gather_object(gathered, (self.write_shard(directory, state, copies), noise), group=self.group)
        if self.ctx.rank == 0:
            state["slot_noise"] = sorted((stream for _, streams in gathered for stream in streams),
                                         key=lambda stream: stream["slot"])
            self.publish(directory, state, [entry for entry, _ in gathered], called)

    def write_shard(self, directory, state, copies):
        e, transaction = self.engine, state["transaction_id"]
        first, count = e.first // BLOCK, (e.end - e.first) // BLOCK
        sections = [memoryview(copy.numpy()).cast("B") for copy in copies]
        index = b"".join(hashlib.sha256(section[at:at + BYTES]).digest()
                         for section in sections for at in range(0, len(section), BYTES))
        header = shards.pack_header(e.desc, first, count, e.world, e.rank, state["step"], state["optimizer"],
                                    transaction)
        entry = write_file(directory / f"shard-{e.rank:05d}-of-{e.world:05d}.{transaction}.osd",
                           lambda: [header, index, *sections])
        entry.update(rank=e.rank, first_block=first, block_count=count)
        if "parity" in e.job["checkpoint"]:
            entry["prefix_sha256"] = hashlib.sha256(header + index).hexdigest()
        return entry

    def publish(self, directory, state, entries, called):
        """Every shard is durable. Write the rest, then let the rename of the manifest decide the save."""
        e, transaction = self.engine, state["transaction_id"]
        manifest = dict(format=shards.save_format(e.job["checkpoint"]), job_id=self.ctx.job_id, step=state["step"],
                        attempt_id=self.ctx.attempt_id, transaction_id=transaction, world_size=e.world,
                        layout={k: v for k, v in e.desc.items() if k != "params"}, optimizer=state["optimizer"],
                        shards=entries, created_unix_ms=time.time_ns() // 1_000_000,
                        job_state=write_file(directory / f"job-state.{transaction}.json", lambda: [encoded(state)]))
        if manifest["format"] == parity.FORMAT:
            entry = write_file(directory / f"parity.{transaction}.xor", lambda: parity.encode(directory, entries))
            manifest["parity"] = dict(scheme=parity.SCHEME, **entry)
        sync_directory(directory)
        sync_directory(directory.parent)
        temporary, final = directory / f".tmp-manifest.{transaction}.json", directory / "manifest.json"
        write_file(temporary, lambda: [encoded(manifest)])
        if final.exists():
            raise RuntimeError(f"step {state['step']} is already committed")
        temporary.rename(final)
        sync_directory(directory)
        control.report_commit(self.ctx, shards.commit_details(manifest), time.monotonic() - called)

    def restore(self):
        """Load the checkpoint or import that the controller has validated. Returns its step, -1 without one.

        Its blocks are still compared with the index of their shard, because the volume can damage them meanwhile.
        """
        source = self.ctx.resume_path
        if source is None:
            return -1
        e = self.engine
        views = {name: memoryview(tensor.numpy()).cast("B") for name, tensor in self.tensors().items()}
        manifest = manifest_at(source)
        if manifest["format"] == "osprey-ckpt-v1":
            legacy = Legacy(source, manifest)
            for name, view in views.items():
                at = 0
                for data in legacy.chunks(name, e.first, e.end):
                    view[at:at + len(data)] = data
                    at += len(data)
            self.apply(legacy.optimizer, legacy.rng, legacy.noise)
        else:
            _, state = shards.metadata(source, manifest)
            first = e.first // BLOCK
            for name, block, data in shards.blocks(source, manifest, first, e.end // BLOCK):
                at = (block - first) * BYTES
                views[name][at:at + BYTES] = data
            self.apply(state["optimizer"], state["eval_rng"]["state_hex"], state["slot_noise"])
        e.synchronize_parameters(e.desc["n_pad"])
        return manifest["step"]

    def apply(self, optimizer, rng, noise):
        e = self.engine
        e.counters = dict(optimizer)
        e.rng.set_state(torch.frombuffer(bytearray.fromhex(rng), dtype=torch.uint8))
        for slot, stream in e.noise.items():
            stream.load_state_dict(noise[slot])
