# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Construct an append-only snapshot and independently follow source epochs."""
from __future__ import annotations

import hashlib
import shutil
import struct
import zlib

from oracle.dataplan import Plan, sid
from oracle.order import PCG64, Reference
from oracle.shards import Dataset, canonical_json


def build_revision(base, seed, root):
    """One extra low-index shard moves keepers out of two later sources."""
    data = base.dataset
    shutil.copytree(data.root, root)
    manifest = Dataset(root).manifest
    rng = PCG64(seed ^ 0xDC553)
    docs = [b"", b"\xef\xbb\xbf", f"edition {seed} \r\n".encode() * 64]
    for source in (2, 3):
        for shard in base.shards[source]:
            records = data.records(source, shard.index)
            # Every affected shard loses its prefix. Equivalent bytes after
            # WNF-1 are deliberately different before normalization.
            for d in shard.keepers[:6 + rng.bounded(12)]:
                raw = records[d]
                docs.append(raw if raw.startswith(b"\xef\xbb\xbf") else b"\xef\xbb\xbf" + raw)
    docs.extend((docs[2].replace(b"\r\n", b"\n"), docs[-1]))
    blob = b"WRS1" + struct.pack("<IQ", 1, len(docs))
    blob += b"".join(struct.pack("<II", len(doc), zlib.crc32(doc)) + doc for doc in docs)
    path = f"sources/{manifest['sources'][0]['name']}/revision-{seed}.wrs"
    (root / path).write_bytes(blob)
    manifest["sources"][0]["shards"].append(
        dict(path=path, name=f"revision-{seed}", records=len(docs), bytes=len(blob),
             sha256=hashlib.sha256(blob).hexdigest()))
    (root / "dataset.json").write_bytes(canonical_json(manifest) + b"\n")
    result = Plan(Dataset(root), base.table, base.vocab)
    if not all(0 < result.source_sizes[i] < base.source_sizes[i] for i in (2, 3)):
        raise ValueError("revision must shorten both later sources")
    return result


def schedule(base, seed):
    """End forum exactly at T and leave a nonempty code tail dormant until T+18."""
    names = [s["name"] for s in base.dataset.sources]
    code, forum = base.source_sizes[2:4]
    tail = min(code - 1, 197 + seed % 113)
    if tail <= 0:
        raise ValueError("revision requires a nontrivial code epoch")
    phases = []

    def add(start, weights):
        phases.append(dict(from_step=start, weights={name: weights.get(i, 0) for i, name in enumerate(names)}))

    t = 0
    for i, count in ((2, code - tail), (3, forum)):
        blocks, rest = divmod(count, 32)
        if blocks:
            add(t, {i: 1})
            t += blocks
        if rest:
            add(t, {i: rest, 0: 32 - rest})
            t += 1
    # T is five steps past a checkpoint. Earlier complete epochs and
    # positions of zero-weight sources remain meaningful in v3 states.
    activation = max(55, t + (5 - t) % 25)
    if t < activation:
        add(t, {0: 1})
    add(activation, {3: 1})
    add(activation + 18, {2: 1, 3: 1})
    return activation, phases


class RevisionOrder(Reference):
    """Oracle tracks actual epoch transitions, without assuming a global flip."""

    def __init__(self, base, revised, seed, mixture, revision):
        super().__init__(base, seed, mixture)
        self.revision = revision
        self.revised = Reference(revised, seed, mixture)
        self.transition = 32 * revision["from_step"]
        self._active = [False] * len(self.names)
        self._cursor = [[0, 0] for _ in self.names]
        self._states = {}
        self.details = []
        self.rows = []

    def extend_history(self, until):
        self._extend(until)
        while len(self.details) <= until:
            p = len(self.details)
            if p == self.transition:
                for i, (_, offset) in enumerate(self._cursor):
                    self._active[i] = offset == 0
            if p % 32 == 0:
                self._states[p] = [
                    dict(plan_id=(self.revised.plan if self._active[i] else self.plan).plan_id,
                         epoch=epoch, offset=offset)
                    for i, (epoch, offset) in enumerate(self._cursor)]
            if p == until:
                break
            source = self.source_at(p)
            epoch, offset = self._cursor[source]
            ref = self.revised if self._active[source] else self
            size = ref.plan.source_sizes[source]
            value = ref.source_sample(source, epoch * size + offset)
            self.details.append(dict(position=p, sid=value, source=source, shard=(value >> 24) & 0xffffff,
                                     index=value & 0xffffff, source_epoch=epoch, plan_id=ref.plan.plan_id))
            self.rows.append(ref.plan.tokens(value))
            if offset + 1 == size:
                self._cursor[source] = [epoch + 1, 0]
                if p + 1 >= self.transition:
                    self._active[source] = True
            else:
                self._cursor[source][1] += 1

    def fast_state(self, position, rank, world_size, steps_hint=0):
        state = super().fast_state(position, rank, world_size, steps_hint)
        self.extend_history(position)
        return dict(state, format="wren-loader-state-v3", revision=self.revision,
                    source_states=self._states[position])

    def state(self, position, rank, world_size):
        return self.fast_state(position, rank, world_size)

    def window_detail(self, start, count):
        self.extend_history(start + count)
        return self.details[start:start + count]

    def window(self, start, count):
        return [row["sid"] for row in self.window_detail(start, count)]

    def digest(self, start, count=4):
        self.extend_history(start + count)
        return hashlib.sha256(b"".join(self.rows[start:start + count])).hexdigest()


def changed_ids(base, revised, seed):
    """Pick common sample IDs whose packed bytes and document lineage changed."""
    result = []
    rng = PCG64(seed ^ 0xBAD51D)
    for i in (2, 3):
        for h, shard in enumerate(revised.shards[i]):
            choices = [sid(i, h, k) for k in range(len(shard.samples))
                       if base.tokens(sid(i, h, k)) != revised.tokens(sid(i, h, k))
                       and base.documents(sid(i, h, k)) != revised.documents(sid(i, h, k))]
            if choices:
                result.append(choices[rng.bounded(len(choices))])
    if {s >> 48 for s in result} != {2, 3}:
        raise ValueError("missing cross-version sid collisions")
    return result
