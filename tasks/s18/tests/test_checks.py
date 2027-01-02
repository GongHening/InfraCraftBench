# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A synthetic compliant capture of every case passes all of its checks. One violation at a time fails its own."""
import copy
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import struct
import sys
import unittest
from unittest.mock import patch

import schedule

with patch.object(sys, "path", [str(Path(__file__).resolve().parent / "grading"), *sys.path]):
    import checks
    import ckptfmt
    import layout as L

SEED = schedule.SEEDS[0]
JOB = "j-000000000001"
ROOT = f"/shared/osprey/ckpt/{JOB}"
SECOND = 1_000_000_000
LAST = schedule.STEPS - 1
CODES = {"checksum": "shard_checksum_mismatch", "size": "shard_size_mismatch", "missing": "shard_missing"}
# (world size, first step, last completed step, checkpoints committed) of each attempt.
ATTEMPTS = {
    "clean": [(4, 0, 23, (3, 7, 11, 15, 19, 23))],
    "reshard": [(4, 0, 5, (3, 5)), (3, 6, 13, (7, 11, 13)), (6, 14, 23, (15, 19, 23))],
    "kill_save": [(4, 0, 11, (3, 7)), (4, 8, 23, (11, 15, 19, 23))],
    "commit_crash": [(6, 0, 11, (3, 7, 11)), (6, 12, 11, ()), (4, 12, 23, (15, 19, 23))],
    "kill_daemons": [(4, 0, 6, (3,)), (4, 4, 23, (7, 11, 15, 19, 23))],
    "eio_retry": [(6, 0, 23, (3, 7, 11, 15, 19, 23))],
    "corrupt": [(4, 0, 13, (5, 11)), (4, 6, 23, (11, 17, 23))],
    "truncate": [(6, 0, 13, (5, 11)), (6, 0, 23, (5, 11, 17, 23))],
    "resize_inflight": [(4, 0, 8, (3, 7, 8)), (6, 9, 23, (11, 15, 19, 23))],
    "v1_import": [(3, 8, 9, ()), (3, 8, 23, (11, 15, 19, 23))],
    "retention": [(6, 0, 18, (2, 5, 8, 11, 14, 17)), (6, 18, 23, (20, 23))],
    "stripe_import": [(3, 8, 13, (11, 13)), (6, 14, 23, (15, 19, 23))],
    "stripe_fallback": [(4, 0, 13, (5, 11)), (4, 6, 23, (11, 17, 23))],
    "large_state": [(6, 0, 4, (4,)), (4, 5, 11, (11,))],
}


def loss(step):
    return 1 + step / 64


@lru_cache(maxsize=256)
def block_hashes(name, step, blocks):
    return [hashlib.sha256(f"{name}-{step}-{block}".encode()).hexdigest() for block in range(blocks)]


@lru_cache(maxsize=512)
def update_capture(step, rank, world, rows, warmup):
    desc = L.layout(rows)
    first, count = L.ownership(desc.num_blocks, world)[rank]
    end = desc.num_blocks if step >= warmup else desc.dense_blocks
    owned = list(range(first, min(first + count, end)))

    def digest(name, when):
        return hashlib.sha256(b"".join(hashlib.sha256(f"{name}-{when}-{block}".encode()).digest()
                                       for block in owned)).hexdigest()

    groups = ["dense" if block < desc.dense_blocks else "memory" for block in owned]
    controls = {
        "group": b"".join(g.encode("ascii") + b"\0" for g in groups),
        "lr": b"".join(struct.pack("<d", .001 if g == "dense" else .002) for g in groups),
        "step": b"".join(struct.pack("<Q", step + 1 if g == "dense" else step + 2) for g in groups),
    }
    size = L.BLOCK_BYTES * len(owned)
    allocation = count * L.BLOCK_BYTES if owned else 0
    return dict(blocks=owned, moment_bytes=2 * size, gradient_bytes=size, operand_bytes=3 * size,
                storage_bytes=3 * allocation, largest_section_bytes=allocation,
                sha256=dict(gradient=digest("gradient", step), params_in=digest("params", step - 1),
                            avg_in=digest("exp_avg", step - 1),
                            square_in=digest("exp_avg_sq", step - 1), params=digest("params", step),
                            exp_avg=digest("exp_avg", step), exp_avg_sq=digest("exp_avg_sq", step),
                            **{k: hashlib.sha256(value).hexdigest() for k, value in controls.items()}))


def reference(start, count, blocks):
    steps = []
    for step in range(start, count):
        row = dict(step=step, loss_global_hex=struct.pack("<f", loss(step)).hex(), dense_sha256=f"d{step}",
                   full_sha256=f"f{step}", slots=[dict(loss_hex=f"l{step}.{s}", sample_digest=f"s{s}",
                                                       noise_digest=f"n{step}.{s}") for s in range(12)])
        if step in (9, count - 1):
            row["evaluation"] = dict(loss_hex=f"e{step}", sample_digest="s")
        # Distinct synthetic rates and a carried memory counter make swaps visible.
        row["group_lr_hex"] = dict(dense=struct.pack("<d", .001).hex(), memory=struct.pack("<d", .002).hex())
        row["state"] = dict(blocks={name: block_hashes(name, step, blocks).copy() for name in L.SECTIONS},
                            counters=dict(dense=step + 1, memory=step + 2))
        row["gradient_blocks"] = block_hashes("gradient", step, blocks).copy()
        steps.append(row)
    initial = {name: block_hashes(name, start - 1, blocks).copy() for name in L.SECTIONS}
    return dict(start_step=start, steps=steps, runtime="lock", initial=dict(blocks=initial, dense_sha256=f"d{start - 1}",
                full_sha256=f"f{start - 1}"), layout=dict(num_blocks=blocks, block_elems=L.BLOCK,
                                                          groups=dict(dense=dict(block_count=81))))


class Capture:
    """What the evaluator records while a correct platform runs one case: one step takes one second."""

    def __init__(self, kind, abandon=None):
        self.kind, self.case = kind, schedule.cases(SEED)[kind]
        self.abandon = abandon
        self.spec = self.case["spec"]
        self.v3 = "parity" in self.spec["checkpoint"]
        self.last = self.spec["max_steps"] - 1
        self.model = self.spec["model"]
        self.blocks = L.layout(self.model["memory_log2_rows"]).num_blocks
        self.ref = reference(ATTEMPTS[kind][0][1], self.spec["max_steps"], self.blocks)
        self.ranks, self.peers, self.disk, self.events, self.faults, self.polls = [], [], [], [], [], []
        self.snapshots, self.catalog, self.timeline = {}, {}, []
        self.writer = self.agent = None
        self.flushed = 0
        self.worker_bytes = 100
        self.event(0, "submitted", world_size=self.spec["world_size"])
        now = 10 * SECOND
        plan = ATTEMPTS[kind]
        for index, (world, first, last, commits) in enumerate(plan):
            now = self.attempt(now, index, world, first, last, commits, index + 1 == len(plan))
        self.end = now + 2 * SECOND
        self.event(self.end - SECOND, "completed", final_step=self.last)
        self.damage()

    def event(self, now, kind, attempt=None, **detail):
        row = dict(seq=len(self.events) + 1, type=kind, at_unix_ms=now // 1_000_000, detail=detail)
        if attempt:
            row["attempt_id"] = attempt
        self.events.append(row)
        self.timeline.append((now, copy.deepcopy(self.catalog), len(self.events)))

    def io(self, ts, op, path, other="", size=4, pid=1, **extra):
        if op == "write":
            extra.setdefault("offset", 0)
        self.disk.append(dict(ts=ts, op=op, path=path, other=other, size=size, pid=pid, **extra))

    def record(self, now, name, rank, pid, attempt, world, **extra):
        self.ranks.append(dict(at_ns=now, pid=pid, node=f"worker-{rank}", record=dict(
            event=name, job_id=JOB, attempt_id=attempt, rank=rank, world_size=world, **extra)))

    def attempt(self, now, index, world, first, last, commits, final):
        name, resume = f"a{index + 1}", first - 1 if first else None
        nodes = [f"worker-{r}" for r in range(world)]
        old = ATTEMPTS[self.kind][index - 1][0] if index else world
        if old != world:
            sent = self.held if self.kind == "resize_inflight" else now - SECOND // 2
            if self.kind == "commit_crash":
                sent = next(p["started_ns"] for p in self.peers if p["attempt_id"] == "a2") + SECOND
            request = dict(at_ns=sent, end_ns=sent + 1, status=202,
                           body=json.dumps({"accepted": True, "from": old, "to": world}))
            self.faults.append(dict(action="resize", reply=request))
            self.event(now - SECOND // 2, "resize_requested", **{"from": old, "to": world})
        elif index:
            self.event(now, "attempt_failed", rank=0, reason="killed")
            self.recover(now)
        self.event(now + 9, "attempt_started", name, world_size=world, resume_step=resume, nodes=nodes)
        if old != world:
            self.event(now + 9, "resize_completed", name, **{"from": old, "to": world, "resumed_step": resume})
        begin = now + 2 * SECOND
        pids = [1000 * (index + 1) + r for r in range(world)]
        state = dict(dense_sha256=f"d{first - 1}", full_sha256=f"f{first - 1}")
        for rank, pid in enumerate(pids):
            self.peers.append(dict(job_id=JOB, attempt_id=name, rank=rank, world_size=world, node=nodes[rank],
                                   pid=pid, host_pid=pid, started_ns=now + 10, observed_ns=begin, prior_attempt_pids=[],
                                   workload_sha256="w", job_spec={**self.spec, "world_size": world}))
            self.record(begin, "process_start", rank, pid, name, world, restored_step=resume, seed=SEED,
                        runtime="lock", backend="gloo", threads=1, workload_sha256="w", **state)
            if last < first:
                self.record(begin + 1, "stopped", rank, pid, name, world, next_step=first)
        if resume is not None:
            imported = "init_from" in self.spec and first == ATTEMPTS[self.kind][0][1]
            source = self.spec["init_from"]["path"] if imported else f"{ROOT}/step-{resume:08d}"
            self.io(begin - SECOND, "read", source + "/shard-00000-of-00004.x.osd", pid=pids[0])
            if self.v3:
                self.io(begin - SECOND, "read", source + "/parity.t5.xor", pid=pids[0])
        for step in range(first, last + 1):
            done = begin + (step - first + 1) * SECOND
            truth = self.ref["steps"][step - self.ref["start_step"]]
            for rank, pid in enumerate(pids):
                slots = list(range(rank, 12, world))
                self.record(done - SECOND + 1, "step_begin", rank, pid, name, world, step=step)
                for slot in slots:
                    self.record(done - 1, "slot_end", rank, pid, name, world, step=step, slot=slot, **truth["slots"][slot])
                self.record(done + rank, "step_end", rank, pid, name, world, step=step, slots=slots,
                            update=copy.deepcopy(update_capture(step, rank, world, self.model["memory_log2_rows"],
                                                                self.model["memory_warmup_steps"])),
                            loss_global_hex=truth["loss_global_hex"], dense_sha256=truth["dense_sha256"])
                if rank == 0 and "evaluation" in truth:
                    self.record(done + 1, "eval_end", rank, pid, name, world, step=step, **truth["evaluation"])
                if step in commits or step == last == 11:
                    for offset, phase in ((10, "checkpoint_call"), (20, "checkpoint_return")):
                        self.record(done + offset, phase, rank, pid, name, world, step=step, due=True)
            if step in commits:
                self.commit(done, name, world, step, pids)
        end = begin + (last - first + 1) * SECOND + 3 * SECOND
        if final or ATTEMPTS[self.kind][index + 1][0] != world:
            return end
        when = end - 3 * SECOND + 30
        if self.kind == "kill_save":
            # Rank 1 dies in its save. Rank 2 is stuck in a write and exits when the volume answers.
            writing, stuck = (f"{ROOT}/step-00000011/shard-{r:05d}-of-00004.t9.osd" for r in (1, 2))
            self.io(when, "write", writing, pid=pids[1])
            self.io(when + 1, "hold", stuck, pid=pids[2])
            self.io(when + 2, "kill", writing, pid=pids[1])
            self.io(when + 3 * SECOND, "released", stuck, pid=pids[2])
            self.io(when + 3 * SECOND + 1, "write", stuck, pid=pids[2])
            return end + SECOND
        if self.kind == "kill_daemons":
            self.lose_agent(when)
        elif self.kind != "commit_crash":
            self.faults.append(dict(action="kill", at_ns=when))
        return end

    def lose_agent(self, now):
        """The node agent dies. Another one serves the port a second later and lists the ranks of its node."""
        self.writer = dict(exit_code=0, reported={"writer_pid": None}, os_pids=[])
        self.agent = dict(killed=now, recovery=dict(at_ns=now + SECOND, duration_ns=SECOND // 10))

    def poll_agent(self):
        node = f"worker-{self.case['agent'][0]}"
        for now in range(self.agent["killed"] + SECOND * 3 // 2, self.end, SECOND):
            ranks = [{**{key: p[key] for key in ("job_id", "attempt_id", "rank", "pid")}, "started_unix_ms": 1}
                     for p in self.peers if p["node"] == node and p["started_ns"] <= now <= max(
                         r["at_ns"] for r in self.ranks if r["pid"] == p["pid"])]
            self.polls.append(dict(node=node, at_ns=now, end_ns=now + 1, status=200, body=json.dumps(ranks)))

    def commit(self, now, attempt, world, step, pids):
        txn = f"r{step}" if f"t{step}" in self.snapshots else f"t{step}"
        base = f"{ROOT}/step-{step:08d}"
        shards = [dict(file=f"shard-{r:05d}-of-{world:05d}.{txn}.osd", rank=r, bytes=100, first_block=0, block_count=1)
                  for r in range(world)]
        manifest = dict(step=step, transaction_id=txn, attempt_id=attempt, world_size=world, job_id=JOB,
                        format="osprey-ckpt-v3" if self.v3 else "osprey-ckpt-v2", shards=shards,
                        job_state=dict(file=f"job-state.{txn}.json", bytes=10))
        if self.v3:
            manifest["parity"] = dict(file=f"parity.{txn}.xor", bytes=30)
        files = [s["file"] for s in shards] + [manifest["job_state"]["file"]] + (
            [manifest["parity"]["file"]] if self.v3 else [])
        ts = max(now, self.flushed) + 100
        held = step in self.case.get("holds", []) or (self.kind, step) in (("eio_retry", 15), ("resize_inflight", 7))
        self.io(ts - 3, "mkdir", base, pid=pids[0])
        for number, file in enumerate(files):
            pid = pids[number % world]
            self.io(ts - 2, "create", f"{base}/{file}", pid=pid)
            if (self.kind, step, number) == ("eio_retry", 7, 1):
                self.io(ts, "eio", f"{base}/{file}", pid=pid, phase="write")
            if (self.kind, step, number) == ("eio_retry", 11, 1):
                self.io(ts - 1, "write", f"{base}/{file}", size=100, pid=pid)
                self.io(ts, "eio", f"{base}/{file}", pid=pid, phase="fsync")
            self.io(ts + 1, "write", f"{base}/{file}", size=100, pid=pid)
            if held and number == 0:
                self.io(ts + 2, "hold", f"{base}/{file}", pid=pid)
                self.held = ts + 3
                ts += SECOND * 3 // 2
                self.io(ts + 2, "released", f"{base}/{file}", pid=pid)
            self.io(ts + 3, "fsync", f"{base}/{file}", pid=pid)
        if self.abandon == step:
            for file in files:
                self.io(ts + 4, "unlink", f"{base}/{file}", pid=pids[0])
            self.flushed = ts + 5
            return
        tmp = f"{base}/.tmp-manifest.{txn}.json"
        self.io(ts + 4, "write", tmp, pid=pids[0])
        self.io(ts + 5, "fsync", tmp, pid=pids[0])
        self.io(ts + 6, "fsync", base, pid=pids[0])
        self.io(ts + 7, "fsync", ROOT, pid=pids[0])
        self.io(ts + 8, "rename", tmp, base + "/manifest.json", pid=pids[0])
        self.snapshots[txn] = dict(
            step=step, transaction=txn, attempt=attempt, world=world, manifest=manifest, zero_padding=True, layout=True,
            state_matches=True, files=sorted([*files, "manifest.json"]) if self.v3 else [],
            inspection=dict(exit=0, value=dict(valid=True, format=manifest["format"])),
            job_fields={k: self.spec[k] for k in ("seed", "max_steps", "model")})
        if self.case.get("crash") == step:
            self.io(ts + 9, "crash", base + "/manifest.json", pid=pids[0], ranks=pids)
        else:
            self.announce(ts + 9, txn, pids[0])
        self.flushed = ts + 40

    def announce(self, ts, txn, pid=1):
        """The end of a commit: the step directory is durable, then the checkpoint is listed and an older one goes."""
        saved = self.snapshots[txn]
        step, manifest, base = saved["step"], saved["manifest"], f"{ROOT}/step-{saved['step']:08d}"
        self.io(ts, "fsync", base, pid=pid)
        self.catalog[step] = dict(step=step, transaction_id=txn, format=manifest["format"], world_size=saved["world"],
                                  path=base, committed_unix_ms=1)
        superseded = [self.catalog.pop(old)["transaction_id"]
                      for old in sorted(self.catalog, reverse=True)[self.spec["checkpoint"]["keep_last"]:]]
        self.event(ts + 1, "checkpoint_committed", saved["attempt"], step=step, world_size=saved["world"],
                   transaction_id=txn, bytes=100 * saved["world"] + 10 + (30 if self.v3 else 0))
        for old in superseded:
            base = f"{ROOT}/step-{self.snapshots[old]['step']:08d}"
            self.io(ts + 10, "unlink", base + "/manifest.json")
            self.io(ts + 11, "fsync", base)
            self.delete(ts + 12, old, base)

    def delete(self, ts, txn, directory):
        vanished = [self.snapshots[f"t{d.step}"]["manifest"]["shards"][d.rank]["file"]
                    for d in self.case.get("damage", []) if d.mode == "missing"]
        for name in checks.checkpoint_files(self.snapshots[txn]["manifest"]):
            if name != "manifest.json" and name not in vanished:
                self.io(ts, "unlink", f"{directory}/{name}")

    def recover(self, now):
        """Finish the commit whose manifest is in place, or quarantine what does not validate, newest first."""
        if self.kind == "commit_crash":
            self.announce(now + 1, "t11")
        for index, (step, code) in enumerate(self.rejections()):
            self.catalog.pop(step)
            aside = f"{ROOT}/.quarantine-{step}"
            self.io(now + 1 + index, "rename", f"{ROOT}/step-{step:08d}", aside)
            self.io(now + 3 + index, "fsync", ROOT)
            self.event(now + 5 + index, "checkpoint_rejected", step=step, transaction_id=f"t{step}", reason=code)
            self.delete(now + 7 + index, f"t{step}", aside)

    def rejections(self):
        if self.kind == "stripe_fallback":
            return [(11, "block_checksum_mismatch")]
        return [(change.step, CODES[change.mode]) for change in self.case.get("damage", [])]

    def ends(self, step):
        return max(r["at_ns"] for r in self.ranks if r["record"]["event"] == "step_end" and r["record"]["step"] == step
                   and r["record"]["attempt_id"] == "a1")

    def damage(self):
        good = dict(exit=0, value=dict(valid=True, format="osprey-ckpt-v3"))
        repairs = [dict(section=s, column=c) for s, c in (("params", 1), ("exp_avg", 1), ("exp_avg_sq", 1),
                                                          ("exp_avg_sq", 5))]
        disjoint = dict(action="stripe", mode="disjoint", changes=repairs, repairs=repairs, error=None,
                        parity=dict(file="parity.t5.xor"), damaged_hashes={"x": "1"}, final_hashes={"x": "1"},
                        inspection=good)
        if self.kind in ("corrupt", "truncate"):
            self.faults[:0] = [dict(action="mutate", step=step, rank=change.rank, transaction=f"t{step}", error=code,
                                    mode=change.mode, at_ns=self.ends(12),
                                    inspection=dict(exit=3, value=dict(error=code)))
                               for change, (step, code) in zip(self.case["damage"], self.rejections())]
        elif self.kind == "stripe_import":
            self.faults.insert(0, {**disjoint, "step": 7, "at_ns": 1, "transaction": "import"})
        elif self.kind == "stripe_fallback":
            pair = [dict(section="params", column=0, rank=r) for r in (0, 1)]
            self.faults[:0] = [
                {**disjoint, "step": 5, "at_ns": self.ends(6), "transaction": "t5"},
                dict(action="stripe", mode="collision", step=11, transaction="t11", changes=pair, repairs=[],
                     error="block_checksum_mismatch", parity=dict(file="parity.t11.xor"), at_ns=self.ends(12),
                     inspection=dict(exit=3, value=dict(error="block_checksum_mismatch")))]
            self.io(self.ends(13) + SECOND, "read", f"{ROOT}/step-00000011/parity.t11.xor")
        elif self.kind == "retention":
            held = f"{ROOT}/step-00000017/shard-00000-of-00006.t17.osd"
            restart = min(p["observed_ns"] for p in self.peers if p["attempt_id"] == "a2")
            for offset, op in ((-SECOND - 1, "hold"), (-1, "released"), (0, "read")):
                self.io(restart + offset, op, held, pid=2000, node="worker-0", phase="read", fault="h")
            self.held = restart - SECOND // 2
        elif self.agent:
            self.poll_agent()

    def scrape(self, now):
        def value(name, amount, **labels):
            pairs = ",".join(f'{k}="{v}"' for k, v in {"job": JOB, **labels}.items())
            lines.append(f"osprey_{name}{{{pairs}}} {amount}")
        lines = [f"# TYPE osprey_{name} {kind}" for kind, names in {
            "gauge": ("train_step", "train_loss", "world_size", "optimizer_state_bytes", "checkpoint_last_committed_step"),
            "counter": ("train_tokens_total", "checkpoint_commits_total", "checkpoint_rejected_total",
                        "checkpoint_bytes_total", "reshard_total"),
            "histogram": ("checkpoint_save_seconds",)}.items() for name in names]
        catalog, count = next((c, n) for t, c, n in reversed(self.timeline) if t <= now)
        events = self.events[:count]
        attempts = [e for e in events if e["type"] == "attempt_started"]
        view = dict(id=JOB, spec=self.spec, state="RUNNING", attempt=None, restarts=len(ATTEMPTS[self.kind]) - 1)
        if attempts:
            attempt, detail = attempts[-1]["attempt_id"], attempts[-1]["detail"]
            view["attempt"], view["world_size"] = {"id": attempt, **detail}, detail["world_size"]
            done = [r["record"] for r in self.ranks if r["record"]["event"] == "step_end" and r["record"]["rank"] == 0
                    and r["at_ns"] <= now]
            step = max((r["step"] for r in done if r["attempt_id"] == attempt),
                       default=-1 if detail["resume_step"] is None else detail["resume_step"])
            commits = [e["detail"] for e in events if e["type"] == "checkpoint_committed"]
            value("train_step", step)
            value("train_loss", repr(loss(step)) if step >= self.ref["start_step"] else "0")
            value("train_tokens_total", 6144 * len(done))
            value("world_size", detail["world_size"])
            for rank, (_, blocks) in enumerate(L.ownership(self.blocks, detail["world_size"])):
                value("optimizer_state_bytes", blocks * L.BLOCK * 8, rank=rank)
            value("checkpoint_last_committed_step", max(catalog, default=-1))
            value("checkpoint_commits_total", len(commits))
            value("checkpoint_bytes_total", sum(c["bytes"] for c in commits))
            value("reshard_total", sum(e["type"] == "resize_completed" for e in events))
            for reason in ckptfmt.CODES:
                value("checkpoint_rejected_total", sum(e["type"] == "checkpoint_rejected" and e["detail"]["reason"] == reason
                                                       for e in events), reason=reason)
            for bound in ("0.5", "1", "2", "5", "10", "30", "60", "120", "+Inf"):
                value("checkpoint_save_seconds_bucket", len(commits), le=bound)
            value("checkpoint_save_seconds_count", len(commits))
        if now >= self.end:
            view["state"] = "COMPLETED"
        reply = dict(at_ns=now, end_ns=now + 1, status=200)
        return dict(view=view, catalog=[catalog[s] for s in sorted(catalog)], catalog_capture=dict(reply),
                    metrics={**reply, "body": "\n".join(lines)},
                    events={**reply, "body": json.dumps({"events": events})})

    def judge(self, change=lambda capture, final, responses: None):
        responses = [self.scrape(t) for t in range(SECOND, self.end, SECOND // 2)] + [self.scrape(self.end)]
        contents = {f"step-{row['step']:08d}": checks.checkpoint_files(self.snapshots[row["transaction_id"]]["manifest"])
                    for row in responses[-1]["catalog"]}
        refusal = dict(state="FAILED", catalog=[], step_records=0, events=[
            dict(seq=1, type=kind, at_unix_ms=1, detail=dict(reason="job_state_invalid"))
            for kind in ("import_rejected", "failed")])
        final = dict(job=JOB, config=self.case, view=responses[-1]["view"], snapshots=self.snapshots, faults=self.faults,
                     terminal=dict(at_ns=self.end, workers={}), end_ns=self.end, writer=self.writer,
                     agent=self.agent, agents=self.polls, contents=contents, inventory=sorted(contents),
                     refused_import=refusal,
                     inventory_samples=[dict(at_ns=getattr(self, "held", 0), directories={"step-00000017": True})],
                     events_tail=dict(after=3, reply=dict(status=200, body=json.dumps({"events": self.events[3:]}))))
        self.probe = {f"worker-{i}": 100 for i in range(6)}
        nodes = {node: dict(current=size, peak=size, max=4 * 1024**3, oom_kill=0)
                 for node, size in {**self.probe, "controller": 100, "worker-0": self.worker_bytes}.items()}
        self.memory = [dict(read_from_ns=t - 1, at_ns=t, nodes=nodes.copy())
                       for t in range(0, self.end + 3 * SECOND, SECOND // 4)]
        change(self, final, responses)
        verdicts, details = {}, {}
        def record(key, ok, detail):
            verdicts[key], details[key] = ok, detail
        checks.reduce_case(self.kind, final, self.ref, self.ranks, self.peers, sorted(self.disk, key=lambda r: r["ts"]),
                           responses, self.memory, record, dict(comparator_ns=None, footprint=self.probe))
        json.dumps(details)
        return verdicts, details


class CaseTest(unittest.TestCase):
    def violations(self, kind, change):
        verdicts, _ = Capture(kind).judge(change)
        return {key for key, ok in verdicts.items() if not ok}

    @staticmethod
    def rewrite(change):
        """Apply change to the final event list, and to the part of it that ?after=3 returns."""
        def apply(_, final, responses):
            events = json.loads(responses[-1]["events"]["body"])["events"]
            change(events)
            responses[-1]["events"]["body"] = json.dumps({"events": events})
            final["events_tail"]["reply"]["body"] = json.dumps({"events": [e for e in events if e["seq"] > 3]})
        return apply

    @classmethod
    def edit(cls, kind, **detail):
        """Change the detail of the first event of a kind."""
        return cls.rewrite(lambda events: next(e for e in events if e["type"] == kind)["detail"].update(detail))

    def test_compliant_capture_passes_every_check(self):
        for kind in ATTEMPTS:
            with self.subTest(case=kind):
                verdicts, details = Capture(kind).judge()
                self.assertEqual({k: details[k] for k, ok in verdicts.items() if ok is not True}, {})
                self.assertEqual({"API-001", *verdicts}, set(schedule.case_checks(kind)))

    def test_writer_absence_requires_a_matching_process_capture(self):
        def check(**changes):
            capture = Capture("kill_daemons")
            worker = f"worker-{capture.case['writer'][0]}"
            status = dict(ready=True, node_id=worker, role="worker", writer_pid=None, pids=[4])
            capture.writer.update(reported=status, target=None, os_pids=[dict(pid=4, argv=["worker"])])
            capture.writer.update(changes)
            verdicts, details = capture.judge()
            self.assertTrue(verdicts["CKP-005"])
            return details["CKP-005"]["writer_absence_verified"]

        self.assertTrue(check())
        self.assertFalse(check(os_pids=[]))
        self.assertFalse(check(os_pids=[dict(pid=5, argv=["worker"])]))
        self.assertFalse(check(target=dict(pid=4)))

    def test_events(self):
        def drop(kind):
            return self.rewrite(lambda events: events.remove(next(e for e in events if e["type"] == kind)))
        for kind, change, expected in (
                ("clean", self.edit("submitted", world_size=3), {"OBS-003"}),
                ("clean", self.edit("completed", final_step=22), {"OBS-003"}),
                ("reshard", drop("resize_requested"), {"RSH-001", "RSH-002"}),
                ("reshard", self.edit("resize_completed", resumed_step=4), {"RSH-001", "RSH-002"}),
                ("reshard", self.edit("resize_requested", **{"from": 3}), {"RSH-001", "RSH-002"}),
                ("stripe_import", drop("resize_requested"), {"RSH-001", "XOR-002"})):
            with self.subTest(case=kind, expected=expected):
                self.assertEqual(self.violations(kind, change), expected)

    def test_events_after(self):
        def everything(capture, final, _):
            final["events_tail"]["reply"]["body"] = json.dumps({"events": capture.events})
        self.assertEqual(self.violations("clean", everything), {"OBS-003"})

    def test_abandoned_resize_save_is_not_due_after_a_later_stop(self):
        for change in ("none", "published", "leftover", "never_started", "removed", "stop_missing", "bad_resume"):
            with self.subTest(change=change):
                capture = Capture("resize_inflight", abandon=7)
                directory = f"{ROOT}/step-00000007"
                if change == "published":
                    capture.io(capture.held + 10, "rename", directory + "/.tmp-manifest.t7.json",
                               directory + "/manifest.json")
                if change == "never_started":
                    capture.disk[:] = [r for r in capture.disk if not r["path"].startswith(directory + "/")]
                if change == "removed":
                    retired = max(r["ts"] for r in capture.disk if r["op"] == "unlink")
                    capture.faults[0]["reply"].update(at_ns=retired + 1, end_ns=retired + 2)
                if change == "stop_missing":
                    del capture.snapshots["t8"]
                    for _, catalog, _ in capture.timeline:
                        catalog.pop(8, None)
                if change == "bad_resume":
                    next(r["record"] for r in capture.ranks if r["record"]["attempt_id"] == "a2"
                         and r["record"]["event"] == "process_start")["restored_step"] = 7
                def mutate(_, final, __):
                    if change == "leftover":
                        final["contents"]["step-00000007"] = ["abandoned.osd"]
                verdicts, details = capture.judge(mutate)
                if change == "none":
                    self.assertEqual({k: details[k] for k, ok in verdicts.items() if ok is not True}, {})
                self.assertIs(verdicts["CKP-001"], change == "none", details["CKP-001"])
                self.assertIs(verdicts["RSH-003"], change == "none", details["RSH-003"])

    def test_a_periodic_stop_still_needs_a_commit(self):
        plan = [(4, 0, 7, (3, 7)), (6, 8, 23, (11, 15, 19, 23))]
        with patch.dict(ATTEMPTS, resize_inflight=plan):
            self.assertEqual(self.violations("resize_inflight", lambda *_: None), set())
            verdicts, _ = Capture("resize_inflight", abandon=7).judge()
            for key in ("CKP-001", "RSH-001", "RSH-003"):
                self.assertIs(verdicts[key], False)
        verdicts, _ = Capture("resize_inflight", abandon=8).judge()
        self.assertFalse(verdicts["CKP-001"])

    def test_a_later_due_call_can_wait_for_the_abandoned_save(self):
        plan = [(4, 0, 11, (3, 7, 11)), (6, 12, 23, (15, 19, 23))]
        with patch.dict(ATTEMPTS, resize_inflight=plan):
            capture = Capture("resize_inflight", abandon=7)
        # Steps 8 through 11 finish during the hold. The step 11 call remains blocked until after the resize.
        end = capture.ends(7)
        for row in capture.ranks:
            r = row["record"]
            if 8 <= r.get("step", 0) <= 11 and r["event"] != "checkpoint_return":
                row["at_ns"] = end + (row["at_ns"] - end) // 4
        call = max(row["at_ns"] for row in capture.ranks
                   if row["record"]["event"] == "checkpoint_call" and row["record"]["step"] == 11)
        for gap in (-1, 1):
            capture.faults[0]["reply"].update(at_ns=call + gap, end_ns=call + gap + 1)
            self.assertTrue(all(capture.judge()[0].values()))
        capture.io(call - 1, "write", ROOT + "/step-00000011/shard-00000-of-00004.t11.osd")
        self.assertFalse(capture.judge()[0]["CKP-001"])

    def test_checkpoint_job_fields_and_saving_attempt(self):
        for kind, txn in (("clean", "t23"), ("reshard", "t7"), ("stripe_import", "t15")):
            with self.subTest(case=kind):
                for key in ("seed", "max_steps", "model", "job_id", "world_size"):
                    def mismatch(capture, *_):
                        saved = capture.snapshots[txn]
                        if key == "job_id":
                            saved["manifest"]["job_id"] = "j-ffffffffffff"
                        elif key == "world_size":
                            saved["manifest"]["world_size"] = saved["world"] = 1
                        else:
                            saved["job_fields"][key] = (dict(capture.spec["model"], memory_warmup_steps=7)
                                                       if key == "model" else 1)
                    self.assertIn("CKP-001", self.violations(kind, mismatch), key)

    def test_overlap_stops_at_the_first_sync_after_publication(self):
        def cleanup(capture, *_):
            capture.io(capture.end, "fsync", f"{ROOT}/step-00000003")
        self.assertEqual(self.violations("clean", cleanup), set())
        def finished_late(capture, *_):
            capture.io(capture.ends(21), "fsync", f"{ROOT}/step-00000019")
            for r in capture.ranks:
                if r["record"]["event"] == "step_end" and r["record"]["step"] == 20:
                    r["at_ns"] += SECOND * 3 // 4
        def terminal_early(capture, *_):
            capture.io(capture.ends(20), "write", f"{ROOT}/step-00000023/job-state.t23.json")
        def missing_return(capture, *_):
            capture.ranks.remove(next(r for r in capture.ranks if r["record"]["event"] == "checkpoint_return"))
        for change in (finished_late, terminal_early, missing_return):
            self.assertIn("ASY-002", self.violations("clean", change), change.__name__)

    def test_resize_reply_and_metrics(self):
        def reply(_, final, __):
            final["faults"][0]["reply"]["body"] = json.dumps({"accepted": True})
        self.assertLessEqual({"RSH-001"}, self.violations("reshard", reply))
        def uncounted(_, __, responses):
            metrics = responses[-1]["metrics"]
            metrics["body"] = metrics["body"].replace("osprey_checkpoint_commits_total{job=\"%s\"} 6" % JOB,
                                                      "osprey_checkpoint_commits_total{job=\"%s\"} 5" % JOB)
        self.assertIn("OBS-002", self.violations("clean", uncounted))

    def test_stale_step_gauge(self):
        finished = {s: (s * SECOND, s * SECOND) for s in range(20)}
        scrape = dict(at_ns=15 * SECOND, end_ns=15 * SECOND + 1)
        self.assertTrue(checks.fresh_step(10, scrape, finished))
        self.assertFalse(checks.fresh_step(5, scrape, finished))
        self.assertFalse(checks.fresh_step(18, scrape, finished))

    def test_leftover_files(self):
        for kind in ("retention", "kill_save", "corrupt", "commit_crash"):
            for name, files in ((".quarantine-1", ["x"]), ("step-00000023", ["abandoned.osd"])):
                with self.subTest(case=kind, entry=name):
                    def leftover(_, final, __):
                        final["contents"][name] = sorted(final["contents"].get(name, []) + files)
                        final["inventory"] = sorted(final["contents"])
                    self.assertEqual(self.violations(kind, leftover), {"CKP-004"})

    def test_commit_order(self):
        base = f"{ROOT}/step-00000011"
        def moved(capture, op, path, after):
            """Let this request for checkpoint 11 follow the sync of its publication that should have covered it."""
            rename = next(r["ts"] for r in capture.disk if r["op"] == "rename" and r["other"] == base + "/manifest.json")
            sync = max(r["ts"] for r in capture.disk if r["op"] == "fsync" and r["path"] == after and r["ts"] < rename)
            row = next(r for r in capture.disk if r["op"] == op and re.fullmatch(path, r["path"]))
            row["ts"] = sync + 0.5
        def directory(capture, *_):
            moved(capture, "mkdir", base, ROOT)
        def shard(capture, *_):
            moved(capture, "create", base + r"/shard-00001-.*", base)
        def manifest(capture, *_):
            moved(capture, "write", base + r"/\.tmp-manifest.*", f"{base}/.tmp-manifest.t11.json")
        def replaced(capture, *_):
            made = next(r["ts"] for r in capture.disk if r["op"] == "mkdir" and r["path"] == base)
            capture.io(made + 0.5, "rename", base + "/.tmp-manifest.t0.json", base + "/manifest.json")
        for change in (directory, shard, manifest, replaced):
            with self.subTest(change=change.__name__):
                self.assertEqual(self.violations("clean", change), {"CKP-002"})
                self.assertEqual(self.violations("stripe_import", change), {"CKP-002", "XOR-001"})

    def test_quarantine(self):
        def deleted(capture, *_):
            capture.disk[:] = [r for r in capture.disk if ".quarantine-" not in r["other"]]
        def late(capture, *_):
            next(r for r in capture.disk if ".quarantine-" in r["other"])["ts"] = capture.end
        for kind, expected in (("corrupt", {"REC-001", "CKP-006"}), ("truncate", {"REC-001", "CKP-006"}),
                              ("stripe_fallback", {"XOR-003"})):
            for change in (deleted, late):
                with self.subTest(case=kind, change=change.__name__):
                    self.assertEqual(self.violations(kind, change), expected)

    def test_abandoned_attempt_publishes_later(self):
        def stale(capture, *_):
            start = min(p["observed_ns"] for p in capture.peers if p["attempt_id"] == "a2")
            next(r for r in capture.disk if r["op"] == "rename" and "/step-00000007/" in r["path"])["ts"] = start + 1
        self.assertIn("REC-002", self.violations("kill_save", stale))

    def test_second_commit_of_a_step(self):
        def twice(_, __, responses):
            body = json.loads(responses[-1]["events"]["body"])
            commit = next(e for e in body["events"] if e["type"] == "checkpoint_committed")
            body["events"].append(copy.deepcopy(commit))
            responses[-1]["events"]["body"] = json.dumps(body)
        for kind in ("eio_retry", "kill_daemons"):
            self.assertIn("CKP-005", self.violations(kind, twice))

    def test_accepted_import(self):
        for kind, check in (("v1_import", "REC-003"), ("stripe_import", "XOR-002")):
            for change in ({"state": "COMPLETED"}, {"events": []}, {"step_records": 1}, {"catalog": [{"step": 11}]}):
                with self.subTest(case=kind, change=change):
                    self.assertEqual(self.violations(
                        kind, lambda _, final, __: final["refused_import"].update(change)), {check})

    def test_attempts_that_overlap(self):
        def early(capture, *_):
            for peer in capture.peers:
                if peer["attempt_id"] == "a2":
                    peer["started_ns"] -= 2 * SECOND
        def lingering(capture, *_):
            start = min(p["started_ns"] for p in capture.peers if p["attempt_id"] == "a2")
            capture.io(start + SECOND, "write", f"{ROOT}/.tmp-late", pid=1000)
        def alive(capture, *_):
            next(p for p in capture.peers if p["attempt_id"] == "a2")["prior_attempt_pids"] = [1000]
        self.assertEqual(self.violations("kill_save", early), {"REC-002"})
        for kind, expected in (("reshard", {"RSH-001", "RSH-002"}), ("resize_inflight", {"RSH-001", "RSH-003"}),
                               ("v1_import", {"REC-003"}), ("kill_daemons", {"REC-002", "OPS-003"}),
                               ("commit_crash", {"REC-004", "RSH-005"})):
            for change in (lingering, alive):
                with self.subTest(case=kind, change=change.__name__):
                    self.assertEqual(self.violations(kind, change), expected)

    def test_commit_whose_ranks_died_after_the_rename(self):
        def unlisted(_, __, responses):
            seen = next(r for r in responses if (r["view"]["attempt"] or {}).get("id") == "a2")
            seen["catalog"] = [c for c in seen["catalog"] if c["step"] != 11]
        def late(events):
            commit = next(e for e in events if e["detail"].get("transaction_id") == "t11")
            started = next(e for e in events if e.get("attempt_id") == "a2")
            commit["seq"], started["seq"] = started["seq"], commit["seq"]
            events.sort(key=lambda event: event["seq"])
        def again(capture, *_):
            capture.record(capture.end, "step_begin", 0, 2000, "a2", 6, step=11)
        def older(capture, *_):
            for row in capture.ranks:
                if row["record"]["event"] == "process_start" and row["record"]["attempt_id"] == "a2":
                    row["record"].update(restored_step=7, dense_sha256="d7", full_sha256="f7")
        for change in (unlisted, self.rewrite(late), older):
            self.assertEqual(self.violations("commit_crash", change), {"REC-004"})
        self.assertEqual(self.violations("commit_crash", again), {"REC-004", "RSH-005"})
        def lost(events):
            events.remove(next(e for e in events if e["detail"].get("transaction_id") == "t11"))
        self.assertLessEqual({"REC-004", "CKP-001"}, self.violations("commit_crash", self.rewrite(lost)))

    def test_resize_before_the_first_step(self):
        def foreign(capture, *_):
            running = next(p for p in capture.peers if p["attempt_id"] == "a2")["observed_ns"]
            capture.io(running, "write", f"{ROOT}/step-00000011/shard-00000-of-00006.t12.osd", pid=2000)
        def refused(_, final, __):
            final["faults"][0]["reply"]["status"] = 409
        for change in (foreign, refused, self.edit("resize_completed", resumed_step=None)):
            self.assertEqual(self.violations("commit_crash", change), {"RSH-005"})
        def saved(capture, *_):
            capture.snapshots["t15"]["attempt"] = "a2"
        self.assertLessEqual({"RSH-005", "CKP-001"}, self.violations("commit_crash", saved))

    def test_resize_preserves_the_selected_checkpoint_during_cleanup(self):
        directory = f"{ROOT}/step-00000011"
        old = directory + "/job-state." + "c" * 32 + ".json"
        hidden = directory + "/.tmp-cleanup"
        state = directory + "/job-state.t11.json"
        shard = directory + "/shard-00000-of-00006.t11.osd"
        manifest = directory + "/manifest.json"

        def cleanup(op, path, other=""):
            def change(capture, *_):
                at = next(r["ts"] for r in capture.disk if r["op"] == "rename" and r["other"] == manifest)
                capture.io(at - 6, "create", old, pid=1000)
                capture.io(at - 5, "write", old, pid=1000)
                capture.io(at + 300, op, path, other)
                if other == hidden:
                    capture.io(at + 301, "unlink", hidden)
            return change

        for change in (cleanup("unlink", old), cleanup("rename", old, hidden)):
            self.assertEqual(self.violations("commit_crash", change), set())
        for change in (cleanup("unlink", state), cleanup("unlink", manifest), cleanup("truncate", shard),
                       cleanup("write", old), cleanup("rename", hidden, old), cleanup("rename", old, state),
                       cleanup("rename", shard, hidden), cleanup("rename", directory, ROOT + "/.old")):
            self.assertIn("RSH-005", self.violations("commit_crash", change))

    def test_crash_durability_precedes_the_first_successor_pid(self):
        def move_start(delta):
            def change(capture, *_):
                first = min(p["started_ns"] for p in capture.peers if p["attempt_id"] == "a2")
                for peer in capture.peers:
                    if peer["attempt_id"] == "a2":
                        peer["started_ns"] = first + delta
            return change
        self.assertEqual(self.violations("commit_crash", move_start(SECOND)), set())
        self.assertIn("REC-004", self.violations("commit_crash", move_start(-SECOND)))
        verdicts, details = Capture("commit_crash").judge(move_start(-checks.START_TICK_NS // 2))
        self.assertIsNone(verdicts["REC-004"])
        self.assertIn("timing_uncertain", details["REC-004"])

        def late_event(_, __, responses):
            poll = next(r for r in responses if (r["view"]["attempt"] or {}).get("id") == "a2")
            poll["events"]["body"] = json.dumps({"events": []})
        self.assertEqual(self.violations("commit_crash", late_event), {"REC-004"})

    def test_ordinary_resize_does_not_prove_stop_before_the_first_step(self):
        plan = [(6, 0, 11, (3, 7, 11)), (6, 12, 12, (12,)), (4, 13, 23, (15, 19, 23))]
        with patch.dict(ATTEMPTS, commit_crash=plan):
            capture = Capture("commit_crash")
            self.assertIs(capture.judge()[0]["RSH-005"], False)
            # An accepted request before the first step was ignored above. A late request lacks timing evidence.
            started = min(r["at_ns"] for r in capture.ranks if r["record"]["event"] == "step_begin"
                          and r["record"]["attempt_id"] == "a2")
            capture.faults[0]["reply"].update(at_ns=started + 1, end_ns=started + 2)
            verdicts, details = capture.judge()
            self.assertIsNone(verdicts["RSH-005"])
            self.assertIn("timing_uncertain", details["RSH-005"])
        def missing(capture, *_):
            capture.ranks[:] = [r for r in capture.ranks if r["record"]["event"] != "stopped"]
        def removed(capture, *_):
            capture.io(capture.end - SECOND, "unlink", f"{ROOT}/step-00000011/manifest.json")
        for change in (missing, removed):
            self.assertIn("RSH-005", self.violations("commit_crash", change))

    def test_restore_delay_must_cover_a_successful_recovery_read(self):
        def controller(capture, *_):
            for row in capture.disk:
                if row.get("fault") == "h":
                    row.update(pid=99, node="controller")
        def early(capture, final, _):
            for row in capture.disk:
                if row.get("fault") == "h":
                    row["ts"] -= 5 * SECOND
            final["inventory_samples"][0]["at_ns"] -= 5 * SECOND
        def late(capture, final, _):
            for row in capture.disk:
                if row.get("fault") == "h":
                    row["ts"] += 5 * SECOND
            final["inventory_samples"][0]["at_ns"] += 5 * SECOND
        def failed_read(capture, *_):
            capture.disk[:] = [r for r in capture.disk if r.get("fault") != "h" or r["op"] != "read"]
        def wrong_file(capture, *_):
            next(r for r in capture.disk if r.get("fault") == "h" and r["op"] == "read")["path"] += ".other"
        def deleted(capture, *_):
            capture.io(capture.held + 5, "unlink", f"{ROOT}/step-00000017/job-state.t17.json")
        self.assertEqual(self.violations("retention", controller), set())
        for change in (early, late, failed_read, wrong_file, deleted):
            self.assertIn("CKP-004", self.violations("retention", change), change.__name__)

    def test_agent_that_dies(self):
        def forgotten(_, final, __):
            for poll in final["agents"]:
                poll["body"] = "[]"
        def late(_, final, __):
            final["agent"]["killed"] -= 15 * SECOND
        def gone(_, final, __):
            del final["agent"]["recovery"]
        def unnamed(_, final, __):
            final["agent"] = None
        for change in (forgotten, late, gone, unnamed):
            with self.subTest(change=change.__name__):
                self.assertEqual(self.violations("kill_daemons", change), {"OPS-003"})
        # Ranks may also go on under the new agent.
        with patch.dict(ATTEMPTS, kill_daemons=ATTEMPTS["clean"]):
            capture = Capture("kill_daemons")
            capture.lose_agent(capture.ends(6))
            capture.poll_agent()
            self.assertEqual({key for key, ok in capture.judge()[0].items() if not ok}, set())
            self.assertEqual({key for key, ok in capture.judge(forgotten)[0].items() if not ok}, {"OPS-003"})

    def test_deletion_order(self):
        def unlinked(capture, name):
            return [r for r in capture.disk if r["op"] == "unlink" and name in r["path"]]
        def manifest_last(capture, *_):
            for row in unlinked(capture, "/manifest.json"):
                row["ts"] += 5
        def manifest_volatile(capture, *_):
            withdrawn = {r["ts"] + 1 for r in unlinked(capture, "/manifest.json")}
            capture.disk[:] = [r for r in capture.disk if not (r["op"] == "fsync" and r["ts"] in withdrawn)]
        def kept(capture, *_):
            capture.disk.remove(unlinked(capture, ".osd")[0])
        def quarantine_volatile(capture, *_):
            moved = {r["ts"] for r in capture.disk if ".quarantine-" in r["other"]}
            capture.disk[:] = [r for r in capture.disk if not (
                r["op"] == "fsync" and r["path"] == ROOT and any(0 < r["ts"] - ts < 5 for ts in moved))]
        def still_open(capture, *_):
            for row in unlinked(capture, ".osd"):
                row.update(op="rename", other=row["path"].rsplit("/", 1)[0] + "/.fuse_hidden0000000100000001")
        for kind, change in (("retention", manifest_last), ("retention", manifest_volatile), ("retention", kept),
                             ("corrupt", kept), ("corrupt", quarantine_volatile), ("truncate", quarantine_volatile)):
            with self.subTest(case=kind, change=change.__name__):
                self.assertEqual(self.violations(kind, change), {"CKP-006"})
        self.assertEqual(self.violations("retention", still_open), set())

    def test_failed_requests_are_repeated_completely(self):
        def error(capture, phase):
            return next(r for r in capture.disk if r["op"] == "eio" and r["phase"] == phase)
        def flushed_only(capture, *_):
            failed = error(capture, "fsync")
            capture.disk[:] = [r for r in capture.disk if not (
                r["op"] == "write" and r["path"] == failed["path"] and r["ts"] > failed["ts"])]
        def partly(capture, *_):
            failed = error(capture, "fsync")
            next(r for r in capture.disk if r["op"] == "write" and r["path"] == failed["path"]
                 and r["ts"] > failed["ts"])["size"] = 99
        def undelivered(capture, *_):
            capture.disk.remove(error(capture, "write"))
        for change in (flushed_only, partly, undelivered):
            with self.subTest(change=change.__name__):
                self.assertEqual(self.violations("eio_retry", change), {"CKP-005"})

    def test_retries_cover_all_offsets_before_the_next_sync(self):
        for phase in ("write", "fsync"):
            def chunks(ranges):
                def change(capture, *_):
                    failed = next(r for r in capture.disk if r["op"] == "eio" and r["phase"] == phase)
                    path = failed["path"]
                    capture.disk[:] = [r for r in capture.disk if not (
                        r["op"] == "write" and r["path"] == path and r["ts"] > failed["ts"])]
                    for index, (offset, size) in enumerate(ranges):
                        capture.io(failed["ts"] + 0.5 * (1 + index), "write", path, size=size, offset=offset)
                return change
            for ranges, expected in (
                    ([(50, 50), (0, 50)], set()), ([(0, 75), (50, 50)], set()),
                    ([(0, 50), (25, 50)], {"CKP-005"}), ([(0, 49), (50, 51)], {"CKP-005"}),
                    ([(1, 100)], {"CKP-005"})):
                with self.subTest(phase=phase, ranges=ranges):
                    self.assertEqual(self.violations("eio_retry", chunks(ranges)), expected)

    def test_partial_flushes_during_a_complete_rewrite(self):
        def split(capture, *_):
            error = next(r for r in capture.disk if r["op"] == "eio" and r["phase"] == "fsync")
            path, ts = error["path"], error["ts"]
            next(r for r in capture.disk if r["path"] == path and r["op"] == "write" and r["ts"] > ts)["size"] = 50
            capture.io(ts + 1.5, "fsync", path)
            capture.io(ts + 2, "write", path, offset=50, size=50)
        self.assertEqual(self.violations("eio_retry", split), set())
        def late(capture, *_):
            split(capture)
            trigger = capture.disk[-1]
            trigger["ts"] = capture.end - 2
            capture.io(capture.end - 1, "fsync", trigger["path"])
        self.assertIn("CKP-005", self.violations("eio_retry", late))

    def test_rejections_newest_first_and_a_start_from_nothing(self):
        def reverse(events):
            first, second = [e for e in events if e["type"] == "checkpoint_rejected"]
            first["detail"], second["detail"] = second["detail"], first["detail"]
        self.assertEqual(self.violations("truncate", self.rewrite(reverse)), {"REC-001"})
        def resumed(capture, *_):
            for row in capture.ranks:
                if row["record"]["event"] == "process_start" and row["record"]["attempt_id"] == "a2":
                    row["record"].update(restored_step=5, dense_sha256="d5", full_sha256="f5")
        self.assertEqual(self.violations("truncate", resumed), {"REC-001"})
        self.assertEqual(self.violations("v1_import", resumed), {"DET-001", "REC-003"})

    def test_large_job_memory_limits_and_coverage(self):
        for allowance, expected in ((500, set()), (700, {"MEM-002"}), (800, {"MEM-002", "MEM-003"})):
            capture = Capture("large_state")
            capture.worker_bytes = allowance * 1_000_000
            verdicts, details = capture.judge()
            self.assertEqual({key for key, ok in verdicts.items() if not ok}, expected)
        self.assertEqual(details["MEM-002"]["steady"]["4"]["windows"], 3)
        self.assertEqual(details["MEM-002"]["steady"]["6"]["windows"], 1)
        self.assertEqual(details["MEM-003"]["save"]["4"]["windows"], 1)
        self.assertEqual(details["MEM-003"]["restore"]["4"]["windows"], 1)
        # The public allowance alone does not identify which tensors occupy it.
        full_moments = 8 * capture.blocks * L.BLOCK
        self.assertEqual(full_moments, 553 * 1024**2)
        self.assertEqual(details["MEM-002"]["steady"]["6"]["limit_bytes"], 569 * 1024**2)
        self.assertGreaterEqual(details["MEM-002"]["steady"]["6"]["limit_bytes"], full_moments)
        for attempt, world in (("a1", 6), ("a2", 4)):
            diagnostic = details["MEM-002"]["training_diagnostics"][attempt]
            self.assertEqual(diagnostic["world_size"], world)
            self.assertGreater(diagnostic["samples"], 0)
            self.assertEqual(diagnostic["peak_delta_bytes"]["worker-0"], capture.worker_bytes - 100)
            self.assertEqual(sum(diagnostic["expected_moment_bytes"].values()), full_moments)

    def test_large_job_both_sizes_need_a_steady_window(self):
        for switch in (4, 5, 6, 7, 8):
            plan = [(6, 0, switch - 1, (switch - 1,)), (4, switch, 11, (11,))]
            with self.subTest(switch=switch), patch.dict(ATTEMPTS, large_state=plan):
                verdict, details = Capture("large_state").judge()
                self.assertEqual(verdict["MEM-002"], 5 <= switch <= 7)
                memory = details["MEM-002"]
                self.assertEqual(memory["steady"]["6"]["windows"], switch - 4)
                self.assertEqual(memory["steady"]["4"]["windows"], 8 - switch)
                self.assertEqual(memory["ownership"]["rank_steps"], switch * 6 + (12 - switch) * 4)
                self.assertEqual(memory["ownership"]["blocks"], 81 + 11 * 1106)

    def test_nine_step_control_is_missing_the_second_window(self):
        plan = [(6, 0, 4, (4,)), (4, 5, 8, (8,))]
        with patch.dict(ATTEMPTS, large_state=plan), patch.dict(schedule.LARGE, steps=9):
            verdict, detail = Capture("large_state").judge()
        self.assertFalse(verdict["MEM-002"])
        self.assertEqual(detail["MEM-002"]["steady"]["4"]["windows"], 0)
        self.assertEqual(detail["MEM-002"]["steady"]["6"]["windows"], 1)

    def test_large_job_steady_windows_exclude_io_and_enforce_every_worker_limit(self):
        plan = [(6, 0, 6, (6,)), (4, 7, 11, (11,))]
        for flaw in ("overlap", "on_limit", "over_limit", "missing_restore", "missing_save"):
            def change(capture, _, __):
                last = [r["at_ns"] for r in capture.ranks if r["record"]["event"] == "step_end"
                        and r["record"]["attempt_id"] == "a2" and r["record"]["rank"] == 3]
                lo, hi = last[1:3]
                if flaw == "overlap":
                    for r in capture.ranks:
                        if r["record"]["event"] == "checkpoint_call" and r["record"]["step"] == 11:
                            r["at_ns"] = hi
                elif flaw == "missing_restore":
                    capture.ranks[:] = [r for r in capture.ranks if r["record"]["event"] != "process_start"
                                        or r["record"]["attempt_id"] != "a2"]
                elif flaw == "missing_save":
                    capture.ranks[:] = [r for r in capture.ranks if r["record"]["event"] != "checkpoint_call"
                                        or r["record"]["step"] != 11]
                else:
                    node = "worker-5"  # Idle, but still subject to the cgroup limit.
                    scan = next(r for r in capture.memory if lo < r["read_from_ns"] <= r["at_ns"] < hi)
                    limit = 16 * 277 * L.BLOCK + 384 * 1024**2
                    current = capture.probe[node] + limit + int(flaw == "over_limit")
                    scan["nodes"][node] = dict(scan["nodes"][node], current=current, peak=current)
            with self.subTest(flaw=flaw), patch.dict(ATTEMPTS, large_state=plan):
                verdict, _ = Capture("large_state").judge(change)
                if flaw.startswith("missing"):
                    self.assertFalse(verdict["MEM-003"])
                    self.assertFalse(verdict["MEM-002"])
                else:
                    self.assertEqual(verdict["MEM-002"], flaw == "on_limit")

    def test_missing_or_straddling_scans_do_not_cover_a_window(self):
        for world in (4, 6):
            for flaw in ("absent", "other_node", "straddling", "late", "missing_probe"):
                def corrupt(capture, _, __):
                    if flaw == "missing_probe":
                        del capture.probe["worker-5"]
                        return
                    ends = [row["at_ns"] for row in capture.ranks
                            if row["record"]["event"] == "step_end" and row["record"]["world_size"] == world
                            and row["record"]["rank"] == world - 1]
                    lo, hi = ends[1:3]
                    for sample in list(capture.memory):
                        if lo <= sample["at_ns"] <= hi:
                            if flaw == "absent":
                                capture.memory.remove(sample)
                            elif flaw == "other_node":
                                del sample["nodes"]["worker-5"]
                            elif flaw == "late":
                                sample["at_ns"] = hi + 1
                            else:
                                sample["read_from_ns"] = lo - 1
                with self.subTest(world=world, flaw=flaw):
                    verdict, details = Capture("large_state").judge(corrupt)
                    self.assertFalse(verdict["MEM-002"])
                    if flaw != "missing_probe":
                        intervals = details["MEM-002"]["steady"][str(world)]["intervals"]
                        self.assertEqual(intervals[0]["complete_scans"], 0)

    def test_update_observations_cover_every_owner_and_step(self):
        def bad_update(change):
            def apply(capture, _, __):
                row = next(r for r in capture.ranks if r["record"]["event"] == "step_end"
                           and r["record"]["step"] == step and r["record"]["rank"] == 2)
                change(row["record"]["update"])
            return apply

        # The job, cgroup measurements, checkpoint content and reported optimizer bytes remain correct.
        for step in (0, 2, 4, 5, 8, 11):
            for change in (lambda u: u.clear(), lambda u: u["blocks"].append(0),
                           lambda u: u.update(moment_bytes=1), lambda u: u.update(storage_bytes=553 * 1024**2),
                           lambda u: u.update(operand_bytes=u["moment_bytes"] or 1)):
                with self.subTest(step=step):
                    self.assertEqual(self.violations("large_state", bad_update(change)), {"MEM-002"})
        step = 5
        for key in ("avg_in", "square_in", "params_in", "group", "lr", "step",
                    "exp_avg", "exp_avg_sq", "gradient", "params"):
            self.assertEqual(self.violations("large_state", bad_update(
                lambda u: u["sha256"].update({key: "0" * 64}))), {"MEM-002"})

    def test_update_parameters_follow_initial_import_and_previous_step(self):
        first, count = L.ownership(86, 4)[3]
        for start in (0, 8):
            with self.subTest(start=start):
                ref = reference(start, start + 2, 86)

                def verify(step):
                    proof = update_capture(step, 3, 4, 12, 0)
                    return checks.ownership.verify_update(proof, ref, step, range(first, first + count), count)

                self.assertIsNone(verify(start))
                ref["initial"]["blocks"]["params"][first] = "00" * 32
                self.assertEqual(verify(start), "params_in")
                self.assertIsNone(verify(start + 1))
                ref["steps"][0]["state"]["blocks"]["params"][-1] = "00" * 32
                self.assertEqual(verify(start + 1), "params_in")

        # A block changes owner at resize. Its last output must be the new owner's first input.
        capture = Capture("large_state")
        capture.ref["steps"][4]["state"]["blocks"]["params"][-1] = "00" * 32
        verdicts, details = capture.judge()
        self.assertFalse(verdicts["MEM-002"])
        failures = details["MEM-002"]["ownership"]["failures"]
        self.assertEqual([(x["step"], x["rank"], x["reason"]) for x in failures],
                         [(4, 5, "params"), (5, 3, "params_in")])

    def test_update_controls_follow_replay_by_group(self):
        # This owner has both dense and memory blocks, with different carried counters.
        first, count = L.ownership(86, 4)[3]
        proof = update_capture(8, 3, 4, 12, 0)
        for key in ("group", "lr", "step"):
            with self.subTest(key=key):
                ref = reference(8, 9, 86)
                row = ref["steps"][0]
                if key == "group":
                    ref["layout"]["groups"]["dense"]["block_count"] -= 1
                elif key == "lr":
                    row["group_lr_hex"]["dense"] = struct.pack("<d", .00100000000001).hex()
                else:
                    row["state"]["counters"]["memory"] -= 1
                self.assertEqual(checks.ownership.verify_update(proof, ref, 8, range(first, first + count), count), key)

    def test_uninterpretable_data_stays_in_its_check(self):
        def garbled(_, final, __):
            final["events_tail"] = None
        self.assertEqual(self.violations("clean", garbled), {"OBS-003"})

    def test_missing_observations_are_not_passes(self):
        def uncaptured(_, final, __):
            del final["snapshots"]["t7"]
        verdicts, _ = Capture("clean").judge(uncaptured)
        self.assertIs(verdicts["CKP-001"], False)
        self.assertTrue(all(verdicts[key] is None for key in ("LAY-001", "CKP-002", "CKP-003", "INS-004")))
        self.assertIs(verdicts["DET-001"], True)


if __name__ == "__main__":
    unittest.main()
