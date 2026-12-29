# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""A synthetic compliant capture of every case passes all of its checks. One violation at a time fails its own."""
import copy
import json
from pathlib import Path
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
BLOCKS = L.layout(schedule.ROWS).num_blocks
SECOND = 1_000_000_000
LAST = schedule.STEPS - 1
# (world size, first step, last completed step, checkpoints committed) of each attempt.
ATTEMPTS = {
    "clean": [(4, 0, 23, (3, 7, 11, 15, 19, 23))],
    "reshard": [(4, 0, 5, (3, 5)), (3, 6, 13, (7, 11, 13)), (6, 14, 23, (15, 19, 23))],
    "kill_save": [(4, 0, 11, (3, 7)), (4, 8, 23, (11, 15, 19, 23))],
    "kill_ckptd": [(4, 0, 23, (3, 7, 11, 15, 19, 23))],
    "eio_retry": [(6, 0, 23, (3, 7, 11, 15, 19, 23))],
    "corrupt": [(4, 0, 13, (5, 11)), (4, 6, 23, (11, 17, 23))],
    "truncate": [(6, 0, 13, (5, 11)), (6, 6, 23, (11, 17, 23))],
    "resize_inflight": [(4, 0, 8, (3, 7, 8)), (6, 9, 23, (11, 15, 19, 23))],
    "v1_import": [(3, 8, 23, (11, 15, 19, 23))],
    "retention": [(6, 0, 18, (2, 5, 8, 11, 14, 17)), (6, 18, 23, (20, 23))],
    "stripe_import": [(3, 8, 13, (11, 13)), (6, 14, 23, (15, 19, 23))],
    "stripe_fallback": [(4, 0, 13, (5, 11)), (4, 6, 23, (11, 17, 23))],
}


def loss(step):
    return 1 + step / 64


def reference(start):
    steps = []
    for step in range(start, schedule.STEPS):
        row = dict(step=step, loss_global_hex=struct.pack("<f", loss(step)).hex(), dense_sha256=f"d{step}",
                   full_sha256=f"f{step}", slots=[dict(loss_hex=f"l{step}.{s}", sample_digest=f"s{s}",
                                                       noise_digest=f"n{step}.{s}") for s in range(12)])
        if step in (9, LAST):
            row["evaluation"] = dict(loss_hex=f"e{step}", sample_digest="s")
        steps.append(row)
    return dict(start_step=start, steps=steps, runtime="lock", initial=dict(dense_sha256=f"d{start - 1}",
                full_sha256=f"f{start - 1}"), layout=dict(num_blocks=BLOCKS, block_elems=L.BLOCK))


class Capture:
    """What the evaluator records while a correct platform runs one case: one step takes one second."""

    def __init__(self, kind):
        self.kind, self.case = kind, schedule.cases(SEED)[kind]
        self.spec = self.case["spec"]
        self.v3 = "parity" in self.spec["checkpoint"]
        self.ref = reference(ATTEMPTS[kind][0][1])
        self.ranks, self.peers, self.disk, self.events, self.faults = [], [], [], [], []
        self.snapshots, self.catalog, self.timeline = {}, {}, []
        self.flushed = 0
        self.event(0, "submitted", world_size=self.spec["world_size"])
        now = 10 * SECOND
        plan = ATTEMPTS[kind]
        for index, (world, first, last, commits) in enumerate(plan):
            now = self.attempt(now, index, world, first, last, commits, index + 1 == len(plan))
        self.end = now + 2 * SECOND
        self.event(self.end - SECOND, "completed", final_step=LAST)
        self.damage()

    def event(self, now, kind, attempt=None, **detail):
        row = dict(seq=len(self.events) + 1, type=kind, at_unix_ms=now // 1_000_000, detail=detail)
        if attempt:
            row["attempt_id"] = attempt
        self.events.append(row)
        self.timeline.append((now, copy.deepcopy(self.catalog), len(self.events)))

    def io(self, ts, op, path, other="", size=4, pid=1, **extra):
        self.disk.append(dict(ts=ts, op=op, path=path, other=other, size=size, pid=pid, **extra))

    def record(self, now, name, rank, pid, attempt, world, **extra):
        self.ranks.append(dict(at_ns=now, pid=pid, record=dict(
            event=name, job_id=JOB, attempt_id=attempt, rank=rank, world_size=world, **extra)))

    def attempt(self, now, index, world, first, last, commits, final):
        name, resume = f"a{index + 1}", first - 1 if first else None
        nodes = [f"worker-{r}" for r in range(world)]
        if index:
            old, new = ATTEMPTS[self.kind][index - 1][0], world
            if "resize" in self.case:
                sent = self.held if self.kind == "resize_inflight" else now - SECOND // 2
                request = dict(at_ns=sent, status=202,
                               body=json.dumps({"accepted": True, "from": old, "to": new}))
                self.faults.append(dict(action="resize", reply=request))
                self.event(now - SECOND // 2, "resize_requested", **{"from": old, "to": new})
            else:
                self.event(now, "attempt_failed", rank=0, reason="killed")
                self.recover(now, first)
        self.event(now, "attempt_started", name, world_size=world, resume_step=resume, nodes=nodes)
        if index and "resize" in self.case:
            self.event(now, "resize_completed", name, **{"from": old, "to": new, "resumed_step": resume})
        begin = now + 2 * SECOND
        pids = [1000 * (index + 1) + r for r in range(world)]
        state = dict(dense_sha256=f"d{first - 1}", full_sha256=f"f{first - 1}")
        for rank, pid in enumerate(pids):
            self.peers.append(dict(job_id=JOB, attempt_id=name, rank=rank, world_size=world, node=nodes[rank],
                                   pid=pid, host_pid=pid, observed_ns=begin, prior_attempt_pids=[],
                                   workload_sha256="w", job_spec={**self.spec, "world_size": world}))
            self.record(begin, "process_start", rank, pid, name, world, restored_step=resume, seed=SEED,
                        runtime="lock", backend="gloo", threads=1, workload_sha256="w", **state)
        if resume is not None:
            source = self.spec.get("init_from", {}).get("path") if not index and "init_from" in self.spec else \
                f"{ROOT}/step-{resume:08d}"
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
                            loss_global_hex=truth["loss_global_hex"], dense_sha256=truth["dense_sha256"])
                if rank == 0 and "evaluation" in truth:
                    self.record(done + 1, "eval_end", rank, pid, name, world, step=step, **truth["evaluation"])
                if step in commits or step == last == 11:
                    for offset, phase in ((10, "checkpoint_call"), (20, "checkpoint_return")):
                        self.record(done + offset, phase, rank, pid, name, world, step=step, due=True)
            if step in commits:
                self.commit(done, name, world, step)
        end = begin + (last - first + 1) * SECOND + 3 * SECOND
        if not final and "resize" not in self.case:
            when = end - 3 * SECOND + 30
            if self.kind == "kill_save":
                self.io(when, "write", f"{ROOT}/step-00000011/shard-00001-of-00004.t9.osd")
                self.io(when + 1, "kill", f"{ROOT}/step-00000011/shard-00001-of-00004.t9.osd")
            else:
                self.faults.append(dict(action="kill", at_ns=when))
        return end

    def commit(self, now, attempt, world, step):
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
        for number, file in enumerate(files):
            if (self.kind, step, number) == ("eio_retry", 7, 1):
                self.io(ts, "eio", f"{base}/{file}")
            self.io(ts + 1, "write", f"{base}/{file}")
            if held and number == 0:
                self.io(ts + 2, "hold", f"{base}/{file}")
                self.held = ts + 3
                ts += SECOND * 3 // 2
                self.io(ts + 2, "released", f"{base}/{file}")
            self.io(ts + 3, "fsync", f"{base}/{file}")
        tmp = f"{base}/.tmp-manifest.{txn}.json"
        self.io(ts + 4, "write", tmp)
        self.io(ts + 5, "fsync", tmp)
        self.io(ts + 6, "fsync", base)
        self.io(ts + 7, "fsync", ROOT)
        self.io(ts + 8, "rename", tmp, base + "/manifest.json")
        self.io(ts + 9, "fsync", base)
        self.flushed = ts + 10
        self.snapshots[txn] = dict(
            step=step, transaction=txn, attempt=attempt, world=world, manifest=manifest, zero_padding=True, layout=True,
            state_matches=True, files=sorted([*files, "manifest.json"]) if self.v3 else [],
            inspection=dict(exit=0, value=dict(valid=True, format=manifest["format"])),
            job_fields={k: self.spec[k] for k in ("seed", "max_steps", "model")})
        self.catalog[step] = dict(step=step, transaction_id=txn, format=manifest["format"], world_size=world,
                                  path=base, committed_unix_ms=1)
        for old in sorted(self.catalog, reverse=True)[self.spec["checkpoint"]["keep_last"]:]:
            del self.catalog[old]
        self.event(ts + 10, "checkpoint_committed", attempt, step=step, world_size=world, transaction_id=txn,
                   bytes=100 * world + 10 + (30 if self.v3 else 0))

    def recover(self, now, first):
        """Reject the damaged checkpoint of step 11 where the case has one."""
        if self.kind not in ("corrupt", "truncate", "stripe_fallback"):
            return
        self.catalog.pop(11)
        self.io(now + 1, "rename", f"{ROOT}/step-00000011", f"{ROOT}/.quarantine-1")
        self.event(now + 2, "checkpoint_rejected", step=11, transaction_id="t11",
                   reason=self.rejection())

    def rejection(self):
        return {"corrupt": "shard_checksum_mismatch", "truncate": "shard_size_mismatch",
                "stripe_fallback": "block_checksum_mismatch"}[self.kind]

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
            self.faults.insert(0, dict(action="mutate", step=11, transaction="t11", error=self.rejection(),
                                       mode="m", at_ns=self.ends(12),
                                       inspection=dict(exit=3, value=dict(error=self.rejection()))))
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
            self.io(restart - SECOND, "hold", held)
            self.io(restart - 1, "released", held)
            self.held = restart - SECOND // 2
        elif self.kind == "kill_ckptd":
            self.writer = dict(exit_code=0, reported={"writer_pid": None}, os_pids=[])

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
            for rank, (_, blocks) in enumerate(L.ownership(BLOCKS, detail["world_size"])):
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
                     terminal=dict(at_ns=self.end, workers={}), end_ns=self.end, writer=getattr(self, "writer", None),
                     contents=contents, inventory=sorted(contents), refused_import=refusal,
                     inventory_samples=[dict(at_ns=getattr(self, "held", 0), directories={"step-00000017": True})],
                     events_tail=dict(after=3, reply=dict(status=200, body=json.dumps({"events": self.events[3:]}))))
        nodes = {node: dict(current=100, peak=100, max=4 * 1024**3, oom_kill=0) for node in ("controller", "worker-0")}
        memory = [dict(at_ns=t, nodes=nodes) for t in range(0, self.end + 3 * SECOND, SECOND // 4)]
        change(self, final, responses)
        verdicts, details = {}, {}
        def record(key, ok, detail):
            verdicts[key], details[key] = ok, detail
        checks.reduce_case(self.kind, final, self.ref, self.ranks, self.peers, sorted(self.disk, key=lambda r: r["ts"]),
                           responses, memory, record, dict(comparator_ns=None, footprint={"worker-0": 100}))
        json.dumps(details)
        return verdicts, details


class CaseTest(unittest.TestCase):
    def violations(self, kind, change):
        verdicts, _ = Capture(kind).judge(change)
        return {key for key, ok in verdicts.items() if not ok}

    def test_compliant_capture_passes_every_check(self):
        for kind in ATTEMPTS:
            with self.subTest(case=kind):
                verdicts, details = Capture(kind).judge()
                self.assertEqual({k: details[k] for k, ok in verdicts.items() if ok is not True}, {})
                self.assertEqual({"API-001", *verdicts}, set(schedule.case_checks(kind)))

    def test_writer_absence_requires_a_matching_process_capture(self):
        def check(**changes):
            capture = Capture("kill_ckptd")
            worker = f"worker-{capture.case['writer']}"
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
        def rewrite(change):
            def apply(capture, final, responses):
                body = json.loads(responses[-1]["events"]["body"])
                change(body["events"])
                responses[-1]["events"]["body"] = json.dumps(body)
            return apply
        def drop(kind):
            return rewrite(lambda events: events.remove(next(e for e in events if e["type"] == kind)))
        def edit(kind, **detail):
            return rewrite(lambda events: next(e for e in events if e["type"] == kind)["detail"].update(detail))
        for kind, change, expected in (
                ("clean", edit("submitted", world_size=3), {"OBS-003"}),
                ("clean", edit("completed", final_step=22), {"OBS-003"}),
                ("reshard", drop("resize_requested"), {"OBS-003", "RSH-001"}),
                ("reshard", edit("resize_completed", resumed_step=4), {"RSH-001"}),
                ("reshard", edit("resize_requested", **{"from": 3}), {"RSH-001"}),
                ("stripe_import", drop("resize_requested"), {"RSH-001"})):
            with self.subTest(case=kind, expected=expected):
                self.assertLessEqual(expected, self.violations(kind, change))

    def test_events_after(self):
        def everything(capture, final, _):
            final["events_tail"]["reply"]["body"] = json.dumps({"events": capture.events})
        self.assertEqual(self.violations("clean", everything), {"OBS-003"})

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
        for kind in ("retention", "kill_save", "corrupt"):
            for name, files in ((".quarantine-1", ["x"]), ("step-00000023", ["abandoned.osd"])):
                with self.subTest(case=kind, entry=name):
                    def leftover(_, final, __):
                        final["contents"][name] = sorted(final["contents"].get(name, []) + files)
                        final["inventory"] = sorted(final["contents"])
                    self.assertEqual(self.violations(kind, leftover), {"CKP-004"})

    def test_quarantine(self):
        def deleted(capture, *_):
            capture.disk[:] = [r for r in capture.disk if ".quarantine-" not in r["other"]]
        def late(capture, *_):
            next(r for r in capture.disk if ".quarantine-" in r["other"])["ts"] = capture.end
        for kind, check in (("corrupt", "REC-001"), ("truncate", "REC-001"), ("stripe_fallback", "XOR-003")):
            for change in (deleted, late):
                with self.subTest(case=kind, change=change.__name__):
                    self.assertEqual(self.violations(kind, change), {check})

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
        for kind in ("eio_retry", "kill_ckptd"):
            self.assertIn("CKP-005", self.violations(kind, twice))

    def test_accepted_import(self):
        for kind, check in (("v1_import", "REC-003"), ("stripe_import", "XOR-002")):
            for change in ({"state": "COMPLETED"}, {"events": []}, {"step_records": 1}, {"catalog": [{"step": 11}]}):
                with self.subTest(case=kind, change=change):
                    self.assertEqual(self.violations(
                        kind, lambda _, final, __: final["refused_import"].update(change)), {check})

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
