# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Check each original and recomputed cut using tiny archived shards."""
import hashlib
import json
from pathlib import Path
import struct
import tempfile
import unittest

from checks_ckpt import damaged_checkpoints, durable_order, manifests_exact, publication, retained, states_exact
from checks_obs import event_log
from evidence import Evidence, Failure, Missing, NS
import safetensors_lite as codec

JOB = "j-123456789abc"
SPEC = dict(micro_batches=1, seq_len=128, seed=1, max_steps=2, schedule="1f1b",
            checkpoint={"interval_steps": 2, "keep_last": 1})


class Publications(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.e = e = Evidence({"cases": []}, capture_root=root)
        self.case = case = {"id": "rewritten", "job_id": JOB, "commits": [], "events_final": [],
                            "event_observations": [], "status_history": [
                                {"status": 200, "at_ns": 9 * NS, "body": {"state": "SUCCEEDED"}}]}
        self.fs, self.done, self.states = [], {}, []
        e.fs_events = lambda _: self.fs
        e.completed_steps = lambda _: self.done
        e.spec = lambda _: SPEC
        e.reference = lambda _: {"steps": [{}, {"stages": self.states}]}
        e.stage_processes = lambda _: [{"end_ns": 8 * NS}]
        e.attempts = lambda _: [{"attempt_id": a} for a in ("x-a1", "x-a2")]

        def event(at, kind, details):
            row = {"seq": len(case["events_final"]) + 1, "job_id": JOB, "type": kind, "time_unix_ms": 0,
                   "attempt_id": owner, "details": details}
            case["events_final"].append(row)
            case["event_observations"].append({"first_seen_ns": at * NS, "event": row})

        def fs(op, path, offset, **fields):
            self.fs.append(dict(op=op, path=e.job_root(case) + path, at_ns=rename + offset,
                                attempt_id=owner, pid=n, result=0, **fields))

        header = codec.canonical_json({"w": {"dtype": "U8", "shape": [1], "data_offsets": [0, 1]}})
        tensor = struct.pack("<Q", len(header)) + header + bytes(1)
        for n in (1, 2):
            owner, rename = f"x-a{n}", 3 * n * NS
            self.done[owner, 1] = rename - n * NS
            event(3 * n - 2, "attempt_started", {"attempt": n, "source_step": None, "automatic": n > 1,
                                               "nodes": {str(s): f"worker-{s}" for s in range(4)}})
            shards = []
            for stage in range(4):
                directory = f"shards/00000001/{owner}/stage-{stage}"
                folder = root / owner / directory
                folder.mkdir(parents=True)
                files = []
                for name, data in (("extra.json", b"{}"), ("model.safetensors", tensor), ("optim.safetensors", tensor)):
                    (folder / name).write_bytes(data)
                    files.append({"name": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
                    fs("fsync", directory + "/" + name, -3)
                if n == 1:
                    self.states.append({"state": {"optimizer": codec.file_digest(folder / "optim.safetensors"),
                                                  "model": codec.file_digest(folder / "model.safetensors"),
                                                  "extra": codec.extra_state(folder / "extra.json")[0]}})
                shards.append({"stage": stage, "dir": directory, "files": files})
                for path in (directory, f"shards/00000001/{owner}", "shards/00000001"):
                    fs("fsync", path, -2)
            manifest = {k: v for k, v in SPEC.items() if k != "checkpoint"}
            manifest.update(format="heron-checkpoint-manifest-v2", stages=4, step=1, next_step=2, job_id=JOB,
                            attempt_id=owner, global_batch=32, created_unix_ms=0, shards=shards)
            (root / owner / "manifest").write_text(json.dumps(manifest))
            case["commits"].append(dict(step=1, rename_ns=rename, writer_pid=n, writer_attempt_id=owner,
                                        manifest_copy=owner + "/manifest", shards_copy=owner))
            temporary = "manifests/.tmp-00000001-" + owner
            final = "manifests/00000001.json"
            fs("fsync", temporary, -1)
            fs("rename", temporary, 0, target=e.job_root(case) + final)
            fs("fsync", "manifests", 1)
            event(3 * n + 1, "checkpoint_committed", {"step": 1, "manifest": final})
        event(9, "job_succeeded", {})

    def test_original_must_be_durable(self):
        durable_order(self.e, self.case)
        self.fs.pop(0)
        with self.assertRaisesRegex(Failure, "not durable"):
            durable_order(self.e, self.case)

    def test_unarchived_publication_is_missing(self):
        self.case["commits"].pop(0)
        with self.assertRaisesRegex(Missing, "no archived copy"):
            durable_order(self.e, self.case)

    def test_replacement_does_not_hide_early_disappearance(self):
        def snap(at, owner):
            return dict(at_ns=at * NS, manifests=["00000001.json"], tmp_files=[],
                        shard_dirs=[f"shards/00000001/{owner}"])

        self.case["inventory"] = [snap(4, "x-a1"), snap(5, "x-a1"), snap(70, "x-a2")]
        retained(self.e, self.case)
        self.case["inventory"][1]["manifests"].clear()
        with self.assertRaisesRegex(Failure, "disappeared"):
            retained(self.e, self.case)

    def test_both_cuts_are_timed_and_complete(self):
        publication(self.e, self.case)
        self.assertEqual(self.e.performance_metrics["checkpoint_publish_s"], 1.5)
        del self.done["x-a1", 1]
        with self.assertRaisesRegex(Failure, "no matching completed cut"):
            publication(self.e, self.case)

    def test_original_bytes_and_optimizer_matter(self):
        self.assertEqual(len(self.e.commits(self.case)), 1)
        for predicate in (manifests_exact, states_exact):
            predicate(self.e, self.case)
        first = next((self.e.root / "x-a1").rglob("optim.safetensors"))
        first.write_bytes(first.read_bytes()[:-1] + b"1")
        for predicate in (manifests_exact, states_exact):
            with self.subTest(predicate=predicate), self.assertRaises(Failure):
                predicate(self.e, self.case)

    def test_rewrite_needs_its_own_event_after_rename(self):
        event_log(self.e, self.case)
        row = self.case["event_observations"].pop(3)
        with self.assertRaises(Failure):
            event_log(self.e, self.case)
        self.case["event_observations"].append({**row, "first_seen_ns": 5 * NS})
        with self.assertRaises(Failure):
            event_log(self.e, self.case)

    def test_rejected_manifest_covers_every_stage(self):
        e, case = self.e, self.case
        # Only the victim's original optimizer has damage. Neither its model
        # nor the other ranks' intact tensors may be loaded after the fault.
        case["commits"].insert(0, {"step": 0, "rename_ns": NS})
        e.faults = lambda _: [{"kind": "byte_flip", "at_ns": 4 * NS, "stage": 0,
                               "checkpoint_step": 1, "file": "optim.safetensors"}, {"at_ns": 5 * NS}]
        case["events_final"].append({"type": "checkpoint_rejected",
                                     "details": {"step": 1, "reason": "checksum_mismatch"}})
        e.attempts = lambda _: [{"attempt_id": "x-a2", "start_ns": 5 * NS + 1}]
        e.restores = lambda *_: [{"source_step": 0}] * 4
        root = e.job_root(case) + "shards/00000001/"
        load = {"kind": "tensor_deserialize", "at_ns": 7 * NS, "path": root + "x-a2/stage-1/model.safetensors"}
        e.jsonl = lambda *_: [load]
        damaged_checkpoints(e, case)
        for stage in range(4):
            for name in ("model", "optim"):
                load["path"] = root + f"x-a1/stage-{stage}/{name}.safetensors"
                with self.subTest(stage=stage, name=name), self.assertRaisesRegex(Failure, "was deserialized"):
                    damaged_checkpoints(e, case)
