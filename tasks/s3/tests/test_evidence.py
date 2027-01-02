# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Boundary cases for the independent storage, process and training observations."""
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from compact_plan import case_matrix
from score import NANO, Record
from synthetic import Run, replay


class EvidenceTest(unittest.TestCase):
    def record(self, kind="quota"):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        case = next(c for c in case_matrix() if c["kind"] == kind and c["role"] == "sut")
        path = Path(tmp.name) / "case"
        Run(case).write(path)
        oracle = path / "replay.json"
        oracle.write_text(json.dumps(replay(case["job"]["max_steps"])))
        return Record(path, case, oracle)

    def test_manifest_cannot_overtake_the_last_shard(self):
        r = self.record()
        self.assertFalse(r.publication())
        start = next(e for e in r.blob if e["op"] == "put_start")
        shard = next(e for e in r.blob if e.get("key") == "job/7/rank-3/padding.bin")
        shard["at_ns"] = start["at_ns"] + 1
        self.assertTrue(r.publication())
        shard["at_ns"] = start["at_ns"] - 1
        self.assertFalse(r.publication())
        r.observed["shard_fsyncs"][15]["at_ns"] = start["at_ns"] + 1
        self.assertTrue(r.publication())

    def test_failed_upload_does_not_replace_the_successful_transfer(self):
        r = self.record()
        start = next(e for e in r.blob if e["op"] == "put_start")
        i = r.blob.index(start)
        r.blob[i:i] = [{**start, "transfer": "retry", "at_ns": start["at_ns"]-2},
                       {**start, "op": "put_complete", "status": 503, "transfer": "retry",
                        "at_ns": start["at_ns"]-1}]
        self.assertFalse(r.publication())
        start["transfer"] = "unrelated"
        self.assertTrue(r.publication())

    def test_manifest_installation_uses_the_active_epoch_even_if_report_is_late(self):
        r = self.record()
        entry = r.commits[-1]
        key = f"job/{entry['step']}/manifest.json"
        installed = next(e for e in r.blob if e["op"] == "put_complete" and e["key"] == key)
        r.host.append({"op": "fault", "at_ns": installed["at_ns"] + 1,
                       "received": {"attempt": entry["attempt"], "step": entry["step"]},
                       "requested": {"kind": "SIGKILL", "target": "worker", "phase": "padding_write_25_percent"}})
        self.assertFalse(r.publication())
        r.blob.append({"op": "epoch_grant", "job": "job", "attempt": "next", "epoch": 2,
                       "at_ns": installed["at_ns"] - 1})
        self.assertTrue(r.publication())

    def test_cancel_allows_full_or_removed_generations_but_no_partial_image(self):
        r = self.record("cancel")
        self.assertTrue(r.retention())
        inventory = r.observed["shutdown_inventory"]
        inventory["local"].remove("7/rank-3/padding.bin")
        self.assertFalse(r.retention())
        inventory.update(local=[], remote=[])
        r.observed["retained"] = {}
        self.assertTrue(r.retention())

    def test_a_timeout_needs_some_retention_evidence(self):
        r = self.record()
        r.observed["terminal"]["state"] = "RUNNING"
        self.assertTrue(r.retention())
        r = self.record()
        r.observed["terminal"]["state"] = "RUNNING"
        r.commits.clear()
        r.observed["shutdown_inventory"].update(local=[], remote=[])
        r.observed.update(retained={}, catalog=[200, {"job_id": "job", "steps": []}])
        self.assertFalse(r.retention())

    def test_mixed_retry_belongs_to_the_cohort_that_lost_the_upload(self):
        r = self.record("mixed")
        self.assertTrue(r.io())
        commit = next(e for e in r.commits if e["step"] == 79)
        self.assertEqual(commit["attempt"], "b")
        commit["attempt"] = "c"
        self.assertFalse(r.io())
        commit["attempt"] = "b"
        manifest = next(e for e in r.blob if e["op"] == "put_complete" and e["key"] == "job/79/manifest.json")
        manifest["epoch"] += 1
        self.assertFalse(r.io())
        manifest["epoch"] -= 1
        next(e for e in r.blob if e["op"] == "first_shard_put")["transfer"] = "different"
        self.assertFalse(r.io())

    def test_completion_requires_kernel_exit_and_both_copies_at_the_response(self):
        r = self.record()
        self.assertTrue(r.drain())
        sample = r.observed["completion"]
        sample["peers"][3]["exited"] = False
        self.assertFalse(r.drain())
        sample["peers"][3]["exited"] = True
        sample["local"] = None
        self.assertFalse(r.drain())
        sample["local"] = "f"
        installed = next(e for e in r.blob if e.get("key") == "job/final.safetensors")
        installed["at_ns"] = sample["response_ns"] + 1
        self.assertFalse(r.drain())

    def test_every_reservation_contributes_to_the_peak(self):
        r = self.record()
        first = next(e for e in r.host if e["op"] == "reservation_bound")
        count = r.quota()["observed_reservations"]
        r.host.insert(r.host.index(first), {**first, "at_ns": first["at_ns"]-1, "upper_bytes": 225_000_001})
        report = r.quota()
        self.assertFalse(report["pass"])
        self.assertEqual(report["observed_reservations"], count + 1)
        self.assertEqual(report["reservation_upper_bytes"], 225_000_001)

    def test_synced_and_published_bytes_must_match_the_opening_declaration(self):
        r = self.record()
        sync = next(e for e in r.observed["shard_fsyncs"] if e["role"] == "extra.json")
        sync["bytes"] += 1
        self.assertFalse(r.quota()["pass"])
        sync["bytes"] -= 1
        self.assertTrue(r.quota()["pass"])
        next(e for e in r.commits[0]["files"] if e["local_inode"] == sync["inode"])["local_bytes"] += 1
        self.assertFalse(r.quota()["pass"])

    def test_a_retry_can_declare_a_different_size_for_a_new_open(self):
        r = self.record()
        first = next(e for e in r.host if e["op"] == "reservation_bound")
        old = deepcopy(first)
        old["at_ns"] -= 20
        old["detail"]["ranks"]["0"]["extra.json"] = 998
        opened = deepcopy(next(e for e in r.host if e["op"] == "phase" and e["detail"]["role"] == "extra.json"))
        opened["at_ns"] = old["at_ns"] + 1
        opened["detail"]["expected_bytes"] = 998
        r.host[0:0] = [old, opened]
        r.observed["shard_fsyncs"].insert(0, {**opened["detail"], "at_ns": old["at_ns"] + 2,
                                             "inode": 9999, "bytes": 998})
        self.assertTrue(r.quota()["pass"])
        r.observed["shard_fsyncs"][0]["bytes"] += 1
        self.assertFalse(r.quota()["pass"])

    def test_step_gaps_count_toward_ettr_and_reduce_throughput(self):
        r = self.record("clean")
        # The workload is identical. Add a wait between the same two completed steps.
        rates = []
        for wait in (0, 60*NANO):
            rows = deepcopy(r.audit)
            for row in rows:
                s = row["record"].get("step", 0)
                end = row["record"]["event"] == "step_end"
                row["at_ns"] = (s + int(end)) * (NANO // 10) + (wait if s else 0)
            (r.path / "audit.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
            run = Record(r.path, r.case, r.replay_path)
            run.start, run.end = 0, 62*NANO + wait
            self.assertFalse(run.wrong_replay())
            rates.append((run.ettr(), run.throughput()["samples_per_second"]))
        self.assertEqual([v for v, _ in rates], [60 / 62, 120 / 122])
        self.assertGreater(rates[0][1], rates[1][1])
