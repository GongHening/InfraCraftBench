# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Run the whole reducer on a synthetic compliant run, then on copies with one deviation each."""
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from compact_plan import case_matrix
from score import NANO, load_replay, score
from synthetic import STEP, write_run

HERE = Path(__file__).resolve().parent
PER_CASE = {"SNAPSHOT", "PUBLISH", "RESTORE", "CLEANUP", "FAULTS", "REPLAY", "MEMORY", "QUOTA", "RETENTION",
            "WORKLOAD", "API", "DEPLOY"}


class ReductionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.out = Path(tmp.name)
        write_run(cls.out)

    def setUp(self):
        # test_ack.py covers the receipt reduction with its own event sequences.
        ack = patch("score.ack_failures", return_value=[])
        ack.start()
        # One seed shows which checks a deviation reaches.
        rows = [case for case in case_matrix() if case["job"]["seed"] == 31]
        self.matrix = patch("score.case_matrix", return_value=rows)
        self.matrix.start()
        self.addCleanup(patch.stopall)

    def reduce(self):
        stream = io.StringIO()
        code = score(self.out, result_stream=stream)
        result = json.loads(stream.getvalue())
        required = [row["id"] for row in json.loads((HERE / "profile.json").read_text())["checks"]]
        self.assertEqual([row["id"] for row in result["checks"]], required)
        return code, result

    def edit(self, name, change):
        """Change one evidence file for the duration of the test."""
        path = self.out / name
        original = path.read_bytes()
        self.addCleanup(path.write_bytes, original)
        if path.suffix == ".jsonl":
            rows = [json.loads(line) for line in original.splitlines()]
            rows = change(rows) or rows
            path.write_text("".join(json.dumps(row) + "\n" for row in rows))
        else:
            value = json.loads(original)
            change(value)
            path.write_text(json.dumps(value))

    def lost(self, status=None):
        code, result = self.reduce()
        rows = {row["id"][3:]: row["status"] for row in result["checks"] if row["status"] != "PASS"}
        self.assertEqual(code, 1 if "FAIL" in rows.values() else 2)
        self.assertEqual(result["success"], False if code == 1 else None)
        if status:
            self.assertEqual(set(rows.values()), {status})
        return set(rows)

    def test_compliant_run_passes_with_every_metric(self):
        self.matrix.stop()
        code, result = self.reduce()
        self.assertEqual({row["id"]: row["detail"] for row in result["checks"] if row["status"] != "PASS"}, {})
        self.assertEqual((code, result["status"], result["success"], result["score_valid"]), (0, "PASS", True, True))
        self.assertEqual(set(result["performance_metrics"]), set(json.loads((HERE / "performance.json").read_text())))

    def test_diagnostics_preserve_scores_and_require_all_three_paired_samples(self):
        self.matrix.stop()
        code, baseline = self.reduce()
        self.assertEqual(code, 0)
        def change_stop(rows):
            first = next(row for row in rows if row.get("role") == "controller" and row.get("action") == "stop")
            first.update(at_ns=9_000_000_000, duration_ns=7_000_000_000)
            rows.append({**first, "duration_ns": 10_000_000_000, "at_ns": 20_000_000_000})
        self.edit("cases/stop-running-31/host.jsonl", change_stop)
        code, result = self.reduce()
        self.assertEqual((code, result["performance_metrics"]), (0, baseline["performance_metrics"]))
        observed = result["performance_diagnostics"]
        self.assertEqual(observed["stop_running_max_ns"], 7_000_000_000)
        self.assertEqual(observed["io_service_recovery_max_ns"], 2000)
        for kind in ("clean", "mixed"):
            self.assertGreater(observed[kind + "_samples_per_second"], 0)
        # Same functional restart evidence, no observed completion of a shard write.
        def no_fsync(rows):
            for row in rows:
                if row["op"] == "phase" and row["detail"]["phase"] == "shard_fsync":
                    row["detail"]["phase"] = "reservation"
        self.edit("cases/sut-io_crash-73/host.jsonl", no_fsync)
        code, result = self.reduce()
        self.assertEqual((code, result["performance_metrics"]), (0, baseline["performance_metrics"]))
        self.assertNotIn("io_service_recovery_max_ns", result["performance_diagnostics"])

    def remove(self, name):
        path = self.out / name
        self.addCleanup(path.write_bytes, path.read_bytes())
        path.unlink()

    def test_a_missing_case_affects_only_the_checks_that_use_it(self):
        self.remove("cases/sut-quota-31/case.json")
        self.assertEqual(self.lost("INCONCLUSIVE"), PER_CASE | {"DRAIN"})

    def test_a_missing_control_run_affects_only_the_paired_checks(self):
        for name in ("reference-mixed-31", "baseline-clean-31"):
            self.remove(f"cases/{name}/case.json")
        self.assertEqual(self.lost("INCONCLUSIVE"), {"PAUSE", "MEMORY"})

    def test_a_missing_replay_affects_only_numerical_checks(self):
        self.remove("oracle/31-220.json")
        load_replay.cache_clear()
        self.assertEqual(self.lost("INCONCLUSIVE"), {"SNAPSHOT", "DRAIN", "REPLAY", "WORKLOAD"})

    def test_a_job_that_hangs_keeps_the_checks_already_answered(self):
        self.edit("cases/sut-cancel-31/case.json", lambda row: row["terminal"].update(state="RUNNING"))
        self.assertEqual(self.lost("FAIL"), {"REPLAY", "API", "FENCE"})

    def test_a_platform_that_does_not_start_fails_its_checks(self):
        def crash(row):
            del row["terminal"]
            row["error"] = "deploy.sh start exited with status 1"
        self.edit("cases/sut-quota-31/case.json", crash)
        self.assertEqual(self.lost("FAIL"), PER_CASE | {"DRAIN"})

    def test_failed_observations_affect_only_their_readers(self):
        def failing(name):
            def change(row):
                del row[name]
                row["failures"][name] = "ValueError('not JSON')"
            return change
        for name, checks in (("deploy_health", {"DEPLOY"}), ("cli_pairs", {"API"}), ("catalog", {"RETENTION"}),
                             ("final", {"DRAIN", "DEPLOY"}), ("shutdown_inventory", {"CLEANUP", "RETENTION"})):
            with self.subTest(name=name):
                self.edit("cases/sut-clean-31/case.json", failing(name))
                self.assertEqual(self.lost("FAIL"), checks)
                self.doCleanups()
                self.setUp()

    def test_rejected_device_reports_and_audit_connections(self):
        for name, phase, checks in (("quota", "local_shard_open", {"QUOTA"}), ("quota", "shard_fsync", {"PUBLISH"}),
                                    ("quota", "after_first_state_read", {"RESTORE", "FAULTS"}),
                                    ("reader", "reader", {"READERS", "FAULTS"}),
                                    ("repair", "after_first_state_read", {"RESTORE", "FAULTS", "REPAIR"})):
            with self.subTest(name=name, phase=phase):
                self.edit(f"cases/sut-{name}-31/host.jsonl", lambda rows: rows.append(
                    {"op": "phase_error", "phase": phase, "error": "x"}))
                self.assertEqual(self.lost("INCONCLUSIVE"), checks)
                self.doCleanups()
                self.setUp()
        self.edit("cases/sut-cancel-31/case.json", lambda row: row["audit_rejected"].append("wrong training script"))
        self.assertEqual(self.lost("INCONCLUSIVE"), {"RESTORE", "REPLAY", "WORKLOAD", "FENCE"})

    def deviations(self, *rows):
        for name, change, checks in rows:
            with self.subTest(name=name, checks=checks):
                self.edit(name, change)
                self.assertEqual(self.lost("FAIL"), checks)
                self.doCleanups()
                self.setUp()

    def test_storage_requirements(self):
        clean, corrupt = "cases/sut-clean-31/case.json", "cases/sut-corrupt-31/case.json"

        def drop_checkpoint(row):
            row["commits"] = [entry for entry in row["commits"] if entry["step"] != 23]

        def drop_event(row):
            row["events"][1] = row["events"][1][:-1]

        def other_attempt(rows):
            for row in rows:
                if row["op"] == "audit" and row["record"]["event"] == "process_start":
                    rows.insert(0, {**row, "at_ns": 1, "record": {**row["record"], "attempt_id": "earlier"}})
                    return

        def early_removal(rows):
            successor = next(row for row in rows
                             if row["op"] == "put_complete" and row["key"] == "job/15/manifest.json")
            next(row for row in rows if row["op"] == "delete").update(at_ns=successor["at_ns"] - 1)

        def stale_catalog(rows):
            catalogs = [row for row in rows if row["op"] == "http" and row["endpoint"].endswith("/checkpoints")]
            catalogs[-1]["reply"]["steps"].insert(0, 7)

        self.deviations(
            ("cases/sut-quota-31/case.json", drop_checkpoint, {"SNAPSHOT", "PUBLISH"}),
            (clean, lambda row: row["commits"][0]["manifest"]["files"][3].update(pad_offset=9), {"PUBLISH"}),
            (clean, lambda row: row["retained"]["599"]["rank-1/padding.bin"].__setitem__(1, "changed"), {"RETENTION"}),
            (clean, lambda row: row["shutdown_inventory"].update(abandoned=["tmp/copy"]), {"CLEANUP"}),
            (corrupt, drop_event, {"RESTORE"}),
            ("cases/sut-quota-31/host.jsonl", lambda rows: next(
                row for row in rows if row["op"] == "occupancy").update(storage_bytes=225_000_001), {"QUOTA"}),
            ("cases/sut-quota-31/blob.jsonl", lambda rows: next(
                row for row in rows if row["op"] == "epoch_grant").update(at_ns=1 << 60), {"PUBLISH"}),
            ("cases/sut-quota-31/blob.jsonl", early_removal, {"RETENTION"}),
            ("cases/sut-quota-31/host.jsonl", stale_catalog, {"PUBLISH"}),
            ("cases/sut-enospc-31/audit.jsonl", other_attempt, {"PUBLISH", "IOERROR"}),
            ("cases/sut-io_crash-31/audit.jsonl", other_attempt, {"PUBLISH", "IOERROR"}),
        )

    def test_a_cancelled_job_may_keep_a_generation_it_had_no_time_to_report(self):
        def listed(rows):
            catalogs = [row for row in rows if row["op"] == "http" and row["endpoint"].endswith("/checkpoints")]
            catalogs[-1]["reply"]["steps"].append(15)

        def kept(row):
            row["shutdown_inventory"]["local"].append("15/manifest.json")
            row["shutdown_inventory"]["remote"].append("job/15/manifest.json")

        def installed(rows):
            end = next(row for row in rows if row["op"] == "epoch_grant" and row["attempt"] == "job-end")
            rows.append({"op": "put_complete", "at_ns": end["at_ns"] - 1, "key": "job/15/manifest.json", "status": 201})

        self.edit("cases/sut-cancel-31/host.jsonl", listed)
        self.edit("cases/sut-cancel-31/case.json", kept)
        self.assertEqual(self.lost("FAIL"), {"PUBLISH", "RETENTION"})
        self.edit("cases/sut-cancel-31/blob.jsonl", installed)
        self.assertEqual({row["status"] for row in self.reduce()[1]["checks"]}, {"PASS"})

    def test_background_write_requirement(self):
        def waiting(rows):
            # One rank begins the step after these four checkpoints only once they are durable.
            for row in rows:
                record = row["record"]
                if (record["event"], record["rank"]) == ("step_begin", 3) and record["step"] in {50, 100, 150, 200}:
                    row["at_ns"] += STEP // 2

        self.deviations(("cases/sut-clean-31/audit.jsonl", waiting, {"PAUSE"}))

    def test_reader_requirements(self):
        def release(rows, step):
            return next(row for row in rows
                        if row["op"] == "reader_release" and row["requested"]["trigger_step"] == step)

        def reservation(rows, step):
            return next(row for row in rows if row["op"] == "reservation_bound" and row["detail"]["step"] == step)

        def late_removal(rows):
            for row in rows:
                if row["op"] == "delete" and row["key"].startswith("job/15/"):
                    row["at_ns"] += 6 * NANO

        def no_last_removal(rows):
            return [row for row in rows if row["op"] != "delete" or not row["key"].startswith("job/31/")]

        host, blob = "cases/sut-reader-31/host.jsonl", "cases/sut-reader-31/blob.jsonl"
        self.deviations(
            (host, lambda rows: release(rows, 15)["files"]["rank-2/padding.bin"].__setitem__(0, 1), {"READERS"}),
            (host, lambda rows: release(rows, 7)["files"]["rank-0/extra.json"].__setitem__(2, "uploaded again"),
             {"READERS"}),
            (host, lambda rows: release(rows, 31)["files"]["manifest.json"].__setitem__(3, None), {"READERS"}),
            (host, lambda rows: release(rows, 7).update(reached=False), {"READERS"}),
            (host, lambda rows: release(rows, 7).update(op="reader_blocked"), {"READERS"}),
            # The reader closes before 23 is durable, so 23 may have waited for it.
            (host, lambda rows: release(rows, 7).update(at_ns=reservation(rows, 23)["at_ns"]), {"READERS"}),
            (host, lambda rows: reservation(rows, 31).update(at_ns=1 << 60), {"READERS"}),
            (blob, late_removal, {"READERS"}),
            (blob, no_last_removal, {"READERS"}),
            ("cases/sut-reader-31/case.json", lambda row: row["inventory_2"]["remote"].append("job/31/manifest.json"),
             {"READERS"}),
        )
        self.edit(host, lambda rows: [row for row in rows if row["op"] != "reader_release"])
        self.assertEqual(self.lost("INCONCLUSIVE"), {"READERS"})

    def test_repair_requirements(self):
        host = "cases/sut-repair-31/host.jsonl"
        plan = next(case for case in case_matrix() if case["id"] == "sut-repair-31")["faults"][0]

        def found(change):
            return lambda rows: change(next(row for row in rows if row["op"] == "repair_read"))

        self.deviations(
            (host, found(lambda row: row["files"][plan["local_file"]].__setitem__(1, "damaged")), {"REPAIR"}),
            (host, found(lambda row: row["files"][plan["remote_file"]].__setitem__(3, "damaged")), {"REPAIR"}),
            (host, found(lambda row: row["files"][plan["remote_file"]].__setitem__(0, 1)), {"REPAIR"}),
            (host, found(lambda row: row["files"][plan["local_file"]].__setitem__(2, "copied again")), {"REPAIR"}),
            (host, found(lambda row: row.update(step=7)), {"REPAIR"}),
            (host, lambda rows: [row for row in rows if row["op"] != "repair_read"], {"REPAIR"}),
        )
        self.edit(host, lambda rows: [row for row in rows if row["op"] != "damage_one_copy"])
        self.assertEqual(self.lost("INCONCLUSIVE"), {"REPAIR"})

    def test_fence_requirements(self):
        def last_grant(rows):
            return [row for row in rows if row["op"] == "epoch_grant"][-1]

        def held(rows, op):
            return next(row for row in rows if row["op"] == op and row["transfer"] == "held")

        cut = "cases/sut-ack_cancel-31/blob.jsonl"
        self.deviations(
            ("cases/sut-cancel-31/blob.jsonl", lambda rows: rows.remove(last_grant(rows)), {"FENCE"}),
            ("cases/sut-io_fail-31/blob.jsonl", lambda rows: last_grant(rows).update(at_ns=1 << 60), {"FENCE"}),
            (cut, lambda rows: held(rows, "put_complete").update(status=201, version="x"), {"FENCE"}),
            (cut, lambda rows: held(rows, "manifest_release").update(at_ns=1), {"FENCE"}),
        )

    def test_recovery_and_replay_requirements(self):
        def one_cohort(rows):
            return [row for row in rows if row["record"]["attempt_id"] == "a"]

        def other_padding(rows):
            next(row["record"] for row in rows if row["record"]["event"] == "process_end").update(pad_sha256="other")

        def no_steps(rows):
            return [row for row in rows if not row["record"]["event"].startswith("step_")]

        def other_start(rows):
            for row in rows:
                if (row["record"]["event"], row["record"]["attempt_id"]) == ("process_start", "b"):
                    row["record"]["resumed_from_step"] = 7

        def silent_catalog(rows):
            return [row for row in rows if not (row["op"] == "http" and row["endpoint"].endswith("/checkpoints"))]

        for name, change, check in (
                ("sut-kill_write-31", one_cohort, "RESTORE"), ("sut-quota-31", other_padding, "REPLAY"),
                ("sut-cancel-31", no_steps, "REPLAY")):
            with self.subTest(name=name, check=check):
                self.edit(f"cases/{name}/audit.jsonl", change)
                self.assertIn(check, self.lost())
                self.doCleanups()
                self.setUp()
        self.deviations(
            ("cases/sut-quota-31/host.jsonl", silent_catalog, {"PUBLISH"}),
            # Nothing was committed before this kill.
            ("cases/sut-kill_snapshot-31/audit.jsonl", other_start, {"RESTORE"}),
        )

    def test_api_requirements(self):
        clean, cancel = "cases/sut-clean-31/case.json", "cases/sut-cancel-31/case.json"

        def metric(row):
            row["terminal"]["metrics"]["49"]["eval_loss"] += 1
            row["cli_pairs"]["metrics"] = {"api": [200, row["terminal"]["metrics"]], "cli": row["terminal"]["metrics"]}

        self.deviations(
            (clean, metric, {"API"}),
            (clean, lambda row: row["route_probes"].update(unknown=[200, {}]), {"API"}),
            (clean, lambda row: row["route_probes"].update(unknown_cli_exit=0), {"API"}),
            (clean, lambda row: row["route_probes"].update({"worker-0/readyz": [200, {}]}), {"API"}),
            (clean, lambda row: row["invalid_probes"][-1].update(reply=[201, {}]), {"API"}),
            (clean, lambda row: row["events"][1].pop(0), {"API"}),
            (clean, lambda row: row["cli_pairs"]["metrics"].update(api=[200, {}], cli={}), {"API"}),
            (clean, lambda row: row["terminal"].pop("events"), {"API"}),
            ("cases/sut-clean-31/host.jsonl", lambda rows: next(
                row for row in rows if row["op"] == "http").update(reply={"id": "job", "state": "DONE"}), {"API"}),
            (cancel, lambda row: row.update(repeated_cancel=[{"accepted": True}, "RUNNING"]), {"API"}),
            ("cases/sut-cancel-31/host.jsonl", lambda rows: next(
                row for row in rows if row["op"] == "cli").update(exit=1), {"API"}),
        )

    def test_lifecycle_requirements(self):
        clean = "cases/sut-clean-31/case.json"
        self.deviations(
            (clean, lambda row: row["stopped_status"].update(ready=True), {"DEPLOY"}),
            (clean, lambda row: [states[1].update(node_id="controller") for states in row["deploy_health"]["samples"]],
             {"DEPLOY"}),
            (clean, lambda row: row["deploy_health"]["live_pids"][0].remove(7), {"DEPLOY"}),
            (clean, lambda row: row["deploy_health"]["samples"][3][0].update(pids=[8]), {"DEPLOY"}),
            ("cases/stop-running-31/host.jsonl", lambda rows: next(
                row for row in rows if row["op"] == "stop_cgroup").update(pids=["1", "9"]), {"DEPLOY"}),
            ("cases/stop-running-31/case.json", lambda row: row.pop("training"), {"DEPLOY"}),
            ("deliverables.json", lambda row: row.update(deliverables=["REQ-S3-CKP-001: no claim"]), {"DEPLOY"}),
            ("deliverables.json", lambda row: row.update(altered_contracts=["task/spec.md"]), {"WORKLOAD"}),
            ("deliverables.json", lambda row: row.update(forbidden_imports=[["codebase/x.py", "ray"]]), {"WORKLOAD"}),
        )

    def test_nothing_but_a_build_log(self):
        with tempfile.TemporaryDirectory() as empty, patch.object(self, "out", Path(empty)):
            (self.out / "build.log").write_text("built\n")
            code, result = self.reduce()
        self.assertEqual(code, 2)
        self.assertEqual({row["status"] for row in result["checks"]}, {"INCONCLUSIVE"})
        self.assertEqual(result["evidence"], ["build.log"])


if __name__ == "__main__":
    unittest.main()
