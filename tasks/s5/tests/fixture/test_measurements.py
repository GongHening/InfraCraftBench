# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression examples for the single-host functional verdicts and raw metrics."""
import json
from pathlib import Path
import unittest

if __package__:
    from .measurements import (FIELDS, FLOORS, MIGRATION_FLOOR_S, aggregate, fold_trials, foreground, migration,
                               repair_diagnostics, verify_alerts)
else:
    from measurements import (FIELDS, FLOORS, MIGRATION_FLOOR_S, aggregate, fold_trials, foreground, migration,
                              repair_diagnostics, verify_alerts)

ROOT = Path(__file__).resolve().parents[1]
CHECKS = {row["id"]: row for row in json.loads((ROOT / "grading/checks.json").read_text())}
SEEDS = json.loads((ROOT / "profile.json").read_text())["seeds"]
MANIFEST = json.loads((ROOT / "performance.json").read_text())


def cohort(*measurements):
    """Native results and trials in which every metric has one of the given values per seed."""
    trials, local = {}, {}
    for check, fields in FIELDS.items():
        for plan in CHECKS[check]["plans"]:
            for seed, measurement in zip(SEEDS, measurements):
                detail = {}
                for path in fields.values():
                    dest = detail
                    *parts, last = path.split(".")
                    for key in parts:
                        dest = dest.setdefault(key, {})
                    dest[last] = measurement
                if plan == "local":
                    local.setdefault(check, {"seeds": []})["seeds"].append({"seed": seed, "detail": detail})
                else:
                    trials.setdefault(f"{plan}/{seed}", {})[check] = {"observed": detail}
    return local, trials


class MeasurementsTest(unittest.TestCase):
    def test_slow_success_and_failed_or_missing_call(self):
        ops = [{"class": "healthy", "op": kind, "invoke": 0, "return": i + 10, "status": "ok"}
               for kind in ("put", "range", "get") for i in range(12)]
        ok, details = foreground(ops)
        self.assertTrue(ok)
        self.assertEqual(details["p99_seconds"], dict(put=21, get=21, range=21))
        self.assertIsNone(foreground(ops[:-1])[0])
        del ops[-1]["return"]
        passed, detail = foreground(ops)
        self.assertTrue(passed)
        self.assertNotIn("get", detail["p99_seconds"])
        ops[-1]["status"] = "error"
        self.assertFalse(foreground(ops)[0])
        cases = {i: {"status": "PASS"} for i in range(3)}
        self.assertEqual(fold_trials(cases), "PASS")
        cases[2] = {"status": "FAIL"}
        self.assertEqual(fold_trials(cases), "FAIL")
        cases[2] = None
        self.assertEqual(fold_trials(cases), "INCONCLUSIVE")

    def test_reclaimed_bytes_come_from_original_puts(self):
        ledger = {"cold": {"object_id": "42", "data": b"abcdefgh"}}
        obj = {"size": "8", "live": True, "state": "REPLICAS_RECLAIMED"}
        sample = {"views": {"42": obj}, "t1": 101}
        ok, detail = migration(["cold"], ledger, sample, 1)
        self.assertTrue(ok)
        self.assertEqual(detail["logical_bytes_per_s"], .08)
        self.assertEqual(migration(["cold"], ledger, sample, 100)[1]["logical_bytes_per_s"], 8 / MIGRATION_FLOOR_S)
        obj["size"] = "1234567"
        self.assertFalse(migration(["cold"], ledger, sample, 1)[0])
        obj.update(size="8", state="ENCODING")
        self.assertFalse(migration(["cold"], ledger, sample, 1)[0])

    def test_encode_overlap_is_diagnostic_and_keeps_all_latency_samples(self):
        ops = [{"class": "healthy", "op": k, "invoke": i, "return": i + .5, "status": "ok"}
               for k in ("range", "get", "put") for i in range(12)]
        windows = [{"encode": "c01", "begin": 101.25, "end": 103, "status": 200},
                   {"encode": "c02", "begin": 103, "end": 110, "status": 503}]
        for origin, count in ((100, 2), (0, 0)):
            passed, detail = foreground(ops, windows, origin)
            self.assertTrue(passed)
            self.assertEqual(detail["overlap_with_encoding"], {"range": count, "get": count, "put": count})
            self.assertEqual(detail["p99_seconds"], {"range": .5, "get": .5, "put": .5})

    def test_repair_net_time_is_diagnostic_only(self):
        seeds = (1, 2, 3)
        trials = {f"node-loss/{s}": {"S5-RPR-001": {"status": "PASS", "observed":
                  {"repair_s": t, "repair_delay_s": wait}}} for s, t, wait in zip(seeds, (320, 300, 105), (300, 300, 100))}
        report = repair_diagnostics(trials, seeds)["S5-RPR-001"]
        self.assertEqual(report["median_repair_net_s"], 5)
        self.assertEqual(report["samples"]["2"]["repair_net_s"], 0)
        self.assertEqual(FIELDS["S5-RPR-001"], {"repair_s": "repair_s"})
        row = trials["node-loss/1"]["S5-RPR-001"]
        self.assertEqual(row["observed"]["repair_s"], 320)
        row["status"] = "FAIL"
        self.assertEqual(repair_diagnostics(trials, seeds), {})
        row["status"] = "PASS"
        for delay in (False, None, -1, 321, float("nan"), float("inf")):
            row["observed"]["repair_delay_s"] = delay
            self.assertEqual(repair_diagnostics(trials, seeds), {})
        del trials["node-loss/1"]
        self.assertEqual(repair_diagnostics(trials, seeds), {})

    def test_only_complete_finite_medians_match_manifest(self):
        self.assertTrue(all(CHECKS[check]["gate"] for check in FIELDS))
        local, trials = cohort(900, 100, 300)
        self.assertEqual(aggregate(local, trials, CHECKS, SEEDS), dict.fromkeys(MANIFEST, 300))
        for missing in (None, True, -1, float("inf"), float("nan")):
            local["S5-REG-001"]["seeds"][0]["detail"]["ready_s"] = missing
            self.assertNotIn("local_ready_s", aggregate(local, trials, CHECKS, SEEDS))
        del trials[f"node-loss/{SEEDS[0]}"]
        self.assertNotIn("node_loss_migration_bytes_per_s", aggregate(local, trials, CHECKS, SEEDS))

    def test_times_below_the_floor_are_equal(self):
        self.assertLessEqual(set(FLOORS), {name for fields in FIELDS.values() for name in fields})
        slow, fast = (aggregate(*cohort(*values), CHECKS, SEEDS) for values in ((.2, .2, .2), (.1, .1, .1)))
        self.assertEqual(set(slow), set(MANIFEST))
        # What has no floor is compared as it was measured.
        self.assertEqual({name for name in MANIFEST if slow[name] != fast[name]},
                         {"sdk_deadline_reply_s", "node_loss_repair_s"} |
                         {name for name, rule in MANIFEST.items() if rule["check"] == "S5-THR-001"})
        self.assertEqual((slow["local_scrub_repair_s"], slow["slow_disk_put_small_p99_s"], slow["replica_aba_cycle_s"]),
                         (36, .5, 6))

    def test_late_delivery_still_requires_retry_identity_and_causal_order(self):
        alerts = []
        for state, received in (("firing", 220), ("resolved", 1900)):
            body = json.dumps(dict(alert="durability_at_risk", event_id="episode", state=state,
                                   details={"nodes": ["c01"]}))
            for status, delay in ((503, -20), (204, 0)):
                alerts.append(dict(sha256=state, alert=body, time=received + delay, status=status))

        def observe(interval=(330, 331)):
            return verify_alerts("node-loss", alerts, 0, 0, None, "c01", None, {}, [], None, interval)

        ok, times = observe()
        self.assertTrue(ok)
        self.assertEqual(times["max_retry_s"], 20)
        self.assertEqual(times["resolution_s"], 1900 - 331)
        self.assertIsNone(observe(None)[0])
        for stamp, interval, passed in ((299, (297, 298), True), (299, (298, 301), True), (310, (329, 330), False)):
            alerts[-2]["time"], alerts[-1]["time"] = stamp - .5, stamp
            verdict, detail = observe(interval)
            self.assertIs(verdict, passed)
            if passed:
                self.assertEqual(detail["resolution_s"], max(0, stamp - interval[1]))
        alerts[-1]["sha256"] = "different"
        self.assertFalse(observe()[0])
        alerts[-1].update(sha256="resolved", time=250)
        alerts[-2]["time"] = 240
        self.assertFalse(observe()[0])


if __name__ == "__main__":
    unittest.main()
