# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression examples for the single-host functional verdicts and raw metrics."""
import json
from pathlib import Path
import unittest

if __package__:
    from .measurements import FIELDS, aggregate, fold_trials, foreground, migration, repair_diagnostics, verify_alerts
else:
    from measurements import FIELDS, aggregate, fold_trials, foreground, migration, repair_diagnostics, verify_alerts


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
        obj["size"] = "1234567"
        self.assertFalse(migration(["cold"], ledger, sample, 1)[0])
        obj.update(size="8", state="ENCODING")
        self.assertFalse(migration(["cold"], ledger, sample, 1)[0])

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
        root = Path(__file__).resolve().parents[1]
        checks = {row["id"]: row for row in json.loads((root / "grading/checks.json").read_text())}
        seeds = json.loads((root / "profile.json").read_text())["seeds"]
        manifest = json.loads((root / "performance.json").read_text())
        trials, local = {}, {}
        for check, fields in FIELDS.items():
            self.assertTrue(checks[check]["gate"])
            for plan in checks[check]["plans"]:
                for seed, measurement in zip(seeds, (9, 1, 3)):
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
        self.assertEqual(aggregate(local, trials, checks, seeds), dict.fromkeys(manifest, 3))
        for missing in (None, True, -1, float("inf"), float("nan")):
            local["S5-REG-001"]["seeds"][0]["detail"]["ready_s"] = missing
            self.assertNotIn("local_ready_s", aggregate(local, trials, checks, seeds))
        del trials[f"node-loss/{seeds[0]}"]
        self.assertNotIn("node_loss_migration_bytes_per_s", aggregate(local, trials, checks, seeds))

    def test_late_delivery_still_requires_retry_identity_and_causal_order(self):
        alerts = []
        for state, received in (("firing", 220), ("resolved", 1900)):
            body = json.dumps(dict(alert="durability_at_risk", event_id="episode", state=state,
                                   details={"nodes": ["c01"]}))
            for status, delay in ((503, -20), (204, 0)):
                alerts.append(dict(sha256=state, alert=body, time=received + delay, status=status))

        def observe():
            return verify_alerts("node-loss", alerts, 0, 0, None, "c01", None, {}, [], None)

        ok, times = observe()
        self.assertTrue(ok)
        self.assertEqual(times["max_retry_s"], 20)
        alerts[-1]["sha256"] = "different"
        self.assertFalse(observe()[0])
        alerts[-1].update(sha256="resolved", time=250)
        alerts[-2]["time"] = 240
        self.assertFalse(observe()[0])


if __name__ == "__main__":
    unittest.main()
