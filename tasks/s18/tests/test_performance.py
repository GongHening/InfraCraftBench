"""Static fixtures for the S18 reducer. No runtime, topology or model required."""
import json
from pathlib import Path
import unittest

import performance
import schedule


class PerformanceTest(unittest.TestCase):
    def test_large_pause_is_measured_and_causal_coverage_is_required(self):
        holds = schedule.cases(schedule.SEEDS[0])["clean"]["holds"]
        ends = {}
        stamp = 0
        for s in range(schedule.STEPS):
            stamp += 9_000_000_000 if s - 1 in holds else 1_000_000_000
            ends[s] = stamp
        covered, pauses, ordered, clean = performance.clean_observations(ends, holds, schedule.STEPS)
        self.assertTrue(covered and ordered)
        self.assertEqual(pauses["checkpoint_pause_ns"], 8_000_000_000)
        self.assertAlmostEqual(clean["clean_tokens_per_second"], 22 * 6144 / 62)
        missing = dict(ends)
        del missing[holds[0] + 1]
        reversed_step = dict(ends)
        reversed_step[9] = ends[8] - 1
        for invalid in (missing, reversed_step):
            covered, pauses, ordered, clean = performance.clean_observations(invalid, holds, schedule.STEPS)
            self.assertFalse(covered or ordered)
            self.assertIsNone(pauses["checkpoint_pause_ns"])
            self.assertIsNone(clean["clean_tokens_per_second"])

    def test_complete_capture_and_schema(self):
        evidence = {}
        for seed in schedule.SEEDS:
            def add(check, case, **values):
                evidence.setdefault("S18-" + check, []).append(dict(seed=seed, case=case, **values))
            add("OPS-001", None, start_ns=seed * 10**10, stop_ns=seed)
            for kind in schedule.cases(seed):
                add("DET-003", kind, terminal_drain_ns=seed)
            add("ASY-001", "clean", checkpoint_pause_ns=0)
            add("PRF-001", "clean", clean_tokens_per_second=seed)
            add("CKP-005", "kill_daemons", writer_restart_ns=seed * 10**9)
            for kind in ("retention", "stripe_fallback"):
                add("REC-002", kind, rank_rejoin_ns=seed * 10**10)
            # The held write of this case is not the platform's own time.
            add("REC-002", "kill_save", rank_rejoin_ns=seed * 10**12)
            add("RSH-001", "reshard", resize_ns=seed)
            add("RSH-001", "resize_inflight", resize_ns=seed * 10**10)
            add("XOR-002", "stripe_import", stripe_resize_ns=seed)
            add("XOR-003", "stripe_fallback", stripe_recovery_ns=seed)
        observed = performance.collect(evidence)
        here = Path(__file__).resolve().parent
        schema = json.loads((here / "performance.json").read_text())
        profile = json.loads((here / "profile.json").read_text())
        gates = {c["id"] for c in profile["checks"] if c["gate"]}
        self.assertEqual(set(observed), set(schema))
        self.assertTrue(all(row["check"] in gates for row in schema.values()))
        self.assertEqual(observed["resize_ns"], 300_000_000_000)
        self.assertEqual(observed["rank_rejoin_ns"], 300_000_000_000)
        self.assertEqual(observed["start_ns"], 300_000_000_000)
        self.assertEqual(observed["checkpoint_pause_ns"], 0)
        self.assertEqual(schedule.SEEDS, (17, 43))
        self.assertEqual(observed["clean_tokens_per_second"], 30)
        for row in evidence["S18-CKP-005"]:
            row["writer_restart_ns"] = None
        self.assertTrue(schema["writer_restart_ns"]["optional"])
        self.assertNotIn("writer_restart_ns", performance.collect(evidence))
        evidence["S18-DET-003"].pop()
        self.assertNotIn("terminal_drain_ns", performance.collect(evidence))

    def test_writer_exemption_requires_complete_positive_evidence_of_absence(self):
        rows = [dict(seed=s, case="kill_daemons", status="PASS", writer_restart_ns=None,
                     writer_absence_verified=True) for s in schedule.SEEDS]

        def reasons(observations):
            evidence = {"S18-CKP-005": observations}
            return performance.exemptions(evidence, performance.collect(evidence))

        self.assertTrue(reasons(rows)["writer_restart_ns"].strip())
        self.assertEqual(reasons(rows[:-1]), {})
        self.assertEqual(reasons(rows[:-1] + rows[:1]), {})
        for change in (dict(status="INCONCLUSIVE"), dict(writer_absence_verified=False),
                       dict(writer_restart_ns=0), dict(writer_restart_ns=float("nan"))):
            self.assertEqual(reasons(rows[:-1] + [dict(rows[-1], **change)]), {})
        for field in ("writer_restart_ns", "writer_absence_verified"):
            self.assertEqual(reasons([{k: v for k, v in row.items() if k != field} for row in rows]), {})
        self.assertEqual(performance.exemptions({"S18-CKP-005": rows}, {"writer_restart_ns": 0}), {})

    def test_missing_duplicate_and_invalid_measurements_are_omitted(self):
        rows = [dict(seed=s, case="clean", clean_tokens_per_second=2) for s in schedule.SEEDS]
        for bad in (None, -1, float("inf"), float("nan"), True):
            rows[-1]["clean_tokens_per_second"] = bad
            self.assertEqual(performance.collect({"S18-PRF-001": rows}), {})
        rows[-1] = rows[0]
        self.assertEqual(performance.collect({"S18-PRF-001": rows}), {})


if __name__ == "__main__":
    unittest.main()
