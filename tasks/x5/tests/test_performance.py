# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small offline checks for measured performance and independent functional evidence."""
import json
import math
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from native_reducer import reduce
from common import NS
from replication import visibility_in_window
from upgrade_observer import command_deadline
from x5_performance import SOURCES, collect_metrics

HERE = Path(__file__).resolve().parent
CHECKS = json.loads((HERE / "native/checks.json").read_text())
POLICY = json.loads((HERE / "performance.json").read_text())


class MetricTests(unittest.TestCase):
    def test_declared_gates(self):
        gates = {item["id"] for item in CHECKS if item["gate"]}
        self.assertEqual(POLICY.keys(), SOURCES.keys())
        for rule in POLICY.values():
            self.assertIn(rule["check"], gates)
            self.assertIn(rule["direction"], ("lower", "higher"))

    def test_worst_across_regions_and_seeds(self):
        checks = [dict(check, seeds=[11, 47, 83]) if check["seeds"] == [11] else check for check in CHECKS]
        failover = [dict(family=family, seed=seed, status="PASS", detail={"rto_s": seed + offset})
                    for family, offset in (("regionloss", 0), ("partition", 100)) for seed in (11, 47, 83)]
        upgrade = [dict(family="upgrade", seed=seed, status="PASS",
                        predicate={"detail": {"success": success, "max_s": 21}},
                        command_deadline={"detail": {"negotiation_s": elapsed}})
                   for seed, success, elapsed in ((11, .98, 89), (47, .8, 121), (83, .9, 167))]
        rows = [dict(id="X5-FOV-001", status="PASS", detail=failover, gate=True),
                dict(id="X5-VER-001", status="PASS", detail=upgrade, gate=True),
                dict(id="X5-BLD-001", status="PASS", gate=True,
                     detail=[dict(seed=0, status="PASS", duration_s=12.5)])]
        self.assertEqual(collect_metrics(rows, checks, POLICY), {
            "failover_rto_s": 183, "upgrade_inference_success": .8, "mixed_version_marker_max_s": 21,
            "upgrade_negotiation_s": 167, "client_build_s": 12.5})
        failover.pop()
        self.assertNotIn("failover_rto_s", collect_metrics(rows, checks, POLICY))
        failover.append(failover[0])
        self.assertNotIn("failover_rto_s", collect_metrics(rows, checks, POLICY))
        for invalid in (None, -1, True, math.nan, math.inf):
            upgrade[-1]["command_deadline"]["detail"]["negotiation_s"] = invalid
            self.assertNotIn("upgrade_negotiation_s", collect_metrics(rows, checks, POLICY))

    def test_slow_marker_still_requires_matching_bytes_and_identity(self):
        records = {"put": dict(path="/m", end_ns=NS, payload=b"abc"),
                   "get": dict(method="GET", region="west", path="/m", send_ns=45 * NS,
                               first_byte_ns=46 * NS, payload=b"abc")}
        e = SimpleNamespace(http=lambda c, key: records[key], ok=lambda r: True,
                            holder_at=lambda c, t: (1, "east"), body=lambda c, r: r["payload"],
                            sent=lambda c, r: r["payload"])
        case = {"writes": [dict(id="a", http_id="put")],
                "markers": [dict(write_id="a", visible=[dict(region="west", http_id="get",
                                                             first_visible_ns=46 * NS)])]}

        def check(e, c):
            return visibility_in_window(e, c, 0, 60 * NS, minimum=1)

        self.assertEqual(reduce(check, e, case), {"status": "PASS", "detail": [45]})
        records["get"]["payload"] = b"xyz"
        self.assertEqual(reduce(check, e, case)["status"], "FAIL")
        records["get"].update(payload=b"abc", region="east")
        self.assertEqual(reduce(check, e, case)["status"], "INCONCLUSIVE")
        case["markers"][0]["visible"] = []
        self.assertEqual(reduce(check, e, case)["status"], "FAIL")

    @patch("serving.verify_outputs")
    def test_wan_success_fraction_requires_real_progress(self, verify):
        from dr import wan_partition_no_failover

        events = {"wan-partition-start": NS, "wan-partition-end": 101 * NS}
        records = {}
        for i in range(300):
            send = NS + i * NS // 3
            records["w%d" % i] = dict(region="east", send_ns=send, end_ns=NS + (i + 1) * NS // 3,
                                      status=503 if 30 <= i < 56 else 200)
        for i in range(50):
            records["a%d" % i] = dict(send_ns=(i + 1) * NS, status=200)
        for i in range(100):
            records["r%d" % i] = dict(status=200 if i >= 2 else 503)
        e = SimpleNamespace(grants=lambda c: [], event=lambda c, k: {"at_ns": events[k]},
                            holder_at=lambda c, t: (1, "east"), http=lambda c, i: records[i],
                            ok=lambda r: r["status"] == 200)
        case = dict(writes=[dict(writer="routed", http_id="w%d" % i) for i in range(300)],
                    alias_polls=[dict(region="west", http_id="a%d" % i) for i in range(50)],
                    requests=[dict(kind="route", scheduled_ns=(i + 1) * NS, attempt_http_ids=["r%d" % i])
                              for i in range(100)])
        result = wan_partition_no_failover(e, case)
        self.assertEqual(result["max_gap_s"], 9)
        self.assertEqual(result["success"], .98)
        self.assertEqual(len(verify.call_args.args[2]), 98)
        for i in range(56, 60):
            records["w%d" % i]["status"] = 503
        self.assertIn("no write for 10.3 s", reduce(wan_partition_no_failover, e, case)["detail"])
        for i in range(56, 60):
            records["w%d" % i]["status"] = 200
        for i in range(21):
            records["r%d" % i]["status"] = 503
        self.assertIn("only 79 of 100", reduce(wan_partition_no_failover, e, case)["detail"])
        records["r1"]["status"] = 200
        self.assertEqual(reduce(wan_partition_no_failover, e, case)["status"], "PASS")
        records["a1"]["transport"] = "timeout"
        self.assertEqual(reduce(wan_partition_no_failover, e, case)["status"], "INCONCLUSIVE")

    def test_late_negotiation_must_complete_and_stay_stable(self):
        events = {"upgrade-start": 65, "upgrade-command-start": 65, "upgrade-command-end": 66,
                  "upgrade-end": 75}
        case = dict(started_ns=0, ended_ns=275 * NS, phase_draw={"upgrade": {"at_s": 65}, "duration_s": 260},
                    commands=[dict(operation="upgrade", target_format=2, start_ns=65 * NS, end_ns=66 * NS,
                                   region="west", exit_code=0, actuator="docker-mount-config-rename")],
                    status_reads=[])
        records = {}
        for region in ("east", "west"):
            for at, fmt in ((195, 1), (205, 2), (275, 2)):
                key = region + str(at)
                records[key] = dict(region=region, path="/geo/v1/status", method="GET", status=200,
                                    send_ns=at * NS, end_ns=(at + 1) * NS, fmt=fmt)
                case["status_reads"].append(dict(region=region, http_id=key))
        e = SimpleNamespace(http=lambda c, key: records[key], ok=lambda r: True,
                            event=lambda c, k: dict(at_ns=events[k] * NS, region="west", detail={"target_format": 2}),
                            json_body=lambda c, r: dict(region=r["region"], replication={"negotiated_format": r["fmt"]}))
        self.assertEqual(command_deadline(e, case)["negotiation_s"], 140)
        records["west275"]["fmt"] = 1
        self.assertEqual(reduce(command_deadline, e, case)["status"], "FAIL")
        records["west205"]["fmt"] = 1
        self.assertEqual(reduce(command_deadline, e, case)["status"], "FAIL")
        case["status_reads"].pop()
        self.assertEqual(reduce(command_deadline, e, case)["status"], "INCONCLUSIVE")
