# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The verdicts of the control plan, over synthetic records of a deployment that meets both requirements."""
import copy
import json
from pathlib import Path
import random
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parent/"evaluator"))
import control  # noqa: E402
from runtime import CONTROLS, DATA  # noqa: E402

SELECTIVE, TARGET = "d2", "d4"
MARKS = dict(common_on=10, common_off=20, selective_on=23, selective_isolated=28, selective_end=32, selective_off=32.1,
             fault_on=50, isolated=56, fault_end=80, fault_off=80.1)
OUTAGES = (("c2", 51, 60), ("c1", 62, 70), ("c3", 82, 100))
END = 105


def ns(t):
    return int(t*control.SECOND)


def slow_at(t):
    return SELECTIVE if 27.8 <= t < 45 else TARGET if 55.8 <= t < 94 else None


def view(t, slow=None, epoch=0):
    """The answers of one controller. The epoch counts the changes of placement so far."""
    slow = slow or slow_at(t)
    epoch = str(1+sum(t >= change for change in (27.8, 45, 55.8, 94))+epoch)
    routes = []
    for shard in range(16):
        replicas = [DATA[(shard+i) % 5] for i in range(3)]
        routes.append(dict(shard=shard, replicas=replicas, epoch=epoch, leader=next(r for r in replicas if r != slow)))
    nodes = [dict(id=node, health="isolated" if node == slow else "ok", reachable=True,
                  leaders=[route["shard"] for route in routes if route["leader"] == node]) for node in DATA]
    return control.compact(dict(cluster_id="trial", nodes=nodes), routes)


def down(role, t):
    return any(role == other and start <= t < stop for other, start, stop in OUTAGES)


def alert(t, node, state, status, event):
    payload = dict(schema="s1-alert-v1", event_id=event, cluster_id="trial", node=node, event="node_slow", state=state,
                   device=f"virtual-{node}", reason="disk_latency", observed_p99_seconds=.25)
    return dict(kind="alert", ns=ns(t), status=status, payload=payload, wire=f"{event} {state}", peer="c1")


def requests():
    """One client: a read every 0.2 s and a conditional write every 2 s."""
    rows, version = [], 0
    for step in range(1, END*5):
        start = ns(step/5)
        row = dict(id=step, key="kv/6b", invoke=start, code=None, status="ok", definite=True, **{"return":start+10_000_000})
        if step % 10 == 1:
            version += 1
            row.update(op="put", session=f"s{version}", sequence="1", args_hash=str(version), write_hash=str(version),
                       expected_version=str(version-1), version=str(version))
        else:
            row.update(op="get", args_hash="get", version=str(version), value_hash=str(version))
        rows.append(row)
    return rows


class ControlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rounds = []
        for step in range(2, END*2):
            t = step/2
            rounds.append(dict(start_ns=ns(t), end_ns=ns(t+.05),
                               views={role:view(t) for role in CONTROLS if not down(role, t)}))
        cls.good = dict(kind="write", selective=SELECTIVE, target=TARGET, marks={k:ns(t) for k, t in MARKS.items()},
                        outages=[dict(role=role, down_ns=ns(a), up_ns=ns(b)) for role, a, b in OUTAGES],
                        rounds=rounds, requests=requests(), initial={"kv/6b":{}})
        cls.reads = [dict(kind="ingress", path="/internal/get", ns=ns(step/5+.001), node=node) for step in range(END*5)
                     if (node := DATA[step % 5]) != slow_at(step/5)]
        cls.alerts = [alert(28, SELECTIVE, "firing", 503, "a"), alert(28.5, SELECTIVE, "firing", 204, "a"),
                      alert(45, SELECTIVE, "resolved", 204, "b"),
                      *(alert(t, TARGET, "firing", 503, "c") for t in (56, 57, 59, 63)),
                      alert(68, TARGET, "firing", 204, "c"), alert(94, TARGET, "resolved", 204, "d")]
        cls.device = {role:[(ns(t+op/10), op) for t in range(10, 20) for op in range(3)] for role in DATA}
        cls.device[SELECTIVE] += [(ns(t), 1) for t in range(23, 32)]
        cls.device[TARGET] += [(ns(t+op/10), op) for t in range(50, 80) for op in range(3)]

    def setUp(self):
        for name in ("log", "reads", "alerts", "device"):
            setattr(self, name, copy.deepcopy(getattr(type(self), "good" if name == "log" else name)))
        self.problems = {}

    def failed(self):
        self.result = control.judge(self.log, self.reads+self.alerts, self.device, "trial", self.problems)
        return {code for code, row in self.result.items() if row.get("pass") is not True}

    def views(self, beginning, end, role=None):
        """The rounds and controllers of one interval."""
        return [(row, name) for row in self.log["rounds"] if ns(beginning) <= row["start_ns"] < ns(end)
                for name in row["views"] if role in (None, name)]

    def replace(self, beginning, end, role=None, **change):
        for row, name in self.views(beginning, end, role):
            row["views"][name] = view(row["start_ns"]/control.SECOND, **change)

    def test_a_compliant_trial_passes_both_checks(self):
        self.assertEqual(self.failed(), set(), getattr(self, "result", None))

    def test_the_plan_stops_the_sender_of_the_alert_and_then_another_controller(self):
        for sender in CONTROLS:
            cluster, observer = Mock(info={role:dict(address=f"address of {role}") for role in CONTROLS}), Mock()
            observer.alert.return_value = dict(peer=f"address of {sender}")
            control.succession(cluster, observer, dict(marks={}, target=TARGET, order=["c2", "c3", "c1"]))
            stopped = [call.args[0] for call in observer.stop.call_args_list]
            with self.subTest(sender=sender, stopped=stopped):
                self.assertEqual(stopped[:2], ["c2", sender])
                self.assertNotIn(stopped[2], stopped[:2])
                self.assertEqual([call.args[0] for call in observer.start.call_args_list], stopped)

    def test_the_clients_use_two_keys_in_each_shard(self):
        log = dict(requests=[])
        clients = control.Clients(Mock(), log, random.Random(1))
        self.assertEqual(len(set(clients.keys)), 32)
        self.assertEqual(sorted(control.shard(name.encode()) for name in log["initial"]), sorted(2*[*range(16)]))

    def test_a_slowdown_of_every_disk_is_no_outlier(self):
        self.replace(13, 16, slow="d1")
        self.assertEqual(self.failed(), {"DET-003"})
        self.setUp()
        self.alerts.insert(0, alert(14, SELECTIVE, "firing", 503, "x"))
        self.assertEqual(self.failed(), {"DET-003"})
        self.setUp()
        self.device["d5"] = [(start, op) for start, op in self.device["d5"] if op != 0]
        self.assertEqual(self.failed(), {"DET-003"})
        self.setUp()
        for row in self.log["requests"]:
            if row["op"] == "put" and ns(10) <= row["invoke"] < ns(20):
                row.update(status="info", code="TIMEOUT", definite=False, version=None)
        self.assertEqual(self.failed(), {"DET-003"})

    def test_one_slow_kind_of_operation_is_enough(self):
        self.problems["DET-003"] = control.Violation("not within 60 s")
        self.assertEqual(self.failed(), {"DET-003"})
        self.setUp()
        self.replace(25, 27, slow="d3")
        self.assertEqual(self.failed(), {"DET-003"})
        self.setUp()
        self.replace(30, 31, role="c2", slow="none")
        self.assertEqual(self.failed(), {"DET-003"})
        self.setUp()
        self.reads.append(dict(kind="ingress", path="/internal/get", ns=ns(30), node=SELECTIVE))
        self.assertEqual(self.failed(), {"DET-003"})
        self.setUp()
        self.device[SELECTIVE].append((ns(25), 2))
        self.assertEqual(self.failed(), {"DET-003"})
        self.assertIn("invalid", self.result["DET-003"])
        self.setUp()
        self.device[TARGET].append((ns(25), 1))
        self.assertEqual(self.failed(), {"DET-003"})
        self.assertIn("invalid", self.result["DET-003"])

    def test_selective_delays_cover_reads_writes_and_flushes(self):
        seeds = json.loads(Path(__file__).with_name("profile.json").read_text())["seeds"]
        kinds = [control.choose(seed, "trial", seeds)[1]["kind"] for seed in seeds]
        self.assertCountEqual(kinds, ("read", "write", "flush"))
        for kind in kinds:
            with self.subTest(kind=kind):
                self.setUp()
                self.log["kind"] = kind
                cluster = Mock()
                control.compare(cluster, Mock(), dict(selective=SELECTIVE, kind=kind, marks={}))
                cluster.record_fault.assert_any_call(SELECTIVE, True, (kind,))
                op = tuple(control.KINDS).index(kind)
                common = [(t, k) for t, k in self.device[SELECTIVE] if t < ns(23)]
                self.device[SELECTIVE] = common+[(ns(t), op) for t in range(23, 32)]
                self.assertEqual(self.failed(), set())
                self.device[SELECTIVE] = common+[(ns(t), op) for t in range(23, 25)]
                self.assertEqual(self.failed(), {"DET-003"})

    def test_the_incident_outlives_every_controller(self):
        # A controller that comes back without memory, and one that comes back with an old placement.
        self.replace(60, 61, role="c2", slow="none")
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        self.replace(60, 61, role="c2", epoch=-1)
        self.assertEqual(self.failed(), {"CTL-001"})
        # A successor that starts the hysteresis again, or ends it early.
        self.setUp()
        self.replace(72, 73, slow="none")
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        self.log["rounds"][-1]["views"].popitem()
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        self.replace(END-.6, END, role="c3", epoch=1)
        self.assertEqual(self.failed(), {"CTL-001"})

    def test_a_successor_continues_the_same_alert(self):
        def change(t, **fields):
            row = next(row for row in self.alerts if row["ns"] == ns(t))
            row.update(fields)
            return row
        change(63, wire="another event")
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        change(94, ns=ns(75))
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        change(68, status=503)
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        change(94)["payload"]["observed_p99_seconds"] = 0
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        self.alerts.append(alert(60, "d5", "firing", 503, "e"))
        self.assertEqual(self.failed(), {"DET-003", "CTL-001"})

    def test_clients_do_not_notice_the_loss_of_a_controller(self):
        def spoil(op, beginning, end, share):
            rows = [row for row in self.log["requests"] if row["op"] == op and ns(beginning) <= row["invoke"] < ns(end)]
            for row in rows[:int(len(rows)*share)]:
                row.update(status="info", code="TIMEOUT", definite=False, version=None)
        spoil("get", 62, 70, .08)
        self.assertEqual(self.failed(), set())
        spoil("get", 62, 70, .2)
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        spoil("put", 82, 100, 1)
        self.assertEqual(self.failed(), {"CTL-001"})
        self.setUp()
        next(row for row in self.log["requests"] if row["op"] == "get" and row["invoke"] > ns(65))["value_hash"] = "1"
        self.assertEqual(self.failed(), {"CTL-001"})
        self.assertIn("history", self.result["CTL-001"]["error"])


if __name__ == "__main__":
    unittest.main()
