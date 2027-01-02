# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The checks of one load trial, over synthetic records of a deployment that meets every requirement."""
import copy
import json
from pathlib import Path
import runpy
import tempfile
import unittest

DRIVER = runpy.run_path(str(Path(__file__).with_name("driver.py")))
score, scenario = DRIVER["score"], DRIVER["scenario"]
from runtime import CONTROLS, CREDENTIALS, DATA, EVENT  # noqa: E402  (driver.py puts evaluator/ on the path)

SECOND = 1_000_000_000
ORIGIN = 1000
TARGET, RESTARTED, SOURCE, DESTINATION = "d1", "d2", "d3", "d4"
ONSET, FAULT_END = scenario.ONSET, scenario.ONSET+75
END = FAULT_END+scenario.POST
KEYS = [f"kv/{index:064x}" for index in range(40)]


def ns(t):
    return ORIGIN*SECOND+int(t*SECOND)


def key_tag(key):
    value = 14695981039346656037
    for byte in key.encode():
        value = ((value^byte)*1099511628211)&0xffffffffffffffff
    return value


class Trial:
    """Records of a sustained incident: detected after 4 s, isolated one second later."""
    detected, isolated = ONSET+4, ONSET+5

    def __init__(self):
        self.device = {role:[] for role in DATA}
        for role in DATA:
            for step in range(END*2+2):
                t = step/2
                slow = role == TARGET and ONSET <= t < FAULT_END
                for op, delay in enumerate((80, 80, 250)):
                    length = (delay if slow else 1)*1_000_000+1000
                    self.device[role].append([ns(t+op*.1), ns(t+op*.1)+length, op, delay if slow else 0])
        self.events = []
        for index in range(END*200):
            op = "put" if index >= scenario.SWEEP*200 and index % 20 == 19 else "get"
            due = ns(0)+index*5_000_000
            self.events.append(dict(id=index, op=op, key=KEYS[index % len(KEYS)], scheduled=due, invoke=due,
                                    **{"return":due+2_000_000}, status="ok", code=None))
        self.witness = []
        for t in range(END+1):
            for role in DATA:
                # 200 reads per second, by five nodes or by four.
                count = 40 if t < self.isolated else 50 if role != TARGET else 0
                self.witness += [dict(kind="ingress", path="/internal/get", node=role, ns=ns(t+.05+i*.018)) for i in range(count)]
        self.witness += [dict(kind="repair", src=SOURCE, dst=DESTINATION, ns=ns(ONSET+8+i*.1), bytes=1 << 20) for i in range(65)]
        alert = dict(schema="s1-alert-v1", event_id="e1", cluster_id="trial", node=TARGET, event="node_slow", state="firing",
                     device=f"virtual-{TARGET}", reason="disk_latency", observed_p99_seconds=.25)
        resolved = dict(alert, event_id="e2", state="resolved")
        self.witness += [dict(kind="alert", status=status, payload=payload, wire=json.dumps(payload), ns=ns(t))
                         for status, payload, t in ((503, alert, self.detected+.41), (204, alert, self.detected+1.5),
                                                    (204, resolved, FAULT_END+13))]
        self.topology = [dict(role=role, action="start", ns=ns(-5), pid=100+i, address=role) for i, role in enumerate(DATA)]
        self.topology += [dict(role=TARGET, action="delay-on", ns=ns(ONSET)), dict(role=TARGET, action="delay-off", ns=ns(FAULT_END))]
        self.probes = [self.sample(t) for t in range(END+1)]
        self.files = {
            "repair.json": dict(start=ns(ONSET+8), end=ns(ONSET+15), status=200, result={"status":"ok"}),
            "repair-verification.json": [dict(status="ok", version="1", expected_version="1", value_hash="h", expected_hash="h")]*68,
            "retained.json": [dict(status="ok", version="1", value_hash="h", expected_hash="h")]*512,
        }

    def metrics(self, role, now):
        lines = []
        for op, name in enumerate(score.OPERATIONS):
            took = [(end-start)/1e9 for start, end, kind, _ in self.device[role] if kind == op and end <= now]
            label = f'node="{role}",device="virtual-{role}",op="{name}"'
            for edge in ("0.001","0.005","0.01","0.05","0.1","0.5","1","5","+Inf"):
                lines.append(f's1_disk_latency_seconds_bucket{{{label},le="{edge}"}} {sum(x <= float(edge) for x in took)}')
            lines += [f"s1_disk_latency_seconds_count{{{label}}} {len(took)}", f"s1_disk_latency_seconds_sum{{{label}}} {sum(took):.6f}"]
        reads = sum(row["kind"] == "ingress" and row["node"] == role and row["ns"] <= now for row in self.witness)
        moved = {side:sum(row["bytes"] for row in self.witness if row["kind"] == "repair" and row[end] == role and row["ns"] <= now)
                 for side, end in (("sent","src"),("received","dst"))}
        lines.append(f's1_backend_reads_total{{node="{role}"}} {reads}')
        lines += [f's1_repair_bytes_total{{node="{role}",direction="{side}"}} {n}' for side, n in moved.items()]
        return "\n".join(lines)

    def sample(self, t):
        now = ns(t+.4)
        # The metrics matter where a check subtracts two samples; elsewhere they only have to grow.
        slow, moved = t >= self.detected and t < FAULT_END+13, t >= self.isolated
        routes = []
        for number in range(16):
            replicas = [DATA[(number+i) % 5] for i in range(3)]
            leader = next(r for r in replicas if not moved or r != TARGET)
            routes.append(dict(shard=number, leader=leader, replicas=replicas, epoch="1"))
        nodes = dict(cluster_id="trial", nodes=[dict(id=role, health="isolated" if slow and role == TARGET else "ok",
                     reachable=True, leaders=[r["shard"] for r in routes if r["leader"] == role]) for role in DATA])
        answers = {role:{"/metrics":self.metrics(role, now), "/healthz":{"ready":True}} for role in DATA}
        answers.update({role:{"/admin/v1/nodes":nodes, "/admin/v1/routes":routes} for role in CONTROLS})
        return dict(second=t, canary_ns=1, roles={role:dict(ns=now, observations={
            path:dict(status=200, payload=payload) for path, payload in rows.items()}) for role, rows in answers.items()})


class TrialTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.good = Trial()

    def setUp(self):
        self.trial = copy.copy(self.good)
        for name in ("files", "topology", "witness"):
            setattr(self.trial, name, copy.deepcopy(getattr(self.good, name)))

    def answers(self, t, role):
        """The answers of one participant in one second, private to this test."""
        probes = self.trial.probes = list(self.trial.probes)
        probes[t] = copy.deepcopy(probes[t])
        return probes[t]["roles"][role]["observations"]

    def failed(self, prepare=None):
        """The checks that do not pass."""
        trial = self.trial
        with tempfile.TemporaryDirectory() as folder:
            raw = Path(folder)/"trial"
            raw.mkdir()
            (raw/"witness.log").write_text("\n".join(map(json.dumps, trial.witness)))
            for name, value in trial.files.items():
                (raw/name).write_text(json.dumps(value))
            for index, role in enumerate(DATA):
                with (raw/f"{role}.device.bin").open("wb") as stream:
                    for number, (start, finish, op, delay) in enumerate(trial.device[role]):
                        key = key_tag(KEYS[number % len(KEYS)]) if op == 0 else 0
                        stream.write(EVENT.pack(start, finish, 1, op, delay, 2 if op == 0 else 0, 7, 0, 0, key))
                        stream.write(CREDENTIALS.pack(100+index, 0, 0))
            if prepare:
                prepare(raw)
            self.result = score.main(raw, "sustained", TARGET, RESTARTED, SOURCE, DESTINATION, ORIGIN, FAULT_END, END,
                                     trial.events, trial.probes, trial.topology)
        return {code for code, row in self.result.items() if row.get("pass") is not True}

    def test_a_compliant_trial_passes_every_check(self):
        self.assertEqual(self.failed(), set(), self.result if hasattr(self, "result") else None)

    def test_missing_records_cost_only_the_checks_that_need_them(self):
        def without(*names):
            return lambda raw: [(raw/name).unlink() for name in names]
        self.assertEqual(self.failed(without("repair.json")), {"RPR-001"})
        self.assertEqual(self.failed(without("retained.json")), {"ISO-001"})
        self.assertEqual(self.failed(without("d5.device.bin")), {"OBS-001", "DET-001", "HDG-001"})
        self.assertEqual(self.failed(without("witness.log")),
                         {"OBS-001", "ISO-001", "HDG-001", "RPR-001", "ALR-001", "ALR-002", "RPR-002"})

    def test_an_unanswered_poll_costs_only_the_checks_of_that_interface(self):
        self.answers(100, "d5")["/metrics"] = dict(error="timed out")
        self.assertEqual(self.failed(), {"OBS-001"})
        self.setUp()
        self.answers(self.trial.isolated, "c2")["/admin/v1/routes"] = dict(error="timed out")
        self.assertEqual(self.failed(), {"ISO-001"})
        self.assertGreaterEqual(self.result["HDG-001"]["observation"]["recovery_s"],
                                self.trial.isolated+2.4-ONSET)

    def test_counts_must_describe_the_calls_and_reads_that_took_place(self):
        for series, message in (("s1_backend_reads_total", "backend reads"), ('op="write"', "reported and observed")):
            with self.subTest(series=series):
                self.trial.probes = self.good.probes
                for t in range(ONSET-1, END+1):
                    answer = self.answers(t, "d3")["/metrics"]
                    lines = []
                    for line in answer["payload"].splitlines():
                        name, value = line.rsplit(" ", 1)
                        lines.append(f"{name} {float(value)*3 if series in name else value}")
                    answer["payload"] = "\n".join(lines)
                self.assertEqual(self.failed(), {"OBS-001"})
                self.assertIn(message, self.result["OBS-001"]["error"])

    def test_values_must_come_from_the_data_nodes(self):
        self.trial.witness = [row for number, row in enumerate(self.trial.witness)
                              if row["kind"] != "ingress" or row["ns"] < ns(ONSET) or number % 4 == 0]
        self.assertEqual(self.failed(), {"HDG-001"})
        self.assertIn("without a backend read", self.result["HDG-001"]["error"])

    def test_drain_starts_at_the_observed_agreement(self):
        agreed = self.trial.isolated+.4
        self.trial.witness.append(dict(kind="ingress", path="/internal/get", node=TARGET, ns=ns(agreed+.99)))
        self.assertEqual(self.failed(), set())
        self.trial.witness[-1]["ns"] = ns(agreed+1.01)
        self.assertEqual(self.failed(), {"ISO-001"})

    def test_recovery_needs_agreement_then_an_affected_read(self):
        for t in range(self.trial.isolated, FAULT_END):
            routes = self.answers(t, "c3")["/admin/v1/routes"]
            routes["payload"] = [dict(route, epoch="2") for route in routes["payload"]]
        self.assertEqual(self.failed(), {"HDG-001", "ISO-001"})
        self.assertIn("converge", self.result["HDG-001"]["error"])
        self.setUp()
        settled = ns(self.trial.isolated+1.4)
        self.trial.events = copy.deepcopy(self.good.events)
        affected = [row for row in self.trial.events if row["op"] == "get" and
                    settled <= row["scheduled"] < ns(FAULT_END) and key_tag(row["key"]) % 16 % 5 in (0, 3, 4)]
        for row in affected:
            row.update(status="info", code="TIMEOUT")
        self.assertEqual(self.failed(), {"HDG-001"})
        self.assertIn("affected-shard", self.result["HDG-001"]["error"])
        affected[-1].update(status="ok", code=None)
        self.assertEqual(self.failed(), set())
        observed = self.result["HDG-001"]["observation"]
        self.assertEqual(observed["recovery_s"], (affected[-1]["return"]-ns(ONSET))/SECOND)
        self.assertEqual(observed["device_amplification"], 1)
        reads = observed["device_reads"]["incident"]
        self.assertGreater(reads["per_successful_get"], reads["per_scheduled_get"])

    def test_resolution_must_arrive_by_the_scheduled_load_end(self):
        self.trial.witness[-1]["ns"] = ns(END)
        self.assertEqual(self.failed(), set())
        self.trial.witness[-1]["ns"] += 1
        self.assertEqual(self.failed(), {"ALR-001"})

    def test_device_amplification_is_relative_to_the_healthy_rate(self):
        self.assertEqual(self.failed(), set())
        good = self.result["HDG-001"]["observation"]
        self.assertEqual(good["device_amplification"], 1)
        self.assertEqual(good["device_reads"]["baseline"]["total"], 550)
        self.assertEqual(good["device_reads"]["incident"]["total"], 750)
        self.assertGreater(good["device_reads"]["incident"]["on_written_keys"], 0)
        # Fewer reads in both periods can still mean a larger relative increase.
        self.trial.device = copy.deepcopy(self.good.device)
        for role in DATA:
            self.trial.device[role] = [row for row in self.trial.device[role]
                                       if row[2] != 0 or row[0] % SECOND == 0 or
                                       (row[0] >= ns(ONSET) and role == TARGET)]
        self.assertNotIn("HDG-001", self.failed())
        smaller = self.result["HDG-001"]["observation"]
        self.assertEqual(smaller["device_reads"]["baseline"]["total"], 275)
        self.assertEqual(smaller["device_reads"]["incident"]["total"], 450)
        self.assertAlmostEqual(smaller["device_amplification"], 1.2)

    def test_views_must_agree_at_the_end(self):
        answer = self.answers(FAULT_END-1, "c3")["/admin/v1/routes"]
        answer["payload"] = [dict(route, epoch="2") for route in answer["payload"]]
        self.assertEqual(self.failed(), {"ISO-001"})

    def test_alert_event_id_is_a_nonempty_string(self):
        for value in (1, ""):
            for row in self.trial.witness:
                if row["kind"] == "alert" and row["payload"]["state"] == "firing":
                    row["payload"]["event_id"] = value
                    row["wire"] = json.dumps(row["payload"])
            with self.subTest(event_id=value):
                self.assertEqual(self.failed(), {"ALR-001"})

    def test_malformed_answers_are_failures_and_stay_local(self):
        for row in self.trial.witness:
            if row["kind"] == "alert":
                row["payload"] = None
        self.assertEqual(self.failed(), {"ALR-001", "ALR-002"})
        self.assertIs(self.result["ALR-001"]["pass"], False)


if __name__ == "__main__":
    unittest.main()
