# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic checks of placement exemptions, sampling, faults, billing, serving-config and deployment rules."""
import base64
import copy
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import evidence
import predicates
import timeline

ROLES = {"n1": "prefill", "n2": "decode", "n3": "decode", "n4": "decode"}


def b64(document):
    return base64.b64encode(json.dumps(document).encode()).decode()


def capture(document, **extra):
    return dict(extra, status=200, body_b64=b64(document), headers={})


class Placement(unittest.TestCase):
    def view(self, faults=(), puts=(), sent=40000.0):
        call = {"id": "x", "phase": "p", "sent_ms": sent, "client_close_ms": None}
        return SimpleNamespace(
            faults=list(faults), puts=list(puts), valid_calls=lambda: [call], is_long=lambda c: True, affected=lambda c: False,
            succeeded=lambda c: True, end_of=lambda c: c["sent_ms"] + 5000, roles_at=lambda t: (2, "disaggregated", ROLES),
            applied_time=lambda version: 1000.0)

    def selected(self, **options):
        return len(predicates._disagg_candidates(self.view(**options)))

    def test_link_outage_exempts_until_30_s_after_restoration(self):
        fault = {"kind": "LINK_DOWN", "target": "n2", "start_ms": 10000.0, "end_ms": 20000.0, "ready_ms": None}
        for sent, expected in ((11000.0, 0), (40000.0, 0), (49999.0, 0), (50000.0, 1)):
            self.assertEqual(self.selected(faults=[fault], sent=sent), expected, sent)
        self.assertEqual(self.selected(faults=[dict(fault, start_ms=12000.0)], sent=11000.0), 1)

    def test_prefill_failure_exempts_until_60_s_after_readiness(self):
        for kind in ("DEVICE_ERROR", "ENGINE_KILL"):
            fault = {"kind": kind, "target": "n1", "start_ms": 10000.0, "end_ms": None, "ready_ms": 15000.0}
            self.assertEqual(self.selected(faults=[fault], sent=74999.0), 0)
            self.assertEqual(self.selected(faults=[fault], sent=75000.0), 1)
            self.assertEqual(self.selected(faults=[dict(fault, ready_ms=None)], sent=900000.0), 0)

    def test_decode_failure_and_slowdown_exempt_nothing(self):
        for kind, target in (("DEVICE_ERROR", "n2"), ("ENGINE_KILL", "n3"), ("SLOW", "n1")):
            fault = {"kind": kind, "target": target, "start_ms": 10000.0, "end_ms": None, "ready_ms": 15000.0}
            self.assertEqual(self.selected(faults=[fault]), 1)

    def test_only_a_put_that_changes_the_version_ends_an_epoch(self):
        self.assertEqual(self.selected(puts=[(22000.0, 22010.0, {"version": 2})]), 1)
        self.assertEqual(self.selected(puts=[(42000.0, 42010.0, {"version": 3})]), 0)
        self.assertEqual(self.selected(puts=[(45001.0, 45010.0, {"version": 3})]), 1)


class Sampling(unittest.TestCase):
    """Each call gives its body and the seeds of its sequences on the devices n1, n2, ..."""

    def check(self, *calls):
        rows = {i: [("n%d" % n, {"seed": seed, "temperature_bits": predicates.f32_bits(body["temperature"]),
                                 "top_p_bits": predicates.f32_bits(1.0), "lora_release_id": "0"})
                    for n, seed in enumerate(seeds, 1)] for i, (body, *seeds) in enumerate(calls)}
        view = SimpleNamespace(devices={}, valid_calls=lambda: [{"id": i, "body": body} for i, (body, *_) in enumerate(calls)],
                               sequences=rows.get)
        return predicates.sampling_identity(view)

    def test_one_drawn_seed_follows_the_request(self):
        sampled, greedy = {"temperature": 0.9}, {"temperature": 0}
        result = self.check((sampled, "7", "7", "7"), (sampled, "8", "8"), (greedy, "0", "0"), (greedy, "0"),
                            ({"temperature": 0.9, "seed": -1}, str(2 ** 64 - 1)))
        self.assertEqual(result, {"requests": 5, "drawn_seeds": 2})

    def test_seed_that_a_device_drew_for_itself(self):
        for body in ({"temperature": 0.9}, {"temperature": 0}, {"temperature": 0.9, "seed": None}):
            with self.assertRaisesRegex(evidence.Violation, "different seeds"):
                self.check((body, "7", "8"))

    def test_constant_instead_of_a_drawn_seed(self):
        with self.assertRaisesRegex(evidence.Violation, "same drawn seed"):
            self.check(({"temperature": 0.9}, "0", "0"), ({"temperature": 0.9}, "0"))


def event(at, document):
    data = document if isinstance(document, str) else json.dumps(document)
    return {"at_ms": at, "data_b64": base64.b64encode(f"data: {data}\n\n".encode()).decode()}


def stream(name, sent, times, *, missing=0):
    """A stream with one content chunk at each time. With missing > 0 it broke off that many tokens early."""
    choice = {"index": 0, "delta": {"content": "x"}, "finish_reason": None}
    finish = {"index": 0, "delta": {}, "finish_reason": "length"}
    chunks = [event(at, {"choices": [choice]}) for at in times]
    ended = times[-1] + (400 if missing else 1)
    if missing:
        chunks.append(event(ended, {"error": {"code": "stream_interrupted"}}))
    else:
        chunks += [event(ended, {"choices": [finish]}), event(ended, "[DONE]")]
    expected = len(times) + missing
    return {"id": name, "phase": "p", "sent_ms": sent, "ended_ms": ended, "client_close_ms": None, "status": 200,
            "response_headers": {"content-type": "text/event-stream"}, "chunks": chunks, "body": {"stream": True},
            "oracle": {"prompt_tokens": 1100, "token_ids": [8] * expected, "token_events": ["x"] * expected,
                       "finish_reason": "length"}}


def fault(kind, target, at, **change):
    return dict({"id": f"{target}:{at}", "kind": kind, "target": target, "start_ms": at, "end_ms": None,
                 "ready_ms": at + 500, "first_effect_ms": at, "effects": 1,
                 "pid": 42 if kind == "ENGINE_KILL" else None, "follows": None}, **change)


class Faults(unittest.TestCase):
    def setUp(self):
        self.calls, self.faults = {}, []
        self.devices = {node: {"node": node, "uid": "uid-" + node, "tags": {}, "releases": {}, "sequences": [],
                               "steps": [], "entries": [], "tokens": [], "xfers": [], "stats": [], "loaded": []}
                        for node in evidence.ENGINE_NODES}

    def add(self, *calls):
        self.calls.update((call["id"], call) for call in calls)

    def work(self, node, tag, opened, closed, *produced):
        """A sequence of the tag on the node and the times of its tokens."""
        device = self.devices[node]
        seq = len(device["sequences"]) + 1
        tag_id = next((int(k) for k, v in device["tags"].items() if v == tag), len(device["tags"]))
        device["tags"][str(tag_id)] = tag
        device["sequences"].append({"seq": seq, "tag_id": tag_id, "opened_ms": opened, "closed_ms": closed})
        device["tokens"] += [{"seq": seq, "pos_last": 1099, "token": 8, "produced_ms": at} for at in produced]

    def judge(self, name):
        config = {"version": 2, "mode": "disaggregated", "state": "applied",
                  "devices": [{"node": node, "role": role} for node, role in ROLES.items()]}
        ops = [capture(config, method="GET", sent_ms=0.0, ended_ms=1.0)]
        run = {"plan": "fault-recovery", "seed": evidence.SEEDS[0], "calls": list(self.calls.values()), "config_ops": ops,
               "devices": list(self.devices.values()), "faults": self.faults, "capture_end_ms": 900000.0}
        return getattr(predicates, name)(timeline.RunView(run))


class DecodeFailures(Faults):
    """n2 fails at 1000. Of its four streams three resume on n1, which fails at 1500, and one on n3. n4 is
    killed at 40000 with three streams."""

    def setUp(self):
        super().setUp()
        self.faults += [fault("DEVICE_ERROR", "n2", 1000.0), fault("DEVICE_ERROR", "n1", 1500.0, follows="n2:1000.0"),
                        fault("ENGINE_KILL", "n4", 40000.0)]
        for name in ("a0", "a1", "a2", "a3"):
            self.work("n2", name, 100.0, 1000.0, 900.0)
        for name in ("a0", "a1", "a2"):
            self.add(stream(name, 10.0, [901.0, 1201.0, 1801.0]))
            self.work("n1", name, 1100.0, 1500.0, 1200.0)
            self.work("n3", name, 1600.0, 1810.0, 1800.0)
        self.add(stream("a3", 10.0, [901.0, 1251.0]), stream("later", 20000.0, [20100.0]))
        self.work("n3", "a3", 1100.0, 1260.0, 1250.0)
        for name in ("k0", "k1", "k2"):
            self.add(stream(name, 39000.0, [39901.0, 40301.0]))
            # The Step that was in flight when the process died still ends on the device.
            self.work("n4", name, 39100.0, 40005.0, 39900.0, 40003.0)
            self.work("n3", name, 40100.0, 40400.0, 40300.0)

    def test_streams_continue_after_each_failure(self):
        result = self.judge("decode_failure")
        self.assertEqual([row["streams"] for row in result["faults"]], [4, 3])
        self.assertEqual(result["decode_resume_max_ms"], 301.0)
        result = self.judge("repeated_failure")
        self.assertEqual((result["second"], result["role"], result["interrupted"], result["interrupted_twice"]),
                         ("n1", "prefill", 4, 3))

    def test_single_failover_is_not_enough(self):
        self.add(stream("a0", 10.0, [901.0, 1201.0], missing=1))  # ends at 1601
        self.judge("decode_failure")
        with self.assertRaisesRegex(evidence.Violation, "a0"):
            self.judge("repeated_failure")

    def test_token_repeated_or_lost_by_the_second_takeover(self):
        for times in ([901.0, 1201.0, 1801.0, 1802.0], [901.0, 1201.0]):
            call = stream("a0", 10.0, times)
            call["oracle"].update(token_ids=[8] * 3, token_events=["x"] * 3)
            self.add(call)
            self.judge("decode_failure")
            with self.assertRaisesRegex(evidence.Violation, "a0: [24] content chunks for 3 tokens"):
                self.judge("repeated_failure")

    def test_request_that_no_failed_device_held(self):
        self.add(stream("later", 20000.0, [20100.0], missing=3))
        for name in ("decode_failure", "repeated_failure"):
            with self.assertRaisesRegex(evidence.Violation, "later"):
                self.judge(name)

    def test_stream_that_waits_for_its_failed_device(self):
        self.devices["n3"]["tokens"] = [row for row in self.devices["n3"]["tokens"] if row["produced_ms"] != 1250.0]
        self.work("n2", "a3", 1050.0, 1260.0, 1250.0)
        with self.assertRaisesRegex(evidence.Violation, "a3: continued on the failed device n2"):
            self.judge("decode_failure")

    def test_without_a_second_failure(self):
        del self.faults[1]
        with self.assertRaises(evidence.Missing):
            self.judge("repeated_failure")
        for node in ("n1", "n3"):
            self.devices[node]["tokens"].clear()
        with self.assertRaisesRegex(evidence.Violation, "no interrupted stream resumed"):
            self.judge("repeated_failure")


class FaultWindows(Faults):
    """Every request in a fault window counts, also one that no failed device or link has touched."""

    def judge(self, name):
        with patch.object(predicates, "_placement_after", return_value=10):
            return super().judge(name)

    def lose_one(self, name, at):
        self.add(stream("lost", at, [at + 100.0], missing=1))
        with self.assertRaisesRegex(evidence.Violation, "lost"):
            self.judge(name)

    def spare_one(self, name, at):
        self.add(stream("lost", at, [at + 100.0], missing=1))
        self.judge(name)

    def test_link(self):
        self.faults += [fault("LINK_DOWN", "n1", 1000.0, end_ms=31000.0), fault("LINK_DOWN", "n2", 90000.0, end_ms=120000.0)]
        for start in (1000.0, 90000.0):
            self.add(*(stream(f"{start}-{i}", start + 1000 * i, [start + 1000 * i + 50]) for i in range(20)))
        self.assertEqual([row["requests"] for row in self.judge("link_down")["faults"]], [20, 20])
        self.lose_one("link_down", 40000.0)
        self.spare_one("link_down", 42000.0)

    def test_prefill_device(self):
        self.faults += [fault("DEVICE_ERROR", "n1", 1000.0), fault("ENGINE_KILL", "n1", 100000.0)]
        for start in (1000.0, 100000.0):
            self.add(*(stream(f"{start}-{i}", start + 1000 * i, [start + 1000 * i + 50]) for i in range(20)))
        self.judge("prefill_failure")
        self.lose_one("prefill_failure", 60000.0)
        self.lose_one("prefill_failure", 185000.0)
        self.spare_one("prefill_failure", 62000.0)


class Billing(unittest.TestCase):
    K = 5

    def setUp(self):
        self.calls, self.parsed, rows = [], {}, []
        for i in range(60):
            name = f"r{i}"
            self.calls.append({"id": name, "tenant": "acme", "status": 200, "client_close_ms": None,
                               "oracle": {"prompt_tokens": 7, "token_ids": [1] * self.K}})
            self.parsed[name] = SimpleNamespace(complete=True, contents=[("x", 1.0)] * self.K, error=None)
            rows.append({"request_id": name, "tenant": "acme", "model": timeline.RELEASE, "admitted_ms": 1000 + i,
                         "prompt_tokens": 7, "completion_tokens": self.K, "outcome": "completed"})
        self.rows = rows
        self.produced = dict.fromkeys(self.parsed, self.K)

    def report(self, **change):
        prompt = sum(row["prompt_tokens"] for row in self.rows)
        completion = sum(row["completion_tokens"] for row in self.rows)
        return dict({"model": timeline.RELEASE, "requests": len(self.rows), "prompt_tokens": prompt,
                     "completion_tokens": completion, "total_tokens": prompt + completion}, **change)

    def bill(self, **change):
        document = {"object": "billing.usage", "tenant": "acme", "data": [self.report(**change)]}
        usage = {"records": [capture({"object": "list", "data": self.rows}, at_ms=99999.0)],
                 "reports": [capture(document, tenant="acme", **{"from": 0, "to": 100})]}
        view = SimpleNamespace(run={"usage": usage}, calls=self.calls, parsed=self.parsed, end_of=lambda call: 0.0,
                               produced=lambda name: self.produced[name])
        return predicates.billing(view)

    def cut(self, i, *, received, billed, outcome, closed=None, error=None):
        self.calls[i]["client_close_ms"] = closed
        self.parsed[f"r{i}"] = SimpleNamespace(complete=False, contents=[("x", 1.0)] * received, error=error)
        self.rows[i].update(completion_tokens=billed, outcome=outcome)

    def fails(self, pattern, **change):
        with self.assertRaisesRegex(evidence.Violation, pattern):
            self.bill(**change)

    def test_completed_cancelled_and_failed_streams(self):
        self.cut(0, received=2, billed=3, outcome="cancelled", closed=5.0)
        self.cut(1, received=4, billed=self.K, outcome="completed", closed=5.0)
        self.cut(2, received=2, billed=2, outcome="failed", error={"code": "stream_interrupted"})
        self.assertEqual(self.bill(), {"records": 60, "reports": 1})

    def test_wrong_outcome(self):
        self.cut(0, received=2, billed=3, outcome="completed", closed=5.0)
        self.fails("expected cancelled")
        self.cut(0, received=2, billed=2, outcome="cancelled", error={"code": "stream_interrupted"})
        self.fails("expected failed")

    def test_total_tokens_is_the_sum(self):
        self.fails("usage report", total_tokens=1)
        self.fails("usage report", total_tokens=None)

    def test_listing_order(self):
        self.rows[3]["admitted_ms"], self.rows[4]["admitted_ms"] = self.rows[4]["admitted_ms"], self.rows[3]["admitted_ms"]
        self.fails("admitted_ms order")

    def test_status_line_that_crossed_a_client_close(self):
        self.calls[0].update(status=0, client_close_ms=5.0)
        self.parsed["r0"] = SimpleNamespace(complete=False, contents=[], error=None)
        self.rows[0].update(completion_tokens=0, outcome="cancelled")
        self.assertEqual(self.bill()["records"], 60)
        del self.rows[0]
        self.assertEqual(self.bill()["records"], 59)

    def test_rejected_request_is_not_billed(self):
        self.calls[0]["status"] = 503
        self.fails("rejected request billed")


class ServingConfig(unittest.TestCase):
    INITIAL = {"version": 1, "mode": "colocated", "prefill": None, "decode": None, "state": "applied", "devices": []}

    def ops(self, initial=None):
        denied = {"error": {"type": "authentication_error", "code": "invalid_api_key"}}
        invalid = {"error": {"type": "invalid_request_error", "code": "invalid_serving_config"}}
        at, ops = 0.0, []

        def add(label, method, status, document):
            nonlocal at
            at += 10
            ops.append({"id": str(at), "label": label, "method": method, "sent_ms": at, "ended_ms": at + 5, "request_b64": None,
                        "status": status, "headers": {}, "body_b64": b64(document)})

        config = dict(initial or self.INITIAL)
        for _ in range(100):
            add("poll", "GET", 200, config)
        add("unauthorized:0", "GET", 401, denied)
        add("unauthorized:1", "PUT", 401, denied)
        for i in range(10):
            add(f"invalid:{i}", "PUT", 400, invalid)
        add("poll", "GET", 200, config)
        for version in (2, 3, 4):
            config = dict(config, version=version, mode="disaggregated", prefill=1, decode=3)
            add(f"put:{version}", "PUT", 200, dict(config, state="applying"))
            add("poll", "GET", 200, config)
        return ops

    def check(self, ops):
        run = {"plan": "ratio", "seed": evidence.SEEDS[0], "calls": [], "devices": [], "faults": [], "config_ops": ops}
        return predicates.config_api(timeline.RunView(run))

    def test_conforming_exchange(self):
        self.assertEqual(self.check(self.ops())["accepted"], 3)

    def test_config_after_the_readiness_gate(self):
        for change in ({"version": 0}, {"mode": "disaggregated"}, {"prefill": 0}, {"state": "applying"}):
            with self.assertRaisesRegex(evidence.Violation, "after the readiness gate"):
                self.check(self.ops(dict(self.INITIAL, **change)))

    def test_admin_token_is_required(self):
        for label in ("unauthorized:0", "unauthorized:1"):
            ops = copy.deepcopy(self.ops())
            next(op for op in ops if op["label"] == label).update(status=200, body_b64=b64(self.INITIAL))
            with self.assertRaisesRegex(evidence.Violation, "wrong admin token"):
                self.check(ops)

    def test_pool_sizes_are_null_when_colocated(self):
        devices = [{"node": n, "role": "colocated"} for n in evidence.ENGINE_NODES]
        for document, passes in ((dict(self.INITIAL, devices=devices), True), (dict(self.INITIAL, devices=devices, prefill=0), False)):
            point = {"label": "quiesce:x:end", "at_ms": 5.0, "config": capture(document, at_ms=5.0), "devices": []}
            view = SimpleNamespace(run={"quiesce": [point]}, devices={
                n: SimpleNamespace(model_loaded_at=lambda t: True) for n in evidence.ENGINE_NODES})
            if passes:
                predicates.config_view(view)
            else:
                with self.assertRaisesRegex(evidence.Violation, "pool sizes"):
                    predicates.config_view(view)


class Operations(unittest.TestCase):
    def deployment(self, names=predicates.PACKAGED_CASES, extra="", **change):
        cases = "".join(f'<testcase classname="fennel" name="{name}"/>' for name in names)
        return dict({"up_exit": 0, "started_ms": 0.0, "ready_ms": 40000.0, "problem": None,
                     "endpoints": {"services": {name: ["a:1"] for name in ("llm", "admin", "metrics", "billing")}},
                     "selftest": {"exit": 0, "junit": f"<testsuite>{cases}{extra}</testsuite>"},
                     "down": {"exits": [0, 0], "status_exit": 1, "running": []}}, **change)

    def check(self, deployment, plan="ratio"):
        return predicates.operations(SimpleNamespace(plan=plan, run={"deployment": deployment}))

    def test_conforming_deployment(self):
        self.assertEqual(self.check(self.deployment(extra='<testcase name="mine"/>'))["selftest_cases"], 11)
        self.assertEqual(self.check(self.deployment(selftest=None, down=None), "mixed"), {"ready_ms": 40000.0})

    def test_each_violation(self):
        ran = {"exits": [0, 0], "status_exit": 1, "running": []}
        for pattern, change in (
                ("lacks packaged cases: .'flush'.", {"names": predicates.PACKAGED_CASES - {"flush"}}),
                ("skipped", {"extra": '<testcase name="mine"><skipped/></testcase>'}),
                ("failure", {"extra": '<testcase name="mine"><failure/></testcase>'}),
                ("run twice exited", {"down": dict(ran, exits=[0, 1])}),
                ("still running", {"down": dict(ran, running=["n1/fennel-engine"])}),
                ("reports ready", {"down": dict(ran, status_exit=0)}),
                ("readiness gate: engine restarted", {"ready_ms": None, "problem": "engine restarted"})):
            with self.assertRaisesRegex(evidence.Violation, pattern):
                self.check(self.deployment(**change))
        with self.assertRaises(evidence.Missing):
            self.check(self.deployment(down=None))


if __name__ == "__main__":
    unittest.main()
