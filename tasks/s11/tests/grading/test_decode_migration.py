# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic collector records for the migration gate. No service or accelerator needed."""
import base64
import json
import unittest

import evidence
from predicates import decode_migration
from timeline import RunView


def encode(value):
    return base64.b64encode(value).decode("ascii")


def chunk(tag, at, delta=None, finish=None, usage=None):
    choices = [] if usage is not None else [dict(index=0, delta=delta, finish_reason=finish)]
    obj = dict(id="chatcmpl-" + tag, object="chat.completion.chunk", model="sim-7b-v1",
               created=30, choices=choices)
    if usage is not None:
        obj["usage"] = usage
    return dict(at_ms=at, data_b64=encode(("data: " + json.dumps(obj) + "\n\n").encode()))


def capture():
    """P=n3, D1=n4, D2=n1, D3=n2. Reuse the failed prefix handle on D3."""
    seed, tag, m, k = 41101, "migration-unit", 7168, 512
    p, a, b, c = ("n3", "n4", "n1", "n2")
    threshold = evidence.WORKLOAD.migration_trigger(seed)
    t = 30880 + 12 * threshold
    devices = {}
    for node in evidence.ENGINE_NODES:
        devices[node] = dict(node=node, uid="uid-" + node, tags={"0": tag}, releases={},
                             sequences=[dict(seq=11, epoch=1, tag_id=0)],
                             stats=[], steps=[], entries=[], tokens=[], xfers=[], loaded=[])
    chunks = [chunk(tag, 30020, {"role": "assistant"})]

    def produce(node, start, pos, size=1, slow=False):
        dev = devices[node]
        i = len(dev["steps"]) + 1
        end = start + (550 if node == p else 44 if slow else 12)
        dev["steps"].append(dict(step_id=i, start_ms=start, end_ms=end, flags=2 if slow else 0,
                                 model_ns=11000000, charged_ns=44000000 if slow else 11000000))
        dev["entries"].append(dict(step_id=i, seq=11, pos=pos, n_in=size, flags=int(node == p)))
        dev["tokens"].append(dict(seq=11, pos_last=pos + size - 1, token=8, produced_ms=end))
        chunks.append(chunk(tag, end + 1, {"content": "x"}))

    produce(p, 30000, 0, m)
    for i in range(threshold):
        produce(a, 30880 + i * 12, m + i)
    for i in range(16):
        produce(a, t + 44 * i, m + threshold + i, slow=True)
    first = m + threshold + 16
    for i in range(k - threshold - 17):
        produce(c, t + 735 + 12 * i, first + i)
    ended = chunks[-1]["at_ms"] + 3
    usage = dict(prompt_tokens=m, completion_tokens=k, total_tokens=m+k)
    chunks.append(chunk(tag, ended, {}, "length"))
    chunks.append(chunk(tag, ended, usage=usage))
    chunks.append(dict(at_ms=ended, data_b64=encode(b"data: [DONE]\n\n")))

    def transfer(src, dst, identity, blocks, created, start, end, interrupted=False):
        common = dict(seq=11, tag_id=0, epoch=1, blocks=blocks, bytes=blocks << 24, export_id=identity)
        if created is not None:
            devices[src]["xfers"].append(dict(common, event="export", at_ms=created))
        line = dict(common, event="import", at_ms=end + 2, from_epoch=1, released=not interrupted,
                    t_start_ms=start, t_end_ms=end, outcome="LINK_DOWN" if interrupted else "applied")
        line["from"] = devices[src]["uid"]
        devices[dst]["xfers"].append(line)
        if not interrupted:
            devices[src]["xfers"].append(dict(event="release", at_ms=end + 1, export_id=identity, cause="import"))

    transfer(p, a, "1", 224, 30555, 30560, 30861)
    transfer(a, b, "1", 224, t+90, t+96, t+151, interrupted=True)
    transfer(a, c, "1", 224, None, t+165, t+466)
    transfer(a, c, "2", (first + 31) // 32 - 224, t+709, t+714, t+723)
    probe = dict(id=tag, request_id=tag, kind="migration", sent_ms=30000, ended_ms=ended,
                 client_close_ms=None, status=200, chunks=chunks, body={"stream": True, "stream_options": {"include_usage": True}},
                 response_headers={"content-type": "text/event-stream", "x-fennel-request-id": tag},
                 oracle=dict(prompt_tokens=m, token_ids=[8]*k, token_events=["x"]*k, finish_reason="length"))
    calls = [probe]
    for i in range(80):
        rid = "recovery-" + str(i)
        at = 75000 + i * 250
        wire = [chunk(rid, at + 1, {"role": "assistant"}), chunk(rid, at + 20, {"content": "x"}),
                chunk(rid, at + 21, {}, "length")]
        body = dict(stream=True, max_tokens=1)
        if i % 2:
            body["stream_options"] = dict(include_usage=True)
            wire.append(chunk(rid, at + 22, usage=dict(prompt_tokens=10, completion_tokens=1, total_tokens=11)))
        wire.append(dict(at_ms=at + 23, data_b64=encode(b"data: [DONE]\n\n")))
        calls.append(dict(probe, id=rid, request_id=rid, kind="trace", sent_ms=at, ended_ms=at + 24,
                          body=body, chunks=wire, response_headers={"content-type": "text/event-stream",
                                                                  "x-fennel-request-id": rid},
                          oracle=dict(prompt_tokens=10, token_ids=[8], token_events=["x"], finish_reason="length")))
    config = dict(version=2, state="applied", mode="disaggregated", prefill=1, decode=3,
                  devices=[dict(node=n, role="prefill" if n == p else "decode") for n in devices])
    return dict(plan="decode-migrate", seed=seed, calls=calls, devices=list(devices.values()),
                config_ops=[dict(method="GET", status=200, ended_ms=at, body_b64=encode(json.dumps(config).encode()))
                            for at in (100, t + 120, t + 400, t + 800)],
                clock_offset_error_ms=0, phases=[dict(name="migrate", start_ms=30000)],
                faults=[dict(kind="SLOW", target=a, start_ms=t, end_ms=t+10000, effects=16, factor=4, first_effect_ms=t),
                        dict(kind="LINK_DOWN", target=b, start_ms=t+150, end_ms=t+5150, effects=1, first_effect_ms=t+151)])


class MigrationChecks(unittest.TestCase):
    def setUp(self):
        self.run = capture()
        self.devices = {d["node"]: d for d in self.run["devices"]}

    def check(self):
        return decode_migration(None, RunView(self.run))

    def xfer(self, node, event, export_id):
        # D1 first imports from P, then exports to D2 and D3. P and D1 can
        # issue the same numeric export id, so the event kind matters too.
        row, = (x for x in self.devices[node]["xfers"]
                if x["event"] == event and x["export_id"] == export_id)
        return row

    def test_reused_handle_and_permuted_roles(self):
        result = self.check()
        self.assertEqual(result["destination"], "n2")
        self.assertGreater(result["overlap_tokens"], 0)

    def test_last_prompt_position_on_decoder(self):
        # The migration path must preserve both existing P→D handoff geometries.
        p, a = self.devices["n3"], self.devices["n4"]
        p["entries"][0].update(n_in=7167, flags=3)
        a["steps"].insert(0, dict(step_id=0, start_ms=30863, end_ms=30875, flags=0,
                                  model_ns=12000000, charged_ns=12000000))
        a["entries"].insert(0, dict(step_id=0, seq=11, pos=7167, n_in=1, flags=1))
        a["tokens"].insert(0, dict(p["tokens"].pop(), produced_ms=30875))
        self.run["calls"][0]["chunks"][1]["at_ms"] = 30876
        self.assertEqual(self.check()["source"], "n4")

    def test_new_handle_after_failure(self):
        src = self.devices["n4"]["xfers"]
        prefix = self.xfer("n4", "export", "1")
        failed_at = self.xfer("n1", "import", "1")["at_ms"]
        self.xfer("n4", "release", "1")["export_id"] = "3"
        self.xfer("n2", "import", "1")["export_id"] = "3"
        src.append(dict(event="release", export_id="1", at_ms=failed_at + 1, cause="ReleaseExport"))
        src.append(dict(prefix, export_id="3", at_ms=failed_at + 2))
        src.sort(key=lambda x: x["at_ms"])
        self.assertEqual(self.check()["destination"], "n2")

    def test_recovery_json_is_not_a_stream(self):
        call = self.run["calls"][1]
        doc = {"choices": [{"message": {"content": "x"}, "finish_reason": "length"}],
               "usage": {"prompt_tokens": 10, "completion_tokens": 1, "total_tokens": 11}}
        call.update(response_headers={"content-type": "application/json"}, chunks=[],
                    body_b64=encode(json.dumps(doc).encode()))
        with self.assertRaisesRegex(evidence.Violation, "expected a stream"):
            self.check()

    def test_usage_before_finish(self):
        wire = self.run["calls"][0]["chunks"]
        wire[-3], wire[-2] = wire[-2], wire[-3]
        with self.assertRaisesRegex(evidence.Violation, "usage in order"):
            self.check()

    def test_transient_role_swap(self):
        op = self.run["config_ops"][2]
        doc = json.loads(evidence.b64(op["body_b64"]))
        doc["devices"][0]["role"], doc["devices"][2]["role"] = "prefill", "decode"
        op["body_b64"] = encode(json.dumps(doc).encode())
        with self.assertRaisesRegex(evidence.Violation, "configuration changed"):
            self.check()

    def test_transient_version_change(self):
        op = self.run["config_ops"][2]
        doc = json.loads(evidence.b64(op["body_b64"]))
        op["body_b64"] = encode(json.dumps(dict(doc, version=3)).encode())
        with self.assertRaisesRegex(evidence.Violation, "configuration changed"):
            self.check()

    def test_no_inflight_configuration(self):
        del self.run["config_ops"][1:]
        with self.assertRaises(evidence.Missing):
            self.check()

    def test_absent_migration(self):
        self.run["faults"].pop()
        self.devices["n1"]["xfers"].clear()
        self.devices["n2"]["xfers"].clear()
        with self.assertRaisesRegex(evidence.Violation, "no migration pre-copy"):
            self.check()

    def test_controller_missed_attempt(self):
        self.run["faults"].pop()
        with self.assertRaises(evidence.Missing):
            self.check()

    def test_ineffective_fault_is_inconclusive(self):
        self.run["faults"][1]["effects"] = 0
        with self.assertRaises(evidence.Missing):
            self.check()

    def test_cut_before_transfer(self):
        self.xfer("n1", "import", "1")["t_start_ms"] = None
        with self.assertRaises(evidence.Violation):
            self.check()

    def test_wrong_destination_epoch(self):
        self.xfer("n2", "import", "1")["from_epoch"] += 1
        with self.assertRaises(evidence.Violation):
            self.check()

    def test_pre_mirrored_prefix(self):
        self.xfer("n4", "export", "1")["at_ms"] = self.run["faults"][0]["start_ms"] - 10
        with self.assertRaisesRegex(evidence.Violation, "mirrored before SLOW"):
            self.check()

    def test_no_concurrent_generation(self):
        prefix = self.xfer("n2", "import", "1")
        prefix["t_start_ms"] = prefix["t_end_ms"] - 1
        with self.assertRaises(evidence.Violation):
            self.check()

    def test_tail_off_by_one(self):
        for line in (self.xfer("n4", "export", "2"), self.xfer("n2", "import", "2")):
            line["blocks"] += 1
            line["bytes"] += 16 << 20
        with self.assertRaisesRegex(evidence.Violation, "wrong tail cut"):
            self.check()

    def test_hidden_replay(self):
        dev = self.devices["n4"]
        dev["entries"].append(dict(dev["entries"][-1], flags=3))
        with self.assertRaises(evidence.Violation):
            self.check()

    def delay_destination(self, delay):
        dev = self.devices["n2"]
        for step, token in zip(dev["steps"], dev["tokens"]):
            step["start_ms"] += delay
            step["end_ms"] += delay
            token["produced_ms"] += delay
        probe = self.run["calls"][0]
        for event in probe["chunks"][-len(dev["tokens"]) - 3:]:
            event["at_ms"] += delay
        probe["ended_ms"] += delay

    def test_slow_but_ordered_handoff_is_measured(self):
        self.delay_destination(1300)
        result = self.check()
        self.assertEqual(result["handoff_ms"], 2047)
        self.assertEqual(result["migration_device_gap_max_ms"], 1343)
        self.assertEqual(result["migration_sse_gap_max_ms"], 1343)
        self.assertEqual(result["migration_delivery_max_ms"], 1)

    def test_late_delivery_is_measured(self):
        probe = self.run["calls"][0]
        for event in probe["chunks"]:
            event["at_ms"] = probe["ended_ms"]
        self.assertGreater(self.check()["migration_delivery_max_ms"], 150)

    def test_event_before_production_is_invalid_even_if_handoff_is_slow(self):
        self.delay_destination(1300)
        self.run["calls"][0]["chunks"][2]["at_ms"] -= 5
        with self.assertRaisesRegex(evidence.Violation, "before its device production"):
            self.check()

    def test_delayed_release_stays_visible(self):
        release = self.xfer("n4", "release", "2")
        release["at_ms"] = self.run["calls"][0]["ended_ms"] + 3000
        result = self.check()
        self.assertEqual(result["migration_export_lifetime_max_ms"],
                         release["at_ms"] - self.xfer("n4", "export", "2")["at_ms"])

    def test_lost_release(self):
        self.devices["n4"]["xfers"].remove(self.xfer("n4", "release", "2"))
        with self.assertRaises(evidence.Violation):
            self.check()


if __name__ == "__main__":
    unittest.main()
