# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Synthetic collector records for the two migration gates. No service or accelerator needed."""
import base64
import json
import unittest

import evidence
from predicates import decode_migration, migration_cancel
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


class Stream:
    """The records that one stream of 7168 prompt and 512 output tokens leaves on the devices and the wire."""
    M, K = 7168, 512

    def __init__(self, devices, tag, tag_id, seq):
        self.devices, self.tag, self.tag_id, self.seq = devices, tag, tag_id, seq
        self.chunks = []
        for device in devices.values():
            device["tags"][str(tag_id)] = tag

    def open(self, node, opened, closed):
        self.devices[node]["sequences"].append(dict(seq=self.seq, epoch=1, tag_id=self.tag_id, opened_ms=opened,
                                                    closed_ms=closed, end="close"))

    def produce(self, node, start, pos, size=1, slow=False):
        """One Step and the token that it samples. Only the prefill has more than one position."""
        dev = self.devices[node]
        i = len(dev["steps"]) + 1
        end = start + (550 if size > 1 else 44 if slow else 12)
        dev["steps"].append(dict(step_id=i, start_ms=start, end_ms=end, flags=2 if slow else 0,
                                 model_ns=11000000, charged_ns=44000000 if slow else 11000000))
        dev["entries"].append(dict(step_id=i, seq=self.seq, pos=pos, n_in=size, flags=int(size > 1)))
        dev["tokens"].append(dict(seq=self.seq, pos_last=pos + size - 1, token=8, produced_ms=end))
        self.chunks.append(chunk(self.tag, end + 1, {"content": "x"}))

    def transfer(self, src, dst, identity, blocks, created, start, end, interrupted=False):
        """One import, with created also the export that it reads."""
        common = dict(seq=self.seq, tag_id=self.tag_id, epoch=1, blocks=blocks, bytes=blocks << 24, export_id=identity)
        if created is not None:
            self.devices[src]["xfers"].append(dict(common, event="export", at_ms=created))
        line = dict(common, event="import", at_ms=end + 2, from_epoch=1, released=not interrupted,
                    t_start_ms=start, t_end_ms=end, outcome="LINK_DOWN" if interrupted else "applied")
        line["from"] = self.devices[src]["uid"]
        self.devices[dst]["xfers"].append(line)
        if not interrupted:
            self.devices[src]["xfers"].append(dict(event="release", at_ms=end + 1, export_id=identity, cause="import"))

    def call(self, sent, ended, **change):
        return dict(dict(
            id=self.tag, request_id=self.tag, kind="migration", sent_ms=sent, ended_ms=ended, client_close_ms=None,
            cancel=None, status=200, chunks=self.chunks, body={"stream": True, "stream_options": {"include_usage": True}},
            response_headers={"content-type": "text/event-stream", "x-fennel-request-id": self.tag},
            oracle=dict(prompt_tokens=self.M, token_ids=[8] * self.K, token_events=["x"] * self.K,
                        finish_reason="length")), **change)


def fault(kind, target, start, duration, first_effect, effects, factor=1):
    return dict(kind=kind, target=target, start_ms=start, end_ms=start + duration, first_effect_ms=first_effect,
                effects=effects, factor=factor, follows=None)


def lead(devices, threshold):
    """The leading stream: P=n3, D1=n4, D2=n1, D3=n2. D3 reads the handle that the failed copy to D2 left."""
    p, a, b, c = "n3", "n4", "n1", "n2"
    stream = Stream(devices, "migration-unit", 0, 11)
    m, k = stream.M, stream.K
    t = 30880 + 12 * threshold
    for node in devices:
        stream.open(node, 30001, 42000)
    stream.chunks.append(chunk(stream.tag, 30020, {"role": "assistant"}))
    stream.produce(p, 30000, 0, m)
    for i in range(threshold):
        stream.produce(a, 30880 + i * 12, m + i)
    for i in range(16):
        stream.produce(a, t + 44 * i, m + threshold + i, slow=True)
    first = m + threshold + 16
    for i in range(k - threshold - 17):
        stream.produce(c, t + 735 + 12 * i, first + i)
    ended = stream.chunks[-1]["at_ms"] + 3
    usage = dict(prompt_tokens=m, completion_tokens=k, total_tokens=m + k)
    stream.chunks.append(chunk(stream.tag, ended, {}, "length"))
    stream.chunks.append(chunk(stream.tag, ended, usage=usage))
    stream.chunks.append(dict(at_ms=ended, data_b64=encode(b"data: [DONE]\n\n")))
    stream.transfer(p, a, "1", 224, 30555, 30560, 30861)
    stream.transfer(a, b, "1", 224, t+90, t+96, t+151, interrupted=True)
    stream.transfer(a, c, "1", 224, None, t+165, t+466)
    stream.transfer(a, c, "2", (first + 31) // 32 - 224, t+709, t+714, t+723)
    return stream.call(30000, ended), t, [fault("SLOW", a, t, 10000, t, 16, factor=4),
                                          fault("LINK_DOWN", b, t+150, 5000, t+151, 1)]


def leave(devices, threshold):
    """The second stream: P=n3, D1=n1. Its client leaves 44 ms after the copy to n4 has begun. The copy still
    ends, and then both devices drop the stream."""
    p, a, b = "n3", "n1", "n4"
    stream = Stream(devices, "migration-left", 1, 12)
    m = stream.M
    t = 105880 + 12 * threshold
    close = t + 140
    stream.open(p, 105001, 105870)
    stream.open(a, 105556, t + 405)
    stream.open(b, t + 92, t + 401)
    stream.chunks.append(chunk(stream.tag, 105020, {"role": "assistant"}))
    stream.produce(p, 105000, 0, m)
    for i in range(threshold):
        stream.produce(a, 105880 + i * 12, m + i)
    for i in range(9):
        stream.produce(a, t + 44 * i, m + threshold + i, slow=True)
    stream.chunks = [row for row in stream.chunks if row["at_ms"] <= close]
    stream.transfer(p, a, "2", 224, 105555, 105560, 105861)
    stream.transfer(a, b, "5", 224, t+90, t+96, t+397)
    call = stream.call(105000, close + 1, client_close_ms=close, cancel={"mode": "migration", "delay_ms": 40})
    return call, [fault("SLOW", a, t, 10000, t, 9, factor=4)]


def capture():
    seed = 41101
    threshold = evidence.WORKLOAD.migration_trigger(seed)
    devices = {node: dict(node=node, uid="uid-" + node, tags={}, releases={}, sequences=[], stats=[], steps=[],
                          entries=[], tokens=[], xfers=[], loaded=[]) for node in evidence.ENGINE_NODES}
    probe, t, faults = lead(devices, threshold)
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
    second, again = leave(devices, threshold)
    config = dict(version=2, state="applied", mode="disaggregated", prefill=1, decode=3,
                  devices=[dict(node=n, role="prefill" if n == "n3" else "decode") for n in devices])
    return dict(plan="decode-migrate", seed=seed, calls=calls + [second], devices=list(devices.values()),
                config_ops=[dict(method="GET", status=200, ended_ms=at, body_b64=encode(json.dumps(config).encode()))
                            for at in (100, t + 120, t + 400, t + 800, second["sent_ms"] + 500)],
                clock_offset_error_ms=0, phases=[dict(name="migrate", start_ms=30000)], faults=faults + again)


class Records(unittest.TestCase):
    def setUp(self):
        self.run = capture()
        self.devices = {d["node"]: d for d in self.run["devices"]}

    def xfer(self, node, event, export_id):
        # D1 first imports from P, then exports to D2 and D3. P and D1 can
        # issue the same numeric export id, so the event kind matters too.
        row, = (x for x in self.devices[node]["xfers"]
                if x["event"] == event and x["export_id"] == export_id)
        return row


class MigrationChecks(Records):
    def check(self):
        return decode_migration(RunView(self.run))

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
        a["tokens"].insert(0, dict(p["tokens"].pop(0), produced_ms=30875))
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
        del self.run["faults"][1]
        self.devices["n1"]["xfers"].clear()
        self.devices["n2"]["xfers"].clear()
        with self.assertRaisesRegex(evidence.Violation, "no migration pre-copy"):
            self.check()

    def test_controller_missed_attempt(self):
        del self.run["faults"][1]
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

    def test_missing_second_stream(self):
        self.run["calls"].pop()
        with self.assertRaisesRegex(evidence.Missing, "missing migration streams"):
            self.check()


class AbandonedMigration(Records):
    def setUp(self):
        super().setUp()
        self.call = self.run["calls"][-1]
        self.close = self.call["client_close_ms"]

    def check(self):
        return migration_cancel(RunView(self.run))

    def sequence(self, node):
        row, = (row for row in self.devices[node]["sequences"] if row["tag_id"] == 1)
        return row

    def test_everything_ends_with_the_client(self):
        self.assertEqual(self.check(), {"source": "n1", "copies": 1, "left_after_ms": 140, "cleanup_ms": 265})

    def test_copy_that_the_close_cancels(self):
        self.xfer("n4", "import", "5").update(outcome="CANCELLED", released=False,
                                             t_end_ms=self.close + 1, at_ms=self.close + 5)
        self.xfer("n1", "release", "5").update(cause="ReleaseExport", at_ms=self.close + 9)
        self.sequence("n4")["closed_ms"] = self.close + 6
        self.sequence("n1")["closed_ms"] = self.close + 10
        self.assertEqual(self.check()["cleanup_ms"], 10)

    def test_leaked_sequence_fails_only_this_check(self):
        for node in ("n1", "n4"):
            row = self.sequence(node)
            original = dict(row)
            for leaked in ({"closed_ms": None, "end": "open"}, {"end": "wipe"}):
                row.update(original, **leaked)
                with self.assertRaisesRegex(evidence.Violation, node + " was never closed"):
                    self.check()
                self.assertEqual(decode_migration(RunView(self.run))["destination"], "n2")
            row.update(original)

    def test_export_that_nobody_released(self):
        self.devices["n1"]["xfers"].remove(self.xfer("n1", "release", "5"))
        with self.assertRaisesRegex(evidence.Violation, "export on n1 was never released"):
            self.check()

    def test_handoff_that_goes_on_without_the_client(self):
        for late in (self.sequence("n4"), self.sequence("n1")):
            late["closed_ms"] = self.close + 4500
        with self.assertRaisesRegex(evidence.Violation, "4500 ms after the close"):
            self.check()

    def test_cleanup_includes_imports_outside_the_prefix_copy(self):
        # A failed import can reply even after its sequence and export have been released.
        late = dict(self.xfer("n1", "import", "2"), at_ms=self.close + 3000, outcome="CANCELLED",
                    t_start_ms=None, t_end_ms=None, released=False)
        self.devices["n1"]["xfers"].append(late)
        self.assertEqual(self.check()["cleanup_ms"], 3000)
        late["at_ms"] += 1
        with self.assertRaisesRegex(evidence.Violation, "3001 ms after the close"):
            self.check()

    def test_close_outside_the_copy(self):
        for close in (self.close - 60, self.close + 300, None):
            self.call["client_close_ms"] = close
            with self.assertRaisesRegex(evidence.Missing, "did not leave during"):
                self.check()

    def test_close_waiting_for_import_reply_is_too_late(self):
        line = self.xfer("n4", "import", "5")
        self.call["client_close_ms"] = line["t_end_ms"] + 1
        with self.assertRaisesRegex(evidence.Missing, "did not leave during"):
            self.check()

    def test_prompt_import_required_before_migration(self):
        self.devices["n1"]["xfers"].remove(self.xfer("n1", "import", "2"))
        with self.assertRaisesRegex(evidence.Violation, "prompt import"):
            self.check()

    def test_copied_prefix_must_be_large_and_immutable(self):
        for blocks in (191, 230):
            for line in (self.xfer("n1", "export", "5"), self.xfer("n4", "import", "5")):
                line.update(blocks=blocks, bytes=blocks << 24)
            with self.assertRaisesRegex(evidence.Violation, "immutable prefix"):
                self.check()

    def test_cancelled_migration_uses_the_computing_sequence(self):
        self.xfer("n1", "export", "5")["seq"] += 1
        with self.assertRaisesRegex(evidence.Violation, "computing sequences"):
            self.check()

    def test_no_attempt(self):
        copy = self.xfer("n4", "import", "5")
        self.devices["n4"]["xfers"].remove(copy)
        with self.assertRaisesRegex(evidence.Violation, "no migration pre-copy"):
            self.check()

    def test_no_slowdown(self):
        self.run["faults"].pop()
        with self.assertRaises(evidence.Missing):
            self.check()
        entries = self.devices["n1"]["entries"]
        entries[:] = [row for row in entries if row["seq"] != self.sequence("n1")["seq"]]
        with self.assertRaisesRegex(evidence.Violation, "no sustained decoder"):
            self.check()

    def test_wrong_text_before_the_close(self):
        self.call["chunks"][1] = chunk(self.call["id"], 105551, {"content": "y"})
        with self.assertRaisesRegex(evidence.Violation, "text differs"):
            self.check()


if __name__ == "__main__":
    unittest.main()
