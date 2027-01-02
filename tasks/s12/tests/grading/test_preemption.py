# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Small, deterministic evidence regressions. No daemon, SDK or deployment is needed."""
import base64
import json
import unittest
from types import SimpleNamespace

from evidence import DEVICES, WORKLOAD, Missing, View, Violation
from performance import measurements
from predicates import _position_count, _recovery_pins, availability, on_demand, slot_preemption


def encoded(value):
    return base64.b64encode(value).decode("ascii")


def fixture():
    # Compress each resident timeline to twelve positions. Plan shape is tested separately.
    devices = {node: dict(tags=[], releases=[], tokens=[], sequences=[], inputs=[], loads=[]) for node in DEVICES}
    run = dict(catalog=[], calls=[], wire=[], devices=devices, faults=[], admin_ops=[], volume_snapshots=[],
               clock_offset_error_ms=1)

    def event(log, at, release, action):
        log["loads"].append(dict(t_ms=at, event=action, kind="adapter", release=release))

    def stream(number, version, node, times, pause=None):
        log = devices[node]
        ref = "guide-%d" % number
        tag = f"tag-{number}-{version}"
        release = f"art-{number}-r{version}"
        n = len(times)
        t, r = len(log["tags"]), len(log["releases"])
        log["tags"].append(tag)
        release_id = str(number * 10 + version)
        log["releases"].append(release_id)
        log["inputs"].append([t, r, 20 + n - 1, 20 + n - 1])
        run["catalog"].append(dict(tenant="birch", name=ref, version=version, release=release, release_id=release_id))
        role = {"name": ref, "version": version, "release": release}
        expected = dict(prompt_tokens=20, finish_reason="length", token_ids=list(range(n)), token_events=["a"] * n)
        run["calls"].append(dict(id=tag, tenant="birch", adapter_ref=ref, request_id=tag, key=None, timeout_ms=30000,
                                 body=dict(adapter=ref, stream=True, max_tokens=n), oracle={"candidates": {release: expected}},
                                 case="resident-stream" if version == 1 else "urgent-stream"))
        seq = str(t * 2 + 1)
        end = times[-1] + 1
        if pause:
            log["sequences"].append([seq, "1", t, r, times[0] - 1, 720770, "close"])
            event(log, 720771, release, "unload")
            event(log, 720943, release, "load_end")
        log["sequences"].append([seq + "b" if pause else seq, "1", t, r,
                                 720944 if pause else times[0] - 1, end, "close"])
        body, chunks = bytearray(), []

        def emit(at, value):
            body.extend(b"data: " + (json.dumps(value).encode() if value else b"[DONE]") + b"\n\n")
            chunks.append([at, len(body)])

        emit(times[0], {"adapter": role, "choices": [{"delta": {"role": "assistant"}}]})
        for index, at in enumerate(times):
            handle = seq + "b" if pause and at >= 720944 else seq
            log["tokens"].append([at, handle, "1", 19 + index, index, t, r])
            emit(at + 1, {"choices": [{"delta": {"content": "a"}}]})
        emit(end, {"choices": [{"delta": {}, "finish_reason": "length"}]})
        emit(end, None)
        headers = {"content-type": "text/event-stream", "x-juniper-request-id": tag,
                   "x-juniper-adapter": ref, "x-juniper-adapter-version": str(version),
                   "x-juniper-adapter-release": release}
        run["wire"].append(dict(logical_id=tag, id=tag, attempt=1, status=200, sent_ms=times[0] - 10,
                                ended_ms=end, body_b64=encoded(body), response_headers=headers, chunks=chunks))
        return release

    for i in range(32):
        node = DEVICES[i % 4]
        ref = "guide-%d" % i
        run["admin_ops"].append(dict(case="switch-latest", kind="alias", sent_ms=720050, ended_ms=720100, status=200,
                                     response_b64=encoded(b'{"version":2,"previous":1}')))
        if i < 4:
            for case, at in [("hold-v1", 703500), ("release-v1", 748000)]:
                kind = "pin" if case == "hold-v1" else "unpin"
                run["admin_ops"].append(dict(case=case, kind=kind, version=1 if kind == "pin" else None,
                                             sent_ms=at, ended_ms=at + 1, tenant="birch", name=ref, status=200))
        pause = 4 <= i < 8
        times = [719900 + 100 * k for k in range(12)]
        if pause:
            times[-3:] = [720950, 721050, 721150]
        release = stream(i, 1, node, times, pause)
        event(devices[node], 706000, release, "load_end")
        if i < 4:
            urgent = stream(i, 2, node, [720840, 720850, 720860, 720870])
            event(devices[node], 720838, urgent, "load_end")
            event(devices[node], 720872, urgent, "unload")
    return View(run, {})


class PreemptionTest(unittest.TestCase):
    def test_plan_and_quotas(self):
        for seed in (11, 23, 37):
            plan = WORKLOAD.plan(seed)
            residents = [c for c in plan["calls"] if c["case"] == "resident-stream"]
            urgent = [c for c in plan["calls"] if c["case"] == "urgent-stream"]
            names = {(c["tenant"], c["adapter_ref"]) for c in residents}
            self.assertEqual(len(names), 32)
            self.assertEqual(len(urgent), 4)
            self.assertTrue(all(c["body"]["max_tokens"] == 1024 and c["full_length"] == 1 for c in residents))
            self.assertTrue(all((c["tenant"], c["adapter_ref"]) in names and c["body"]["max_tokens"] == 4
                                and c["full_length"] == 2 for c in urgent))
            tenants = [o["tenant"] for o in plan["admin"] if o.get("case") == "hold-v1"]
            self.assertEqual(len(tenants), 4)
            self.assertLessEqual(max(tenants.count(t) for t in tenants), 2)

    def test_reopened_prefix_and_complete_gate(self):
        view = fixture()
        self.assertEqual(slot_preemption(view)["resumed_releases"], 4)
        rows = view.tokens["tag-4-1"]
        self.assertEqual(_position_count(rows + rows[:2], "art-4-r1", 20), 12)
        self.assertEqual(_position_count(rows[:7] + rows[8:], "art-4-r1", 20), 7)

    def test_released_pins_never_inflate_the_recovery_budget(self):
        view = fixture()
        self.assertEqual(_recovery_pins(view, "d1", 720000, 740000), {"art-0-r1"})
        # Still resident in this fixture after unpin, but no longer entitled to an extra load.
        self.assertEqual(_recovery_pins(view, "d1", 1104000, 1164000), set())

    def test_cross_handle_stall_despite_smooth_wire(self):
        view = fixture()
        rows = view.tokens["tag-4-1"]
        for i in range(9):
            d, t, *rest = rows[i]
            rows[i] = (d, t - 300, *rest)
        view.wire["tag-4-1"][0]["sent_ms"] -= 300
        first = view.sequences["tag-4-1"][0]
        view.sequences["tag-4-1"][0] = (*first[:4], first[4] - 300, *first[5:])
        detail = slot_preemption(view)
        self.assertEqual(detail["preempt_device_gap_max_ms"], 550)
        self.assertLess(detail["preempt_sse_gap_max_ms"], 550)

    def test_second_role_chunk_on_resume(self):
        view = fixture()
        row = view.wire["tag-4-1"][0]
        raw = base64.b64decode(row["body_b64"])
        row["body_b64"] = encoded(raw.split(b"\n\n", 1)[0] + b"\n\n" + raw)
        with self.assertRaisesRegex(Violation, "SSE frame"):
            slot_preemption(view)

    def test_control_data_hidden_in_role_and_duplicate_attempt(self):
        view = fixture()
        row = view.wire["tag-4-1"][0]
        raw = base64.b64decode(row["body_b64"])
        row["body_b64"] = encoded(raw.replace(b'"choices":', b'"usage": {}, "choices":', 1))
        with self.assertRaisesRegex(Violation, "SSE frame"):
            slot_preemption(view)
        view = fixture()
        view.wire["tag-0-2"].append(dict(view.wire["tag-0-2"][0], attempt=2, id="retry"))
        with self.assertRaisesRegex(Violation, "retried"):
            slot_preemption(view)

    def test_samples_need_matching_live_sequences(self):
        for tag in ("tag-4-1", "tag-0-2"):
            view = fixture()
            view.sequences[tag].pop(0)
            with self.assertRaisesRegex(Violation, "lifetime"):
                slot_preemption(view)
            view = fixture()
            record = view.sequences[tag][0]
            view.sequences[tag][0] = (*record[:-2], None, None)
            with self.assertRaisesRegex(Violation, "lifecycle"):
                slot_preemption(view)
            view = fixture()
            record = view.sequences[tag][0]
            view.sequences[tag].append((record[0], "extra", "2", *record[3:]))
            with self.assertRaisesRegex(Violation, "epoch"):
                slot_preemption(view)

    def test_resume_must_follow_the_short_decode(self):
        view = fixture()
        record = view.sequences["tag-4-1"][-1]
        view.sequences["tag-4-1"][-1] = (*record[:4], 720845, *record[5:])
        with self.assertRaisesRegex(Violation, "resumed"):
            slot_preemption(view)

    def test_duplicate_sample_and_tag_laundering(self):
        view = fixture()
        rows = view.tokens["tag-4-1"]
        rows.insert(2, rows[1])
        with self.assertRaisesRegex(Violation, "duplicate"):
            slot_preemption(view)
        for field, key in [("input_tokens", "tag-4-1"), ("window_inputs", "art-4-r1")]:
            view = fixture()
            getattr(view, field)[key] += 17
            with self.assertRaisesRegex(Violation, "excess Step"):
                slot_preemption(view)

    def test_unfilled_slot_and_short_pin_gap(self):
        view = fixture()
        # Device sampled on time but the first content frame arrived after the barrier.
        view.wire["tag-4-1"][0]["chunks"][1][0] = 720051
        with self.assertRaisesRegex(Violation, "saturation"):
            slot_preemption(view)
        view = fixture()
        view.intervals.spans["d1", "art-0-r1"] = [[706000, 721100], [721101, float("inf")]]
        with self.assertRaisesRegex(Violation, "pin"):
            slot_preemption(view)

    def test_cost_is_separate_from_version_and_send_order(self):
        view = fixture()
        move = next(op for op in view.ops if op["case"] == "switch-latest")
        move["ended_ms"] = 720751
        view.wire["tag-0-2"][0]["ended_ms"] += 1300
        detail = slot_preemption(view)
        self.assertEqual(detail["preempt_cas_max_ms"], 701)
        self.assertEqual(detail["preempt_urgent_max_ms"], 1341)
        move["response_b64"] = encoded(b'{"version":1,"previous":1}')
        with self.assertRaisesRegex(Violation, "CAS"):
            slot_preemption(view)
        move["response_b64"] = encoded(b'{"version":2,"previous":1}')
        move["ended_ms"] = 720831
        with self.assertRaisesRegex(Violation, "before all CAS"):
            slot_preemption(view)

    def test_aggregation_requires_measurements_and_complete_seeds(self):
        seeds = [11, 23, 37]
        rows = {
            "S12-EVI-004": {s: ("PASS", {"preempt_cas_max_ms": s * 100}) for s in seeds},
            "S12-EVI-002": {s: ("PASS", {"pressure_success": s / 100}) for s in seeds},
        }
        self.assertEqual(measurements(rows, seeds), {"preempt_cas_max_ms": 3700, "pressure_success": 0.11})
        del rows["S12-EVI-004"][11]
        rows["S12-EVI-002"][23] = ("PASS", {"pressure_success": float("nan")})
        self.assertEqual(measurements(rows, seeds), {})

    def test_zipf_availability(self):
        zipf = [{"id": f"zipf-{i}", "adapter_ref": "guide" if i else None} for i in range(101)]
        storm = [{"id": f"storm-{i}"} for i in range(64)]
        refused = {f"zipf-{i}" for i in range(1, 6)}
        view = SimpleNamespace(
            phase=lambda phase: zipf if phase == "zipf" else [],
            case=lambda case: storm if case == "storm-cold" else [],
            success=lambda call: call["id"] not in refused,
            definite_capacity=lambda call: call["id"] in refused,
            capacity_error=lambda call, wait: None,
            final=lambda call: SimpleNamespace(status=503, error_code="adapter_capacity"),
        )
        self.assertEqual(on_demand(view)["zipf_success"], 0.95)
        for identifier, message in (("zipf-6", "only 94.0% of the zipf adapter requests"),
                                    ("zipf-0", "zipf base-model requests failed"), ("storm-0", "storm cold requests failed")):
            refused.add(identifier)
            with self.subTest(identifier), self.assertRaisesRegex(Violation, message):
                on_demand(view)
            refused.remove(identifier)
        del zipf[1:]
        with self.assertRaisesRegex(Missing, "no samples"):
            on_demand(view)

    def test_epoch_mapping_uncertainty_cannot_excuse_delivery_before_production(self):
        view = fixture()
        view.run["clock_offset_error_ms"] = 40
        self.assertEqual(slot_preemption(view)["simultaneous_streams"], 32)
        view = fixture()
        view.run["clock_offset_error_ms"] = 40
        # Both frames arrive after send, but the first content precedes the device sample.
        chunks = view.wire["tag-0-2"][0]["chunks"]
        chunks[0][0] = chunks[1][0] = view.tokens["tag-0-2"][0][1] - 1
        with self.assertRaisesRegex(Violation, "noncausal"):
            slot_preemption(view)

    def test_unavailable_is_distinct_from_wrong_output(self):
        view = fixture()
        call = next(c for c in view.run["calls"] if c["id"] == "tag-0-2")
        row = view.wire[call["id"]][0]
        row.update(status=503, body_b64=encoded(b'{"error":{"code":"adapter_capacity"}}'),
                   response_headers={"x-juniper-definite": "true", "retry-after": "1"})
        with self.assertRaisesRegex(Violation, "before a slot wait of 10000 ms"):
            availability(view, [call], "slow-phase")
        row["ended_ms"] = row["sent_ms"] + 10000
        with self.assertRaisesRegex(Violation, "with device work"):
            availability(view, [call], "slow-phase")
        for log in (view.tokens, view.sequences, view.input_tokens):
            log.pop(call["request_id"], None)
        self.assertEqual(availability(view, [call], "slow-phase"), 0)
        with self.assertRaisesRegex(Violation, "only 0.0% of the slow-phase requests"):
            availability(view, [call], "slow-phase", 0.9)
        row["status"] = 404
        view._responses.clear()
        with self.assertRaisesRegex(Violation, "slow-phase request tag-0-2 ended with 404/adapter_capacity"):
            availability(view, [call], "slow-phase", 0.9)


if __name__ == "__main__":
    unittest.main()
