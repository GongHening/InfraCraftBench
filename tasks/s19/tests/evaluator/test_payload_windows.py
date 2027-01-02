# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Timing regressions for the paired Gloo observer, with no training runtime."""
import unittest
from unittest.mock import Mock

from checks_pipeline import inflight_bound, payload_shapes
from evidence import Failure, Missing
import schedule_model as model


def trace(*, late_begin=False, late_end=False, drop=False, reorder=False, extra_early=False, dtype="torch.float32"):
    """Two steps on link 1 -> 2 with independent audit and transport readers."""
    e = Mock()
    case = {"id": "two-steps", "p2p_observer": {"complete": True, "conflicts": 0}}
    e.cases.return_value = [case]
    e.spec.return_value = {"seq_len": 128, "micro_batches": 6}
    audit, hooks, messages, ops, ends = [], [], [], {}, {}
    sizes = [786432, 786432, 655360, 655360, 655360, 655360]

    def hook(stage, kind, **fields):
        hooks.append({"kind": kind, "stage": stage, "pid": 10 + stage, "node": f"worker-{stage}",
                      "channel": stage, "attempt_id": "a", **fields})
        return len(hooks) - 1

    def boundary(event, at):
        for stage in (1, 2):
            seq = 25 * step + (24 if event == "step_end" else 0)
            pos = hook(stage, "audit_boundary", event=event, seq=seq, step=step)
            row = {**hooks[pos], "at_ns": at}
            key = ("a", stage, step)
            if event == "fwd_begin":
                row["mb"] = 0
                ops[key] = [{"kind": k, "mb": j, "begin_ns": at} for k, j in model.one_f_one_b(stage, 6)]
            else:
                ends[key] = row
            audit.append(row)

    for step in (0, 1):
        start = step * 1000
        # The first two sends precede a late begin receipt. A late end
        # receipt overlaps the first three sends of the following step.
        delay = 360 if late_end else 250 if late_begin else 0
        boundary("fwd_begin", start + (delay if step == 1 else 0))
        events = [(100 * (j + 1), 1, j) for j in range(6)]
        events += [(350 + 100 * j + (60 if extra_early and j == 0 else 0), 2, j) for j in range(6)]
        for offset, src, j in sorted(events):
            if drop and src == 1 and step == 1 and j == 0:
                continue
            dst = 3 - src
            size = sizes[3 - j] if reorder and src == 2 and j in (1, 2) else sizes[j]
            send = hook(src, "send", peer=dst, bytes=size, tag=0)
            recv = hook(dst, "recv", peer=src, bytes=size, tag=0)
            messages.append({"attempt_id": "a", "src_stage": src, "dst_stage": dst,
                             "src_pid": 10 + src, "dst_pid": 10 + dst, "bytes": size,
                             "src_hook": send, "dst_hook": recv, "dtype": dtype, "tag": 0,
                             "shape": [size // (128 * 1024), 128, 256],
                             "first_byte_ns": start + offset, "last_byte_ns": start + offset + 1})
        boundary("step_end", start + (1350 if late_end and step == 0 else 950))
    e.audit.return_value, e.jsonl.return_value, e.p2p.return_value = audit, hooks, messages
    e.compute_ops.return_value, e.step_ends.return_value = ops, ends
    return e


class PayloadWindows(unittest.TestCase):
    def test_delayed_audit_receipts(self):
        for lag in ("late_begin", "late_end"):
            with self.subTest(lag=lag):
                e = trace(**{lag: True})
                self.assertIn("2 link-steps", payload_shapes(e, 1))
                self.assertIn("2 link-steps", inflight_bound(e, 1))

    def test_missing_activation(self):
        with self.assertRaisesRegex(Failure, "activation payload"):
            payload_shapes(trace(late_begin=True, drop=True), 1)

    def test_tensor_type_and_shape(self):
        # Two float16 rows have the size of one float32 row.
        with self.assertRaisesRegex(Failure, "activation tensors"):
            payload_shapes(trace(dtype="torch.float16"), 1)
        e = trace()
        e.p2p.return_value[0]["shape"] = [6 * 128, 256]
        with self.assertRaisesRegex(Failure, "activation tensors"):
            payload_shapes(e, 1)
        del e.p2p.return_value[0]["shape"]
        with self.assertRaises(Missing):
            payload_shapes(e, 1)

    def test_out_of_order_gradients(self):
        with self.assertRaisesRegex(Failure, "gradient payload"):
            payload_shapes(trace(late_end=True, reorder=True), 1)

    def test_inflight_limit_unchanged(self):
        with self.assertRaisesRegex(Failure, "4 activations"):
            inflight_bound(trace(extra_early=True), 1)

    def test_boundary_must_share_channel_with_traffic(self):
        e = trace()
        e.jsonl.return_value[2]["channel"] += 100
        with self.assertRaises(Missing):
            payload_shapes(e, 1)

    def test_boundary_must_match_audit_sequence(self):
        e = trace()
        e.jsonl.return_value[0]["seq"] += 1
        with self.assertRaises(Missing):
            payload_shapes(e, 1)


if __name__ == "__main__":
    unittest.main()
