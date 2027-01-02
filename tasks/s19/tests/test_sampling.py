# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Exercise API polling and transport reconstruction without a cluster."""
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, patch

import capture_case
import single_host  # Exposes the evaluator modules used by the grading process.
from checks_core import _queued_job
from checks_pipeline import inflight_bound, payload_shapes
from evidence import Failure, Missing, NS
from evaluator.test_payload_windows import trace


class TaggedTransfers(unittest.TestCase):
    def test_tag_and_group_arguments(self):
        from instrumentation.sitecustomize import transport_identity
        group = SimpleNamespace(group_name="control")
        dist = Mock(group=SimpleNamespace(WORLD=SimpleNamespace(group_name="default")))
        dist.get_global_rank.return_value = 3
        self.assertEqual(transport_identity(dist, "send", (2,), {}), (2, "default", 0))
        self.assertEqual(transport_identity(dist, "isend", (2, group, 7), {}), (2, "control", 7))
        self.assertEqual(transport_identity(dist, "recv", (), dict(src=2, group=group, tag=7)), (2, "control", 7))
        self.assertEqual(transport_identity(dist, "recv", (), dict(group_src=0, group=group)), (3, "control", 0))

    def reconstructed(self, *, early_metadata=False, mismatched=False, local=False):
        e = trace()
        case, = e.cases.return_value
        case.update(kind="local" if local else "pipeline", job_id="job")
        hooks = e.jsonl.return_value
        for message in e.p2p.return_value:
            for side in ("src", "dst"):
                row = hooks[message[side + "_hook"]]
                row.update(tag=5, shape=message["shape"], dtype=message["dtype"], rendezvous_id="g")
                if local:
                    row["contiguous"] = True
        # Hook positions 2 and 3 carry the first forward payload. Only the
        # receive order of the independent four-byte message varies.
        hooks.insert(2, dict(hooks[2], tag=7, bytes=4, shape=[1]))
        hooks.insert(3 if early_metadata else 5, dict(hooks[4], tag=8 if mismatched else 7, bytes=4, shape=[1]))
        for ind, row in enumerate(hooks):
            row["clock_ns"] = ind
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            info = capture_case.records(SimpleNamespace(hooks=hooks, commits=[]), case, root, str)
            case.update(info)
            self.assertIsNone(single_host.Admission(root).lines("p2pLine", "p2p.jsonl"))
            e.p2p.return_value = [json.loads(line) for line in (root / "p2p.jsonl").read_text().splitlines()]
        return e, case

    def test_tagged_metadata_never_displaces_payload(self):
        for early in (True, False):
            for local in (True, False):
                with self.subTest(early=early, local=local):
                    e, case = self.reconstructed(early_metadata=early, local=local)
                    self.assertTrue(case["p2p_observer"]["complete"])
                    self.assertIn("2 link-steps", payload_shapes(e, 1))
                    self.assertIn("2 link-steps", inflight_bound(e, 1))

    def test_wrong_tag_does_not_pair_even_if_sizes_match(self):
        e, case = self.reconstructed(early_metadata=True, mismatched=True)
        self.assertFalse(case["p2p_observer"]["complete"])
        with self.assertRaises(Missing):
            payload_shapes(e, 1)


class QueuePolling(unittest.TestCase):
    def sample(self, delay, *, get_ns=0, immediate=False):
        job = "j-123456789abc"
        clock = [0]
        requested = False

        def response(state, status=200):
            return {"at_ns": clock[0], "body": {"job_id": job, "state": state, "attempt": 0}, "status": status}

        def http(path, method="GET", **kwargs):
            nonlocal requested
            if path == "/v1/jobs":
                if method == "POST":
                    return response("PENDING", 201)
                return {"body": {"jobs": [{"job_id": "current"}, {"job_id": job}]}}
            if method == "POST":
                requested = True
                return response("CANCELLED" if immediate else "PENDING")
            if not requested:
                return response("PENDING")
            clock[0] += get_ns
            return response("PENDING" if clock[0] < delay else "CANCELLED")

        def wait(seconds):
            clock[0] += round(seconds * NS)

        cluster = Mock(http=http)
        cluster.oversized_submit.return_value = {"status": 413, "body": {"error": {"code": "INVALID_SPEC"}}}
        with patch.object(capture_case.time, "monotonic_ns", side_effect=lambda: clock[0]), \
                patch.object(capture_case.time, "sleep", side_effect=wait):
            rows = capture_case.queued_job(cluster, {})
        _queued_job({"id": "healthy", "job_id": "current", "queued": rows})
        return rows["cancelled"]["at_ns"]

    def test_async_cancel(self):
        for delay in (NS // 2, 2 * NS):
            with self.subTest(delay=delay):
                self.assertEqual(self.sample(delay), delay)

    def test_late_cancel(self):
        with self.assertRaises(Failure):
            self.sample(3 * NS)

    def test_terminal_post_and_slow_status(self):
        self.assertEqual(self.sample(0, get_ns=5 * NS // 2, immediate=True), 5 * NS // 2)
        with self.assertRaises(Failure):
            self.sample(NS // 2, immediate=True)
        with self.assertRaises(Missing):
            self.sample(0, get_ns=5 * NS // 2)

    def test_uncertain_poll_is_not_a_pass(self):
        with self.assertRaises(Missing):
            self.sample(2 * NS + 1)
