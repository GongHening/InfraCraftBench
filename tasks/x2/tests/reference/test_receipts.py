# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Reference coordinator tests with no device, network or service processes."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import threading
import unittest
from unittest.mock import Mock, patch

TASK = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(TASK / "solution/app/platform"), str(TASK / "environment/app/hng/python")]

from leader import Leader
from quarry import Error
from quotas import Quotas
from state import State
from storage import Journal

CONFIG = json.loads((TASK / "tests/grading/config.json").read_text())


class Bucket:
    def __init__(self):
        self.offline = threading.Event()
        self.recover = threading.Event()
        self.objects = {}

    def store(self, key, value):
        if not self.recover.is_set():
            self.offline.set()
            raise Error("UNAVAILABLE")
        self.objects[key] = json.loads(value)

    def list(self, prefix):
        for key in self.objects:
            if key.startswith(prefix):
                yield key, "etag", 1

    def get(self, key):
        return self.objects[key]


def coordinator(bucket):
    leader = Leader.__new__(Leader)
    leader.state = State(dict(config=CONFIG), bucket)
    leader.state.read_journals()
    leader.config, leader.lock, leader.turns = CONFIG, threading.Lock(), {}
    leader.journal = Journal(bucket, "writer")
    leader.quotas = Quotas(CONFIG["tenants"], leader.state)
    leader.replicas = Mock(closed=False)
    leader.search = Mock(return_value={"results": []})
    leader.telemetry = Mock()
    leader.generate = Mock(return_value=[
        ("meta", {"model": "m", "template_version": "v1", "retrieval": {"results": []}}),
        ("token", {"text": "ok", "index": 0}),
        ("done", {"usage": {"prompt_tokens": 5, "completion_tokens": 1}})])
    return leader


def query(action):
    return dict(action=action, tenant="delta", key="k", attempt="a", path="/v1/" + action,
                body={"query": "x"} if action == "retrieve" else {"question": "x", "max_tokens": 1},
                session=0, request_id="request", trace=None, deadline=None)


class Receipts(unittest.TestCase):
    def test_success_survives_restart_during_store_outage(self):
        for action in ("retrieve", "answer"):
            with self.subTest(action=action), ThreadPoolExecutor(1) as pool:
                bucket = Bucket()
                first = coordinator(bucket)
                def run(leader, req):
                    if action == "retrieve":
                        reply = leader.retrieve(req)
                        return reply["replay"], reply["body"]
                    head, *events = leader.answer(req)
                    return head[1]["replay"], events
                request = query(action)
                result = pool.submit(run, first, request)
                try:
                    self.assertTrue(bucket.offline.wait(2))
                    with self.assertRaises(TimeoutError):
                        result.result(timeout=.6)
                finally:
                    bucket.recover.set()
                replay, expected = result.result(timeout=2)
                self.assertFalse(replay)
                restarted = coordinator(bucket)
                self.assertEqual(run(restarted, dict(request, attempt="b")), (True, expected))
                restarted.search.assert_not_called()
                restarted.generate.assert_not_called()
                self.assertEqual(len(restarted.state.charged()), 1)
                self.assertEqual(restarted.state.usage_between("delta", 0, 10**12)[action + "_requests"], 1)

    def test_pending_answer_cannot_be_replayed_as_durable(self):
        bucket = Bucket()
        leader = coordinator(bucket)
        request = query("answer")
        try:
            with patch.object(leader.journal, "wait", side_effect=Error("UNAVAILABLE", False)):
                for attempt in ("a", "b"):
                    with self.assertRaises(Error) as refused:
                        list(leader.answer(dict(request, attempt=attempt)))
                    self.assertFalse(refused.exception.definite)
            self.assertEqual(leader.generate.call_count, 1)
        finally:
            bucket.recover.set()

    def test_rejected_answer_never_consumes_last_query_token(self):
        with patch("quotas.time.monotonic", return_value=100):
            leader = coordinator(Bucket())
            for _ in range(7):
                with leader.quotas.admitted("delta", 0):
                    pass
            leader.generate.side_effect = Error("PROMPT_TOO_LONG")
            with self.assertRaisesRegex(Error, "PROMPT_TOO_LONG"):
                list(leader.answer(query("answer")))
            self.assertEqual(leader.quotas.reserved["delta"], 0)
            with leader.quotas.admitted("delta", 0):
                pass
            with self.assertRaisesRegex(Error, "RATE_LIMITED"), leader.quotas.admitted("delta", 0):
                self.fail("empty bucket admitted a request")

    def test_delayed_refusal_does_not_overcredit_after_refill(self):
        with patch("quotas.time.monotonic", return_value=100) as clock:
            quotas = coordinator(Bucket()).quotas
            with self.assertRaisesRegex(Error, "PROMPT_TOO_LONG"), quotas.admitted("delta", 1):
                clock.return_value += 1
                for _ in range(8):
                    with quotas.admitted("delta", 0):
                        pass
                raise Error("PROMPT_TOO_LONG")
            with self.assertRaisesRegex(Error, "RATE_LIMITED"), quotas.admitted("delta", 0):
                self.fail("an old rejection added credit after saturation")
