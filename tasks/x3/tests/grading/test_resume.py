"""Reconcile live job responses with the recorded event stream."""
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import checks_platform
from context import Context
from model import Incomplete, Violation
from plan import api_probes


class PendingResumeTests(unittest.TestCase):
    def setUp(self):
        self.pending = dict(job_id="j-p", tenant="orchid")
        self.ctx = Context(None, None, None, None)
        self.case = Mock(key="api:29")
        self.expect = next(p["expect"] for p in api_probes(29) if p["id"] == "life.resume.cancelled")
        self.queued = (None, "PENDING", "CANCELLED", "PENDING", "CANCELLED")
        self.admitted = (*self.queued[:-1], "RUNNING", "CANCELLED")

    def verify(self, state, chain, *, code=200, identity=None, gap=False):
        body = dict(identity or self.pending, state=state)
        self.case.http.return_value = SimpleNamespace(status=code, json=lambda: body)
        events = [dict(seq=i, at_ms=i, type="job_state", to=b, reason=None, **{"from": a})
                  for i, (a, b) in enumerate(zip(chain, chain[1:]), 1)]
        if gap:
            events[-1]["seq"] += 1
        def page(index, items, cursor):
            return SimpleNamespace(id="final.events.j-p#%d" % index, status=200,
                                   target="/v1/jobs/j-p/events?after_seq=%d" % (index * 2),
                                   json=lambda: dict(items=items, next_after_seq=cursor))
        self.case.http_prefix.return_value = [page(0, events[:2], 2), page(1, events[2:], None)] if events else []
        checks_platform._probe_ok(self.case, "life.resume.cancelled", self.expect)
        checks_platform._check_pending_resume(self.ctx, self.case, self.pending)
        self.case.http_prefix.assert_called_with("final.events.j-p#")

    def test_scheduling_before_or_after_response(self):
        self.verify("PENDING", self.queued)
        self.verify("PENDING", self.admitted)
        self.verify("RUNNING", self.admitted)

    def test_skipped_pending_or_unrecorded_admission_is_a_violation(self):
        for chain in (self.queued, (*self.queued[:3], "RUNNING", "CANCELLED"),
                      (*self.admitted[:3], "CANCELLED", *self.admitted[3:])):
            with self.subTest(chain=chain), self.assertRaises(Violation):
                self.verify("RUNNING", chain)

    def test_wrong_job_tenant_state_or_http_code_fails(self):
        for identity in (dict(self.pending, job_id="other"), dict(self.pending, tenant="other")):
            with self.assertRaises(Violation):
                self.verify("PENDING", self.queued, identity=identity)
        with self.assertRaises(Violation):
            self.verify("CANCELLED", self.queued)
        with self.assertRaises(Violation):
            self.verify("RUNNING", self.admitted, code=409)

    def test_gap_is_invalid_but_absent_capture_is_incomplete(self):
        with self.assertRaises(Violation):
            self.verify("RUNNING", self.admitted, gap=True)
        with self.assertRaises(Incomplete):
            self.verify("RUNNING", ())
