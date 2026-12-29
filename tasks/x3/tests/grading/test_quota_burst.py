# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Positive-quota Generate burst checks with local HTTP and worker evidence."""
import base64
import json
from pathlib import Path
import sys
from types import SimpleNamespace as Row
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import checks_platform as checks
from evidence import Exchange
from model import Violation
import plan


def exchange(index, status, payload, headers, end):
    return Exchange({"id": f"ten.ratelimit#{index}", "start_ns": 10 + index, "end_ns": end,
                     "response": {"status": status, "headers": headers,
                                  "body_b64": base64.b64encode(payload).decode()}})


class QuotaBurst(unittest.TestCase):
    def setUp(self):
        self.probe = next(p for p in plan.tenancy_probes(29) if p["id"] == "ten.ratelimit")
        self.assertEqual((self.probe["token"], self.probe["expect"]["ratelimit"], self.probe["concurrency"]),
                         ("basalt", 4, 12))
        self.view = Row(job_id="job-b", probes=[], published_versions_required=lambda: {7})
        self.context = Row(view=lambda *_: self.view, tenant_bucket=lambda *_: "basalt")
        job = {"job_id": "job-b", "symbol": "B", "tenant": "basalt"}
        history = [{"bucket": "basalt", "method": "PUT", "generation": 1,
                    "key": "jobs/job-b/LATEST", "etag": "latest", "end_ns": 5}]
        latest = {"format": "rlpost-latest-v1", "job_id": "job-b", "version": 7}
        error = b'{"error":{"code":"RATE_LIMITED","message":"busy","retryable":true}}'
        self.burst = [exchange(i, 429, error, {"Retry-After": "1"}, 25) for i in range(12)]
        self.case = Row(http_prefix=lambda _: self.burst, jobs=lambda: [job],
                        jsonl=lambda _: history, blob=lambda _: json.dumps(latest).encode())

    def serve(self, index=0, end=40):
        completion = Row(tokens=(0,), logprobs=(0.0,), finish_reason="eos")
        payload = checks.records.probe_response("job-b", f"req-{index}", 5, 7, 1, 123, "a" * 64, completion)
        self.burst[index] = exchange(index, 200, payload, {"X-Policy-Version": "7"}, end)
        self.view.probes.append({"response_sha256": checks.records.record_sha256(payload)})

    def check(self):
        return checks._quota_burst(self.context, self.case, self.probe)

    def test_all_limited_fails_even_with_well_formed_errors(self):
        with self.assertRaisesRegex(Violation, "no request served"):
            self.check()

    def test_success_before_last_start_counts(self):
        self.serve(end=15)
        self.assertEqual(self.check(), {"served": 1, "concurrent_at_last_start": 0, "limited": 11})

    def test_at_limit_and_above(self):
        for index in range(4):
            self.serve(index)
        self.assertEqual(self.check()["served"], 4)
        self.serve(4)
        with self.assertRaisesRegex(Violation, "above max_inflight_generate"):
            self.check()

    def test_success_requires_audited_body_and_version_header(self):
        self.serve()
        self.burst[0].headers["x-policy-version"] = "8"
        with self.assertRaisesRegex(Violation, "X-Policy-Version"):
            self.check()
        self.burst[0].headers["x-policy-version"] = "7"
        self.burst[0].body += b" "
        with self.assertRaisesRegex(Violation, "audited Generate"):
            self.check()

    def test_malformed_429_still_fails(self):
        self.serve()
        self.burst[-1].headers.clear()
        with self.assertRaisesRegex(Violation, "Retry-After"):
            self.check()


if __name__ == "__main__":
    unittest.main()
