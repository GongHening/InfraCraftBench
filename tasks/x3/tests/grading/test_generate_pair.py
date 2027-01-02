# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The clean Generate probes must serve an older retained policy and latest for the same input."""
import base64
import json
from pathlib import Path
import sys
from types import SimpleNamespace as Row
import unittest
from unittest.mock import patch

TESTS = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(TESTS / "grading"), str(TESTS / "driver")]
import checks_platform as checks
from evidence import Case
from model import Incomplete, Violation
import plan
from probes import probe_retained


class RetainedPair(unittest.TestCase):
    def setUp(self):
        self.plan = plan.case_plan("clean", 29)
        self.job = dict(self.plan["jobs"][0], job_id="job")
        self.initial = self.job["spec"]["initial_version"]
        self.latest = self.initial + 5
        self.case = Case(None, "clean:29", {"family": "clean", "seed": 29})
        self.rows = self.case._cache["http"] = []
        self.view = Row(job_id="job", staleness=2, probes=[],
                        published_versions_required=lambda: set(range(self.initial, self.initial + 17)))
        self.samples = {}
        self.context = Row(case=lambda *_: self.case, jobs=lambda *_: [self.job], view=lambda *_: self.view,
                           plan=plan, tenant_bucket=lambda *_: "bucket", replay=lambda *_: {"probes": self.samples})
        self.log = Row(latest_history=lambda *_: [{"value": {"version": self.initial + i}, "end_ns": i + 1}
                                                  for i in range(6)],
                       deletions=lambda *_: [(self.initial, {"end_ns": 8})])
        self.endpoint = "/v1/jobs/job"
        for probe in self.plan["generate_probes"]:
            self.request(probe["id"], "POST", self.endpoint + "/generate", "orchid",
                         {k: v for k, v in probe.items() if k != "id"})
        for name, version, status, code in (("future", self.initial + 16, 409, "VERSION_NOT_PUBLISHED"),
                                           ("evicted", self.initial, 410, "VERSION_EVICTED")):
            self.record("clean.err." + name, {"version": version}, status,
                        json.dumps({"error": {"code": code, "retryable": status == 409}}).encode())

    def record(self, identifier, request, status, response, headers=None):
        self.rows.append(dict(id=identifier, start_ns=10, end_ns=20,
                              request={"body_b64": base64.b64encode(json.dumps(request).encode()).decode()},
                              response=dict(status=status, body_b64=base64.b64encode(response).decode(), headers=headers)))

    def request(self, identifier, method, endpoint, tenant, request):
        self.assertEqual((method, endpoint, tenant), ("POST", self.endpoint + "/generate", "orchid"))
        version = self.latest if request["version"] == "latest" else request["version"]
        prompt, sample = request["prompt_id"], request["sample_index"]
        digest = f"{version:064x}"
        expected = dict(param_sha256=digest, tokens=[0], logprobs_hex="00000000", finish_reason="eos", sample_key=4)
        self.samples[f"{prompt}:{version}:{sample}"] = expected
        body = checks.records.probe_response("job", identifier.replace(".", "-"), prompt, version, sample, 4, digest,
                                             checks._completion(expected))
        self.view.probes.append({"response_sha256": checks.records.record_sha256(body)})
        self.record(identifier, request, 200, body, {"X-Policy-Version": str(version)})

    def pair(self, latest):
        return probe_retained(self, self.endpoint, "orchid", self.plan["retained_probe"], self.initial, latest)

    def check(self):
        with patch.object(checks, "ObjectLog", return_value=self.log), patch.object(checks, "_job_probes"):
            return checks.generate_api(self.context, 29)

    def test_both_versions_are_required(self):
        self.assertFalse(self.pair(self.initial))
        with self.assertRaises(Incomplete):
            self.check()
        self.assertTrue(self.pair(self.latest))
        self.assertEqual(self.check(), {"responses": 4, "retained_pair": 2})
        previous, latest = (self.case.http("clean.pair." + name) for name in ("previous", "latest"))
        self.assertEqual(previous.json()["version"], self.latest - 1)
        self.assertEqual(latest.json()["version"], self.latest)
        for change in ({"status": 410}, {"headers": {"X-Policy-Version": str(self.latest)}}, latest.record["response"]):
            with patch.dict(previous.record["response"], change), self.assertRaises(Violation):
                self.check()
        sample = self.plan["retained_probe"]
        self.samples[f"{sample['prompt_id']}:{self.latest - 1}:{sample['sample_index']}"]["sample_key"] += 1
        with self.assertRaisesRegex(Violation, "differs from the reference"):
            self.check()


if __name__ == "__main__":
    unittest.main()
