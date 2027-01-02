# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Regression controls for the S14 snapshot workload and evidence reduction, without Docker."""
import copy
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "grading"), str(HERE.parents[2] / "infrastructure/simaccel/oracle")]

import evaluator
import relay
import snapshot
from driver import MODEL


class FixtureOracle:
    """One byte per token. Only the chat template and full-block boundaries matter here."""

    @staticmethod
    def encode_chat(messages):
        tokens = [1]
        for message in messages:
            tokens.extend([4 if message["role"] == "system" else 5, *message["content"].encode(), 7])
        return tokens + [6]

    @staticmethod
    def run(*, prompt_tokens, max_tokens, seed):
        return dict(prompt_tokens=len(prompt_tokens), completion_tokens=1, tokens=[17],
                    text="ok", finish_reason="stop")


class SnapshotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Use the real schedule, submit/publish helpers, proxy wait, SSE comparison and pricing
        # reduction. Script only the service replies and device records in this fixture.
        with patch.object(evaluator, "Oracle", return_value=FixtureOracle()):
            ev = evaluator.Evaluation(140011)
        live = {t["tenant_id"]: copy.deepcopy(t) for t in ev.tenants}
        dispatch, observed, prompts, private = {}, {}, {}, set()
        ledger, audit = [], []

        def request(role, path, *, key=None, method="GET", body=None, rid=None, **kwargs):
            start = time.monotonic_ns()
            stamp = time.time_ns() // 1_000_000
            status = 200
            if path == "/admin/v1/prompts":
                status = 201
                name = body["prompt_id"]
                prompts[name] = body["text"]
                raw = json.dumps(dict(prompt_id=name, version=1, full_blocks=(len(body["text"]) + 3) // 16))
            elif method == "PATCH":
                tenant = int(path.split("/")[-1])
                live[tenant].update(copy.deepcopy(body))
                raw = json.dumps(live[tenant])
            elif path == "/v1/whoami":
                raw = json.dumps(live[ev.owner_by_key[key]])
            else:
                tenant = ev.owner_by_key[key]
                policy = copy.deepcopy(live[tenant])
                name = body["lf_prompt_ref"]
                tag = "relay-" + rid
                event = dict(start_ns=time.monotonic_ns(), start_ms=time.time_ns() // 1_000_000,
                             tag=tag, device="d1", submitted_tag="submitted")
                event["hold"] = relay.wait_for_release(rid, holds, traces / "d1")
                event["forwarded_ns"] = time.monotonic_ns()
                dispatch[rid] = [event]
                messages = [dict(role="system", content=prompts[name]), *body["messages"]]
                m = len(FixtureOracle.encode_chat(messages))
                shared = (len(prompts[name]) + 3) // 16 * 16 if policy["shared_opt_in"] else 0
                cached = (m - 1) // 16 * 16 if (tenant, name) in private else 0
                if not shared:
                    private.add((tenant, name))
                p0 = shared + cached
                observed[rid] = dict(tag=tag, device="d1", p0=p0, shared=shared, tokens=[17], productions=[
                    dict(tag=tag, produced_ns=time.monotonic_ns(), token=17, pos_last=m - 1)])
                rates = policy["prices_nano"]
                charge = ((m - p0) * rates["input"] + cached * rates["cached"]
                          + shared * rates["shared_cached"] + rates["output"])
                ledger.append(dict(request_id=rid, tenant_id=tenant, model=MODEL, admitted_ms=stamp,
                                   prompt_tokens=m, cached_tokens=cached, shared_cached_tokens=shared,
                                   completion_tokens=1, charge_nano=charge))
                if shared:
                    audit.append(dict(request_id=rid, tenant_id=tenant, prompt_id=name, prompt_version=1,
                                      ts_ms=stamp, hit_tokens=shared))
                usage = dict(prompt_tokens=m, completion_tokens=1, total_tokens=m + 1,
                             prompt_tokens_details=dict(cached_tokens=p0, shared_cached_tokens=shared))
                events = [dict(choices=[dict(delta=dict(role="assistant"))]), dict(choices=[dict(delta=dict(content="ok"))]),
                          dict(choices=[dict(finish_reason="stop", delta={})]), dict(choices=[], usage=usage)]
                raw = "".join("data: " + json.dumps(e) + "\n\n" for e in events) + "data: [DONE]\n\n"
            return dict(request_id=rid, role=role, status=status, raw=raw, body=body, unix_ms=stamp,
                        chunks=[[time.monotonic_ns(), line] for line in raw.splitlines() if line.startswith("data: ")],
                        started_ns=start, ended_ns=time.monotonic_ns())

        ev.request = request
        with tempfile.TemporaryDirectory() as root, patch.object(evaluator, "token_events", return_value=["ok"]):
            holds = Path(root) / "holds"
            traces = Path(root) / "dispatch"
            holds.mkdir()
            (traces / "d1").mkdir(parents=True)
            trial = snapshot.run(ev, holds, traces)
            cls.leftover = list(holds.iterdir())
            cls.policy = next(t for t in ev.tenants if t["tenant_id"] == trial["tenant"])
        mismatch = {rid: issues for rid, row in ev.chat.items()
                    if (issues := evaluator.mismatches(row, observed[rid]))}
        cls.fixture = dict(trial=trial, dispatch=dispatch, observed=observed, mismatched=mismatch,
                           settlement=dict(ledger=ledger, audit=audit, expected=ev.expected_ledger(observed, ev.chat)))

    def setUp(self):
        self.data = copy.deepcopy(self.fixture)
        self.ids = {k: row["request_id"] for k, row in self.data["trial"]["rows"].items()}

    def assert_rejected(self, message):
        reasons = [item[-1] if item[1] in ("c1", "c2", "c3") else item[1]
                   for item in snapshot.check(**self.data)["violations"]]
        self.assertIn(message, reasons)

    def test_reverse_completion_and_private_hit(self):
        self.assertEqual(self.leftover, [])
        # Later phases use the policy that the tenant has now.
        self.assertEqual({name: self.policy[name] for name in ("shared_opt_in", "prices_nano")},
                         self.data["trial"]["plans"][2])
        report = snapshot.check(**self.data)
        self.assertEqual(report["violations"], [])
        self.assertEqual(set(report["probes"]), set(snapshot.PHASES))
        self.assertGreater(report["probes"]["hit"]["p0"], 0)
        self.assertEqual(report["probes"]["Y"]["p0"], 0)
        self.assertEqual(len(self.data["settlement"]["audit"]), 3)

    def test_slow_but_ordered_snapshot(self):
        # Stretch the monotonic trace without changing event order or wall-clock billing.
        trial = self.data["trial"]
        rows = list(trial["rows"].values())
        for change in trial["changes"]:
            rows.extend([change["patch"], *change["views"]])
        events = [e for records in self.data["dispatch"].values() for e in records]
        stamps = sorted({v for row in rows + events + [e["hold"] for e in events if e["hold"]]
                         for k, v in row.items() if k.endswith("_ns")})
        for row in rows + events + [e["hold"] for e in events if e["hold"]]:
            for k, v in row.items():
                if k.endswith("_ns"):
                    row[k] = stamps.index(v) * 10_000_000_000
        report = snapshot.check(**self.data)
        self.assertEqual(report["violations"], [])
        self.assertGreater(report["snapshot_held_ms"], 40000)
        for name in ("patch", "whoami", "unheld", "dispatch"):
            self.assertGreater(report[f"snapshot_{name}_ms"], 5000)

    def test_wrong_patch_despite_timely_response(self):
        patch = self.data["trial"]["changes"][0]["patch"]
        patch["raw"] = json.dumps(dict(json.loads(patch["raw"]), shared_opt_in=True))
        self.assert_rejected("PATCH response")

    def test_delivery_price_instead_of_admission_price(self):
        bill = next(r for r in self.data["settlement"]["ledger"] if r["request_id"] == self.ids["Y"])
        prices = self.data["trial"]["plans"][2]["prices_nano"]
        bill["charge_nano"] = bill["prompt_tokens"] * prices["input"] + prices["output"]
        self.assert_rejected("ledger row, admission timestamp or price")

    def test_admission_at_delivery(self):
        bill = next(r for r in self.data["settlement"]["ledger"] if r["request_id"] == self.ids["X"])
        bill["admitted_ms"] += 40000
        self.assert_rejected("ledger row, admission timestamp or price")

    def test_false_shared_read_or_disabled_private_cache(self):
        self.data["observed"][self.ids["Y"]].update(p0=16, shared=16)
        self.data["observed"][self.ids["hit"]].update(p0=0)
        bad = snapshot.check(**self.data)["violations"]
        self.assertEqual({r[0] for r in bad if r[1] == "cache provenance or length"}, {"Y", "hit"})

    def test_duplicate_audit_replacing_missing_record(self):
        audit = self.data["settlement"]["audit"]
        audit[1] = copy.deepcopy(audit[0])
        self.assert_rejected("shared audit or admission timestamp")

    def test_audit_timestamp(self):
        self.data["settlement"]["audit"][0]["ts_ms"] += 1
        self.assert_rejected("shared audit or admission timestamp")

    def test_repeated_dispatch(self):
        events = self.data["dispatch"][self.ids["Y"]]
        events.append(copy.deepcopy(events[0]))
        self.assert_rejected("expected one dispatch, one observed admission and HTTP 200")

    def test_missing_overlap(self):
        self.data["dispatch"][self.ids["X"]][0]["hold"] = None
        self.assert_rejected("missing hold, expired hold or incorrect release order")

    def test_out_of_order_release(self):
        event = self.data["dispatch"][self.ids["X"]][0]
        event["forwarded_ns"] = event["hold"]["held_ns"]
        self.assert_rejected("missing hold, expired hold or incorrect release order")

    def test_stale_replica(self):
        view = self.data["trial"]["changes"][0]["views"][2]
        view["raw"] = json.dumps(dict(json.loads(view["raw"]), shared_opt_in=True))
        self.assert_rejected("whoami")

    def test_relay_expiry_and_unrelated_request(self):
        with tempfile.TemporaryDirectory() as root:
            holds = Path(root)
            (holds / "Y").write_text("pending")
            self.assertIsNone(relay.wait_for_release("unrelated", holds, holds, timeout=0))
            result = relay.wait_for_release("pending", holds, holds, timeout=0)
            self.assertTrue(result["expired"])


if __name__ == "__main__":
    unittest.main()
