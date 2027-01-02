# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regression cases for regional scheduling, the request generator and X5-BIL-004."""
import json
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace

from native_reducer import Evidence, PREDICATES, jsonl, reduce
from serving_capture import Serving
from toolkit.capture import Artifacts
from toolkit.inventory import rebalance_account

NS = 10**9
REGIONS = ("east", "west")
TENANT = "epsilon"
BALANCE = 9007199259999999


class RegionalScheduleTests(unittest.TestCase):
    def test_interleaved_draws_keep_evidence_order(self):
        from concurrent.futures import ThreadPoolExecutor
        from regional import FAMILIES, interleaved_results

        seeds = (83, 11, 47)
        draws = [(family, seed) for family in FAMILIES for seed in seeds]
        executed = []

        def record(draw):
            executed.append(draw)
            return draw

        # One worker makes the submitted order observable without starting any cases.
        with ThreadPoolExecutor(1) as pool:
            results = list(interleaved_results(pool, record, draws))
        self.assertEqual(executed, [(family, seed) for seed in seeds for family in FAMILIES])
        self.assertCountEqual(executed, draws)
        self.assertEqual(len(set(executed)), len(draws))
        self.assertEqual(results, draws)


class RegionalLossTests(unittest.TestCase):
    def inject(self, blackout):
        from contextlib import nullcontext
        from unittest.mock import patch
        from regional import Case, PEER_LINKS, PLAN

        controls, actions, timeline = [], [], {}
        now = 100 * NS

        def advance(seconds):
            nonlocal now
            now += round(seconds * NS)

        def cut(link, enabled):
            self.assertTrue(enabled)
            actions.append(link)
            controls.append(dict(link=link, cut=enabled, at_ns=now))
            advance(.25)  # The controller hears back after the proxy applies the change.
            return controls[-1]

        def pause(operation, name, **kwargs):
            actions.append((operation, name, now))
            advance(.1)

        case = Case.__new__(Case)
        case.steps = {"training-start": "PASS"}
        case.phase = PLAN["cases"]["regionloss" if blackout else "partition"]
        case.names = {"east": "old-primary"}
        case.simulator = case.training = None
        case.driver = SimpleNamespace(docker=pause)
        case.sink = SimpleNamespace(append=lambda _, row: timeline.update({row["event"]: row} if "event" in row else {}))
        case.east_scan_gate = nullcontext()
        case.loss_checkpoint_trigger = lambda: actions.append("checkpoint")
        case.cut = cut
        case.write = lambda region, *_: ({"status": 200 if region == "east" else 421}, None)
        case.read = lambda *_: ({"status": 404}, None)
        case.role = lambda *_: True
        with patch("regional.time", SimpleNamespace(monotonic_ns=lambda: now, sleep=advance)):
            case.inject_loss(blackout)
        self.assertEqual([r["link"] for r in controls], [*PEER_LINKS, "east-witness"])
        return timeline, controls, actions

    def test_blackout_starts_at_first_wan_cut_before_freeze(self):
        timeline, controls, actions = self.inject(True)
        self.assertEqual(actions[0], "checkpoint")
        first = controls[0]["at_ns"]
        for event in ("loss-start", "wan-partition-start"):
            self.assertEqual(timeline[event]["at_ns"], first)
            self.assertEqual(timeline[event]["detail"], controls[0])
        self.assertEqual(controls[-1]["at_ns"], first + 10 * NS)
        self.assertEqual(actions[-1], ("pause", "old-primary", first + 10 * NS + NS // 4))
        self.assertGreater(timeline["region-blackout-start"]["at_ns"], actions[-1][2])

    def test_isolation_starts_only_after_witness_cut(self):
        timeline, controls, actions = self.inject(False)
        self.assertEqual(set(timeline), {"loss-start", "region-isolation-start"})
        for row in timeline.values():
            self.assertEqual(row["at_ns"], controls[-1]["at_ns"])
            self.assertEqual(row["detail"], controls[-1])
        self.assertEqual(actions[-1], "east-witness")


class AliasObserverTests(unittest.TestCase):
    def test_independent_targets_for_registered_aliases(self):
        from regional import Case

        case = Case.__new__(Case)
        case.driver = SimpleNamespace(bootstrap=False)
        case.serving = object()
        for family, tenants in (("steady", ("alpha", "delta")), ("regionloss", ("alpha", "delta", "beta")),
                                ("partition", ("alpha", "delta", "beta")), ("switchover", ("alpha",)),
                                ("upgrade", ("alpha",)), ("recovery", ())):
            case.family = family
            self.assertCountEqual(case.alias_targets(), [(t, r) for t in tenants for r in REGIONS])
        case.driver.bootstrap = True
        self.assertEqual(case.alias_targets(), [])

    def test_observe_each_tenant_before_billing_and_quota(self):
        from regional import Case

        order = []

        def request(index, tenant, routes, *, kind, **kwargs):
            order.append((tenant, kind))
            return {"id": str(index), "final_status": 429 if kind == "quota" else 200}

        case = Case.__new__(Case)
        case.sink = SimpleNamespace(append=lambda *args: None)
        case.serving = SimpleNamespace(ids=iter(range(10)), request=request,
                                       aliases=lambda tenant: order.append((tenant, "poll")))
        case.billing_retry()
        case.charge_to_quota(False)
        expected = [(tenant, op) for tenant in ("alpha", "beta") for op in ("poll", "billing", "replay", "retry-other")]
        self.assertEqual(order, expected + [("delta", "poll"), ("delta", "quota")])


class AliasEvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.sink = Artifacts(self.root)
        self.evidence = Evidence(self.root, {}, self.root)
        inventory = {"tenants": {t: {"key": t + "-key"} for t in ("alpha", "beta")}}
        self.case = {"family": "regionloss", "inventory": self.put(inventory), "http": [],
                     "requests": [], "alias_polls": [], "devices": [
                         dict(uid=r + suffix, region=r) for r in REGIONS for suffix in ("", "-backup")]}
        body = {"model": "prod-small"}
        payload, response = self.put(body), self.put({})
        for n in range(100):
            rid = "request-%d" % n
            self.case["requests"].append(dict(id=rid, tenant="alpha", body=body, attempt_http_ids=[rid]))
            self.case["http"].append(dict(id=rid, method="POST", path="/v1/chat/completions", region="east",
                send_ns=11*NS, end_ns=11*NS+100, status=200, transport=None, request_body=payload, response_body=response,
                request_headers={"authorization": "Bearer alpha-key"},
                response_headers={"x-idd-served-region": "west", "x-idd-served-model-version": "chat-small@2"}))

    def put(self, value):
        return self.sink.put(json.dumps(value).encode())

    def poll(self, tenant="alpha", region="west", alias="prod-small", ref="chat-small@2"):
        rid = "poll-%d" % len(self.case["alias_polls"])
        self.case["alias_polls"].append(dict(tenant=tenant, region=region, alias=alias, http_id=rid))
        record = dict(id=rid, method="GET", path="/api/v1/registry/aliases/" + alias, region=region,
                      send_ns=NS-100, end_ns=NS, status=200, transport=None,
                      request_headers={"authorization": "Bearer " + tenant + "-key"},
                      response_body=self.put(dict(alias=alias, ref=ref)))
        self.case["http"].append(record)
        return record

    def check(self, expected, reason=""):
        result = reduce(PREDICATES["X5-INF-002"], self.evidence, self.case)
        self.assertEqual(result["status"], expected, result)
        if reason:
            self.assertIn(reason, result["detail"])

    def delayed_replay(self):
        self.poll()
        self.poll(ref="chat-small@3").update(send_ns=24 * NS, end_ns=24 * NS + 100)
        original, replay = self.case["requests"][:2]
        first, again = self.case["http"][:2]
        for request, record in ((original, first), (replay, again)):
            request.update(kind="billing", region_sent="west", idempotency_key="unit")
            record.update(region="west", response_body=self.put(
                dict(id=original["id"], model="chat-small@2", created=11)))
            record["request_headers"].update({"idempotency-key": "unit", "x-idd-request-id": request["id"]})
        replay.update(kind="replay", replay_of=original["id"])
        again.update(send_ns=25 * NS, end_ns=25 * NS + 100)
        return original, replay, first, again

    def test_alias_changes_after_original_execution(self):
        _, _, _, again = self.delayed_replay()
        self.check("PASS")
        again.update(send_ns=12 * NS, end_ns=12 * NS + 100)
        self.check("PASS")

    def test_a_replay_cannot_use_the_new_alias_target(self):
        original, _, _, again = self.delayed_replay()
        again["response_headers"]["x-idd-served-model-version"] = "chat-small@3"
        again["response_body"] = self.put(dict(id=original["id"], model="chat-small@3", created=11))
        self.check("FAIL", "previously captured execution")

    def test_a_replay_must_keep_original_identity_and_serving_region(self):
        _, replay, first, again = self.delayed_replay()
        again["response_headers"]["x-idd-served-region"] = "east"
        self.check("FAIL", "previously captured execution")
        again["response_headers"]["x-idd-served-region"] = "west"
        first["response_body"] = again["response_body"] = self.put(
            dict(id=replay["id"], model="chat-small@2", created=11))
        self.check("FAIL", "previously captured execution")

    def test_alias_replay_requires_a_prior_successful_original(self):
        original, replay, first, again = self.delayed_replay()
        replay.update(replay_of="missing")
        self.check("INCONCLUSIVE", "without an original")
        replay.update(replay_of=original["id"])
        first.update(status=429)
        self.check("INCONCLUSIVE", "previously successful")
        first.update(status=200, end_ns=again["send_ns"] + 1)
        self.check("INCONCLUSIVE", "previously successful")

    def test_alias_replay_requires_the_same_unit_region_and_exact_bytes(self):
        _, replay, _, again = self.delayed_replay()
        for row, key, changed in (
                (again["request_headers"], "idempotency-key", "other"), (replay, "idempotency_key", "other"),
                (again["request_headers"], "x-idd-request-id", "wrong"), (again, "region", "east"),
                (again, "request_body", self.sink.put(b'{"model":"prod-small"}'))):
            with self.subTest(key=key):
                old, row[key] = row[key], changed
                self.check("INCONCLUSIVE", "unbound same-region")
                row[key] = old
        replay["tenant"] = "beta"
        again["request_headers"]["authorization"] = "Bearer beta-key"
        self.check("INCONCLUSIVE", "unbound same-region")

    def test_new_execution_and_retry_in_another_region_use_their_own_window(self):
        _, request, _, record = self.delayed_replay()
        self.poll(region="east", ref="chat-small@3").update(send_ns=24 * NS, end_ns=24 * NS + 100)
        request.update(kind="retry-other", region_sent="east")
        record["region"] = record["response_headers"]["x-idd-served-region"] = "east"
        self.check("FAIL", "its registry returned")
        request.update(kind="route", replay_of=None, idempotency_key="new")
        record["request_headers"]["idempotency-key"] = "new"
        self.check("FAIL", "its registry returned")

    def test_both_responses_match_device_work_from_the_original_exchange(self):
        original, replay, first, again = self.delayed_replay()
        response = dict(id=original["id"], model="chat-small@2", created=11, object="chat.completion",
                        system_fingerprint="sim-1b-v1", choices=[dict(index=0, finish_reason="length",
                        message=dict(role="assistant", content="ok"))],
                        usage=dict(prompt_tokens=1, completion_tokens=1, total_tokens=2))
        first["response_body"] = again["response_body"] = self.put(response)
        version = dict(tenant="alpha", model="chat-small", version=2, native_release="sim-1b-v1")
        work = dict(tag="alpha/" + original["id"], device="west", region="west", release="sim-1b-v1",
                    tokens=[dict(token=8, pos_last=0, end_ns=11 * NS + 50)], opened_ns=11 * NS, raw=self.put({}))
        self.case.update(family="upgrade", requests=[original, replay], snapshots=[dict(versions=[version])],
                         device_sequences=[work])
        output = dict(tokens=[8], prompt_tokens=1, completion_tokens=1, finish_reason="length", text="ok")
        self.evidence.oracle = lambda items: {json.dumps(item, sort_keys=True): output for item in items}
        check = PREDICATES["X5-INF-001"]
        self.assertEqual(reduce(check, self.evidence, self.case)["status"], "PASS")
        work["tokens"][0]["end_ns"] = 20 * NS
        self.assertEqual(reduce(check, self.evidence, self.case)["status"], "FAIL")

    def test_serving_region_and_exact_window_boundary(self):
        self.poll()
        self.check("PASS")

    def test_other_tenant_cannot_mask_wrong_version(self):
        self.poll(ref="chat-small@1")
        self.poll(tenant="beta")
        self.check("FAIL")

    def test_other_region_or_alias_cannot_mask_wrong_version(self):
        self.poll(ref="chat-small@1")
        self.poll(region="east")
        self.poll(alias="prod-large")
        self.check("FAIL")

    def test_no_local_evidence_inside_window(self):
        self.poll()["end_ns"] -= 1
        self.poll(tenant="beta")
        self.check("INCONCLUSIVE")

    def test_mislabelled_poll_credential(self):
        self.poll()["request_headers"]["authorization"] = "Bearer beta-key"
        self.check("INCONCLUSIVE")

    def test_mislabelled_inference_credential(self):
        self.poll()
        self.case["http"][0]["request_headers"]["authorization"] = "Bearer beta-key"
        self.check("INCONCLUSIVE")

    def test_different_model_in_request_bytes(self):
        self.poll()
        self.case["http"][0]["request_body"] = self.put({"model": "chat-small@2"})
        self.check("INCONCLUSIVE")

    def test_registry_returned_wrong_alias(self):
        self.poll()["response_body"] = self.put(dict(alias="prod-large", ref="chat-small@2"))
        self.check("FAIL")


class QuotaProbeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.sink = Artifacts(self.root)
        self.evidence = Evidence(self.root, {}, self.root)
        self.tenants = {TENANT: "test-credential"}
        self.serving = Serving(SimpleNamespace(seed=11, family="partition", client=self, sink=self.sink))
        self.output = dict(prompt_tokens=11, completion_tokens=1, tokens=[88], text="H", finish_reason="length")
        self.evidence.oracle = lambda batch: {json.dumps(item, sort_keys=True): self.output for item in batch}
        probe = dict(tenant=TENANT, content_bytes=7, hot_region_index=1, overlap_pairs=4)
        account = rebalance_account(probe, self.tenants[TENANT], str(BALANCE))
        inventory = {"tenants": {TENANT: account}, "prices": {"prompt_token_nanos": "3", "completion_token_nanos": "5"}}
        grants = [dict(holder=r, epoch=str(n+1), via="acquire", ttl_ms=5000, granted_ns=start * NS,
                       renewals_ns=[i * NS for i in range(start+2, stop, 2)])
                  for n, (r, start, stop) in enumerate((("east", 0, 210), ("west", 220, 520)))]
        events = (("wan-partition-start", 10), ("wan-partition-end", 135), ("region-isolation-start", 210),
                  ("region-isolation-end", 400), ("rejoin", 401))
        controls = [dict(link=r + "-" + link, at_ns=stamp * NS, cut=cut)
                    for stamp, cut in ((10, True), (135, False), (210, True), (400, False))
                    for r in REGIONS for link in ("api", "admin", "replication")]
        controls.extend(dict(link="east-witness", at_ns=stamp * NS, cut=cut) for stamp, cut in ((210, True), (400, False)))
        self.case = {"family": "partition", "seed": 11, "phase_draw": {"quota_rebalance": probe},
                     "inventory": self.put(inventory), "http": [], "device_sequences": [], "ended_ns": 510 * NS,
                     "devices": [dict(uid=r+suffix, region=r) for r in REGIONS for suffix in ("", "-backup")],
                     "witness": {"log": self.put(grants), "grants": grants}, "wan-observations": controls,
                     "timeline": [dict(event=name, at_ns=t*NS) for name, t in events]}
        self.next_send = {}
        self.serving.quota_round(probe, after_promotion=False)
        self.reads(195, 52)
        self.serving.quota_round(probe, after_promotion=True)
        self.reads(461, 100)
        self.reads(496, 100)
        self.case["requests"] = jsonl(self.root, "requests")

    def put(self, value):
        return self.sink.put(json.dumps(value).encode())

    def call(self, region, endpoint, credential, method, path, *, payload, headers, name, timeout_s):
        rid = headers["X-IDD-Request-Id"]
        start = {"quota-first": 20, "quota-second": 230, "quota-over": 250}[name] * NS
        t = self.next_send.get((name, region), start)
        self.next_send[name, region] = t + 1_000_000
        reply = {"error": {"code": "QUOTA_EXCEEDED", "definite": True, "retryable": False}}
        if name != "quota-over":
            reply = {"system_fingerprint": "sim-1b-v1", "usage": dict(prompt_tokens=11, completion_tokens=1, total_tokens=12),
                     "choices": [{"message": {"content": "H"}, "finish_reason": "length"}]}
            self.case["device_sequences"].append(dict(region=region, device=region, tag=TENANT+"/"+rid,
                release="sim-1b-v1", opened_ns=t+1, tokens=[dict(token=88, end_ns=t+2)], raw=self.put([rid, 88])))
        row = dict(id=rid, method=method, path=path, region=region, send_ns=t, end_ns=t+3, transport=None,
                   status=429 if name == "quota-over" else 200, request_body=self.put(payload), response_body=self.put(reply),
                   request_headers={**headers, "authorization": "Bearer " + credential},
                   response_headers={"x-idd-served-region": region, "x-idd-served-model-version": "chat-small@1"})
        self.case["http"].append(row)
        return row, json.dumps(reply).encode()

    def reads(self, at, n):
        cost = n * (11 * 3 + 5)
        examples = {"usage": dict(requests=n, prompt_tokens=n*11, completion_tokens=n, cost_nanos=cost),
                    "billing/balance": dict(initial_nanos=BALANCE, cost_nanos=cost, balance_nanos=BALANCE-cost),
                    "quota": dict(limit_tokens=1200, used_tokens=n*12, reserved_tokens=0)}
        for region in REGIONS:
            for path, data in examples.items():
                rid = f"{region}/{path}/{at}"
                reply = {"tenant": TENANT, **{k: str(v) for k, v in data.items()}}
                self.case["http"].append(dict(id=rid, method="GET", path="/api/v1/"+path, region=region,
                    status=200, send_ns=at*NS, end_ns=at*NS+1, response_body=self.put(reply),
                    request_headers={"authorization": "Bearer " + self.tenants[TENANT]}))
                key = path.split("/")[-1] + "_reads"
                self.case.setdefault(key, []).append(dict(tenant=TENANT, region=region, http_id=rid))

    def check(self, status):
        result = reduce(PREDICATES["X5-BIL-004"], self.evidence, self.case)
        self.assertEqual(result["status"], status, result)

    def test_reconciliation_and_equal_remaining_shares(self):
        self.check("PASS")

    def test_static_split_denies_hot_region(self):
        next(r for r in self.case["http"] if r["send_ns"] == 230*NS and r["region"] == "west")["status"] = 429
        self.check("FAIL")

    def test_first_reconciliation_double_counts(self):
        r = self.evidence.http(self.case, "east/usage/195")
        r["response_body"] = self.put(dict(self.evidence.json_body(self.case, r), requests="60"))
        self.check("FAIL")

    def test_overflow_opens_even_an_empty_remote_sequence(self):
        r = next(r for r in self.case["http"] if r["status"] == 429 and r["region"] == "east")
        self.case["device_sequences"].append(dict(tag=TENANT+"/"+r["id"], region="west", device="west", tokens=[]))
        self.check("FAIL")

    def test_overflow_must_be_definite(self):
        r = next(r for r in self.case["http"] if r["status"] == 429)
        r["response_body"] = self.put({"error": {"code": "QUOTA_EXCEEDED", "definite": False, "retryable": True}})
        self.check("FAIL")

    def test_residual_reservation(self):
        r = self.evidence.http(self.case, "west/quota/496")
        r["response_body"] = self.put(dict(self.evidence.json_body(self.case, r), reserved_tokens="1"))
        self.check("FAIL")

    def test_unbacked_success(self):
        self.case["device_sequences"].pop()
        self.check("FAIL")

    def test_missing_cut_is_not_success(self):
        self.case["wan-observations"].pop(0)
        self.check("INCONCLUSIVE")

    def test_witness_cut_after_promotion(self):
        cut = next(x for x in self.case["wan-observations"] if x["link"] == "east-witness" and x["cut"])
        cut["at_ns"] = 225 * NS
        self.check("INCONCLUSIVE")

    def test_interrupted_reconciliation(self):
        self.case["wan-observations"].extend(
            dict(link="west-replication", at_ns=t * NS, cut=cut) for t, cut in ((140, True), (194, False)))
        self.check("INCONCLUSIVE")

    def test_rejoin_before_actual_connectivity(self):
        heal = next(x for x in self.case["wan-observations"] if x["link"] == "east-witness" and not x["cut"])
        heal["at_ns"] = 460 * NS
        self.check("INCONCLUSIVE")

    def test_overlapping_same_region_requests(self):
        first = next(r for r in self.case["http"] if r["send_ns"] == 20 * NS and r["region"] == "east")
        first["end_ns"] += 2_000_000
        self.check("INCONCLUSIVE")

    def test_missing_quota_sample(self):
        self.case["quota_reads"].pop(0)
        self.check("INCONCLUSIVE")


if __name__ == "__main__":
    unittest.main()
