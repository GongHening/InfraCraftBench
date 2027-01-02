# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline handoffs, including work that continues while the evaluator takes a snapshot."""
import json
from unittest.mock import Mock

from test_recovery import Capture, NS, OUTPUT, REGIONS, SMALL, sha
from case_clients import Client
from native_reducer import Evidence, PREDICATES
from training import MEMBERS


def generation(step, attempt="new"):
    return dict(job_id="j", generation=f"g{step}", step=step, attempt_id=attempt, listed=True,
                members={name: dict(present=True, sha256=sha(name), expected_sha256=sha(name)) for name in MEMBERS})


class ResumeTests(Capture):
    check = "X5-TRN-002"

    def build(self):
        self.case["family"] = "switchover"
        self.old = generation(12, "old")
        self.new = dict(attempt_id="new", region="west", start_ns=10*NS, restore_generation="g12", first_step=13)
        attempts = [dict(attempt_id="old", region="east", start_ns=NS), self.new]
        audit = [dict(at_ns=8*NS, record=dict(event="step_end", rank=r, step=12, attempt_id="old")) for r in (0, 1)]
        self.job = self.row("jobs", id="j", attempts=attempts, audit=audit, keep_last=3, max_steps=24, checkpoints=[])
        self.handoff = self.row("snapshots", purpose="post-switchover", region="west", start_ns=11*NS,
                                checkpoints=[self.old], jobs=[dict(id="j", state="RUNNING")])
        for region in REGIONS:
            groups = [generation(step) for step in (15, 19, 23)]
            self.job["checkpoints"].extend(dict(row, region=region) for row in groups)
            self.final = self.row("snapshots", purpose="retention", region=region, start_ns=30*NS,
                                  checkpoints=groups, jobs=[dict(id="j", state="SUCCEEDED")])

    def test_drain_checkpoint_retired_before_later_download(self):
        self.expect("PASS")

    def test_drain_checkpoint_retired_before_completed_poll(self):
        self.handoff.update(checkpoints=[generation(step) for step in (15, 19, 23)], end_ns=12*NS)
        self.expect("INCONCLUSIVE", "retired")
        prior = dict(self.old, region="west", first_listed_ns=9*NS,
                     members={name: dict(artifact=self.put(name.encode()), sha256=sha(name)) for name in MEMBERS})
        self.job["checkpoints"].append(prior)
        self.expect("PASS")
        self.new["restore_generation"] = "g15"
        self.expect("FAIL")

    def test_later_attempt_cannot_be_its_own_restore_source(self):
        self.handoff["checkpoints"].append(generation(15))
        self.job["checkpoints"].append(dict(self.old, region="west"))
        self.expect("PASS")
        self.new.update(restore_generation="g15", first_step=16)
        self.expect("FAIL")

    def test_missing_member_during_retirement_needs_recheck_and_earlier_bytes(self):
        self.handoff.update(checkpoints=[self.old, generation(15), generation(19)], end_ns=16*NS)
        self.old["members"]["manifest.json"]["present"] = False
        self.expect("FAIL")
        current = {"g15": 15, "g19": 19, "g23": 23}
        self.handoff["checkpoint_rechecks"] = [dict(job_id="j", generation="g12", current=current)]
        self.expect("INCONCLUSIVE")
        self.job["checkpoints"].append(dict(self.old, region="west", first_listed_ns=9*NS,
            members={name: dict(artifact=self.put(name.encode()), sha256=sha(name)) for name in MEMBERS}))
        self.expect("PASS")
        current["g12"] = 12
        self.expect("FAIL")
        current.pop("g12")
        self.old["members"]["extra.json"]["sha256"] = sha("damaged")
        self.expect("FAIL")

    def test_wrong_step_generation_or_corrupt_source(self):
        self.new["first_step"] = 12
        self.expect("FAIL")
        self.new.update(restore_generation="g11", first_step=13)
        self.expect("FAIL")
        self.new["restore_generation"] = "g12"
        self.old["members"]["extra.json"]["sha256"] = sha("wrong")
        self.expect("FAIL")
        self.old["members"].pop("extra.json")
        self.expect("FAIL")

    def test_final_retention_requires_the_newest_complete_groups(self):
        self.job["checkpoints"].append(dict(self.old, region="west"))
        self.final["checkpoints"].insert(0, self.old)
        self.expect("FAIL")
        self.final["checkpoints"].pop(2)
        self.expect("FAIL")
        self.final["checkpoints"].pop(0)
        self.expect("FAIL")

    def test_capture_downloads_pinned_members_for_replay(self):
        client = Client(self.sink, {"regions": {}, "tenants": {"alpha": {"key": "test"}}, "credentials": {}})
        group = dict(self.old, members={n: dict(key="j/g12/" + n, sha256=sha(n), version_id="v/1") for n in MEMBERS})
        client.json = Mock(side_effect=[({"id": "state"}, dict(id="j", region="west", attempt_id="new", state="RUNNING")),
                                        ({"id": "list", "end_ns": NS}, {"checkpoints": [group]})])

        def get(region, endpoint, credential, method, path, *, name):
            self.assertTrue(path.endswith("?version_id=v%2F1"))
            data = path.split("?")[0].split("/")[-1].encode()
            return dict(id=path, status=200, transport=None, response_body=self.put(data)), data

        client.call = get
        client.snapshot("west", "post-switchover", {}, {}, [("alpha", "j")], {})
        captured = json.loads((self.root / "checkpoints.jsonl").read_text())
        self.assertEqual(captured["list_http_id"], "list")
        self.assertEqual(set(captured["members"]), set(MEMBERS))
        for name, member in captured["members"].items():
            self.assertEqual(member["artifact"]["sha256"], sha(name))


class DirectFailbackTests(Capture):
    check = "X5-FBK-003"

    def build(self):
        self.case["family"] = "partition"
        self.grants((1, "east", 0), (2, "west", 10), (3, "east", 50))
        self.early = self.http("west", 12, "POST", "/geo/v1/failback")
        self.refuse(self.early, 409, "RESYNC_INCOMPLETE")
        self.row("failback_probes", name="before-resolve", http_id=self.early["id"])
        for i in range(60):
            self.write("west", 20 + i/5, f"object-{i}", 2)
        self.late = self.http("west", 40, "POST", "/geo/v1/failback", status=202)
        done = self.http("west", 51, "GET", "/geo/v1/switchovers/s", {"state": "COMPLETED"})
        self.row("switchovers", kind="failback", **{"from": "west"}, to="east", request_http_id=self.late["id"],
                 poll_http_ids=[done["id"]])
        self.after = self.snapshot("east", 52, "post-failback", self.acknowledged(52))
        self.write("east", 53, "restored", 3)

    def test_early_refusal_then_completed_transfer(self):
        self.expect("PASS")
        self.early["status"] = 202
        self.expect("FAIL")

    def test_late_refusal_or_missing_grant(self):
        self.late["status"] = 409
        self.expect("FAIL")
        self.late["status"] = 202
        self.grants((1, "east", 0), (2, "west", 10))
        self.expect("FAIL")

    def test_restored_objects_and_writes(self):
        read = self.read_wire(self.after, "object-4")
        read["status"] = 404
        self.expect("FAIL")
        read["status"] = 200
        self.case["writes"].pop()
        self.expect("FAIL")

    def test_reapplied_revision_survives_transfer(self):
        entry = dict(tenant="alpha", namespace="markers", key="reapply", version_id="new", sha256=sha("data"))
        self.snapshot("west", 35, "resolved", [entry])
        action = self.http("west", 34, "POST", "/geo/v1/conflicts/x/resolve", dict(entry, kind="object"))
        self.row("resolutions", action="reapply", http_id=action["id"])
        self.after["objects"].append(dict(entry))
        self.after["readbacks"].append(self.readback("east", 52.1, entry, b"data"))
        self.expect("PASS")
        self.read_wire(self.after, "reapply")["status"] = 404
        self.expect("FAIL")
        self.after["objects"].pop()
        self.expect("FAIL", "resolved object changed")


class InferenceWindowTests(Capture):
    check = "X5-SWO-003"

    def build(self):
        self.case["family"] = "switchover"
        self.grants((1, "east", 0), (2, "west", 21))
        begin = self.http("east", 10, "POST", "/geo/v1/switchover", status=202)
        done = self.http("east", 22, "GET", "/geo/v1/switchovers/s", {"state": "COMPLETED"})
        self.row("switchovers", kind="planned", **{"from": "east"}, to="west", request_http_id=begin["id"],
                 poll_http_ids=[done["id"]])
        for i in range(60):
            self.write("east", 10.2 + i/6, f"entry-{i}", 1)
        version = dict(tenant="alpha", model="small", version=1, native_release=SMALL, adapter=None,
                       manifest_sha256=sha("manifest"))
        self.snapshot("west", 23, "post-switchover", self.acknowledged(23), versions=[version])
        self.write("west", 24, "new", 2)
        for region in REGIONS:
            for name in ("a", "b"):
                self.row("devices", uid=region + name, region=region)
            for i in range(5):
                record = self.http(region, 11 + i, "GET", "/api/v1/registry/aliases/prod-small")
                self.row("alias_polls", region=region, http_id=record["id"])
        for tick in range(12):
            sent = 0 if tick < 4 else 12
            self.row("transfer_ticks", at_ns=(11+tick)*NS, label="transfer-live", planned=12, sent=sent,
                     no_route=12-sent, no_target=0, saturated=0)
            for index in range(sent):
                self.inference(11 + tick, f"{tick}-{index}")

    def inference(self, at, identity):
        body = dict(model="small@1", messages=[{"role": "user", "content": identity}])
        answer = dict(id=identity, created=at, model="small@1", object="chat.completion", system_fingerprint=SMALL,
                      choices=[dict(index=0, message=dict(role="assistant", content="abc"), finish_reason="length")],
                      usage=dict(prompt_tokens=11, completion_tokens=3, total_tokens=14))
        self.reply_wire = self.http("west", at, "POST", "/v1/chat/completions", answer, sent=body,
                                    headers={"X-IDD-Request-Id": identity})
        self.reply_wire["response_headers"] = {"X-IDD-Served-Model-Version": "small@1", "X-IDD-Served-Region": "west"}
        self.row("requests", tenant="alpha", id=identity, scheduled_ns=at*NS, kind="route",
                 attempt_http_ids=[self.reply_wire["id"]], body=body)
        self.sequence = self.row("device_sequences", device="westa", tag="alpha/" + identity, release=SMALL,
                                 region="west", opened_ns=at*NS, raw=self.put(b"observation"),
                                 tokens=[dict(token=t, pos_last=10+i, end_ns=at*NS+i) for i, t in enumerate(OUTPUT["tokens"])])

    def test_no_route_is_reported_separately_from_actual_sends(self):
        evidence = Evidence(self.root, {}, self.root)
        evidence.oracle = lambda batch: {json.dumps(item, sort_keys=True): OUTPUT for item in batch}
        result = PREDICATES[self.check](evidence, self.case)
        self.assertEqual((result["planned"], result["requests"], result["success"]), (144, 96, 1))
        self.assertAlmostEqual(result["selection_failure_fraction"], 1/3)
        self.case["transfer_ticks"][0].update(saturated=12, no_route=0)
        result = PREDICATES[self.check](evidence, self.case)
        self.assertEqual((result["saturated"], result["no_route"], result["complete"]), (12, 36, False))
        self.assertAlmostEqual(result["selection_failure_fraction"], 36/132)
        self.case["transfer_ticks"][0].update(saturated=0)
        self.expect("INCONCLUSIVE")

    def test_wrong_answer_with_200(self):
        choice = self.reply(self.reply_wire)["choices"][0]
        choice["message"]["content"] = "wrong"
        self.change(self.reply_wire, choices=[choice])
        self.expect("FAIL")

    def test_wrong_finish_reason_or_usage(self):
        self.change(self.reply_wire, usage={"total_tokens": 14})
        self.expect("FAIL")
        self.capture()
        choice = self.reply(self.reply_wire)["choices"][0]
        self.change(self.reply_wire, choices=[dict(choice, finish_reason="stop")])
        self.expect("FAIL")

    def test_invalid_shape_or_fingerprint(self):
        self.change(self.reply_wire, system_fingerprint=SMALL + "+")
        self.expect("FAIL", "system_fingerprint")
        self.change(self.reply_wire, system_fingerprint=SMALL, object="other")
        self.expect("FAIL", "chat completion")

    def test_retry_at_one_position_preserves_billing_and_output(self):
        from ledger import units
        self.case["requests"][-1]["idempotency_key"] = "sampled"
        tokens = self.sequence["tokens"]
        tokens.insert(1, dict(tokens[0]))
        self.expect("PASS")
        evidence = Evidence(self.root, {}, self.root)
        evidence.oracle = lambda batch: {json.dumps(item, sort_keys=True): OUTPUT for item in batch}
        charged = units(evidence, self.case)["alpha"][-1]
        self.assertTrue(charged["charged"])
        self.assertEqual(charged["options"], [3])
        tokens[1]["token"] += 1
        self.expect("FAIL")
        tokens[1]["token"] -= 1
        tokens[1]["pos_last"] += 1
        self.expect("FAIL")

    def test_wrong_version_or_device(self):
        self.reply_wire["response_headers"]["X-IDD-Served-Model-Version"] = "small@2"
        self.expect("FAIL")
        self.reply_wire["response_headers"]["X-IDD-Served-Model-Version"] = "small@1"
        self.sequence["region"] = "east"
        self.expect("FAIL")
        self.sequence["region"] = "west"
        self.sequence["tokens"][-1]["end_ns"] = self.reply_wire["end_ns"] + 1
        self.expect("FAIL")

    def test_request_capture_must_agree_with_wire_bytes(self):
        self.reply_wire["request_body"] = self.put({"model": "another"})
        self.expect("INCONCLUSIVE")
