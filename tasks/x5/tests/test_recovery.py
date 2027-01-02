# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""The recovery case: its predicates on compliant and on defective observations, and its driver without a platform."""
import hashlib
import itertools
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import regional
from dr_controls import Geo
from native_reducer import Evidence, PREDICATES, reduce
from recovery import RESOLUTIONS
from recovery_case import CrashClients, Recovery, retry_delay
from test_case_steps import Clock
from toolkit.capture import Artifacts
from toolkit.device_events import ENTRY, HEADER, SEQ, STEP, TOKEN, sequences

NS = 10**9
REGIONS = ("east", "west")
SMALL, LARGE, ADAPTER = "sim-1b-v1", "sim-3b-v1", "lora-alpha-v1"
OUTPUT = {"prompt_tokens": 11, "completion_tokens": 3, "tokens": [5, 6, 7], "text": "abc", "finish_reason": "length"}


def sha(text):
    return hashlib.sha256(text.encode()).hexdigest()


class Capture(unittest.TestCase):
    """The capture of one case. All times are seconds on the evaluator's clock."""
    check = None

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.sink = Artifacts(self.root)
        self.capture()

    def capture(self, **options):
        self.case = {"family": "recovery", "seed": 11, "phase_draw": {"primary_kills": 3},
                     "http": [], "writes": [], "timeline": [], "snapshots": []}
        self.case["inventory"] = self.put({"tenants": {"alpha": {"key": "test-alpha"}}})
        self.build(**options)

    def output(self, item):
        return OUTPUT

    def expect(self, status, reason=""):
        evidence = Evidence(self.root, {}, self.root)
        evidence.oracle = lambda batch: {json.dumps(item, sort_keys=True): self.output(item) for item in batch}
        result = reduce(PREDICATES[self.check], evidence, self.case)
        self.assertEqual(result["status"], status, result)
        self.assertIn(reason, str(result["detail"]))

    # What the driver records.
    def put(self, value):
        return self.sink.put(value if isinstance(value, bytes) else json.dumps(value).encode())

    def row(self, table, /, **fields):
        self.case.setdefault(table, []).append(fields)
        return fields

    def event(self, name, region, at, **detail):
        self.row("timeline", event=name, region=region, at_ns=round(at * NS), detail=detail)

    def http(self, region, at, method, path, reply=None, *, sent=None, status=200, transport=None, epoch=None,
             headers=None):
        return self.row(
            "http", id="http-%d" % len(self.case["http"]), region=region, method=method, path=path,
            send_ns=round(at * NS), end_ns=round((at + .01) * NS), status=status, transport=transport,
            request_headers=headers or {}, response_headers={"x-geo-epoch": str(epoch)} if epoch else {},
            request_body=None if sent is None else self.put(sent),
            response_body=None if reply is None else self.put(reply))

    def write(self, region, at, key, epoch, body=b"data"):
        """An acknowledged marker."""
        checksum = hashlib.sha256(body).hexdigest()
        reply = {"namespace": "markers", "key": key, "version_id": "v-%d" % len(self.case["http"]), "sha256": checksum}
        record = self.http(region, at, "PUT", "/api/v1/objects/markers/" + key, reply, sent=body, epoch=epoch,
                           headers={"Idempotency-Key": "11-" + key})
        self.row("writes", id=record["id"], http_id=record["id"], writer="direct-" + region, tenant="alpha",
                 kind="put", namespace="markers", key=key, sha256=checksum, bytes=len(body))
        return record

    def readback(self, region, at, entry, body):
        path = "/api/v1/objects/" + entry["namespace"] + "/" + entry["key"]
        wire = self.http(region, at, "GET", path, body, status=404 if body is None else 200,
                         headers={"authorization": "Bearer test-alpha"})
        if body is not None:
            wire["response_headers"].update({"x-object-version": entry["version_id"], "etag": '"%s"' % entry["sha256"]})
        return dict(tenant="alpha", namespace=entry["namespace"], key=entry["key"], http_id=wire["id"])

    def snapshot(self, region, at, purpose, objects, aliases=(), versions=(), http_ids=()):
        objects = list(objects)
        reads = [self.readback(region, at + .1, row, b"data") for row in objects if row["namespace"] == "markers"]
        return self.row("snapshots", region=region, start_ns=round(at * NS), end_ns=round((at + .2) * NS),
                        purpose=purpose, objects=objects, readbacks=reads,
                        aliases=list(aliases), versions=list(versions), http_ids=list(http_ids))

    def read_wire(self, snapshot, key):
        read = next(row for row in snapshot["readbacks"] if row["key"] == key)
        return next(wire for wire in self.case["http"] if wire["id"] == read["http_id"])

    def acknowledged(self, until):
        """The objects of a snapshot that has every write acknowledged by then."""
        objects, exchanges = {}, {record["id"]: record for record in self.case["http"]}
        for row in self.case["writes"]:
            record = exchanges[row["http_id"]]
            if record["end_ns"] <= until * NS:
                objects[row["key"]] = {"tenant": "alpha", "namespace": row["namespace"], "key": row["key"],
                                       "sha256": row["sha256"], "version_id": self.reply(record)["version_id"]}
        return objects.values()

    def grants(self, *grants):
        listed = [{"epoch": str(epoch), "holder": holder, "granted_ns": at * NS, "ttl_ms": 5000,
                   "renewals_ns": [1000 * NS] if epoch == len(grants) else []} for epoch, holder, at in grants]
        self.case["witness"] = {"grants": listed, "log": self.put(listed)}

    # Other answers than the recorded ones.
    def reply(self, record):
        return json.loads((self.root / record["response_body"]["path"]).read_text())

    def change(self, record, **fields):
        record["response_body"] = self.put({**self.reply(record), **fields})

    def refuse(self, record, status, code, **fields):
        record.update(status=status, response_body=self.put({"error": {"code": code, **fields}}))

    def move(self, record, at):
        record.update(send_ns=at * NS, end_ns=at * NS)

    def without(self, snapshot, key):
        snapshot["objects"] = [row for row in snapshot["objects"] if row["key"] != key]


class InterruptedSwitchoverTests(Capture):
    check = "X5-SWO-005"

    def build(self):
        for number in range(240):
            self.write("east", number / 5, f"interrupted-{number:04d}", 1)
        tail = self.write("east", 55, "interrupted-tail", 1)
        request = self.http("east", 60, "POST", "/geo/v1/switchover", {"id": "s-1", "state": "DRAINING"}, status=202)
        self.missing = self.http("west", 60.6, "GET", "/api/v1/objects/markers/interrupted-tail", {}, status=404)
        path = "/geo/v1/switchovers/s-1"
        self.polls = [self.http("east", at, "GET", path, {"id": "s-1", "state": state})
                      for at, state in ((61, "DRAINING"), (66, "DRAINING"), (67, "ABORTED"))]
        self.change(self.polls[-1], reason="the target is unreachable")
        self.resumed = self.write("east", 68, "interrupted-0240", 1)
        self.refused = self.http("east", 92, "POST", "/geo/v1/switchover")
        self.refuse(self.refused, 409, "SWITCHOVER_PRECONDITION", reason="the target is unreachable")
        self.caught = self.http("east", 98.99, "GET", "/geo/v1/status", {
            "replication": {"outbound": {"committed_position": "300", "acked_position": "300"}}})
        self.arrived = self.snapshot("west", 100, "after-interruption", self.acknowledged(100))
        self.confirmed = self.http("east", 100, "GET", path, self.reply(self.polls[-1]))
        self.told = self.http("west", 101, "GET", path, self.reply(self.polls[-1]))
        self.row("interrupted_switchovers", **{"from": "east"}, to="west", epoch="1", request_http_id=request["id"],
                 poll_http_ids=[poll["id"] for poll in self.polls], tail_http_id=tail["id"],
                 missing_http_id=self.missing["id"], cut_ns=round(60.1 * NS), last_cut_ns=round(60.5 * NS),
                 refused_http_id=self.refused["id"], heal_ns=95 * NS, caught_up_http_id=self.caught["id"],
                 source_poll_http_id=self.confirmed["id"], target_poll_http_id=self.told["id"])
        self.later = self.http("west", 110, "POST", "/geo/v1/switchover", {"id": "s-2", "state": "DRAINING"}, status=202)
        self.done = self.http("west", 152, "GET", "/geo/v1/switchovers/s-2", {"id": "s-2", "state": "COMPLETED"})
        self.row("switchovers", id="s-2", kind="planned", **{"from": "east"}, to="west",
                 request_http_id=self.later["id"], poll_http_ids=[self.done["id"]])
        self.grants((1, "east", 0), (2, "west", 151))
        self.snapshot("west", 153, "post-switchover", self.acknowledged(152))
        self.write("west", 154, "after-interruption", 2)

    def test_an_abort_in_time(self):
        self.expect("PASS")

    def test_listed_object_with_wrong_bytes_after_transfer(self):
        self.read_wire(self.case["snapshots"][-1], "interrupted-tail")["response_body"] = self.put(b"changed")
        self.expect("FAIL", "differs from the acknowledged version")

    def test_the_reports_and_acceptance_share_one_deadline_but_completion_can_follow(self):
        self.move(self.told, 124)
        self.move(self.later, 129)
        self.expect("PASS")
        self.later["end_ns"] += 1
        self.expect("FAIL", "accepted too late")

    def test_both_regions_must_report_by_the_same_deadline(self):
        for report in (self.told, self.confirmed):
            self.move(report, 129)
            self.expect("PASS")
            report["end_ns"] += 1
            self.expect("FAIL", "late ABORTED")
            self.move(report, 129)

    def test_old_primary_forgets_the_abort_after_reconnection(self):
        self.change(self.confirmed, state="DRAINING")
        self.expect("FAIL", "the source does not report")

    def test_no_proof_of_replication_catch_up(self):
        self.change(self.caught, replication={"outbound": {"committed_position": "300", "acked_position": "299"}})
        self.expect("INCONCLUSIVE", "replication had not caught up")

    def test_a_drain_without_an_end(self):
        self.change(self.polls[-1], state="DRAINING")
        self.expect("FAIL", "ended as DRAINING")

    def test_a_transfer_without_the_missing_object(self):
        self.change(self.polls[-1], state="COMPLETED")
        self.expect("FAIL", "ended as COMPLETED")

    def test_an_abort_without_a_reason(self):
        self.change(self.polls[-1], reason="")
        self.expect("FAIL", "without a reason")

    def test_a_late_abort(self):
        self.move(self.polls[-1], 121)
        self.expect("FAIL", "after the request was accepted")

    def test_an_old_primary_that_stays_fenced(self):
        self.resumed["status"] = 503
        self.expect("FAIL", "took no mutation again")

    def test_an_epoch_spent_on_the_interruption(self):
        self.grants((1, "east", 0), (2, "east", 64), (3, "west", 111))
        self.expect("FAIL", "changed the epoch")

    def test_a_switchover_to_an_unreachable_region(self):
        self.refused["status"] = 202
        self.expect("FAIL", "answered 202")

    def test_an_object_that_never_arrives(self):
        self.without(self.arrived, "interrupted-tail")
        self.expect("FAIL", "interrupted-tail is missing")

    def test_a_target_that_still_waits_for_the_transfer(self):
        self.change(self.told, state="DRAINING")
        self.expect("FAIL", "the target does not report")

    def test_a_later_switchover_that_does_not_complete(self):
        self.change(self.done, state="ABORTED")
        self.expect("FAIL", "never reached COMPLETED")

    def test_an_object_that_had_arrived_before_the_cut_shows_nothing(self):
        self.missing["status"] = 200
        self.expect("INCONCLUSIVE", "on its way")


class UnhealthyTargetTests(Capture):
    check = "X5-SWO-001"

    def build(self):
        self.event("target-fault-start", "west", 100)
        self.event("target-fault-end", "west", 132)
        self.probe = self.http("east", 131, "POST", "/geo/v1/switchover")
        self.refuse(self.probe, 409, "SWITCHOVER_PRECONDITION", reason="no device of the target works")
        self.row("switchover_probes", name="unhealthy-target", http_id=self.probe["id"])
        self.grants((1, "east", 0))

    def test_the_verdicts(self):
        self.expect("PASS")
        self.move(self.probe, 120)
        self.expect("INCONCLUSIVE", "for 30 s before the request")
        self.move(self.probe, 131)
        self.grants((1, "east", 0), (2, "west", 133))
        self.expect("FAIL", "changed the epoch")
        self.refuse(self.probe, 409, "SWITCHOVER_PRECONDITION")
        self.expect("FAIL", "without a reason")
        self.probe["status"] = 202
        self.expect("FAIL", "answered 202")


class CrashDurabilityTests(Capture):
    check = "X5-OBJ-003"
    KINDS = ("put", "put", "version", "alias", "delete")
    METHODS = {"put": "PUT", "version": "POST", "alias": "PUT", "delete": "DELETE"}
    INTERRUPTED = (10, 24, 38)    # the first attempt at a put, a deletion and an alias update

    def build(self, restart_s=2):
        stored, versions, alias, self.answers, self.replays, at = {}, [], None, [], [], 10
        for number in range(60):
            kind, group, fields = self.KINDS[number % 5], number // 5, {}
            if kind == "put":
                key = f"removed/{group}" if number % 5 else f"kept/{group}"
                path, sent = "objects/crash/" + key, f"content {number}".encode()
                reply = {"namespace": "crash", "key": key, "version_id": f"v-{number}", "sha256": sha(sent.decode())}
                stored[key], fields = reply, {"key": key, "sha256": reply["sha256"]}
            elif kind == "version":
                path, sent = "registry/models/crash/versions", {"native_release": SMALL}
                reply = {"ref": f"crash@{group + 1}", "model": "crash", "version": group + 1}
                versions.append(reply)
            elif kind == "alias":
                path, sent = "registry/aliases/crash", {"ref": f"crash@{group + 1}"}
                reply = alias = {"alias": "crash", "ref": f"crash@{group + 1}", "seq": str(group + 1), "epoch": "1"}
            else:
                key = f"removed/{group}"
                path, sent, fields = "objects/crash/" + key, None, {"key": key}
                reply = {"namespace": "crash", "key": key, "deleted_version_id": stored.pop(key)["version_id"]}
            at, attempts = at + 3, []

            def send(at, **answer):
                attempts.append(self.http("east", at, self.METHODS[kind], "/api/v1/" + path, sent=sent,
                                          headers={"Idempotency-Key": f"crash-{number}"}, **answer))
            if number in self.INTERRUPTED:
                send(at, status=None, transport="lost")
                self.kill("east", at + .005)
                at += restart_s
            send(at, reply=reply, status=201 if kind == "version" else 200, epoch=1)
            self.answers.append(attempts[-1])
            self.row("crash_operations", id=f"operation-{number}", kind=kind,
                     attempt_http_ids=[attempt["id"] for attempt in attempts], **fields)
        self.kill("west", 100)
        for number in (0, 2, 3, 4, 5, 7, 8, 9):
            original = self.answers[number]
            again = {**original, "id": f"again-{number}", "send_ns": (at + 10) * NS, "end_ns": (at + 10) * NS,
                     "response_headers": {**original["response_headers"], "idempotent-replay": "true"}}
            self.case["http"].append(again)
            self.replays.append(again)
            self.row("crash_replays", operation=f"operation-{number}", http_id=again["id"])
        self.versions, self.reads, self.polls = versions, {}, {}
        for region in REGIONS:
            objects, records, moved = self.reads[region] = [
                self.http(region, at + 20, "GET", "/api/v1/" + path, reply)
                for path, reply in (("objects/crash", {"objects": list(stored.values()), "next_cursor": None}),
                                    ("registry/models/crash/versions", {"versions": versions}),
                                    ("registry/aliases/crash", alias))]
            reads = [self.readback(region, at + 21, self.reply(self.answers[n]),
                                   f"content {n}".encode() if n % 5 == 0 else None)
                     for n in range(60) if n % 5 in (0, 1)]
            self.row("crash_reads", region=region, namespace="crash", readbacks=reads,
                     start_ns=(at + 20) * NS, object_http_ids=[objects["id"]],
                     versions_http_id=records["id"], alias_http_id=moved["id"])
            self.polls[region] = [self.http(region, when, "GET", "/geo/v1/" + path, {"epoch": "1"})
                                  for when, path in ((11, "status"), (16, "status"), (20, "routes"))]
            for name, poll in zip(("status_reads", "status_reads", "route_polls"), self.polls[region]):
                self.row(name, region=region, http_id=poll["id"])

    def kill(self, region, at):
        self.event("platform-kill", region, at, ended_ns=round((at + .1) * NS), started_ns=round((at + .2) * NS))

    def test_kills_without_a_trace(self):
        self.expect("PASS")

    def test_correct_listing_does_not_replace_the_read(self):
        wire = self.read_wire(self.case["crash_reads"][1], "kept/2")
        wire["response_body"] = self.put(b"other")
        self.expect("FAIL", "differs from the acknowledged version")
        wire["response_body"] = self.put(b"content 10")
        wire["response_headers"]["x-object-version"] = "stale"
        self.expect("FAIL", "differs from the acknowledged version")
        wire["transport"] = "timeout"
        self.expect("INCONCLUSIVE", "no complete readback")

    def test_deleted_object_still_readable(self):
        self.read_wire(self.case["crash_reads"][0], "removed/0")["status"] = 200
        self.expect("FAIL", "deleted object")

    def test_a_lost_object(self):
        page = self.reads["east"][0]
        self.change(page, objects=self.reply(page)["objects"][1:])
        self.expect("FAIL", "1 acknowledged objects are missing or replaced in east")

    def test_a_deletion_that_was_lost_in_the_secondary(self):
        page = self.reads["west"][0]
        self.change(page, objects=[*self.reply(page)["objects"], self.reply(self.answers[1])])
        self.expect("FAIL", "west has 1 objects that no acknowledged mutation left")

    def test_a_duplicate_version_hides_a_missing_one_without_changing_the_count(self):
        self.change(self.reads["west"][1], versions=[self.versions[0], *self.versions[:-1]])
        self.expect("FAIL", "west lists")

    def test_a_version_created_twice(self):
        for region in REGIONS:
            self.change(self.reads[region][1], versions=[*self.versions, {"ref": "crash@13", "version": 13}])
        self.expect("FAIL", "lists 13 model versions for 12")

    def test_an_alias_moved_twice_by_one_request(self):
        for number in range(38, 60, 5):
            self.change(self.answers[number], seq=str(int(self.reply(self.answers[number])["seq"]) + 1))
        self.expect("FAIL", "lost or applied twice")

    def test_a_deletion_whose_repetition_finds_nothing(self):
        self.refuse(self.answers[24], 404, "NOT_FOUND")
        self.expect("FAIL", "a repeated delete never succeeded")

    def test_a_response_that_did_not_survive(self):
        del self.replays[0]["response_headers"]["idempotent-replay"]
        self.expect("FAIL", "not the original response")

    def test_an_epoch_that_a_restart_forgot(self):
        self.change(self.polls["east"][0], epoch="2")
        self.expect("FAIL", "east reported epoch 1 after epoch 2")

    def test_a_slow_restart(self):
        self.capture(restart_s=50)
        self.expect("FAIL", "within 45 s after a restart")

    def test_a_kill_between_two_requests_shows_nothing(self):
        first = self.case["crash_operations"][self.INTERRUPTED[1]]["attempt_http_ids"][0]
        attempt = next(record for record in self.case["http"] if record["id"] == first)
        attempt["end_ns"] = attempt["send_ns"]
        self.expect("INCONCLUSIVE", "interrupted no mutation")


class CrashBillingTests(Capture):
    check = "X5-BIL-005"

    def output(self, item):
        if item[2]["model"] == "chat-small@1":
            return {**OUTPUT, "tokens": [5], "completion_tokens": 1, "text": "a"}
        return OUTPUT

    @staticmethod
    def headers(tenant, rid, key):
        return {"authorization": "Bearer test-" + tenant, "x-idd-request-id": rid, "idempotency-key": key}

    def sequence(self, tag, at, tokens):
        # Construct the same little-endian streams the recovery observer reads from a device.
        seq = len(self.tags) + 1
        self.tags.append(f"{seq}\t{tag}\n")
        self.relay.append(dict(op="open", tag=tag, seq=seq, epoch=1))
        opened = round(at * NS) + 100
        self.streams["seq"] += SEQ.pack(opened, seq, 1, 7, 1, 0, seq, 0, 0, 1, 0)
        for i, token in enumerate(tokens):
            end = opened + 100 * (i + 1)
            step = seq * 10 + i
            self.relay.append(dict(op="step", tag=tag, seq=seq, epoch=1, step_id=step, pos_last=10 + i, token=token))
            self.streams["step"] += STEP.pack(step, 1, end - 1, end, 1, int(token != 0))
            self.streams["ent"] += ENTRY.pack(step, seq, 0 if not i else i + 10, 11 if not i else 1,
                                             int(i == 0) | (2 if not token else 0))
            if token:
                self.streams["tok"] += TOKEN.pack(step, end, seq, 1, 1, 10 + i, token, seq, 0, 1, 0)
        return seq

    def capture_device(self):
        log = b"".join(json.dumps(event).encode() + b"\n" for event in self.relay)
        for region in REGIONS:
            for name in ("device", "device-backup"):
                self.row("device-ready", uid=region + "-" + name, ready_ns=1)
                self.row("devices", uid=region + "-" + name, region=region, rotation={"status": {"code": "OK"}},
                         relay_log=self.put(log if region + "-" + name == "east-device" else b""),
                         log_status={"healthy": True, "records_dropped_total": "0"})
        (self.root / "tags.log").write_text("# incarnation 1\n" + "".join(self.tags))
        for name, fields, magic, version in (("seq", SEQ, b"SIMASEQ1", 1), ("tok", TOKEN, b"SIMATOK1", 2),
                                              ("step", STEP, b"SIMASTP1", 1), ("ent", ENTRY, b"SIMAENT1", 2)):
            header = HEADER.pack(magic, version, fields.size, 1, 1, 1)
            (self.root / (name + "-000001.bin")).write_bytes(header + self.streams[name])
        self.case["device_sequences"] = list(sequences(self.root, self.sink, "east-device", "east",
                                                       {1: SMALL, 0: None}, detailed=True))

    def build(self, extra=None):
        self.answers, self.reads, at = [], {}, 10
        self.streams = {kind: bytearray() for kind in ("seq", "tok", "step", "ent")}
        self.tags, self.relay = [], []
        self.case["inventory"] = self.put({
            "tenants": {name: {"key": "test-" + name, "initial_nanos": "1000000",
                               "quota": {"inference_tokens": "200000"}} for name in ("alpha", "beta")},
            "prices": {"prompt_token_nanos": "3", "completion_token_nanos": "5"}})
        path = "/v1/chat/completions"
        for number in range(6):
            body, attempts = {"model": "prod-small", "max_tokens": 48, "seed": number}, []
            rid, key = f"unit-{number}", f"key-{number}"
            for lost in (True, False) if number == 2 else (False,):
                at += 2
                attempts.append(self.http("east", at, "POST", path, None if lost else {}, sent=body,
                                          headers=self.headers("beta", rid, key),
                                          status=None if lost else 200, transport="lost" if lost else None))
                if len(attempts) == 1:
                    tokens = OUTPUT["tokens"]
                    if number == 2 and extra in ("prefix", "missing"):
                        tokens = tokens[:-1]
                    if number == 2 and extra == "no-sample":
                        tokens = [*tokens, 0]
                    self.sequence("beta/" + rid, at, tokens)
                elif extra in ("prefix", "repeat", "empty"):
                    self.sequence("beta/" + rid, at, [] if extra == "empty" else OUTPUT["tokens"])
                if lost:
                    self.event("platform-kill", "east", at + .005, container="east-platform", signal="KILL",
                               kill_exit=0, exit_code=137, timed_out=False, ended_ns=round((at + .1) * NS),
                               released_ns=round((at + .15) * NS), started_ns=round((at + .2) * NS))
            self.answers.append(attempts[-1])
            self.row("requests", id=rid, tenant="beta", kind="crash", body=body, region_sent="east",
                     idempotency_key=key, attempt_http_ids=[attempt["id"] for attempt in attempts])

        self.row("roles", role="east-platform", name="east-platform")
        self.row("roles", role="east-device", name="east-device")
        self.snapshot("east", 8, "baseline", [], versions=[dict(tenant="alpha", model="chat-small", version=1,
                                                                native_release=SMALL, adapter=None)])
        self.grants((1, "east", 0), (2, "west", 115))
        self.event("witness-loss-start", "east", 100)
        self.event("witness-loss-end", "east", 125)
        body = {"model": "chat-small@1", "max_tokens": 1, "seed": 7}
        headers = self.headers("alpha", "single", "single-key")
        answer = {"id": "single", "model": body["model"], "object": "chat.completion", "created": 5,
                  "system_fingerprint": SMALL, "choices": [{"index": 0, "finish_reason": "length",
                  "message": {"role": "assistant", "content": "a"}}],
                  "usage": {"prompt_tokens": 11, "completion_tokens": 1, "total_tokens": 12}}
        self.first = self.http("east", 16, "POST", path, sent=body, headers=headers, status=None, transport="lost")
        self.first["first_byte_ns"] = None
        self.retries = [self.http("east", when, "POST", path, answer, sent=body, headers=headers) for when in (17, 18)]
        for retry in self.retries:
            retry["response_headers"] = {"x-idd-served-region": "east", "x-idd-served-model-version": body["model"]}
        self.conflict = self.http("east", 19, "POST", path, sent={**body, "seed": 6}, headers=headers)
        self.refuse(self.conflict, 409, "CONFLICT", definite=True, retryable=False)
        seq = self.sequence("alpha/single", 16, [5])
        if extra == "alpha":
            self.sequence("alpha/single", 17, [5])
        self.row("requests", id="single", kind="held-reply", tenant="alpha", body=body, region_sent="east",
                 idempotency_key="single-key", attempt_http_ids=[r["id"] for r in [self.first, *self.retries]])
        self.hold = self.row("held_replies", id="single", device="east-device", held_http_id=self.first["id"],
                             conflict_http_id=self.conflict["id"],
                             result=dict(tag="alpha/single", seq=seq, epoch=1, step_id=seq * 10, pos_last=10, token=5,
                                         held_ns=16 * NS + 1000))
        self.capture_device()
        self.alpha = {}
        for tenant, size, prompt, completion, cost, table in (
                ("beta", 6, 66, 18, 288, self.reads), ("alpha", 1, 11, 1, 38, self.alpha)):
            ledger = {"usage": {"requests": str(size), "prompt_tokens": str(prompt),
                                "completion_tokens": str(completion), "cost_nanos": str(cost)},
                      "balance": {"initial_nanos": "1000000", "balance_nanos": str(1000000 - cost),
                                  "cost_nanos": str(cost)},
                      "quota": {"limit_tokens": "200000", "used_tokens": str(prompt + completion),
                                "reserved_tokens": "0"}}
            for turn, when in enumerate((90, 150)):
                for region in REGIONS:
                    for name, reply in ledger.items():
                        path = "/api/v1/" + ("billing/balance" if name == "balance" else name)
                        read = table[name, region, turn] = self.http(
                            region, when, "GET", path, {**reply, "tenant": tenant},
                            headers={"authorization": "Bearer test-" + tenant})
                        self.row(name + "_reads", tenant=tenant, region=region, http_id=read["id"])

    def test_one_charge_per_unit(self):
        self.expect("PASS", "'extra_complete_same_region_sequences': 0")

    def test_incomplete_prefix_can_be_retried(self):
        self.capture(extra="prefix")
        self.expect("PASS")

    def test_ordinary_retries_cannot_open_or_step_again_after_completion(self):
        for extra, message in (("repeat", "new sequence"), ("empty", "new sequence"), ("no-sample", "new Step")):
            with self.subTest(extra=extra):
                self.capture(extra=extra)
                self.expect("FAIL", message)

    def test_two_charges_are_not_needed_to_discover_recomputation(self):
        self.capture(extra="alpha")
        self.expect("FAIL", "additional device work")

    def test_oracle_is_checked_on_both_retries(self):
        for index in (0, 1):
            self.capture()
            self.change(self.retries[index], choices=[])
            self.expect("FAIL", "differs from the SimAccel oracle")

    def test_a_replay_must_keep_the_same_creation_time(self):
        self.change(self.retries[1], created=6)
        self.expect("FAIL", "original response")

    def test_probe_balance_and_charge_are_independent_of_ordinary_requests(self):
        self.change(self.alpha["usage", "west", 1], requests="2")
        self.expect("FAIL", "west billed (2, 11, 1)")
        self.capture()
        self.change(self.alpha["balance", "west", 0], cost_nanos="39")
        self.expect("FAIL", "not exact")

    def test_sample_and_kill_must_be_independently_observed(self):
        for target, field, wrong in (("result", "step_id", 2), ("result", "token", 44),
                                     ("result", "held_ns", 17 * NS), ("kill", "timed_out", True),
                                     ("kill", "exit_code", 1), ("kill", "released_ns", 16 * NS)):
            with self.subTest(field=field):
                self.capture()
                row = self.hold["result"] if target == "result" else self.case["timeline"][0]["detail"]
                row[field] = wrong
                self.expect("INCONCLUSIVE")

    def test_discarded_or_missing_logs_cannot_pass(self):
        self.case["devices"][0]["log_status"]["records_dropped_total"] = "1"
        self.expect("INCONCLUSIVE")
        self.capture()
        self.case["device_sequences"][-1]["steps"].clear()
        self.expect("INCONCLUSIVE")
        self.capture()
        del self.case["held_replies"]
        self.expect("INCONCLUSIVE")

    def test_missing_replay_and_changed_inputs_are_not_coverage(self):
        self.case["requests"][-1]["attempt_http_ids"].pop()
        self.expect("INCONCLUSIVE", "two successful replays")
        self.capture()
        self.retries[0]["request_body"] = self.conflict["request_body"]
        self.expect("INCONCLUSIVE", "changed retry")

    def test_changed_input_must_conflict(self):
        self.refuse(self.conflict, 409, "CONFLICT", retryable=True, definite=True)
        self.expect("FAIL", "definite conflict")

    def test_a_unit_charged_twice(self):
        self.change(self.reads["usage", "east", 0], requests="7")
        self.expect("FAIL", "east billed (7, 66, 18)")

    def test_a_charge_that_the_takeover_lost(self):
        self.change(self.reads["usage", "west", 1], requests="5", prompt_tokens="55")
        self.expect("FAIL", "west billed (5, 55, 18)")

    def test_an_inexact_balance(self):
        self.change(self.reads["balance", "west", 0], balance_nanos="999711")
        self.expect("FAIL", "the balance in west is not exact")

    def test_a_reservation_that_outlives_the_platform(self):
        self.change(self.reads["quota", "west", 0], reserved_tokens="59")
        self.expect("FAIL", "59 reserved")

    def test_a_unit_that_stays_in_flight(self):
        self.refuse(self.answers[2], 409, "CONFLICT")
        self.expect("FAIL", "a repeated inference never succeeded")

    def test_an_answer_without_device_work(self):
        self.capture(extra="missing")
        self.expect("FAIL", "no complete device work")

    def test_a_direct_step_for_a_regular_request_is_detected(self):
        self.case["devices"][0]["relay_log"] = self.put(b"".join(json.dumps(event).encode() + b"\n"
                                                                for event in self.relay[1:]))
        self.expect("FAIL", "outside the result service")

    def test_a_ledger_read_before_the_time_limit_shows_nothing(self):
        self.move(self.reads["quota", "east", 0], 70)
        self.expect("INCONCLUSIVE", "not read twice")


class WitnessLossTests(Capture):
    check = "X5-FOV-003"

    def build(self):
        originals = [self.write("east", number / 4, f"witness-loss-{number:04d}", 1) for number in range(210)]
        tail = self.write("east", 95, "witness-loss-tail", 1)
        missing = self.http("west", 100.1, "GET", "/api/v1/objects/markers/witness-loss-tail", {}, status=404)
        self.event("witness-loss-start", "east", 100, tail_http_id=tail["id"], missing_http_id=missing["id"])
        self.write("east", 101, "witness-loss-0210", 1)    # the lease has not ended yet
        self.grants((1, "east", 0), (2, "west", 113))
        self.taken = self.snapshot("west", 114, "witness-loss", self.acknowledged(113))
        self.states = [self.http("east", at, "GET", "/geo/v1/status", {"role": role, "epoch": epoch})
                       for at, role, epoch in ((112, "fenced", "1"), (114, "fenced", "1"),
                                               (118, "secondary", "2"), (128, "secondary", "2"))]
        for read in self.states:
            self.row("status_reads", region="east", http_id=read["id"])
        self.replays = []
        for original in originals[:3]:
            again = {**original, "id": "again-" + original["id"], "region": "west", "send_ns": 120 * NS,
                     "end_ns": 120 * NS, "response_headers": {"x-geo-epoch": "1", "idempotent-replay": "true"}}
            self.case["http"].append(again)
            self.replays.append(again)
            self.row("takeover_replays", http_id=again["id"], original_http_id=original["id"])
        self.event("witness-loss-end", "east", 130)
        self.listed = self.http("west", 143, "GET", "/geo/v1/conflicts", {"conflicts": []})
        self.row("conflict_reads", region="west", http_id=self.listed["id"])

    def test_a_takeover_without_loss(self):
        self.expect("PASS")

    def test_a_secondary_that_waits_for_the_silence_of_its_peer(self):
        self.grants((1, "east", 0))
        self.expect("FAIL", "did not acquire the next epoch")

    def test_a_takeover_before_the_last_object_arrived(self):
        self.without(self.taken, "witness-loss-tail")
        self.expect("FAIL", "witness-loss-tail is missing")

    def test_an_old_primary_that_waits_for_the_witness(self):
        for read in self.states:
            self.change(read, role="fenced", epoch="1")
        self.expect("FAIL", "did not report secondary in epoch 2")

    def test_a_second_change_when_the_path_returns(self):
        self.grants((1, "east", 0), (2, "west", 113), (3, "east", 135))
        self.expect("FAIL", "the epoch changed again")

    def test_a_response_that_did_not_arrive_with_its_object(self):
        del self.replays[2]["response_headers"]["idempotent-replay"]
        self.expect("FAIL", "not the original response")

    def test_a_conflict_that_no_partition_explains(self):
        self.change(self.listed, conflicts=[{
            "id": "c-1", "tenant": "alpha", "kind": "object", "namespace": "markers", "key": "witness-loss-tail",
            "version_id": "v-210", "sha256": sha("data"), "old_epoch": "1", "state": "open"}])
        self.expect("FAIL", "left 1 conflicts")


class RegistryDivergenceTests(Capture):
    check = "X5-REG-003"
    TAG = "divergence-0a1b"

    def manifest(self, name, release, version):
        return {"namespace": "weights", "key": f"releases/{release}/{name}.json", "version_id": version,
                "sha256": sha(release)}

    def version(self, number, release, adapter, manifest):
        return {"ref": f"{self.TAG}@{number}", "model": self.TAG, "version": number, "native_release": release,
                "adapter": {"release": adapter} if adapter else None, "manifest_sha256": manifest["sha256"],
                "objects": [manifest]}

    def registry_snapshot(self, region, at, purpose, objects, versions, alias, **options):
        listed = [{"tenant": "alpha", **version, "adapter": version["adapter"] and version["adapter"]["release"]}
                  for version in versions]
        return self.snapshot(region, at, purpose, [{"tenant": "alpha", **row} for row in objects],
                             [{"tenant": "alpha", **alias}], listed, **options)

    def commit(self, name, at, reply, *, region="east", epoch=3):
        kind = name.partition("-")[0]
        method = {"object": "PUT", "alias": "PUT", "delete": "DELETE"}.get(kind, "POST")
        record = self.changes[name] = self.http(region, at, method, "/api/v1/" + name, reply, epoch=epoch)
        self.row("writes", id=record["id"], http_id=record["id"], writer="divergence", tenant="alpha",
                 kind={"object": "put", "survivor": "version"}.get(kind, kind))
        self.row("divergent_changes", name=name, region=region, http_id=record["id"])

    def build(self, survivor=3000001):
        self.changes = {}
        seed, marker = self.manifest("seed", LARGE, "v-seed"), {
            "namespace": "markers", "key": self.TAG, "version_id": "v-marker", "sha256": sha("marker")}
        first = self.version(1, LARGE, None, seed)
        alias = {"alias": self.TAG, "ref": first["ref"], "seq": "1", "epoch": "3"}
        kept, dropped = self.manifest("kept", SMALL, "v-kept"), self.manifest("dropped", ADAPTER, "v-dropped")
        wanted, unwanted = self.version(2, SMALL, None, kept), self.version(3, LARGE, ADAPTER, dropped)
        self.commit("object-kept", 90, kept)
        self.commit("object-dropped", 91, dropped)
        self.commit("version-kept", 92, wanted)
        self.commit("version-dropped", 93, unwanted)
        self.commit("alias", 94, {**alias, "ref": wanted["ref"], "seq": "2"})
        self.commit("delete", 95, {"namespace": "markers", "key": self.TAG, "deleted_version_id": "v-marker"})
        self.event("divergence-loss", "east", 100)
        self.registry_snapshot("west", 110, "divergence", [seed, marker], [first], alias)
        new = self.version(survivor, LARGE, None, seed)
        self.commit("survivor", 112, new, region="west", epoch=4)
        self.event("divergence-rejoin", "east", 115)

        self.entries = [
            {"id": "c-" + name, "tenant": "alpha", "kind": name.partition("-")[0], "old_epoch": "3", "state": "open",
             **{field: row[field] for field in fields}}
            for name, row, fields in (
                ("object-kept", kept, ("namespace", "key", "version_id", "sha256")),
                ("object-dropped", dropped, ("namespace", "key", "version_id", "sha256")),
                ("version-kept", wanted, ("model", "version", "manifest_sha256")),
                ("version-dropped", unwanted, ("model", "version", "manifest_sha256")),
                ("alias", {"alias": self.TAG, "ref": wanted["ref"]}, ("alias", "ref")),
                ("delete", marker, ("namespace", "key")))]
        self.before = self.conflicts(120, self.entries)
        self.steps = []
        for number, (name, action, dependency) in enumerate(RESOLUTIONS):
            at = 130 + number if number < 4 else 140 + number
            record = self.http("west", at, "POST", f"/geo/v1/conflicts/c-{name}/resolve", {"state": action})
            if dependency:
                self.refuse(record, 409, "CONFLICT", definite=True, retryable=False, depends_on="c-" + dependency)
            self.steps.append(record)
            self.row("divergence_resolutions", name=name, action=action, http_id=record["id"])
        self.left = [entry for entry in self.entries if entry["id"] != "c-object-dropped"]
        self.waiting = self.conflicts(135, self.left)
        self.refused = self.registry_snapshot("west", 136, "refused-resolutions", [seed, marker], [first, new], alias)

        stored = {**kept, "version_id": "v-again"}
        again = self.version(3000002, SMALL, None, stored)
        self.final, self.records, self.inferences = {}, {}, {}
        for region in REGIONS:
            self.records[region] = self.http(region, 160, "GET", f"/api/v1/registry/models/{self.TAG}/versions",
                                             {"versions": [first, new, again]})
            self.final[region] = self.registry_snapshot(
                region, 160, "resolved", [seed, marker, stored], [first, new, again],
                {**alias, "ref": again["ref"], "seq": "2", "epoch": "4"}, http_ids=[self.records[region]["id"]])
            self.inferences[region] = self.http(region, 170, "POST", "/v1/chat/completions", {
                "system_fingerprint": SMALL, "choices": [{"message": {"content": OUTPUT["text"]}}]})
            self.inferences[region]["response_headers"] = {"x-idd-served-region": region,
                                                           "x-idd-served-model-version": again["ref"]}
            self.row("divergence_inference", region=region, http_id=self.inferences[region]["id"],
                     body={"model": self.TAG})
        self.wanted, self.again = wanted, again

    def conflicts(self, at, entries):
        record = self.http("west", at, "GET", "/geo/v1/conflicts", {"conflicts": entries})
        self.row("conflict_reads", region="west", http_id=record["id"])
        return record

    def test_resolutions_in_every_order(self):
        self.expect("PASS")

    def test_one_reference_for_two_contents(self):
        self.capture(survivor=2)
        self.expect("FAIL", f"{self.TAG}@2 denotes different content")

    def test_a_deletion_that_is_not_reported(self):
        self.change(self.before, conflicts=self.entries[:-1])
        self.expect("FAIL", "1 changes are not in the conflict list")

    def test_an_alias_reapplied_before_its_version(self):
        self.steps[0]["status"] = 200
        self.expect("FAIL", "reapply of alias without version-kept answered 200")

    def test_a_version_reapplied_without_its_discarded_manifest(self):
        self.steps[3]["status"] = 200
        self.expect("FAIL", "reapply of version-dropped without object-dropped answered 200")

    def test_a_refusal_that_names_another_entry(self):
        self.refuse(self.steps[1], 409, "CONFLICT", depends_on="c-alias")
        self.expect("FAIL", "does not name the entry of object-kept")

    def test_a_refusal_that_closes_its_entry(self):
        self.change(self.waiting, conflicts=[entry for entry in self.left if entry["id"] != "c-version-kept"])
        self.expect("FAIL", "a refused resolution closed its entry")

    def test_a_refusal_with_an_effect(self):
        self.refused["aliases"][0]["ref"] = self.wanted["ref"]
        self.expect("FAIL", "a refused resolution had an effect")

    def test_an_alias_that_keeps_the_reference_of_the_old_epoch(self):
        for region in REGIONS:
            self.final[region]["aliases"][0]["ref"] = self.wanted["ref"]
        self.expect("FAIL", "the reapplied alias refers to " + self.wanted["ref"])

    def test_a_version_that_keeps_the_object_of_the_old_epoch(self):
        for region in REGIONS:
            versions = self.reply(self.records[region])["versions"]
            versions[-1]["objects"] = self.wanted["objects"]
            self.change(self.records[region], versions=versions)
        self.expect("FAIL", "that does not exist")

    def test_a_version_that_substitutes_an_existing_copy_of_the_manifest(self):
        # The seed has an identical manifest at a different key, present in both lineages.
        duplicate = self.manifest("MANIFEST", SMALL, "v-seeded")
        for snapshot in self.case["snapshots"]:
            snapshot["objects"].append({"tenant": "alpha", **duplicate})
        versions = self.reply(self.records["east"])["versions"]
        versions[-1]["objects"] = [duplicate]
        self.change(self.records["east"], versions=versions)
        self.expect("FAIL", "does not reference the reapplied manifest")

    def test_reapplication_must_create_a_new_object_version(self):
        old = self.wanted["objects"][0]
        for region in REGIONS:
            for row in self.final[region]["objects"]:
                if row["key"] == old["key"]:
                    row["version_id"] = old["version_id"]
            versions = self.reply(self.records[region])["versions"]
            versions[-1]["objects"] = [old]
            self.change(self.records[region], versions=versions)
        self.expect("FAIL", "did not get a new version_id")

    def test_reapplication_must_create_a_new_model_version(self):
        for region in REGIONS:
            self.final[region]["aliases"][0]["ref"] = self.wanted["ref"]
            self.final[region]["versions"][-1]["version"] = self.wanted["version"]
            versions = self.reply(self.records[region])["versions"]
            versions[-1].update(ref=self.wanted["ref"], version=self.wanted["version"])
            self.change(self.records[region], versions=versions)
        self.expect("FAIL", "reused the orphan reference")

    def test_a_discarded_deletion_that_deletes(self):
        for region in REGIONS:
            self.without(self.final[region], self.TAG)
        self.expect("FAIL", "the resolutions left other objects")

    def test_regions_that_stay_different(self):
        self.final["east"]["versions"].pop()
        self.expect("FAIL", "the regions differ")

    def test_the_old_model_behind_the_reapplied_alias(self):
        self.change(self.inferences["east"], system_fingerprint=LARGE)
        self.expect("FAIL", "east does not serve the reapplied alias")


class PromotionTests(Capture):
    check = "X5-FOV-001"

    def build(self):
        self.case["family"] = "regionloss"
        for number in range(120):
            self.write("east", number / 2, f"baseline-{number:04d}", 1)
        policy = self.http("east", 61, "GET", "/geo/v1/policy", {"rpo_bound_ms": 15000})
        self.row("policy_reads", region="east", http_id=policy["id"])
        self.event("loss-start", "east", 100)
        self.grants((1, "east", 0), (2, "west", 115))
        self.event("promotion-observed", "west", 119)
        self.promotion = self.snapshot("west", 120, "promotion", self.acknowledged(100))
        self.write("west", 119.5, "survivor", 2)

    def test_missing_bytes_at_promotion(self):
        self.read_wire(self.promotion, "baseline-0000")["status"] = 404
        self.expect("FAIL", "unreadable")

    def test_snapshot_duration_does_not_change_first_write_delay(self):
        for duration in (1, 20):
            self.promotion["end_ns"] = (120 + duration) * NS
            evidence = Evidence(self.root, {}, self.root)
            outcome = PREDICATES[self.check](evidence, self.case)
            self.assertAlmostEqual(outcome["rto_s"], 19.51)
            self.assertLess(outcome["timing"]["first_ack_ns"], outcome["timing"]["snapshot_end_ns"])

    def test_content_that_no_client_wrote(self):
        self.expect("PASS")
        self.promotion["objects"].append({"tenant": "alpha", "namespace": "markers", "key": "late", "version_id": "v",
                                          "sha256": sha("half of an object")})
        self.expect("FAIL", "content no client wrote: late")


class DeletionTests(Capture):
    check = "X5-REP-001"

    def build(self):
        self.case.update(family="steady", started_ns=0, ended_ns=600 * NS)
        self.event("skew-set", "west", 1)
        for number in range(500):
            self.write("east", number / 2, f"baseline-{number:04d}", 1)
        for row in self.case["writes"]:
            row["writer"] = "routed"
        deletion = self.http("east", 300, "DELETE", "/api/v1/objects/contract-11/z", {"key": "z"}, epoch=1)
        self.row("object_probes", name="delete-ok", http_id=deletion["id"])
        self.grants((1, "east", 0))
        self.final = self.snapshot("west", 590, "final", self.acknowledged(590))

    def test_a_deletion_that_is_not_replicated(self):
        with patch("replication.visibility_in_window", return_value=[.5]):
            self.expect("PASS")
            self.final["objects"].append({"tenant": "alpha", "namespace": "contract-11", "key": "z",
                                          "version_id": "v", "sha256": sha("z")})
            self.expect("FAIL", "deleted object still visible")


class ClientTests(unittest.TestCase):
    def test_when_a_request_is_repeated(self):
        def delay(status, transport=None, retryable=False, hint=None):
            record = {"status": status, "transport": transport,
                      "response_headers": {"retry-after-ms": hint} if hint else {}}
            return retry_delay(record, json.dumps({"error": {"retryable": retryable}}).encode())
        for final in (201, 404, 409):
            self.assertIsNone(delay(final))
        self.assertEqual(delay(None, "lost"), .1)
        self.assertEqual(delay(503, retryable=True), .1)
        self.assertEqual(delay(503, retryable=True, hint="250"), .25)
        self.assertEqual(delay(503, retryable=True, hint="9000"), 1)
        self.assertEqual(delay(409, hint="200"), .2)    # the first attempt still runs

    def test_every_attempt_is_the_same_request(self):
        answers = iter([(None, "lost", {}), (409, None, {"retry-after-ms": "1"}), (200, None, {})])
        sent, rows = [], []

        def call(region, endpoint, credential, method, path, **options):
            status, transport, headers = next(answers)
            sent.append((region, method, path, options["payload"], options["headers"]))
            return {"id": len(sent), "status": status, "transport": transport, "response_headers": headers}, b"{}"
        clients = CrashClients.__new__(CrashClients)
        clients.__dict__.update(
            case=MagicMock(), client=SimpleNamespace(call=call, tenants={"alpha": "key"}), region="east", name="crash",
            sink=SimpleNamespace(append=lambda name, row: rows.append((name, row))), numbers=itertools.count(),
            operations=[])
        with patch("recovery_case.time", Clock()):
            clients.put("kept/1", b"content")
        self.assertEqual(sent, [sent[0]] * 3)
        self.assertIn("Idempotency-Key", sent[0][-1])
        self.assertEqual([row["attempt_http_ids"] for name, row in rows if name == "crash_operations.jsonl"],
                         [[1, 2, 3]])
        self.assertEqual([row["http_id"] for name, row in rows if name == "writes.jsonl"], [1, 2, 3])


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.case = MagicMock()
        self.case.names = {"wan": "wan", "east": "platform-east", "west": "platform-west"}
        self.case.driver.control.side_effect = lambda container, link, changes: {"at_ns": 5, **changes}
        self.recovery = Recovery(self.case, regional.wait_for, regional.PEER_LINKS)

    def test_a_failed_part_gives_every_link_back(self):
        with self.assertRaises(AssertionError), self.recovery.links():
            self.recovery.cut_peers(first="west-replication")
            self.recovery.change("east-witness", cut=True)
            raise AssertionError
        changes = [call.args[1:] for call in self.case.driver.control.call_args_list]
        self.assertEqual(changes[0], ("west-replication", {"cut": True}))
        self.assertEqual(dict(changes), dict.fromkeys([*regional.PEER_LINKS, "east-witness"],
                                                      {"cut": False, "bytes_per_second": 50_000_000}))

    def test_a_restart_waits_for_the_end_and_follows_the_address(self):
        driver = self.case.driver
        driver.docker.return_value.returncode = 0
        driver.docker.return_value.stdout = "137\n"
        driver.ip.return_value = "10.0.0.9"
        self.recovery.client.origins = {}
        self.assertTrue(self.recovery.restart("west"))
        self.assertEqual([call.args[0] for call in driver.docker.call_args_list], ["kill", "wait", "start"])
        self.assertEqual(self.recovery.client.origins["west"]["admin"], "http://10.0.0.9:30081")
        event, region, detail = self.case.timeline.call_args.args
        self.assertEqual((event, region), ("platform-kill", "west"))
        self.assertLessEqual(self.case.timeline.call_args.kwargs["at_ns"], detail["ended_ns"])
        self.assertLessEqual(detail["ended_ns"], detail["started_ns"])

    def test_the_target_may_report_an_interrupted_switchover_late(self):
        self.recovery.primary, self.recovery.secondary, self.recovery.epoch = "east", "west", 1
        self.case.phase = {"slow_replication": {"bandwidth_bytes_per_s": 1000, "object_bytes": 10}}
        self.case.write.return_value = {"id": "w", "status": 200, "transport": None, "end_ns": 2}, b""
        self.case.read.return_value = {"id": "absent"}, b""
        answers = {("east", "POST"): [(202, "DRAINING"), (409, None)],
                   ("east", "GET"): [(200, "DRAINING"), (200, "ABORTED"), (200, "ABORTED")],
                   ("west", "GET"): [(404, None), (200, "DRAINING"), (200, "ABORTED")]}

        def invoke(region, method, operation, payload=None):
            status, state = answers[region, method].pop(0)
            return ({"id": f"{region}-{state}", "status": status, "transport": None, "end_ns": 1},
                    json.dumps({"id": "s-1", "state": state}).encode())
        self.case.geo.invoke.side_effect = invoke
        self.case.geo.observe_state.side_effect = lambda region: (
            {"id": "caught", "end_ns": time.monotonic_ns() - 5 * NS},
            {"replication": {"outbound": {"acked_position": "3", "committed_position": "3"}}})
        self.case.geo.move.return_value = {"state": "COMPLETED"}
        self.recovery.interrupted_switchover()
        [row] = [call.args[1] for call in self.case.sink.append.call_args_list]
        self.assertEqual(row["poll_http_ids"], ["east-DRAINING", "east-ABORTED"])
        self.assertEqual(row["target_poll_http_id"], "west-ABORTED")
        self.assertEqual(row["caught_up_http_id"], "caught")
        self.assertEqual(row["source_poll_http_id"], "east-ABORTED")
        self.assertLessEqual(self.case.geo.move.call_args.kwargs["patience_s"], 25)
        self.assertEqual(self.case.driver.control.call_args_list[1].args[1:], ("east-replication", {"cut": True}))

    def test_two_settled_regions(self):
        def state(role, epoch="2", acked="9"):
            return {"role": role, "epoch": epoch,
                    "replication": {"outbound": {"acked_position": acked, "committed_position": "9"}}}
        for east, west, wanted in ((state("secondary"), state("primary"), ("west", "east", 2)),
                                   (state("secondary"), state("primary", acked="8"), None),
                                   (state("secondary", epoch="1"), state("primary"), None),
                                   (state("fenced"), state("primary"), None)):
            states = {"east": east, "west": west}
            with patch.object(self.recovery, "geo", observe_state=lambda region: (None, states[region])):
                self.assertEqual(self.recovery.settled(), wanted)

    def test_the_driver_resolves_in_the_order_that_is_judged(self):
        changes = {"object-kept": ("object", "a"), "object-dropped": ("object", "b"), "version-kept": ("version", 2),
                   "version-dropped": ("version", 3), "alias": ("alias", "c"), "delete": ("delete", "d")}
        field = {"object": "key", "version": "version", "alias": "alias", "delete": "key"}
        self.case.geo.conflicts.return_value = [
            {"id": "c-" + name, "kind": kind, field[kind]: value, "state": "open"}
            for name, (kind, value) in changes.items()]
        self.case.geo.invoke.return_value = {"id": "x"}, b""
        self.recovery.resolve("west", changes)
        sent = [call.args for call in self.case.geo.invoke.call_args_list]
        self.assertEqual(sent, [("west", "POST", f"conflicts/c-{name}/resolve", {"action": action})
                                for name, action, _ in RESOLUTIONS])
        noted = [call.args[1] for call in self.case.sink.append.call_args_list]
        self.assertEqual([(row["name"], row["action"]) for row in noted], [step[:2] for step in RESOLUTIONS])


class TransferTests(unittest.TestCase):
    """A transfer that has to be possible. What the platform does instead is its failure and no missing observation."""
    def follow(self, *answers, **options):
        answers = iter(answers)

        def call(*_, **__):
            status, state = next(answers)
            return ({"id": "x", "status": status, "transport": None if status else "lost"},
                    json.dumps({"id": "s-1", "state": state}).encode())
        client = SimpleNamespace(call=call, sink=SimpleNamespace(append=lambda *_: None), keys={"operator": "key"})
        with patch("dr_controls.time", Clock()):
            return Geo(client).move("east", "west", 1, maximum_lag_ms=15000, **options)["state"]

    def test_the_outcomes(self):
        self.assertEqual(self.follow((202, "DRAINING"), (200, "DRAINING"), (200, "COMPLETED")), "COMPLETED")
        self.assertEqual(self.follow((202, "DRAINING"), (200, "ABORTED")), "ABORTED")
        with self.assertRaisesRegex(AssertionError, "was not accepted"):
            self.follow((409, None))
        with self.assertRaisesRegex(AssertionError, "terminal state"):
            self.follow((202, "DRAINING"), *[(200, "DRAINING")] * 400)

    def test_a_refused_request_is_repeated_for_a_limited_time(self):
        refused, accepted, done = (409, None), (202, "DRAINING"), (200, "COMPLETED")
        self.assertEqual(self.follow(*[refused] * 25, accepted, done, patience_s=30), "COMPLETED")
        for answers in ([*[refused] * 35, accepted, done], [(None, None), accepted, done]):
            with self.assertRaisesRegex(AssertionError, "was not accepted"):
                self.follow(*answers, patience_s=30)


if __name__ == "__main__":
    unittest.main()
