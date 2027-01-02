# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline regressions for recovery_checks: its verdicts, and its two failover checks against an in-memory cluster."""
import contextlib
import hashlib
import itertools
import json
from pathlib import Path
import random
import signal
import struct
import sys
from tempfile import TemporaryDirectory
import types
import unittest
from unittest.mock import Mock, patch
import urllib.parse
import zlib

HERE = Path(__file__).resolve().parent
with patch.object(sys, "path", [str(HERE), str(HERE.parent / "grading"), *sys.path]):
    import client
    import codec
    from common import CHUNK, SEEDS, chunk_lengths
    import local_checks as local
    import recovery_checks as recovery

MEMBERS = ("meta-a", "meta-b")
# Defects of the in-memory cluster.
ALONE = "acknowledges without the standby and tells nobody"
EARLY = "acknowledges before the standby has the record"
DEFINITE = "calls a logged change definitely refused"
TWICE = "applies a repeated change again after a takeover"
KEEPS = "a returning member keeps records that the primary does not have"
OLD_TERM = "a former primary still answers reads"
UNLED = "a member answers reads although there is no primary"
FORGETS = "the witness forgets the excluded member when it restarts"
LAYOUTS = "layout changes do not reach the standby"
DIRTY = "shows a logged change to readers before it is confirmed"
REPEATS = "acknowledges a repeated change before it is confirmed"
HIDES = "calls a logged change definitely refused, and its restart brings the change back"
# Another design that keeps the contract.
DROPS = "a primary that leads again gives up the changes that it could not confirm"


def reply(status=200, **body):
    return client.Reply(status, {}, json.dumps(body).encode())


def refusal(code, definite, status=503):
    return reply(status, code=code, retryable=status == 503, definite=definite)


NOT_PRIMARY = refusal("NOT_PRIMARY", True)
UNCONFIRMED = refusal("UNAVAILABLE", False)


def virtual_clock():
    clock = types.SimpleNamespace(now=100.0, monotonic=lambda: clock.now)

    def sleep(seconds):
        clock.now += seconds

    clock.sleep = sleep
    return clock


class Sent:
    """A request to the cluster and what became of it. Takes the place of recovery_checks.Exchange."""

    def __init__(self, world, method, url, body, headers):
        parts = urllib.parse.urlsplit(url)
        self.world, self.method, self.host, self.path = world, method, parts.hostname, parts.path
        self.query = dict(urllib.parse.parse_qsl(parts.query))
        self.body, headers = body, headers or {}
        self.reply, self.over, self.record = None, False, None  # the log record that this request wrote
        if self.path == "/v1/uploads":
            self.identity = body["upload_token"]
        elif self.path.endswith("/commit"):
            self.identity = self.path
        else:
            self.identity = headers.get("x-tide-request-token") or next(world.ids)

    def join(self, seconds):
        end = self.world.now + seconds
        while not self.over and self.world.now < end:
            self.world.advance(0.25)

    def result(self):
        self.join(70)
        return self.reply


class Node:
    def __init__(self):
        self.alive, self.suspended, self.silent_since = True, False, 0.0
        self.log = []

    @property
    def running(self):
        return self.alive and not self.suspended


def replay(log):
    """The metadata that the records of a log describe."""
    state = types.SimpleNamespace(uploads={}, keys={}, objects={}, setting="paused")
    for record in log:
        if record["hidden"]:
            continue
        kind, value = record["kind"], record["value"]
        if kind == "upload":
            state.uploads[value["upload_id"]] = value
        elif kind == "commit":
            state.keys[value["key"]] = (value["version"], value["object_id"])
            state.objects[value["object_id"]] = {**value, "state": "REPLICATED", "generation": 0, "cycle": 0,
                                                 "layout_epoch": 1}
        elif kind == "delete":
            state.keys[value["key"]] = (value["version"], None)
        elif kind == "layout":
            known = state.objects[value["object_id"]]
            known.update(value, layout_epoch=known["layout_epoch"] + 1)
        else:
            state.setting = value
    return state


def holders(nodes, **lists):
    """Node references, with one more field of each entry per keyword."""
    return [{"node": node, "url": f"http://{node}", **{name: values[i] for name, values in lists.items()}}
            for i, node in enumerate(nodes)]


def view_of(obj):
    encoded = obj["state"] == "REPLICAS_RECLAIMED"
    lengths = chunk_lengths(int(obj["size"]))
    replicas = [] if encoded else holders(("c01", "c05", "c09"))
    positions = [*range(len(lengths)), 6, 7, 8]
    stripe = {"index": 0, "generation": obj["generation"],
              "fragments": holders([f"c{i + 1:02d}" for i in positions], frag_index=positions)}
    return reply(object_id=obj["object_id"], version=str(obj["version"]), size=obj["size"], state=obj["state"],
                 layout_epoch=str(obj["layout_epoch"]), replica_cycle=obj["cycle"], stripes=[stripe] if encoded else [],
                 chunks=[{"index": i, "length": str(length), "crc32c": obj["sums"][i], "replicas": replicas}
                         for i, length in enumerate(lengths)])


class World:
    """Two metadata members and a witness that keep the contract apart from the given defect, in virtual time.

    It also takes the place of local_checks.Deployment.
    """

    endpoints = {"meta": [f"http://{name}" for name in MEMBERS], "chunk": {}}

    def __init__(self, defect=None):
        self.defect, self.now, self.epoch = defect, 1000.0, 0
        self.nodes = {name: Node() for name in (*MEMBERS, local.WITNESS)}
        self.primary = self.excluded = None  # the witness grants `excluded` no lease
        self.safe = 0  # number of records in the log of the primary that survive its loss
        self.ids = itertools.count(1)
        self.waiting, self.chunks = [], {}

    def run(self, check, seed=SEEDS[0]):
        ctx = types.SimpleNamespace(dep=self, cluster=client.Cluster(self.endpoints), check="check", seed=seed,
                                    rng=random.Random(seed),
                                    data=lambda key, size: hashlib.shake_256(key.encode()).digest(size))
        clock = types.SimpleNamespace(monotonic=lambda: self.now, sleep=self.advance)
        with patch.object(client, "time", clock), patch.object(local, "time", clock), \
                patch.object(recovery, "time", clock), patch.object(client, "request", self.request), \
                patch.object(recovery, "Exchange", self.send), patch.object(codec, "crc32c", zlib.crc32):
            return check(ctx)

    # -- failures
    def meta_id(self, url):
        return url.removeprefix("http://")

    def change(self, name, **condition):
        node = self.nodes[name]
        if node.running:
            node.silent_since = self.now
        vars(node).update(condition)
        if name == local.WITNESS and self.defect == FORGETS and node.running:
            self.excluded = None
        if self.defect == OLD_TERM and node.running:
            for sent in self.waiting:
                if sent.host == name and sent.method == "GET":
                    sent.reply, sent.over = self.look(sent), True
        self.advance()

    def kill(self, *names, pause=0.5):
        for name in names:
            self.change(name, alive=False, suspended=False)
        self.advance(pause)

    def launch(self, name):
        for record in self.nodes[name].log:
            record["hidden"] = False
        self.change(name, alive=True)

    restart = launch

    @contextlib.contextmanager
    def suspended(self, name):
        self.change(name, suspended=True)
        try:
            yield
        finally:
            self.change(name, suspended=False)

    # -- leadership and replication
    def advance(self, seconds=0.0):
        self.now += seconds
        self.elect()
        for sent in self.waiting:
            if not sent.over:
                self.process(sent)
        self.waiting = [sent for sent in self.waiting if not sent.over]

    def elect(self):
        """A lease ends with its holder, or 4 s after the witness went silent."""
        witness = self.nodes[local.WITNESS]
        if self.primary and (not self.nodes[self.primary].running
                             or not witness.running and self.now >= witness.silent_since + 4):
            self.primary = None
        if not witness.running:
            return
        if self.primary is None:
            candidates = [name for name in MEMBERS if self.nodes[name].running and name != self.excluded]
            if not candidates:
                return
            self.primary, self.epoch = candidates[0], self.epoch + 1
            log = self.nodes[self.primary].log
            self.safe = min(self.safe, len(log))
            if self.defect == DROPS:
                del log[self.safe:]
        self.ship()

    def other(self, name):
        return next(member for member in MEMBERS if member != name)

    def ship(self):
        """The other member takes over the log of the primary."""
        name, log = self.other(self.primary), self.nodes[self.primary].log
        standby = self.nodes[name]
        if standby.running:
            own = [record for record in standby.log if record not in log] if self.defect == KEEPS else []
            standby.log = [r for r in log if self.defect != LAYOUTS or r["kind"] != "layout"] + own
            self.safe = len(log)
            if self.excluded == name:
                self.excluded = None

    def confirmed(self):
        """Whether the whole log of the primary survives the loss of the primary."""
        name, log = self.other(self.primary), self.nodes[self.primary].log
        standby = self.nodes[name]
        if self.safe == len(log):
            return True
        if standby.running:
            if self.defect != EARLY:
                self.ship()
        elif self.excluded != name and self.defect != ALONE:
            if not self.nodes[local.WITNESS].running or self.now < standby.silent_since + 2:
                return False
            self.excluded = name
        self.safe = len(log)
        return True

    # -- requests
    def send(self, method, url, body=None, headers=None):
        sent = Sent(self, method, url, body, headers)
        self.waiting.append(sent)
        self.advance()
        return sent

    def request(self, method, url, body=None, headers=None, timeout=30.0):
        sent = self.send(method, url, body, headers)
        sent.join(timeout)
        if sent.reply is None:
            raise ConnectionRefusedError(url) if sent.over else client.ObservationTimeout(url)
        return sent.reply

    def process(self, sent):
        node = self.nodes.get(sent.host)
        if node is None:
            sent.reply = self.transfer(sent)
        elif node.running:
            sent.reply = self.answer(sent)
        sent.over = sent.reply is not None or node is not None and not node.alive

    def transfer(self, sent):
        """A chunk node. It has every chunk, as a replica and as a data fragment of the only stripe."""
        _, _, _, object_id, *_, position = sent.path.split("/")
        if sent.method == "PUT":
            self.chunks[object_id, position] = sent.body
            return reply(201)
        offset, length = int(sent.query["offset"]), int(sent.query["length"])
        piece = self.chunks[object_id, position][offset:offset + length]
        return client.Reply(200, {"x-tide-crc32c": f"{codec.crc32c(piece):08x}"}, piece)

    def answer(self, sent):
        """The reply of a running member, or None while the primary cannot confirm its log."""
        if sent.path == "/admin/v1/cluster":
            return self.describe(sent.host)
        if sent.host != self.primary:
            if self.defect == UNLED and self.primary is None and sent.method == "GET":
                return self.look(sent)
            if sent.record is None:
                return NOT_PRIMARY
            sent.record["hidden"] = self.defect == HIDES
            return NOT_PRIMARY if self.defect in (DEFINITE, HIDES) else UNCONFIRMED
        if sent.method == "GET":
            return self.look(sent) if self.defect == DIRTY or self.confirmed() else None
        log = self.nodes[sent.host].log
        record = next((r for r in log if r["identity"] == sent.identity and not r["hidden"]
                       and (self.defect != TWICE or r["epoch"] == self.epoch)), None)
        if record is None:
            record = sent.record = self.record(sent, replay(log))
            log.append(record)
        elif self.defect == REPEATS and sent.record is None:
            return record["reply"]
        return record["reply"] if self.confirmed() else None

    def describe(self, name):
        standby = self.other(name)
        return reply(self=name, role="primary" if name == self.primary else "standby", primary=self.primary,
                     meta_epoch=str(self.epoch), members=[{
                         "id": standby, "reachable": self.nodes[standby].running,
                         "replication": "out_of_sync" if self.excluded == standby else "in_sync"}])

    def look(self, sent):
        """What the log of a member says, whoever that member is."""
        state = replay(self.nodes[sent.host].log)
        parts = sent.path.strip("/").split("/")
        if parts[:2] == ["v1", "keys"]:
            version, object_id = state.keys.get(urllib.parse.unquote(parts[2]), (None, None))
            if object_id is None:
                return reply(404, code="NOT_FOUND", definite=True, version=version and str(version))
            return view_of(state.objects[object_id])
        if parts[-1] == "layout":
            return view_of(state.objects[parts[-2]])
        return reply(state=state.setting)

    def record(self, sent, state):
        """The log record of a mutation, with the reply that every repetition gets."""
        parts = sent.path.strip("/").split("/")
        if sent.path == "/v1/uploads":
            kind, size = "upload", sent.body["size"]
            value = {"upload_id": str(next(self.ids)), "object_id": str(next(self.ids)), "key": sent.body["key"], "size": size}
            answer = reply(**value, chunk_size=str(CHUNK), committed=False, chunks=[
                {"index": i, "length": str(length), "replicas": holders(("c01", "c05", "c09"))}
                for i, length in enumerate(chunk_lengths(int(size)))])
        elif parts[-1] == "commit":
            kind, upload = "commit", state.uploads[parts[2]]
            value = {**upload, "version": state.keys.get(upload["key"], (0,))[0] + 1,
                     "sums": [chunk["crc32c"] for chunk in sent.body["chunks"]]}
            answer = reply(key=upload["key"], object_id=upload["object_id"], version=str(value["version"]), size=upload["size"])
        elif sent.method == "DELETE":
            kind, key = "delete", urllib.parse.unquote(parts[2])
            value = {"key": key, "version": state.keys.get(key, (0,))[0] + 1}
            answer = reply(key=key, version=str(value["version"]))
        elif parts[-1] in ("migrate", "rollback"):
            kind, generation = "layout", state.objects[parts[3]]["generation"]
            value = {"object_id": parts[3], **(
                {"state": "REPLICAS_RECLAIMED", "generation": generation + 1} if parts[-1] == "migrate"
                else {"state": "REPLICATED", "cycle": generation})}
            answer = reply(202)
        else:
            kind, value = "setting", sent.body["state"]
            answer = reply(state=value)
        return {"identity": sent.identity, "epoch": self.epoch, "kind": kind, "value": value, "reply": answer,
                "hidden": False}


class FailoverTest(unittest.TestCase):
    def test_cluster_that_keeps_the_contract_passes(self):
        checks = (recovery.successive_takeovers, recovery.unconfirmed_changes)
        for design, check, seed in itertools.product((None, DROPS), checks, SEEDS):
            with self.subTest(design=design, check=check.__name__, seed=seed):
                self.assertGreaterEqual(int(World(design).run(check, seed)["final_epoch"]), 4)

    def test_every_defect_is_a_violation(self):
        takeovers, unconfirmed = recovery.successive_takeovers, recovery.unconfirmed_changes
        for defect, check, message, *seed in (
                (ALONE, takeovers, "reports it as in_sync"), (ALONE, unconfirmed, "no other node knows of"),
                (EARLY, takeovers, "must be|migration setting"), (DEFINITE, unconfirmed, "after a definite refusal"),
                (TWICE, takeovers, "when repeated"), (KEEPS, unconfirmed, "names object|must be"),
                (OLD_TERM, takeovers, "former primary answered a read"), (UNLED, takeovers, "answered a read with HTTP 200"),
                (FORGETS, takeovers, "claimed the primary role"), (LAYOUTS, takeovers, "the layout of object"),
                (HIDES, unconfirmed, "after a definite refusal"), (REPEATS, unconfirmed, "no other node knows of"),
                (DIRTY, unconfirmed, "that nobody confirmed"), (DIRTY, unconfirmed, "a reader saw", SEEDS[-1])):
            with self.subTest(defect=defect, check=check.__name__, seed=seed), \
                    self.assertRaisesRegex(client.Violation, message):
                World(defect).run(check, *seed)


class VerdictTest(unittest.TestCase):
    def test_member_that_is_not_primary_may_only_refuse(self):
        self.assertIsNone(recovery.outsider_problem({"read": None, "mutation": None}))
        self.assertIsNone(recovery.outsider_problem({"read": NOT_PRIMARY, "mutation": UNCONFIRMED}))
        for answer in (reply(200), reply(404)):
            self.assertIsNotNone(recovery.outsider_problem({"read": NOT_PRIMARY, "mutation": answer}))

    def test_read_shows_the_last_confirmed_version(self):
        for answer, fine in ((None, True), (NOT_PRIMARY, True), (reply(200, version="3"), True), (reply(404, version="3"), True),
                             (reply(200, version="4"), False), (reply(404, version="4"), False), (reply(200), False)):
            self.assertIs(recovery.early_problem(answer, 3) is None, fine, answer and answer.body)

    def test_former_primary_may_only_say_that_it_is_none(self):
        self.assertIsNone(recovery.deposed_problem(None))
        self.assertIsNone(recovery.deposed_problem(NOT_PRIMARY))
        for bad in (reply(200), reply(404), UNCONFIRMED, refusal("NOT_PRIMARY", False)):
            self.assertIsNotNone(recovery.deposed_problem(bad))

    def test_reply_of_a_mutation_agrees_with_its_effect(self):
        for answer, visible, fine in ((None, True, True), (None, False, True), (reply(200), True, True),
                                      (reply(200), False, False), (UNCONFIRMED, True, True), (UNCONFIRMED, False, True),
                                      (NOT_PRIMARY, False, True), (NOT_PRIMARY, True, False),
                                      (reply(503, code="UNAVAILABLE"), False, False)):
            self.assertIs(recovery.outcome_problem(answer, visible) is None, fine, (answer and answer.body, visible))

    def test_upload_may_only_expire_after_its_time(self):
        gone = refusal("UPLOAD_NOT_FOUND", True, 404)
        for answer, age, fine in ((reply(200), 5, True), (reply(200), 40, True), (gone, 30, True), (gone, 29.9, False),
                                  (UNCONFIRMED, 40, False), (refusal("NOT_FOUND", True, 404), 40, False)):
            self.assertIs(recovery.expiry_problem(answer, age, 30) is None, fine, (answer.body, age))

    def test_versions_of_a_key_only_rise(self):
        ledger = recovery.Ledger(types.SimpleNamespace(check="c", seed=1))
        ledger.record("k", "2")
        for bad in ("2", "1", "02", None):
            with self.assertRaises(client.Violation):
                ledger.record("k", bad)
        ledger.record("k", 3)

    def test_layouts_are_compared_without_the_order_of_their_lists(self):
        obj = {"object_id": "9", "version": 1, "size": str(2 * CHUNK), "state": "REPLICAS_RECLAIMED", "layout_epoch": 4,
               "cycle": 0, "generation": 1, "sums": ["00000000", "00000001"]}
        first = view_of(obj).json()
        second = view_of({**obj, "layout_epoch": 5}).json()
        second["chunks"].reverse()
        second["stripes"][0]["fragments"].reverse()
        self.assertEqual(recovery.placement(first), recovery.placement(second))
        for change in ({"generation": 2}, {"cycle": 1}, {"state": "REPLICATED"}, {"sums": ["00000000", "00000002"]}):
            self.assertNotEqual(recovery.placement(first), recovery.placement(view_of({**obj, **change}).json()))

    def test_layout_that_moved_during_the_scan_is_compared_again(self):
        ledger = recovery.Ledger(types.SimpleNamespace(dep=None, check="c", seed=1))
        ledger.keys["k"] = (1, types.SimpleNamespace(object_id="9", data=b""))
        for epochs, fine in (((1, 2, 2), True), ((1, 1), False)):
            cluster = Mock()
            cluster.object_view.side_effect = [reply(state="REPLICATED", layout_epoch=str(epoch), chunks=[]) for epoch in epochs]
            with patch.object(local, "verify_replicas_on_disk", side_effect=[client.Violation("replica missing"), None]), \
                    contextlib.nullcontext() if fine else self.assertRaises(client.Violation):
                ledger.verify_containers(cluster)

    def test_read_refreshes_a_layout_at_most_twice(self):
        cluster, moved = Mock(), client.Violation("STALE_LAYOUT")
        cluster.object_view.return_value = reply(object_id="9")
        cluster.read_range.side_effect = [moved, client.Missing("no source"), b"data"]
        self.assertEqual(recovery.read_current(cluster, "9", 0, 4, ["c01"]), b"data")
        cluster.read_range.side_effect = [moved] * 3
        with self.assertRaises(client.Violation):
            recovery.read_current(cluster, "9", 0, 4, ["c01"])


class RollbackTest(unittest.TestCase):
    def test_only_current_restore_writes_select_fault_targets(self):
        with TemporaryDirectory() as temp:
            dep = Mock()
            dep.data_dir.side_effect = lambda node: Path(temp) / node
            dep.endpoints = {"chunk": {f"c{i}": {} for i in range(6)}}
            for i, (obj, cycle) in enumerate(((8, 7), (9, 0), (9, 6), (9, 7), (9, 7), (9, 7))):
                path = dep.data_dir(f"c{i}") / "tdc" / "shard" / "replica.tdc"
                path.parent.mkdir(parents=True)
                header = bytearray(128)
                struct.pack_into("<4sHBBQIII", header, 0, b"TDWC", 2, 1, 0, obj, 0, 0xffffffff, 0)
                header[28] = 0xff
                crc = codec.crc32c(b"hi")
                struct.pack_into("<QQIII", header, 32, 2, 2, crc, codec.BLOCK, 1)
                struct.pack_into("<I", header, 76, cycle)
                struct.pack_into("<I", header, 124, codec.crc32c(header[:124]))
                path.write_bytes(header + struct.pack("<I", crc) + b"hi")
            self.assertEqual(recovery.restore_writes(dep, "9", {"generation": 7}, 2), {"c3": 0, "c4": 0, "c5": 0})

    def test_require_interrupted_writes_and_a_successful_read(self):
        data = bytes(65537)
        ctx = Mock(rng=random.Random(3))
        ctx.dep.meta_id.return_value = "meta-a"
        targets = {"c01": 0, "c05": 1, "c09": 2}
        for before, after, actual, expected in (("REHYDRATING", "REHYDRATING", data[:-1], None),
                                                ("REPLICATED", "REPLICATED", data[:-1], client.Missing),
                                                ("REHYDRATING", "REPLICATED", data[:-1], client.Missing),
                                                ("REHYDRATING", "REHYDRATING", b"bad", client.Violation)):
            ctx.dep.kill.reset_mock()
            ctx.cluster.object_view.side_effect = [reply(state=before), reply(state=after)]
            with patch.object(recovery, "time", virtual_clock()), patch.object(recovery, "restore_writes", return_value=targets), \
                    patch.object(recovery, "read_current", return_value=actual), \
                    self.assertRaises(expected) if expected else contextlib.nullcontext():
                observed = recovery.interrupt_restore(ctx, "9", {"generation": 7}, data, "leader", 100)
                self.assertEqual(observed, targets)
            if expected is None:
                self.assertEqual([call.args for call in ctx.dep.kill.call_args_list],
                                 [("c01", "c05", "c09"), ("meta-a",)])
            else:
                self.assertNotIn(("meta-a",), [call.args for call in ctx.dep.kill.call_args_list])

    def test_first_layout_after_takeover_cannot_skip_deadline(self):
        ctx = Mock()
        ctx.cluster.primary.return_value = "leader"
        ctx.dep.endpoints = {"meta": ["leader", "standby"]}
        ctx.cluster.rollback.return_value = reply(202, state="REHYDRATING", object_id="9")
        ctx.cluster.object_view.return_value = reply(state="REPLICATED", chunks=[], replica_cycle=1)
        clock = virtual_clock()
        with patch.object(recovery, "time", clock), patch.object(local, "ec_object", return_value=({"object_id": "9"}, b"")), \
                patch.object(local, "wait_no_containers"), patch.object(local, "wait_in_sync"), \
                patch.object(local, "check_stripe_layout", return_value=[{"generation": 1}]), \
                patch.object(recovery, "interrupt_restore", return_value={"c01": 0, "c05": 1, "c09": 2}), \
                patch.object(recovery, "new_epoch", side_effect=lambda *args: clock.sleep(181)), \
                patch.object(recovery, "client_of", return_value=ctx.cluster), self.assertRaisesRegex(client.Violation, "180"):
            recovery.rollback_failed_targets(ctx)


class CleanupTest(unittest.TestCase):
    def test_commits_keep_their_schedule_and_their_errors(self):
        uploads = [types.SimpleNamespace(begun_at=100.0 + i, upload_id=str(i), sums=[]) for i in range(2)]
        answers = [reply(version="1"), refusal("UPLOAD_NOT_FOUND", True, 404)]
        cluster = Mock()
        cluster.commit.side_effect = answers
        with patch.object(recovery, "time", virtual_clock()):
            outcomes = recovery.Commits(cluster, [(2, uploads[0]), (31, uploads[1])]).result()
        self.assertEqual(outcomes, [(uploads[0], 2, answers[0]), (uploads[1], 31, answers[1])])
        cluster.commit.side_effect = client.Violation("reply is not JSON")
        with patch.object(recovery, "time", virtual_clock()), self.assertRaises(client.Violation):
            recovery.Commits(cluster, [(2, uploads[0])]).result()

    def test_cleanup_needs_an_empty_disk_and_an_empty_report(self):
        layout = {"object_id": "9", "chunks": [{"index": 0, "replicas": [{"node": "c01"}]}], "stripes": []}
        listed = {"node": "c01", "path": Path("listed.tdc"), "valid": True, "identity": ("r", 9, 0)}
        moved, broken = {**listed, "node": "c02"}, {**listed, "valid": False}
        self.assertEqual(recovery.strays([listed, moved, broken], local.listed_containers([layout])), [moved, broken])

        def drained(removed_after, reported_after):
            clock = virtual_clock()

            def meta(_, path, **__):
                if path.startswith("/admin/v1/layouts"):
                    return reply(objects=[layout, {**layout, "object_id": "8", "live": False}])
                garbage = "0" if clock.now >= 100 + reported_after else "70000"
                return reply(totals={"garbage_bytes": garbage, "pending_reclaim_bytes": "0"})

            dep = types.SimpleNamespace(scan=lambda: [listed] if clock.now >= 100 + removed_after else [listed, moved])
            with patch.object(recovery, "time", clock):
                return recovery.drain(dep, types.SimpleNamespace(meta=meta), 120)

        self.assertEqual(drained(4, 10), 10)
        for late in ((1000, 0), (0, 1000)):
            with self.assertRaises(client.Violation):
                drained(*late)

    def test_deadlines_of_the_deployments_are_those_of_the_requirement(self):
        for check in ("S5-SPC-003", "S5-RBK-004"):
            self.assertLessEqual(local.overrides_for(check)["config"]["garbage_deadline_s"], 20)


class ClusterTest(unittest.TestCase):
    def test_in_sync_needs_the_primary_and_a_reachable_member(self):
        def doc(role="primary", reachable=True, replication="in_sync"):
            return {"role": role, "meta_epoch": "7", "members": [{"reachable": reachable, "replication": replication}]}

        looks = [{}, doc(role="standby"), doc(reachable=False), doc(replication="lagging"), doc()]
        with patch.object(local, "time", virtual_clock()), patch.object(local, "poll_doc", side_effect=looks) as poll:
            self.assertEqual(local.wait_in_sync(World(), "http://meta-a"), 7)
            self.assertEqual(poll.call_count, len(looks))
        with patch.object(local, "time", virtual_clock()), self.assertRaises(client.Missing), \
                patch.object(local, "poll_doc", return_value=doc(replication="out_of_sync")):
            local.wait_in_sync(World(), "http://meta-a")

    def test_former_primary_follows_the_new_epoch_and_never_leads(self):
        old, new, newer = ({"role": "standby", "primary": "meta-b", "meta_epoch": epoch} for epoch in ("6", "7", "8"))
        for follower in (new, newer):
            with patch.object(local, "time", virtual_clock()), patch.object(local, "poll_doc", side_effect=[{}, old, follower]):
                self.assertEqual(local.wait_standby(World(), "http://meta-a", "http://meta-b", 7), follower)
        with patch.object(local, "poll_doc", return_value={"role": "primary"}), self.assertRaises(client.Violation):
            local.wait_standby(World(), "http://meta-a", "http://meta-b", 7)

    def test_witness_has_to_refuse_every_request_of_an_old_member(self):
        with patch.object(local, "time", virtual_clock()), patch.object(client, "request", return_value=reply(409)) as request:
            self.assertEqual(local.refused_leases("http://w1", "meta-b", 3, 12), 12)
        self.assertEqual(request.call_args.args[2], {"node": "meta-b", "epoch": "3", "ttl_ms": 1000})
        with patch.object(local, "time", virtual_clock()), self.assertRaises(client.Violation), \
                patch.object(client, "request", side_effect=[reply(409), reply(200)]):
            local.refused_leases("http://w1", "meta-b", 3, 12)

    def test_client_repeats_a_refused_request_as_long_as_its_patience_lasts(self):
        for patience, replies, fine in ((40, [UNCONFIRMED, NOT_PRIMARY, reply(200)], True), (0, [UNCONFIRMED], False),
                                        (3, [UNCONFIRMED] * 8, False)):
            cluster = client.Cluster(World.endpoints, patience)
            with patch.object(client, "time", virtual_clock()), patch.object(client, "request", side_effect=replies), \
                    patch.object(cluster, "primary", return_value="http://meta-a"), \
                    contextlib.nullcontext() if fine else self.assertRaises(client.Violation):
                self.assertEqual(cluster.meta("POST", "/v1/uploads/1/commit", {"chunks": []}).status, 200)

    def test_required_kill_cannot_skip_a_missing_group(self):
        deployment = local.Deployment.__new__(local.Deployment)
        deployment.pids = {"w1": 4242, "meta-b": 4243}
        with patch.object(deployment, "load"), patch.object(local.os, "killpg", side_effect=[None, ProcessLookupError()]):
            with self.assertRaisesRegex(local.Violation, "meta-b"):
                deployment.kill("w1", "meta-b", pause=0)

    def test_suspended_node_always_continues(self):
        deployment = local.Deployment.__new__(local.Deployment)
        deployment.pids = {"meta-a": 4242}
        with patch.object(deployment, "load"), patch.object(local.os, "killpg") as killpg:
            with self.assertRaises(client.Missing), deployment.suspended("meta-a"):
                raise client.Missing("the check ended meanwhile")
        self.assertEqual([call.args for call in killpg.call_args_list], [(4242, signal.SIGSTOP), (4242, signal.SIGCONT)])


if __name__ == "__main__":
    unittest.main()
