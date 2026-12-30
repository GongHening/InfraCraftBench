# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Offline fixtures for the checks of interrupted and concurrent writes, streams and deadlines. No container is started.

Each verdict accepts what a compliant platform shows and rejects single deviations from it."""
import base64
from collections import Counter
from http.client import HTTPConnection
import importlib
import json
from pathlib import Path
import runpy
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "grading"))

from blobstore import Facility
import chunker
import commits
from common import MS, NS, Violation
from evidence import Exchange
import isolation
import load
import operations
import predicates
from recording import EvaluatorHTTPServer
import scriptserver
from sdk_checks import check_deadline
from view_race import Change, cut
from workload import Workload


CONFIG = json.loads((HERE / "grading/config.json").read_text())
LOST = (None, {}, b"")


def reply(status, body=None, **headers):
    return status, headers, json.dumps(body).encode() if body is not None else b""


def error(status, code, definite=True):
    return reply(status, {"error":{"code":code, "message":"", "definite":definite, "retryable":definite and status == 503}})


def exchange(ident, method, path, status, body=None, *, given=None, returned=None, **changed):
    """A recorded exchange of the tenant beta. `given` and `returned` are headers."""
    return Exchange({"id":ident, "credential":"tenant:beta", "method":method, "target":path, "req_headers":given,
                     "status":status, "resp_headers":returned, "resp_b64":base64.b64encode(json.dumps(body).encode()).decode(),
                     "start_ns":0, "end_ns":MS, "outcome":"complete", **changed})


def retrieved(work, doc, version, **changed):
    """A complete retrieval that returns every chunk of one version, or nothing for an absent document."""
    limits = work.config["chunk"]
    count = len(chunker.chunk(doc.text.encode(), limits["max_bytes"], limits["overlap_bytes"])) if version else 0
    rows = [{"chunk_id":f"{doc.doc_id}~{version}~{number}"} for number in range(count)]
    return reply(200, {"partial":False, "results":rows, **changed})


class Holds(unittest.TestCase):
    """The BlobStore carries out the chosen write of a client without answering it."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        (root / "models").mkdir()
        self.facility = Facility(root / "blob", "run", "models", root / "models", "token", ("127.0.0.1", 0)).start()
        self.addCleanup(self.facility.stop)

    def put(self, key, timeout=30):
        """The status of a PUT, or None if no reply arrived."""
        client = HTTPConnection("127.0.0.1", self.facility.http.server_port, timeout=timeout)
        try:
            client.request("PUT", "/run/" + key, b"{}", {"Authorization":"Bearer token"})
            return client.getresponse().status
        except OSError:
            return None
        finally:
            client.close()

    def stored(self):
        return [row["key"] for row in self.facility.store.list("", "", 100)[0]]

    def test_nothing_is_written_after_the_held_write(self):
        with self.facility.hold("127.0.0.1", 2) as held:
            self.assertEqual(self.put("a"), 200)
            self.assertFalse(held.reached.is_set())
            self.assertIsNone(self.put("b", .2))
            self.assertTrue(held.reached.wait(30))
            self.assertIsNone(self.put("c", .2))
            until = time.monotonic() + 30
            while held.writes < 3 and time.monotonic() < until:     # The store sees it while the hold lasts.
                time.sleep(.01)
        self.assertEqual(self.put("d"), 200)
        self.assertEqual(self.stored(), ["a", "b", "d"])

    def test_a_lost_reply_concerns_one_write(self):
        with self.facility.hold("127.0.0.1", 1, lost=True) as held:
            self.assertIsNone(self.put("a"))
            self.assertTrue(held.reached.is_set())
            self.assertEqual(self.put("b"), 200)
        self.assertEqual(self.stored(), ["a", "b"])

    def test_other_clients_are_served(self):
        with self.facility.hold("127.0.0.2", 1) as held:
            self.assertEqual(self.put("a"), 200)
        self.assertFalse(held.reached.is_set())

    def test_a_burst_of_connections_is_queued(self):
        self.assertIsInstance(self.facility.http, EvaluatorHTTPServer)


class Commits(unittest.TestCase):
    """X2-API-004: what became of a disturbed write, by its repeats, the reads, the probes and the ledger."""

    def setUp(self):
        self.work = Workload(Mock(), 5, CONFIG)

    def operation(self, kind, first, applied, *, index=0, **replaced):
        """An operation that a compliant platform handled. `applied`: whether the first attempt took effect."""
        op = commits.Operation(self.work, kind, commits.FIRST + index)
        old, new = "100" if op.old else None, "200" if op.new else None

        def shown(version):
            source = op.new if version == new else op.old
            return reply(200, {"version":version, "text":source.text, "labels":source.labels}) if version \
                else error(404, "DOCUMENT_NOT_FOUND")
        done = reply(201 if kind == "create" else 200,
                     {"version":new, "created":op.old is None} if op.new else {"deleted_version":old})
        repeated = done[0], {"idempotent-replay":"true"}, done[2]
        op.initial = reply(201, {"version":old})
        op.first = {"acknowledged":done, "lost":LOST, "undecided":error(503, "UNAVAILABLE", False),
                    "refused":error(503, "UNAVAILABLE")}[first]
        op.before = shown(new if applied else old)
        op.repeat = repeated if first == "acknowledged" else done
        op.after, op.replay, op.found = shown(new), repeated, retrieved(self.work, op.doc, new)
        for name, value in replaced.items():
            setattr(op, name, value(op, shown) if callable(value) else value)
        return op

    def test_a_write_takes_effect_once_or_not_at_all(self):
        outcomes = {("acknowledged",True):"acknowledged", ("lost",True):"took effect", ("undecided",True):"took effect",
                    ("lost",False):"had no effect", ("undecided",False):"had no effect", ("refused",False):"had no effect"}
        for kind in commits.KINDS:
            for (first, applied), outcome in outcomes.items():
                with self.subTest(kind=kind, first=first, applied=applied):
                    self.assertEqual(commits.check_outcome(self.operation(kind, first, applied)), outcome)

    def test_inconsistent_outcomes(self):
        broken = {
            "an acknowledged write is lost":("acknowledged", False, {}),
            "definite=true for a write that took effect":("refused", True, {}),
            "the write was executed twice":("lost", True, {"before":lambda op,_:reply(
                200, {"version":"150", "text":op.doc.text, "labels":op.doc.labels})}),
            "the repeat does not say that it is one":("acknowledged", True, {"repeat":lambda op,_:op.first}),
            "the repeat had no effect":("lost", False, {"after":lambda _,shown:shown("100")}),
            "a further repeat was executed again":("lost", True, {"replay":lambda op,_:op.repeat}),
            "the write is not in the index":("lost", True, {"found":lambda op,_:retrieved(self.work, op.doc, "100")}),
            "the repeat failed":("lost", True, {"repeat":error(409, "IDEMPOTENCY_CONFLICT")}),
        }
        for name, (first, applied, replaced) in broken.items():
            with self.subTest(name), self.assertRaises(Violation):
                commits.check_outcome(self.operation("overwrite", first, applied, **replaced))
        with self.assertRaises(Violation):
            commits.check_outcome(self.operation("delete", "lost", True, repeat=error(404, "DOCUMENT_NOT_FOUND")))

    def test_an_ingest_has_one_receipt(self):
        create = self.operation("create", "lost", True)
        delete = self.operation("delete", "lost", True, index=1)

        def row(op, /, **changed):
            units = {unit:str(count) for unit,count in load.ingest_units(self.work, create.new).items()}
            return {"tenant":"alpha", "op":"ingest", "idempotency_key":op.key, "request_id":op.rid, "units":units, **changed}
        commits.check_receipts([create, delete], [row(create)])
        for rows in ([], [row(create)]*2, [row(create), row(delete)], [row(create, request_id="another")],
                     [row(create, op="retrieve")], [row(create, units={"ingest_bytes":"1", "embed_chunks":"1"})]):
            with self.assertRaises(Violation):
                commits.check_receipts([create, delete], rows)


class Documents(unittest.TestCase):
    """Whole documents that some of the replicas return."""

    def setUp(self):
        self.work = Workload(Mock(), 5, CONFIG)
        self.kept, self.removed = self.work.doc("alpha", 1), self.work.doc("alpha", 2)

    def test_exactly_the_live_version_is_returned(self):
        def check(*replies):
            isolation.check_documents(self.work, [(self.kept, "7"), (self.removed, None)], replies, "fixture")
        live, nothing = retrieved(self.work, self.kept, "7"), retrieved(self.work, self.removed, None)
        rows = json.loads(live[2])["results"]
        check(live, nothing)
        for bad in ((live,), (nothing, nothing), (retrieved(self.work, self.kept, "6"), nothing),
                    (retrieved(self.work, self.kept, "7", results=rows[:-1]), nothing),
                    (retrieved(self.work, self.kept, "7", results=rows + [{"chunk_id":self.kept.doc_id + "~6~0"}]), nothing),
                    (retrieved(self.work, self.kept, "7", partial=True), nothing), (error(503, "UNAVAILABLE"), nothing),
                    (live, retrieved(self.work, self.removed, "3"))):
            with self.assertRaises(Violation):
                check(*bad)

    @patch("isolation.time")
    def test_retrievals_may_fail_for_ten_seconds(self, clock):
        now = [0]
        clock.monotonic.side_effect = lambda:now[0]
        clock.sleep.side_effect = lambda seconds:now.__setitem__(0, now[0] + seconds)
        complete = retrieved(self.work, self.kept, "7")
        partial, unavailable = retrieved(self.work, self.kept, "7", partial=True), error(503, "SHARD_UNAVAILABLE")

        def ask(replies, start, **options):
            now[0] = start
            work = Mock(first=self.work.first, body=self.work.body, parallel=lambda call,docs:[call(doc) for doc in docs])
            work.query.side_effect = replies
            answer, = isolation.retrieve_documents(work, [self.kept], "fixture", **options)
            return answer, work.query.call_count
        self.assertEqual(ask([unavailable, partial, complete], 0, isolated=0), (complete, 3))
        self.assertEqual(ask([partial, complete], 10, isolated=0), (partial, 1))
        self.assertEqual(ask([unavailable, complete], 0), (unavailable, 1))

    def test_probes_of_recorded_writes(self):
        def check(*analyses):
            context = SimpleNamespace(analyses=lambda route,purpose:list(analyses))
            return isolation.check_probes(context, "fixture", 2)
        def analysis(**changed):
            return SimpleNamespace(**{"partial":False, "violations":[], "allowed_present":False, **changed})
        self.assertEqual(check(analysis(), analysis(allowed_present=True)), 1)
        for bad in ((analysis(),), (analysis(), analysis(partial=True)), (analysis(), analysis(violations=[("count", "1 of 2")]))):
            with self.assertRaises(Violation):
                check(*bad)


class Writes(unittest.TestCase):
    """Writes that go on while instances are killed or replaced."""

    def test_background_calls_end_with_the_block(self):
        def turn(stop):
            while not stop.is_set():
                time.sleep(.001)
            return "ended"
        with Workload.background(turn, turn) as tasks:
            self.assertFalse(any(task.done() for task in tasks))
        self.assertEqual([task.result() for task in tasks], ["ended"]*2)
        with self.assertRaises(Violation), Workload.background(turn) as tasks:
            raise Violation("the block failed")
        self.assertEqual(tasks[0].result(), "ended")

    @patch("operations.time.sleep")
    def test_a_forgotten_rebuild_is_requested_again(self, _):
        def run(*polls):
            polls = iter(polls)
            purposes = []
            def admin(route, purpose, *_):
                purposes.append(purpose)
                return reply(202, {"operation_id":"i"}) if purpose == "rebuild:start" else next(polls)
            work = Mock(admin=admin, body=Workload.body)
            return operations.settle_rebuild(work, operations.request_rebuild(work)), purposes.count("rebuild:start")
        running, switched = (reply(200, {"state":state}) for state in ("RUNNING", "SWITCHED"))
        self.assertEqual(run(error(503, "UNAVAILABLE"), running, switched), ("SWITCHED", 1))
        self.assertEqual(run(running, error(404, "OPERATION_NOT_FOUND"), switched), ("LOST", 2))

    def test_writes_succeed_after_the_restart(self):
        one, other = SimpleNamespace(doc_id="one"), SimpleNamespace(doc_id="other")
        done, absent = reply(200, {}), error(404, "DOCUMENT_NOT_FOUND")
        operations.check_accepted([(one,1,done), (one,2,LOST), (other,3,done), (one,6,absent), (one,7,done)], 5)
        for bad in ([(one,6,LOST)], [(one,2,LOST), (one,6,done), (one,7,absent)], [(one,2,LOST), (other,6,absent)]):
            with self.assertRaises(Violation):
                operations.check_accepted(bad, 5)

    def test_a_session_during_a_rebuild(self):
        def read(at, generation, *, state=predicates.REQUIRED, hit=True, **changed):
            return SimpleNamespace(**{"x":SimpleNamespace(id=f"read-{at}", start=at), "generation":generation, "violations":[],
                                      "model":"hng-128-v1" if generation == "old" else "hng-128-v2",
                                      "probes":[(None, None, state, hit, hit)], **changed})
        old, new = read(1, "old"), read(3, "new")
        self.assertEqual(operations.check_session([old, read(2, "old"), new, read(6, "new")], 5),
                         {"session_reads":4, "session_generations":2})
        operations.check_session([old, read(2, "new", state="allowed", hit=False)], 5)
        for bad in ([old, new, read(4, "old")], [old, read(6, "old")], [old, read(2, "new", hit=False)],
                    [old, read(2, "new", violations=[("score", "not the exact dot product")])]):
            with self.assertRaises(Violation):
                operations.check_session(bad, 5)

    def test_state_left_by_acknowledged_writes(self):
        docs = [SimpleNamespace(doc_id=name) for name in "abc"]
        def put(kind, doc, version):
            return kind, doc, reply(200, {"version":version})
        writes = [put("create",docs[0],"1"), put("create",docs[1],"2"), put("create",docs[2],"3"), put("overwrite",docs[0],"4"),
                  ("delete", docs[1], reply(200, {"deleted_version":"2"})), ("overwrite", docs[2], LOST)]
        self.assertEqual(operations.left_documents(Mock(body=Workload.body), writes), [(docs[0], "4"), (docs[1], None)])

    def test_keyed_writes_during_an_upgrade(self):
        doc = SimpleNamespace(doc_id="d")
        def check(statuses, charged):
            writes = [(kind, doc, reply(status, {})) for kind,status in zip(("create","overwrite","delete"), statuses)]
            operations.check_rolling_writes(writes, [{"idempotency_key":f"rolling-{number}"} for number in charged])
        check((201,200,200), (0,1))
        for statuses, charged in (((201,201,200), (0,1)), ((200,200,200), (0,1)), ((201,200,200), (0,)),
                                  ((201,200,200), (0,1,1)), ((201,200,200), (0,1,2)), ((201,503,200), (0,))):
            with self.subTest(statuses=statuses, charged=charged), self.assertRaises(Violation):
                check(statuses, charged)
        many = [("create", doc, reply(201, {}))]*250 + [("create", doc, error(503, "UNAVAILABLE"))]
        operations.check_rolling_writes(many, [{"idempotency_key":f"rolling-{number}"} for number in range(250)])


class Metering(unittest.TestCase):
    def test_charges_follow_the_outcomes(self):
        ingest, query = Counter(ingest_bytes=30, embed_chunks=1), Counter(embed_queries=1, retrieve_requests=1)
        outcomes = {"done":("ingest","r1",ingest,True), "refused":("ingest","r2",ingest,False), "open":("retrieve","r3",query,None)}
        def row(key, **changed):
            kind, rid, units, _ = outcomes[key]
            return {"tenant":"beta", "op":kind, "request_id":rid, "idempotency_key":key,
                    "units":{unit:str(count) for unit,count in units.items()}, **changed}
        self.assertEqual(load.check_charges(outcomes, [row("done")], "beta"), ingest)
        self.assertEqual(load.check_charges(outcomes, [row("done"), row("open")], "beta"), ingest + query)
        for rows in ([], [row("done")]*2, [row("done"), row("refused")], [row("done"), row("open"), row("open")],
                     [row("done", request_id="r9")], [row("done", tenant="alpha")], [row("done", op="retrieve")],
                     [row("done", units={"ingest_bytes":"31", "embed_chunks":"1"})],
                     [row("done"), row("open", idempotency_key="unknown")]):
            with self.assertRaises(Violation):
                load.check_charges(outcomes, rows, "beta")

    def test_every_other_operation(self):
        """The ledger against operations that were sent for other purposes. The key of an operation is its name here."""
        def sent(key, method, path, status, body=None, *, rid=None, **changed):
            return exchange(key, method, path, status, body, given={"Idempotency-Key":key, "X-Quarry-Request-Id":rid or key}, **changed)
        document, usage = "/v1/collections/c/documents/d", {"prompt_tokens":5, "completion_tokens":2}
        exchanges = [
            sent("ingest", "PUT", document, 201, {"version":"7"}), sent("answer", "POST", "/v1/answer", 200, {"usage":usage}),
            sent("retrieve", "POST", "/v1/retrieve", 200), sent("retrieve", "POST", "/v1/retrieve", 200, rid="repeat"),
            sent("refused", "POST", "/v1/answer", 400, {"error":{"definite":True}}), sent("delete", "DELETE", document, 200),
            sent("read", "GET", document, 200), sent("open", "POST", "/v1/retrieve", None, outcome="transport_error"),
            sent("judged", "POST", "/v1/retrieve", 200)]
        world = SimpleNamespace(versions={("beta","c","d",7):SimpleNamespace(nbytes=30, spans=[(0,30)])})
        query = {"embed_queries":"1", "retrieve_requests":"1"}
        units = {"ingest":{"ingest_bytes":"30", "embed_chunks":"1"},
                 "answer":{"embed_queries":"1", "answer_requests":"1", "prompt_tokens":"5", "completion_tokens":"2"}}
        def row(key, **changed):
            return {"tenant":"beta", "op":key if key in units else "retrieve", "request_id":key, "idempotency_key":key,
                    "units":units.get(key, query), **changed}
        def check(*rows):
            return load.check_operations(exchanges, world, rows, {"judged"})
        ingest, answer, retrieve = complete = row("ingest"), row("answer"), row("retrieve")
        self.assertEqual(check(*complete), 3)
        self.assertEqual(check(ingest, answer, row("retrieve", request_id="repeat"), row("open")), 3)
        for bad in (complete[:2], complete[1:], *((*complete, row(key)) for key in ("refused", "delete", "read", "unknown")),
                    *((row("ingest", **changed), answer, retrieve) for changed in (
                        {"op":"retrieve"}, {"request_id":"answer"}, {"units":{"ingest_bytes":"31", "embed_chunks":"1"}}))):
            with self.subTest(rows=bad), self.assertRaises(Violation):
                check(*bad)

    def test_overwrites_at_the_byte_quota(self):
        work = Workload(Mock(), 5, CONFIG)
        live = [(work.doc("delta", 442000 + number), None) for number in range(12)]
        for free in (0, 500, 2000):
            with self.subTest(free=free):
                (old,_,larger), (former,_,smaller), fitting = load.choose_overwrites(work, live, free)
                self.assertGreater(load.size(larger) - load.size(old), free)
                self.assertTrue(free < load.size(smaller) < load.size(former))
                self.assertTrue(free < load.size(fitting) <= free + load.size(former) - load.size(smaller))
        self.assertIsNone(load.choose_overwrites(work, live, 10_000))
        self.assertIsNone(load.choose_overwrites(work, [], 100))

    def test_one_bucket_for_all_gateways(self):
        quota = {"queries_per_second":8, "burst":8}
        def admitted(buckets, burst, rate):
            """What `buckets` separate token buckets admit in 6 s of excess load. An operation takes 5 ms."""
            times = [0]*burst + [NS*number//rate for number in range(1, 6*rate + 1)]
            return [(at, at + 5*MS) for at in times]*buckets
        load.check_rate(admitted(1, 8, 8), quota)
        for bad in (admitted(2, 8, 8), admitted(1, 10, 8), admitted(1, 8, 10)):
            with self.assertRaises(Violation):
                load.check_rate(bad, quota)


class Views(unittest.TestCase):
    """X2-VIEW-003: the opening is sent at 10 and answered at 20."""

    KEPT = {"kept":"1"}

    @staticmethod
    def change(name, kind, sent, acknowledged):
        return Change(kind, name, None if kind == "create" else "1", None if kind == "delete" else "2", sent, acknowledged)

    def opened(self, changes, **shown):
        shown = {"kept":["1"], **{name:list(versions) for name,versions in shown.items()}}
        return [change.doc_id for change in cut(shown, 10, 20, self.KEPT, changes, "view")]

    def test_consistent_cuts(self):
        before = [self.change("a","overwrite",1,5), self.change("b","delete",2,6), self.change("c","create",3,7)]
        during = [self.change("d","overwrite",8,14), self.change("e","create",9,15), self.change("f","overwrite",16,24)]
        after = [self.change("g","create",21,25), self.change("h","delete",22,26)]
        changes = before + during + after
        self.assertEqual(self.opened(changes, a="2", c="2", d="1", f="1", h="1"), ["a", "c"])
        self.assertEqual(self.opened(changes, a="2", c="2", d="2", e="2", f="2", h="1"), ["a", "c", "d", "e", "f"])
        self.assertEqual(self.opened(changes, a="2", c="2", d="2", f="1", h="1"), ["a", "c", "d"])
        # The former version of a document can have disappeared although its overwrite is not part of the cut.
        self.assertEqual(self.opened(changes, a="2", c="2", f="1", h="1"), ["a", "c"])

    def test_inconsistent_cuts(self):
        first, second = self.change("a","overwrite",8,12), self.change("b","overwrite",13,17)
        broken = {
            "a write acknowledged before the opening is missing":([self.change("a","overwrite",1,5)], {"a":"1"}),
            "a created document is missing":([self.change("a","create",1,5)], {}),
            "a removed document is present":([self.change("a","delete",1,5)], {"a":"1"}),
            "a later write is present":([self.change("a","create",21,25)], {"a":"2"}),
            "a write is included, one acknowledged before it is not":([first, second], {"a":"1", "b":"2"}),
            "a document has two versions":([first], {"a":"12"}),
            "a document has another version":([first], {"a":"3"}),
            "a live document is missing":([self.change("a","overwrite",21,25)], {}),
            "an unknown document is present":([], {"z":"1"}),
            "an unchanged document has another version":([], {"kept":"2"}),
            "an unchanged document is missing":([], {"kept":""}),
        }
        for name, (changes, shown) in broken.items():
            with self.subTest(name), self.assertRaises(Violation):
                self.opened(changes, **shown)


class Streams(unittest.TestCase):
    """X2-GEN-004: 40 tokens, of which the device produces one every 5 ms."""

    def check(self, *kinds, tokens=40, produced=True, **changed):
        ops, exchanges, sequences = {}, {}, {}
        for number, kind in enumerate(kinds):
            ident, last = str(number), 5*(tokens - 1)*MS
            arrivals = [(5*index + 20)*MS if kind == "prompt" else last + 1 for index in range(tokens)]
            events = [("meta",{},0), *(("token",{},at) for at in arrivals), ("done",{},last + 2)]
            ops[ident] = SimpleNamespace(id=ident, purpose="stream-long", kind="answer", request_id=ident)
            exchanges[ident] = SimpleNamespace(**{"id":ident, "status":200, "is_stream":True, "complete":True,
                                                  "events":lambda events=events:events, **changed})
            sequences[ident] = [{"last_token_ns":last}] if produced else []
        case = SimpleNamespace(ops=ops, attempts=lambda op:[exchanges[op.id]])
        return predicates.check_promptness(case, sequences)

    def test_tokens_arrive_while_the_device_works(self):
        self.assertEqual(self.check(*["prompt"]*8), 8)
        self.assertEqual(self.check(*["prompt"]*6, *["buffered"]*2), 8)
        for kinds, options in ((["buffered"]*8, {}), (["prompt"]*5 + ["buffered"]*3, {}), (["prompt"]*3, {}),
                               (["prompt"]*8, {"tokens":31}), (["prompt"]*8, {"complete":False}),
                               (["prompt"]*8, {"is_stream":False}), (["prompt"]*8, {"produced":False})):
            with self.subTest(kinds=kinds, options=options), self.assertRaises(Violation):
                self.check(*kinds, **options)


class RequestDeadlines(unittest.TestCase):
    """X2-API-003: answers sent at second 1, each with its deadline, its end and the opening of its device sequence in ms
    from then, and `definite` of its error or None for a success."""

    COMPLIANT = {"past":(-150, 5, None, True), "tight":(20, 30, 15, False), "generous":(30_000, 90, 20, None)}

    def check(self, **changed):
        ops, exchanges, sequences = {}, {}, {}
        for name, (deadline, end, opened, definite) in {**self.COMPLIANT, **changed}.items():
            for number in range(5):
                ident = f"{name}-{number}"
                ops[ident] = SimpleNamespace(id=ident, purpose="deadline:" + name, request_id=ident)
                status, _, body = error(504, "DEADLINE_EXCEEDED", definite) if definite is not None else reply(200, {})
                exchanges[ident] = exchange(ident, "POST", "/v1/answer", status, json.loads(body), start_ns=NS, end_ns=NS + end*MS,
                                            given={"X-Quarry-Deadline-Ms":str(1000 + deadline)},
                                            returned={"X-Quarry-Definite":str(definite).lower()})
                sequences[ident] = [{"opened_ns":NS + opened*MS}] if opened is not None else []
        case = SimpleNamespace(ops=ops, attempts=lambda op:[exchanges[op.id]], cached=lambda *_:sequences,
                               mono_from_wall_ms=lambda ms:ms*MS)
        return predicates.deadlines(None, case)

    def test_answers_that_end_in_time(self):
        self.assertEqual(self.check(), {"past":5, "tight":5, "generous":5})
        self.check(tight=(20, 18, 4, None))
        self.check(tight=(20, 30, 24, False))       # the sequence was being opened at the deadline

    def test_late_answers_and_late_device_work(self):
        for changed in ({"past":(-150, 5, None, False)}, {"past":(-150, 5, 3, True)}, {"past":(-150, 300, None, True)},
                        {"past":(-150, 5, None, None)}, {"tight":(20, 30, 26, False)}, {"tight":(20, 271, 15, None)},
                        {"generous":(30_000, 90, None, False)}):
            with self.subTest(changed), self.assertRaises(Violation):
                self.check(**changed)


class Deadlines(unittest.TestCase):
    """X2-SDK-001: the server that answers slowly, and the verdict about its client."""

    def setUp(self):
        self.server = scriptserver.Recorder().start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def test_slow_answers(self):
        self.server.load([scriptserver.silence(.3), scriptserver.trickle(200, {"slow":True}, .3)])
        client = HTTPConnection("127.0.0.1", self.server.server_port, timeout=30)
        self.addCleanup(client.close)
        client.request("GET", "/")
        with self.assertRaises(OSError):
            client.getresponse()
        client.close()
        started = time.monotonic()
        client.request("GET", "/")
        response = client.getresponse()
        self.assertEqual((response.status, json.loads(response.read())), (200, {"slow":True}))
        self.assertGreater(time.monotonic() - started, .2)
        self.assertEqual(len(self.server.log), 2)

    def test_an_operation_ends_at_its_deadline(self):
        def check(received=1, **changed):
            answer = {"result":"error", "kind":"timeout", "attempts":1, "_elapsed_ms":900, **changed}
            check_deadline("python", "no response", answer, received, "timeout")
        check()
        for bad in ({"result":"ok"}, {"kind":"transport"}, {"attempts":2}, {"received":2}, {"received":2, "attempts":2},
                    {"_elapsed_ms":6000}):
            with self.assertRaises(Violation):
                check(**bad)


class Declarations(unittest.TestCase):
    def test_every_entrypoint_exists(self):
        program = runpy.run_path(str(HERE / "driver.py"))
        for check in json.loads((HERE / "grading/checks.json").read_text()):
            module, _, name = check["entrypoint"].partition(":")
            found = program.get(name) if module == "driver" else getattr(importlib.import_module(module), name, None)
            self.assertTrue(callable(found), check["id"])

    def test_requirements_and_checks_name_each_other(self):
        requirements = json.loads((HERE.parent / "environment/app/task/requirements.json").read_text())
        checks = json.loads((HERE / "grading/checks.json").read_text())
        self.assertEqual({(check, entry["id"]) for entry in requirements for check in entry["checks"]},
                         {(entry["id"], requirement) for entry in checks for requirement in entry["requirements"]})


if __name__ == "__main__":
    unittest.main()
