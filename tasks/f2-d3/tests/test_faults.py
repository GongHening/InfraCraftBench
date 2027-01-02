"""The checks of faults.py against fakes of the server, of its clients and of the device."""
from concurrent.futures import Future
import itertools
import json
from pathlib import Path
import random
import socket
import struct
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from staging import HIDDEN, MODEL, MS, SECOND, Clock, Judged, fake, refusal

from native_grader.context import Inconclusive, InfraError
from native_grader.f2 import operations, wire
import faults


def request(ctx, prompt_tokens, **members):
    """In place of cases.lasting(), without the oracle."""
    return members


class Clients(Judged):
    def test_client_looks_at_its_response_and_leaves(self):
        with socket.create_server(("127.0.0.1", 0)) as server:
            ctx = fake(addr=lambda: "127.0.0.1:%d" % server.getsockname()[1])

            def visit():
                client = faults.Client(ctx, {"model": MODEL})
                connection, _ = server.accept()
                self.addCleanup(connection.close)
                received = b""
                while not received.endswith(json.dumps({"model": MODEL}).encode()):
                    received += connection.recv(4096)
                self.assertIn(f"{HIDDEN['params']['headers']['request_id']}: {client.tag}\r\n".encode(), received)
                return client, connection

            def answer(client):
                while (first := client.answer()) is None:
                    time.sleep(.01)
                return first
            client, connection = visit()
            self.assertIsNone(client.answer())
            connection.sendall(b"HTTP/1.1 200 OK\r\n")
            self.assertEqual(answer(client)[9:12], b"200")
            reader = threading.Thread(target=client.read, daemon=True)
            reader.start()
            self.assertEqual(client.ended_ns, 0)
            client.leave()
            reader.join(10)
            self.assertFalse(reader.is_alive())
            left = client.ended_ns
            client.leave()
            self.assertTrue(client.sent_ns <= left == client.ended_ns)
            for linger in ((0, 0), (1, 0)):     # the server hangs up without a response, with a FIN or with a RST
                client, connection = visit()
                connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", *linger))
                connection.close()
                self.assertEqual(answer(client), b"")
                client.leave()

    def test_states_of_a_request(self):
        clock, crowd = Clock(), faults.Crowd.__new__(faults.Crowd)
        member = faults.Member("a", 0, 5, lambda: 7)
        crowd.members, changes = {"a": member}, []
        for sequences, tokens, preempted, waits in (
                (0, 0, False, False), (1, 0, False, False), (1, 2, False, False), (0, 2, True, True), (0, 2, True, True),
                (1, 2, True, False), (1, 3, False, False), (0, 5, False, False)):
            crowd.device = SimpleNamespace(rpc=lambda method, body: {"tag": [
                {"tag": tag, "seqs_open": sequences, "tokens_produced": str(tokens),
                 "prefill_tokens": "0", "decode_tokens": "0"} for tag in body["tag"]]})
            clock.now += MS
            with mock.patch.object(faults, "time", clock):
                crowd.look()
            self.assertEqual((member.preempted, member.waits()), (preempted, waits), (sequences, tokens))
            changes.append(member.changed_ns)
        self.assertEqual((changes[0], changes[4] - changes[3]), (0, 0))     # nothing changed at these two readings
        self.assertEqual(len(set(changes)), 7)
        member.leave()
        member.close = self.fail
        member.leave()
        self.assertEqual(member.ended_ns, 7)

    def test_only_written_kv_can_be_preempted(self):
        crowd = faults.Crowd.__new__(faults.Crowd)
        for prefill in (0, 16):     # a partial prefill has no sampled token
            member = faults.Member("a", 0, 5, int, open=True)
            crowd.members = {"a": member}
            crowd.device = SimpleNamespace(rpc=lambda *_: {"tag": [
                {"tag": "a", "seqs_open": 0, "tokens_produced": "0", "prefill_tokens": str(prefill), "decode_tokens": "0"}]})
            crowd.look()
            self.assertEqual(member.waits(), bool(prefill))

    def test_requests_that_cannot_be_sent(self):
        class Impatient(threading.Barrier):
            def wait(self, timeout=None):
                return super().wait(.2)

        def crowd(failed):
            """The connection of the second client breaks, or this process does not get to send its request."""
            def chat(body, verify, on_sent):
                if body["max_tokens"] == 1:
                    on_sent(wire.Response(tag="a", body_sent_ns=1), None)
                return wire.Response(status=200, error="reset" if failed else None)
            ctx = fake(devices=[None], chat=chat, verify=lambda response: wire.require(not response.error, "failed"),
                       oracle=SimpleNamespace(expected=lambda body: ({"completion_tokens": body["max_tokens"]}, [])))
            with faults.ThreadPoolExecutor(max_workers=2) as pool, mock.patch.object(faults.threading, "Barrier", Impatient):
                faults.Crowd(ctx, pool, [{"max_tokens": 1}, {"max_tokens": 2}])
        self.rejects(crowd, failed=True)
        with self.assertRaises(InfraError):
            crowd(failed=False)


class Fleet:
    """In place of a Crowd: requests that stay in one state on the device until their clients leave."""

    def __init__(self, ctx, pool, bodies, **bounds):
        self.members = {tag: self.member(tag) for tag in (f"r{next(self.numbers)}" for _ in bodies)}
        self.device, self.looks = ctx.devices[0], 3

    @property
    def jobs(self):
        jobs = [Future() for _ in self.members]
        for job, member in zip(jobs, self.members.values()):
            job.set_result(wire.Response(status=200, tag=member.tag, cancelled=bool(member.ended_ns)))
        return jobs

    def busy(self):
        self.looks -= 1
        return self.looks >= 0

    def look(self):
        return self.members.values()

    def find(self, wanted):
        return next(member for member in self.members.values() if wanted(member))


class Disconnects(Judged):
    def fleet(self, clock, **state):
        """Requests that have been in this state for 300 ms. The device forgets nothing of them when their clients leave."""
        def member(tag):
            return faults.Member(**{"tag": tag, "sent_ns": clock.now - 300 * MS, "length": 900, "close": clock.monotonic_ns,
                                    "changed_ns": clock.now - 300 * MS, **state})
        return type("Fleet", (Fleet,), {"numbers": itertools.count(), "member": staticmethod(member)})

    def test_request_is_gone_one_second_after_its_client_left(self):
        clock = Clock()
        first, second = (wire.Response(tag=tag, ended_ns=clock.now + at) for tag, at in (("a", 0), ("b", SECOND // 2)))

        def gone(held=None, token=SECOND, step=SECOND, closed=SECOND, reopened=None, epoch=1):
            """`token` and `step` are the times from the first client's end to the last token and the last Step of its request."""
            def rpc(method, body):
                self.assertGreaterEqual(clock.now, second.ended_ns + SECOND)
                return {"tag": [{"tag": tag, "seqs_open": int(tag == held)} for tag in body["tag"]]}
            tokens = {"a": [{"produced_ns": first.ended_ns + at} for at in (-MS, token)], "b": []}
            sequences = {1: {"tag": "a", "epoch": 1, "opened": first.ended_ns - MS,
                             "closed": None if closed is None else first.ended_ns + closed}}
            if reopened is not None:
                sequences[2] = {"tag": "a", "opened": first.ended_ns + reopened, "closed": first.ended_ns + reopened + MS}
            device = SimpleNamespace(rpc=rpc, sequences=sequences, stats=lambda: {"epoch": str(epoch)},
                                     token_events_for=lambda tags: {tag: tokens[tag] for tag in tags},
                                     completed_entries=lambda tags: [("a", 1, (1, 1, first.ended_ns + step), ())])
            with mock.patch.object(faults, "time", clock):
                self.assertEqual(faults.gone(fake(devices=[device]), [first, second]), tokens)
        gone()
        self.rejects(gone, held="b")
        # The other client left half a second later, which changes nothing for this one.
        self.rejects(gone, token=SECOND + 1)
        self.rejects(gone, step=SECOND + 1)
        self.rejects(gone, closed=1400 * MS)
        self.rejects(gone, reopened=SECOND + 1)
        self.rejects(gone, closed=None)
        gone(closed=None, epoch=2)     # Reset clears the old epoch without individual close records

    def test_clients_leave_as_planned(self):
        def leave(key, cancelled=True):
            planned = []

            def chat(body, verify, cancel_after):
                planned.append(cancel_after)
                return wire.Response(status=200, body=body, cancelled=cancelled and cancel_after is not None)
            ctx = fake(test={"id": "F2-D3-" + key}, rng=random.Random(1), chat=chat, body=lambda **members: members,
                       prompt=lambda tokens: tokens, empty=lambda flush: None,
                       verify_many=lambda responses: self.assertFalse(any(response.cancelled for response in responses)),
                       oracle=SimpleNamespace(expected=lambda body: ({"completion_tokens": body["max_tokens"]}, [])))
            with mock.patch.multiple(faults, time=Clock(), lasting=request, Client=mock.DEFAULT, Workloads=mock.DEFAULT,
                                     gone=mock.DEFAULT, recover=mock.DEFAULT) as fakes:
                fakes["Workloads"].return_value.sample.return_value = ({"temperature": .5, "max_tokens": 64}, "bench", [])
                fakes["Client"].return_value.ended_ns = 1
                faults.disconnects(ctx)
            early = [call.args[1]["messages"] for call in fakes["Client"].call_args_list]
            self.assertEqual([len(call.args[1]) for call in fakes["gone"].call_args_list], [8 + len(early)] * 2)
            return early, sorted(event for event in planned if event), planned.count(None)
        self.assertEqual(leave("FLT-004"), ([], [2] * 8, 0))
        self.assertEqual(leave("FLT-005"), ([5000], list(range(2, 10)), 4))
        self.rejects(leave, "FLT-005", cancelled=False)     # a stream that ended although its client was to leave

    def aim(self, key, *, hit=True, waiting=False, wrote=True, continues=True, **state):
        """Supply an independently suspended request and an unaffected neighbour when requested."""
        clock, crowds = Clock(), []
        fleet = self.fleet(clock, **state)

        def crowd(*args, **bounds):
            crowds.append(fleet(*args, **bounds))
            if waiting:
                target, neighbour, *_ = crowds[-1].members.values()
                target.open, target.preempted = False, True
                neighbour.open, neighbour.preempted = True, False
            return crowds[-1]

        def started(tags):
            """The device's Steps of the requests: before their clients left if the device does not confirm the state."""
            return [(tag, 1, (1, 1, crowds[-1].members[tag].ended_ns + (1 if hit else -1)), ()) for tag in tags]

        def recomputations(device, tags):
            times = {tag: crowds[-1].members[tag].ended_ns + (0 if hit else SECOND) for tag in tags}
            return {tag: [((1, 1, at - 1, at, at + 1), ())] for tag, at in times.items()}
        def events(tags):
            times = [clock.now - SECOND, clock.now if continues else clock.now - 500 * MS]
            return {tag: [{"produced_ns": at} for at in times] for tag in tags}
        device = SimpleNamespace(stats=lambda: {"step_in_flight": 1}, completed_entries=started, token_events_for=events)
        ctx = fake(test={"id": "F2-D3-" + key}, devices=[device], verify_many=lambda responses: None, empty=lambda flush: None)
        with mock.patch.multiple(faults, time=clock, Crowd=crowd, Workloads=mock.DEFAULT, recover=mock.DEFAULT, gone=mock.DEFAULT,
                                 big_requests=lambda load, numbers: [{}] * 10, growing=lambda ctx: {},
                                 suspended=lambda device, member, at: wrote, recomputations=recomputations):
            faults.aimed_disconnects(ctx)
        return ctx.notes

    def test_clients_leave_in_the_state_that_is_asked_for(self):
        waiting, preempted = {"tokens": 0}, {"preempted": True, "tokens": 40}
        busy = faults.Member("busy", 0, 9, int, open=True, ended_ns=1)
        with mock.patch.object(Fleet, "look", lambda self: [busy, *self.members.values()]):
            self.assertEqual(self.aim("FLT-009", **waiting)["aimed_disconnects"], {"closes": 20, "hits": 20, "waves": 2})
            for state in (preempted, {"open": True}, {"tokens": 1}):
                with self.subTest(state), self.assertRaises(Inconclusive):
                    self.aim("FLT-009", **state)
        notes = self.aim("FLT-008", waiting=True, open=True, **preempted)
        self.assertEqual(notes["aimed_disconnects"], {"closes": 20, "hits": 20, "waves": 2})
        self.assertEqual(notes["waiting_disconnects"], {"closes": 1, "hits": 1})
        for wrong in (dict(waiting=False), dict(wrote=False), dict(continues=False), dict(hit=False), dict(open=False)):
            with self.subTest(wrong=wrong), self.assertRaises(Inconclusive):
                self.aim("FLT-008", **{"waiting": True, "open": True, **preempted, **wrong})

    def test_storm(self):
        def storm(**state):
            clock, asked, verified = Clock(), [], []
            ctx = fake(rng=random.Random(1), devices=[None], verify_many=verified.extend, chat=lambda body, **bounds: asked.append(body),
                       empty=lambda flush=True: asked.append("flush" if flush else "look"))
            with mock.patch.multiple(faults, time=clock, Crowd=self.fleet(clock, open=True, **state), gone=mock.DEFAULT,
                                     big_requests=lambda load, numbers: [{"stream": True, "stream_options": {}}] * 10,
                                     Workloads=mock.DEFAULT) as fakes:
                fakes["Workloads"].return_value.sample.return_value = ("large", "bench", [])
                faults.cancellation_storm(ctx)
            self.assertEqual([len(call.args[1]) for call in fakes["gone"].call_args_list], [10] * 3)
            self.assertEqual((asked, verified), (["flush"] * 3 + ["large"] * 2 + ["look"], []))
        storm()
        with self.assertRaises(InfraError):
            storm(close=lambda: 0)     # a response had ended before its client was to leave


class Recovery(Judged):
    def probe(self, delay, durations):
        clock = Clock()
        ended_ns = clock.now
        clock.now += delay
        attempts = iter(durations)

        def chat(body, *, timeout, wait_ms, on_sent, verify):
            self.assertEqual((body, wait_ms, verify), ({"stream": True, "max_tokens": 8}, 2000, False))
            response = wire.Response(status=200, body_sent_ns=clock.now, events=["[DONE]"])
            on_sent(response, self.fail)
            clock.now += next(attempts)
            response.ended_ns = clock.now
            return response
        ctx = fake(body=lambda **kw: kw, chat=chat, verify=mock.Mock())
        with mock.patch.object(operations, "time", clock), mock.patch.object(operations.threading, "Timer") as timer:
            operations.recover(ctx, ended_ns)
            waits = [call.args[0] for call in timer.call_args_list]
        ctx.verify.assert_called_once()
        return waits

    def test_probe_and_recovery_completion_deadlines(self):
        self.assertEqual(self.probe(13 * SECOND, [2 * SECOND]), [2])
        self.assertEqual(self.probe(14 * SECOND, [SECOND]), [1])
        self.assertEqual(self.probe(0, [2 * SECOND + 1, MS]), [2, 2])
        self.rejects(self.probe, 14 * SECOND, [SECOND + 1])
        self.rejects(self.probe, 14 * SECOND, [3 * SECOND])
        self.rejects(self.probe, 15 * SECOND, [])


class Interrupted(Judged):
    def run_fault(self, check, *, before=4, pause=2.0, failed=False, effect=1, held=0, last=0):
        """Run a check with a DEVICE_ERROR. Responses have 8 tokens, `before` of them when the fault comes, the next after `pause`
        seconds. The request of a client that leaves at the fault has `held` sequences and gets its last token `last` ns later."""
        clock, injected, applied, numbers, produced = Clock(), [], threading.Event(), itertools.count(), {}
        begin = clock.now

        def inject(kind):
            injected.append(clock.now)
            applied.set()
            return {"applied_ns": str(clock.now), "first_effect_ns": str(effect)}

        def chat(body, verify=True, on_sent=None, on_event=None):
            tag = f"r{next(numbers)}"
            if on_sent is not None:
                on_sent(None, None)
            if on_event is not None:
                on_event(SimpleNamespace(events=[None] * 900))
            if verify:
                return None
            self.assertTrue(applied.wait(10))
            times = [injected[0] + (index - before) * MS + (0 if index < before else round(pause * SECOND)) for index in range(8)]
            produced[tag] = [{"position": 4 + index, "produced_ns": at} for index, at in enumerate(times)]
            return wire.Response(status=500 if failed else 200, body=body, tag=tag, body_sent_ns=begin, event_ns=[begin, *times],
                                 expected={"completion_tokens": 8})

        class Leaving:
            tag, ended_ns = "left", 0

            def __init__(self, ctx, body):
                pass

            def read(self):
                pass

            def leave(self):
                self.ended_ns = clock.now

        def tokens(tags):
            return {tag: [{"produced_ns": injected[0] + last}] if tag == "left" else produced[tag] for tag in tags}

        def verify(response):
            wire.require(response.status == 200, "failed")
        device = SimpleNamespace(inject=inject, stats=lambda: {"step_in_flight": 1}, token_events_for=tokens,
                                 sequences={1: {"tag": "left", "opened": begin, "closed": None}},
                                 rpc=lambda method, body: {"tag": [{"tag": tag, "seqs_open": held} for tag in body["tag"]]},
                                 completed_entries=lambda tags: [])
        ctx = fake(devices=[device], rng=random.Random(1), chat=chat, body=lambda **members: members,
                   prompt=lambda tokens, prefix="": tokens, tokens=produced.__getitem__, verify=verify,
                   verify_many=lambda responses: [verify(response) for response in responses], empty=lambda flush: None)
        with mock.patch.multiple(faults, time=clock, Client=Leaving, lasting=request, recover=mock.DEFAULT, accounts=mock.DEFAULT,
                                 holding=lambda ctx, tokens, prompt_tokens, **members: members, reconcile=mock.DEFAULT) as fakes:
            check(ctx)
        return ctx, fakes["reconcile"]

    def test_device_error_during_a_prefill(self):
        self.run_fault(faults.prefill_fault, before=0)
        self.rejects(self.run_fault, faults.prefill_fault, before=0, failed=True)
        for premise in (dict(before=0, effect=0), dict(before=1)):     # the fault aborted no Step, or a Step after the first token
            with self.assertRaises(InfraError):
                self.run_fault(faults.prefill_fault, **premise)

    def test_streams_go_on_after_a_device_error(self):
        for check, count in ((faults.interrupted_batch, 2), (faults.generations_go_on, 1)):
            with self.subTest(check=check.__name__):
                ctx, _ = self.run_fault(check)
                self.assertEqual((len(ctx.faults), set(ctx.notes["pauses_ms"])), (count, {2000}))
                self.run_fault(check, pause=5)
                self.rejects(self.run_fault, check, pause=5.001)
                self.rejects(self.run_fault, check, failed=True)
                with self.assertRaises(InfraError):
                    self.run_fault(check, before=0)     # no stream had begun
        _, reconcile = self.run_fault(faults.generations_go_on, last=SECOND)
        (_, _, responses), options = reconcile.call_args
        self.assertEqual((len(responses), options), (5, {"unseen": 1}))
        self.rejects(self.run_fault, faults.generations_go_on, last=SECOND + 1)     # the request without a client came back
        self.rejects(self.run_fault, faults.generations_go_on, held=1)

    def test_pause_is_measured_to_the_first_new_token(self):
        def judge(produced, events, *, sent=5000, completion_tokens=5, stream=True):
            """Times in ms; the fault comes at 10000."""
            response = wire.Response(tag="a", body={"stream": stream}, expected={"completion_tokens": completion_tokens},
                                     body_sent_ns=sent * MS, event_ns=[at * MS for at in (5500, *events)])
            device = SimpleNamespace(token_events_for=lambda tags: {
                tag: [{"position": position, "produced_ns": at * MS} for position, at in produced] for tag in tags})
            ctx = fake(devices=[device], verify_many=lambda responses: None)
            faults.continued(ctx, [response], {"applied_ns": str(10000 * MS)})
            return ctx.notes["pauses_ms"], ctx.notes["tokens_at_fault"]
        known = ((7, 6000), (8, 7000), (9, 9999))
        # The last known token is sampled once more, which its client does not see; its event arrives after the fault.
        self.assertEqual(judge((*known, (9, 11000), (10, 12000), (11, 13000)), (6000, 7000, 10003, 12000, 13000)), ([2000], [3]))
        # The whole answer is generated again before it goes on.
        self.rejects(judge, (*known, (7, 14000), (8, 14500), (9, 15000), (10, 15500), (11, 16000)), (6000, 7000, 9999, 15500, 16000))
        for premise in (dict(sent=9901), dict(completion_tokens=3), dict(stream=False)):
            with self.assertRaises(InfraError):
                judge((*known, (10, 12000), (11, 13000)), (6000, 7000, 9999, 12000, 13000), **premise)

    def test_no_stream_reaches_the_fault(self):
        ended = Future()
        ended.set_result(wire.Response(status=503))

        def verify_many(responses):
            wire.require(all(response.status == 200 for response in responses), "refused")
        with self.assertRaises(InfraError):
            faults.await_stream(fake(verify_many=lambda responses: None), threading.Event(), [ended])
        self.rejects(faults.await_stream, fake(verify_many=verify_many), threading.Event(), [ended])
        with self.assertRaises(InfraError):
            faults.device_error(fake(), SimpleNamespace(inject=lambda kind: {"applied_ns": "0"}))

    def test_requests_right_after_a_device_error(self):
        def follow(response):
            device = SimpleNamespace(inject=lambda kind: {"applied_ns": "1", "first_effect_ns": "0"})
            ctx = fake(devices=[device], chat=lambda body, verify: response, verify=lambda response: None,
                       body=lambda **members: members, prompt=lambda tokens, prefix: tokens, empty=lambda **options: None,
                       oracle=SimpleNamespace(expected=lambda body: ({}, ["x"] * 9)))
            with mock.patch.multiple(faults, recover=mock.DEFAULT, time=Clock()):
                faults.idle_fault(ctx)
        role, token = ({"choices": [{"delta": delta}]} for delta in ({"role": "assistant"}, {"content": "x"}))
        error = lambda kind: {"error": {"message": "", "type": kind, "param": None, "code": None}}  # noqa: E731
        stream = lambda *events: wire.Response(status=200, events=[role, *events])  # noqa: E731
        for response in (refusal(), refusal(status=500, raw=json.dumps(error("internal_error")).encode()),
                         stream(error("internal_error")), stream(token, "[DONE]")):
            follow(response)
        for response in (stream(token, error("internal_error")), stream(error("overloaded")), stream(token),
                         refusal(status=500), refusal(headers={}), wire.Response(error="reset")):
            self.rejects(follow, response)

    def test_fault_during_a_preemption(self):
        def fault(key, hits, *, failed=False):
            """`hits` tells for each attempt whether the device was in the state that the test needs."""
            clock, answers, injected = Clock(), iter(hits), []

            def inject(kind):
                injected.append(clock.now)
                return {"applied_ns": str(clock.now)}
            state = {"preempted": True, "open": key == "FLT-012"}
            crowd = type("Fleet", (Fleet,), {"numbers": itertools.count(),
                                             "member": staticmethod(lambda tag: faults.Member(tag, 0, 9, int, **state))})
            ctx = fake(test={"id": "F2-D3-" + key}, chat=lambda body: None, body=lambda **members: members,
                       devices=[SimpleNamespace(inject=inject, fault_effect=lambda fault: None)], empty=lambda flush: None,
                       verify_many=lambda responses: wire.require(len(responses) == 10 and not failed, "a request failed"))
            with mock.patch.multiple(faults, time=clock, Crowd=crowd, Workloads=mock.DEFAULT,
                                     big_requests=lambda load, numbers: [{}] * 10,
                                     suspended=lambda device, tag, at: next(answers),
                                     aborted_recomputation=lambda device, tags, at: next(answers)):
                faults.preemption_faults(ctx)
            self.assertTrue(all(later - earlier >= 60 * SECOND for earlier, later in zip(injected, injected[1:])))
            return len(injected)
        for key in ("FLT-012", "FLT-013"):
            self.assertEqual(fault(key, [True]), 1)
            self.assertEqual(fault(key, [False, False, True]), 3)
            with self.assertRaises(InfraError):
                fault(key, [False] * 3)
            self.rejects(fault, key, [True], failed=True)

    def test_the_state_at_a_fault_is_read_from_the_records(self):
        def suspended(*sequences, writes=16, released=30, finished=False, through=None):
            member = faults.Member("a", 1, 1, int)
            records = {(1, 2, i): {"tag": "a", "opened": opened, "closed": closed}
                       for i, (opened, closed) in enumerate(sequences)}
            entries = [("a", 1, (1, 2, 20, 25, released), (1, 0, 0, writes))] if writes and records else []
            device = SimpleNamespace(sequences=records, completed_entries=lambda tags: entries,
                                     token_events=lambda tag: [{"produced_ns": released}] if finished else [])
            return faults.suspended(device, member, 50, through)
        self.assertTrue(suspended((10, 40), (60, 90)))
        self.assertTrue(suspended((10, 50)))
        self.assertFalse(suspended((10, 40), writes=0))
        self.assertFalse(suspended((10, 40), released=45))
        self.assertFalse(suspended((10, 40), finished=True))
        self.assertFalse(suspended((10, 40), (52, 90), through=55))
        for sequences in ((), ((10, None),), ((60, 90),), ((10, 40), (45, None)), ((10, 60),)):
            self.assertFalse(suspended(*sequences), sequences)

        def aborted(position=0, seq=5, accepted=90):
            with TemporaryDirectory() as directory:
                (Path(directory) / "n1.log").write_text(
                    'time=1 level=INFO msg="device open"\n'
                    f'time=2 level=INFO msg="device fault interrupted step entry" step_id=9 epoch=1 accept_ns={accepted} '
                    f'seq={seq} pos={position} n_in=101 flags=1\n')
                device = SimpleNamespace(
                    node="n1", logs=Path(directory) / "events",
                    sequences={number: {"tag": tag, "epoch": 1, "seq": number} for number, tag in ((4, "a"), (5, "a"), (6, "b"))},
                    completed_entries=lambda tags: [("a", 1, (1, 1, 10), (1, 4, 0, 100))])
                return faults.aborted_recomputation(device, ["a", "b"], 100)
        self.assertTrue(aborted())
        for case in (dict(position=100), dict(seq=6), dict(accepted=101)):     # a new token, a first prefill, a later Step
            self.assertFalse(aborted(**case), case)


class Overload(Judged):
    def test_counting_rule(self):
        held = [wire.Response(status=200, sent_ns=0, body_sent_ns=1, header_ns=10, ended_ns=5 * SECOND) for _ in range(32)]
        judge = lambda responses: faults.judge_admission(fake(), responses)  # noqa: E731
        probe = refusal(2 * SECOND, 3 * MS)
        accepted = wire.Response(status=200, sent_ns=2 * SECOND, body_sent_ns=2 * SECOND, ended_ns=6 * SECOND)
        self.assertEqual(judge([*held, probe]), [3 * MS])
        self.rejects(judge, [*held, accepted])                  # one more than the limit
        self.rejects(judge, [*held[1:], probe])                 # refused below the limit
        self.assertEqual(judge([*held, refusal(2 * SECOND, 100 * MS)]), [100 * MS])
        self.rejects(judge, [*held, refusal(2 * SECOND, 100 * MS + 1)])
        # Only fully sent requests count, even if the 32nd finishes sending before the probe gets its headers.
        held[0].body_sent_ns = 2 * SECOND + MS
        self.rejects(judge, [*held, probe])
        self.assertEqual(judge([*held, accepted]), [])
        held[0].body_sent_ns = 2 * SECOND - MS
        for response in (probe, accepted):
            self.assertEqual(judge([*held, response]), [])
        held[0].body_sent_ns = 1
        held[0].ended_ns = 2 * SECOND - 50 * MS
        self.rejects(judge, [*held, probe])
        held[0].cancelled = True
        self.assertEqual(judge([*held, probe]), [])
        held[0].ended_ns = SECOND
        self.rejects(judge, [*held, probe])

    def house(self, check, *, places=4, release=1, delay=100, seconds=3, worked=0):
        """Run an overload check with an in-flight limit of 4. The server serves `places` requests at a time, each for `seconds`,
        frees `release` places when a client leaves, refuses after `delay` ms and has `worked` tokens for each request."""
        clock, lock, numbers, held = Clock(), threading.Lock(), itertools.count(), 0

        def admitted():
            nonlocal held
            with lock:
                if held >= places:
                    return False
                held += 1
                return True

        def chat(body, verify, on_sent=None):
            now, tag = clock.now, f"r{next(numbers)}"
            response = (wire.Response(status=200, tag=tag, sent_ns=now, body_sent_ns=now, ended_ns=now + round(seconds * SECOND))
                        if admitted() else refusal(now, delay * MS, tag=tag))
            if on_sent is not None:
                on_sent(response, None)
            return response

        class Visitor:
            def __init__(self, ctx, body):
                self.tag, self.sent_ns, self.ended_ns, self.served = f"v{next(numbers)}", clock.now, 0, admitted()

            def answer(self):
                return None if self.served else b"HTTP/1.1 503 Service Unavailable"

            def leave(self):
                nonlocal held
                held -= release
                self.ended_ns = clock.now
        device = SimpleNamespace(sequences={},
                                 rpc=lambda method, body: {"tag": [{"tag": tag, "seqs_open": 0} for tag in body["tag"]]},
                                 token_events_for=lambda tags: {tag: [{"produced_ns": clock.now - SECOND}] * worked for tag in tags},
                                 completed_entries=lambda tags: [])
        ctx = fake(params={**HIDDEN["params"], "limits": {**HIDDEN["params"]["limits"], "max_in_flight": 4, "overload_burst": 12}},
                   devices=[device], chat=chat, empty=lambda flush: None,
                   verify_many=lambda responses: wire.require(all(response.status == 200 for response in responses), "refused"))
        with mock.patch.multiple(faults, time=clock, Client=Visitor, lasting=request, accounts=mock.DEFAULT, reconcile=mock.DEFAULT,
                                 recover=mock.DEFAULT) as fakes:
            check(ctx)
        return fakes["reconcile"]

    def test_limit_and_abandoned_places(self):
        for check in (faults.overload, faults.abandoned_places):
            with self.subTest(check=check.__name__):
                self.house(check)
                for wrong in (dict(places=3), dict(places=5), dict(delay=101), dict(worked=1)):
                    self.rejects(self.house, check, **wrong)
                with self.assertRaises(InfraError):
                    self.house(check, seconds=1)     # the first response ended before the requests above the limit were sent
        (_, _, responses), options = self.house(faults.abandoned_places).call_args
        self.assertEqual((len(responses), options), (4 + 8, {"unseen": 4}))
        for wrong in (dict(release=0), dict(release=2)):     # places that are lost or given back twice
            self.rejects(self.house, faults.abandoned_places, **wrong)
        with self.assertRaises(InfraError):
            self.house(faults.abandoned_places, worked=256)     # the generations ended before the clients left

    def test_malformed_and_stuck_clients(self):
        for answer, accepted in ((b"HTTP/1.1 400 Bad Request\r\n", True), (b"HTTP/1.1 200 OK\r\n", False), (b"", False)):
            server = socket.create_server(("127.0.0.1", 0), backlog=128)
            received, timers = [], []

            class Timer:
                def __init__(self, seconds, function, args):
                    self.seconds, self.expire = seconds, lambda: function(*args)
                    timers.append(self)

                def start(self):
                    pass

                def cancel(self):
                    pass

            def load(*args):
                thread.join(10)
                timers[0].expire()

            def serve():
                for number in range(4 + 64):     # the clients that never read come first
                    client, _ = server.accept()
                    received.append((client, client.recv(4096)))
                    if number > 4 and number % 4 == 3:     # truncated JSON
                        client.sendall(answer)
                        client.shutdown(socket.SHUT_WR)
            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            ctx = fake(addr=lambda: "127.0.0.1:%d" % server.getsockname()[1], rng=random.Random(1), empty=lambda flush: None,
                       body=lambda: {"model": MODEL, "messages": []})
            with mock.patch.multiple(faults, lasting=request, gone=mock.DEFAULT, recover=mock.DEFAULT, closed=load,
                                     threading=SimpleNamespace(Timer=Timer)) as fakes:
                faults.malformed_clients(ctx) if accepted else self.rejects(faults.malformed_clients, ctx)
                self.assertEqual(fakes["gone"].call_count, int(accepted))
            self.assertEqual([timer.seconds for timer in timers], [8, 148])
            if accepted:     # two of the clients that never read left during the load, the others after it
                _, clients = fakes["gone"].call_args.args
                self.assertEqual(len(clients), 4)
                self.assertLess(max(client.ended_ns for client in clients[:2]), min(client.ended_ns for client in clients[2:]))
            server.close()
            for client, _ in received:
                client.close()
            requests = [data.partition(b"\r\n\r\n") for _, data in received]
            self.assertEqual([json.loads(body) for _, _, body in requests[:4]], [{"stream": True, "max_tokens": 1216}] * 4)
            headers, _, body = requests[5]
            self.assertIn(b"x-idd-request-id", headers.lower())
            self.assertLess(len(body), int(headers.lower().split(b"content-length: ")[1]))
            with self.assertRaises(ValueError):
                json.loads(requests[7][2])


class Shutdown(Judged):
    def stop(self, key="OPS-001", *, late=503, first=503, code=0, ready=503, stays=False, missed=False, unanswered=0):
        """Run a shutdown check. A request right after the SIGTERM gets the status `first`, later ones get `late`."""
        clock, order = Clock(), []
        service = {"name": "llm", "pid": 7, "state": "running"}
        state = {"open": True} if key == "OPS-001" else {"preempted": True}
        crowd = type("Fleet", (Fleet,), {"numbers": itertools.count(),
                                         "member": staticmethod(lambda tag: faults.Member(tag, clock.now, 256, int, **state))})

        def signal(name, signal, node, group):
            order.append((name, signal, clock.now))
            service.update(state="running" if stays else "exited")

        def chat(body, verify, timeout=None):
            status = first if timeout is None else late
            return wire.Response(status=status)

        def verify_many(responses):
            order.append(len(responses))
            wire.require(all(response.status == 200 for response in responses), "failed")

        def finished(jobs, timeout):
            clock.sleep(timeout)
            return SimpleNamespace(not_done=set(jobs[:unanswered]))
        cluster = SimpleNamespace(
            nodes=[SimpleNamespace(name="n1")], signal=signal, services=lambda node: {"n1": [dict(service)]},
            events=lambda node: [{"kind": "exit", "service": "llm", "pid": 7, "detail": f"exit_code={code}"}])
        ctx = fake(test={"id": "F2-D3-" + key}, cluster=cluster, devices=[None], chat=chat, body=lambda **members: members,
                   endpoints={"services": {"admin": ["a:1"]}}, verify_many=verify_many,
                   wait=lambda predicate, seconds, message: wire.require(predicate(), message))
        begin = clock.now
        with mock.patch.object(wire, "request", return_value=wire.Response(status=ready)), \
                mock.patch.multiple(faults, time=clock, Crowd=crowd, lasting=request, wait=finished,
                                    suspended=lambda *args: not missed):
            faults.shutdown(ctx)
        self.assertEqual(order[0], ("llm", "TERM", begin + 100 * MS))
        return order[1]

    def test_shutdown_serves_what_was_accepted_and_nothing_new(self):
        for key in ("OPS-001", "OPS-005"):
            self.assertEqual(self.stop(key), 16)
            self.assertEqual(self.stop(key, late=0, first=0), 16)
            self.assertEqual(self.stop(key, first=200), 17)     # accepted while the server learned of the SIGTERM
            for wrong in (dict(late=200), dict(code=1), dict(ready=200), dict(stays=True), dict(unanswered=1)):
                with self.subTest(key=key, wrong=wrong):
                    self.rejects(self.stop, key, **wrong)
        with self.assertRaises(InfraError):
            self.stop("OPS-005", missed=True)


if __name__ == "__main__":
    unittest.main()
