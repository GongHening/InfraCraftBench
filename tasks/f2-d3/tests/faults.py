"""Checks of device faults, of clients that leave or do harm, of overload and of the shutdown."""
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass
import itertools
import json
import math
import queue
import shlex
import socket
import threading
import time
from typing import Callable
import uuid

from native_grader.context import Inconclusive, InfraError, TestFailure
from native_grader.f2 import wire
from native_grader.f2.operations import identity, recover, services
from native_grader.f2.workloads import Workloads, closed
from cbtools.runtime.namespace import SignalTargetGone

from cases import any_seed, growing, holding, lasting
from metrics import accounts, recomputations, reconcile

SECOND = 1_000_000_000
TRANSIT = 100_000_000     # ns after which a request that was sent counts as arrived
LONG = {"timeout": 600, "wait_ms": 600_000}     # the bound of WL-F2-PREEMPT and WL-F2-LONGCTX


# ---- clients

def head(ctx, address, tag, length):
    """The request line and the header lines of a chat completion request, without the empty line that ends them."""
    return (f"POST /v1/chat/completions HTTP/1.1\r\nHost: {address}\r\n{ctx.params['headers']['request_id']}: {tag}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {length}\r\n").encode()


class Client:
    """A chat completion request over a plain connection: the check decides whether the response is read and when the client leaves."""

    def __init__(self, ctx, body, *, receive_buffer=None):
        address = ctx.addr()
        host, port = address.rsplit(":", 1)
        payload = json.dumps(body).encode()
        self.tag, self.ended_ns = f"cb-{ctx.seed:x}-{uuid.uuid4().hex}", 0
        self.connection = socket.socket()
        if receive_buffer:
            self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
        self.connection.settimeout(10)
        self.connection.connect((host, int(port)))
        self.connection.sendall(head(ctx, address, self.tag, len(payload)) + b"\r\n" + payload)
        self.sent_ns = time.monotonic_ns()

    def answer(self):
        """The first bytes of the response: None while it has not begun, b"" if the server closed the connection instead."""
        self.connection.setblocking(False)
        try:
            return self.connection.recv(64, socket.MSG_PEEK)
        except BlockingIOError:
            return None
        except ConnectionError:
            return b""     # closed with a reset

    def read(self):
        """Read the response until the connection ends."""
        try:
            self.connection.settimeout(None)
            while self.connection.recv(1 << 16):
                pass
        except OSError:
            pass     # the server reset the connection, or leave() closed it

    def leave(self):
        """Close the connection, whatever has arrived."""
        if self.ended_ns:
            return
        try:
            self.connection.shutdown(socket.SHUT_RDWR)     # ends a read() in another thread, which close() does not
        except OSError:
            pass     # the server has closed the connection
        self.connection.close()
        self.ended_ns = time.monotonic_ns()


@dataclass
class Member:
    """A request of a Crowd and what the accounting of the device has shown of it."""
    tag: str
    sent_ns: int
    length: int                # of its generation
    close: Callable[[], int]   # closes the connection and returns when, or 0 if the response had ended
    open: bool = False         # it has a sequence on the device
    preempted: bool = False    # it lost its sequence before its last token and has got no token since
    tokens: int = 0
    changed_ns: int = 0        # when `open` or `tokens` was last seen to change
    ended_ns: int = 0          # when its client left, or 0

    def leave(self):
        self.ended_ns = self.ended_ns or self.close()

    def waits(self):
        """It waits for the recomputation of its KV."""
        return self.preempted and not self.open


class Crowd:
    """Requests that are sent together and watched through the accounting of the device while they are in flight."""

    def __init__(self, ctx, pool, bodies, **bounds):
        self.device, = ctx.devices
        self.members = {}
        lengths = [ctx.oracle.expected(body)[0]["completion_tokens"] for body in bodies]
        ready = threading.Barrier(len(bodies) + 1)

        def send(body, length):
            def register(response, close):
                self.members[response.tag] = Member(response.tag, response.body_sent_ns, length, close)
                ready.wait(timeout=10)
            return ctx.chat(body, verify=False, on_sent=register, **bounds)

        self.jobs = [pool.submit(send, *request) for request in zip(bodies, lengths)]
        try:
            ready.wait(timeout=10)
        except threading.BrokenBarrierError as exc:
            for job in wait(self.jobs, timeout=1).done:
                if not job.exception():
                    ctx.verify(job.result())     # its connection failed
            raise InfraError("the clients could not send their requests") from exc

    def busy(self):
        return not all(job.done() for job in self.jobs)

    def look(self):
        """Read the accounting of every request once and return the requests."""
        rows = self.device.rpc("GetTagStats", {"tag": list(self.members)})["tag"]
        now = time.monotonic_ns()
        for row in rows:
            member = self.members[row["tag"]]
            opened, tokens = row["seqs_open"] > 0, int(row["tokens_produced"])
            if tokens > member.tokens:
                member.preempted = False
            # Opening a sequence does not imply that the prefill budget reached it.
            written = tokens or int(row["prefill_tokens"]) or int(row["decode_tokens"])
            if member.open and not opened and written and tokens < member.length:
                member.preempted = True
            if (opened, tokens) != (member.open, member.tokens):
                member.open, member.tokens, member.changed_ns = opened, tokens, now
        return self.members.values()

    def find(self, wanted):
        """Look until a request is in the wanted state, and return it."""
        while self.busy():
            for member in self.look():
                if wanted(member):
                    return member
            time.sleep(.001)
        raise Inconclusive("no request was in the state that the test needs")


def big_requests(load, numbers):
    """Eight requests of WL-F2-PREEMPT and two of WL-F2-LONGCTX: together they need four times the memory of the device. None of their
    generations ends early."""
    ctx, bodies = load.ctx, []
    for name, count in (("PREEMPT", 8), ("LONGCTX", 2)):
        for _ in range(count):
            for _ in range(32):
                body = load.sample(name, next(numbers))[0]
                if ctx.oracle.expected(body)[0]["completion_tokens"] == body["max_tokens"]:
                    break
            else:
                raise InfraError(f"WL-F2-{name} gave no generation that runs to max_tokens")
            bodies.append({**body, "stream": True})
    return bodies


def suspended(device, member, at, through=None):
    """Prove a completed KV write, eviction and an unfinished request without a sequence at the intervention."""
    through = at if through is None else through
    entries = device.completed_entries([member.tag])
    sequences = device.sequences
    if any(seq["tag"] == member.tag and seq["opened"] <= through and (seq["closed"] or math.inf) > at
           for seq in sequences.values()):
        return False
    # Join the write to its own sequence, including the epoch and daemon incarnation.
    for _, incarnation, step, entry in entries:
        seq = sequences[incarnation, step[1], entry[1]]
        if entry[3] > 0 and seq["closed"] and seq["opened"] <= step[4] <= seq["closed"] <= at:
            return sum(token["produced_ns"] <= through for token in device.token_events(member.tag)) < member.length
    return False


# ---- clients that leave

def gone(ctx, clients):
    """From 1000 ms after its client has left, a request has no sequence on the device, gets no token and is in no new Step.
    Returns the tokens by tag."""
    device, = ctx.devices
    limits = {client.tag: client.ended_ns + SECOND for client in clients}
    time.sleep(max(0, (max(limits.values()) - time.monotonic_ns()) / 1e9))
    held = [row["tag"] for row in device.rpc("GetTagStats", {"tag": list(limits)})["tag"] if row["seqs_open"]]
    ctx.check(not held, f"{len(held)} of {len(limits)} requests held a sequence 1000 ms after their client had left")
    produced = device.token_events_for(limits)
    late = {tag for tag, tokens in produced.items() if any(token["produced_ns"] > limits[tag] for token in tokens)}
    late |= {tag for tag, _, step, _ in device.completed_entries(limits) if step[2] > limits[tag]}
    ctx.check(not late, f"the device worked for {len(late)} of {len(limits)} requests later than 1000 ms after their client had left")
    # completed_entries seals the sequence logs too. Reset and DEVICE_ERROR clear
    # open sequences without individual close records, so keep the live check above.
    epoch = None
    for seq in device.sequences.values():
        deadline = limits.get(seq["tag"])
        if deadline is None:
            continue
        released = seq["closed"]
        if released is None:
            released = next((at for at in ctx.faults if at >= seq["opened"]), None)
        if released is None:
            if epoch is None:
                epoch = int(device.stats()["epoch"])
            ctx.check(seq["epoch"] != epoch, f'{seq["tag"]}: missing sequence close in the current epoch')
        ctx.check(seq["opened"] < deadline and (released is None or released <= deadline),
                  f'{seq["tag"]}: device sequence held or reopened 1000 ms after disconnect')
    return produced


def disconnects(ctx):
    """FLT-004: the clients of eight requests of WL-F2-PREEMPT leave at the second event, half of them once the others have made room.
    FLT-005: a client leaves in the middle of the prefill of a prompt that fills the device, and eight more leave one after the other,
    while the streams next to them go on."""
    load, numbers, leaving = Workloads(ctx), itertools.count(), []
    name, stages, staying, early = "PREEMPT", [2] * 8, [], []
    if identity(ctx) == "FLT-005":
        name, stages = "MIX", range(2, 10)
        staying = [lasting(ctx, 256, stream=True, max_tokens=512) for _ in range(4)]
    for stage in stages:
        for _ in range(32):
            body = {**load.sample(name, next(numbers))[0], "stream": True}
            body["max_tokens"] = max(128, body.get("max_tokens", ctx.params["limits"]["max_tokens_default"]))
            if body["temperature"] > 0:
                body.setdefault("seed", any_seed(ctx))
            # The role event is the first one, so a generation of `stage` tokens still runs at the event with that number.
            if ctx.oracle.expected({**body, "max_tokens": stage})[0]["completion_tokens"] == stage:
                break
        else:
            raise InfraError(f"WL-F2-{name} gave no stream of {stage} tokens")
        leaving.append((body, stage))
    if staying:
        early.append(Client(ctx, ctx.body(messages=ctx.prompt(5000), stream=True, max_tokens=120)))
        time.sleep(.1)     # the prefill takes more than 300 ms
        early[0].leave()
    barrier = threading.Barrier(len(leaving) + len(staying))

    def send(body, cancel_after=None):
        barrier.wait(timeout=10)
        return ctx.chat(body, verify=False, cancel_after=cancel_after)

    with ThreadPoolExecutor(max_workers=barrier.parties) as pool:
        neighbours = [pool.submit(send, body) for body in staying]
        left = [job.result() for job in [pool.submit(send, *case) for case in leaving]]
        for response in left:
            ctx.check(response.cancelled, f"a stream ended before its client left: {response.status} {response.error or ''}")
        gone(ctx, early + left)
        stayed = [job.result() for job in neighbours]
        ctx.verify_many(stayed)
    recover(ctx, max(client.ended_ns for client in early + left + stayed))
    gone(ctx, early + left)     # none of them came back when the device had room again
    ctx.empty(flush=False)


def aimed_disconnects(ctx):
    """FLT-009 cancels before the first Step. FLT-008 cancels both before and during recomputation."""
    key = identity(ctx)
    device, = ctx.devices
    load, numbers = Workloads(ctx), itertools.count()
    closes = hits = waiting_closes = waiting_hits = 0

    def aim(member, others):
        now = time.monotonic_ns()
        if key == "FLT-009":
            waits = not (member.open or member.preempted or member.tokens) and any(other.open for other in others)
            return waits and now - member.sent_ns >= 2 * TRANSIT
        return member.preempted and member.open and device.stats()["step_in_flight"]

    for wave in itertools.count(1):
        bodies, bounds = (big_requests(load, numbers), LONG) if key == "FLT-009" else ([growing(ctx) for _ in range(12)], {})
        with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
            crowd = Crowd(ctx, pool, bodies, **bounds)
            waiting = None
            while crowd.busy():
                members = crowd.look()
                for member in members:
                    if member.ended_ns:
                        continue
                    if (key == "FLT-008" and not waiting_hits and waiting is None and member.waits()
                            and any(other.open and other.tokens and not other.ended_ns for other in members)):
                        member.leave()
                        if member.ended_ns:
                            waiting = member
                    elif aim(member, members):
                        member.leave()
                time.sleep(.001)
            responses = [job.result() for job in crowd.jobs]
        stayed = [response for response in responses if not response.cancelled]
        ctx.verify_many(stayed)
        left = [member for member in crowd.members.values() if member.ended_ns]
        if left:
            gone(ctx, left)
        ctx.empty(flush=False)
        if waiting is not None:
            left.remove(waiting)     # this close does not count toward the in-Step trials
            waiting_closes += 1
            at = waiting.ended_ns
            neighbours = device.token_events_for([response.tag for response in stayed])
            if (suspended(device, waiting, at) and
                    any(events and events[0]["produced_ns"] <= at < events[-1]["produced_ns"] for events in neighbours.values())):
                waiting_hits += 1
        closes += len(left)
        if key == "FLT-009":
            started = {tag for tag, _, step, _ in device.completed_entries(crowd.members)
                       if step[2] <= (crowd.members[tag].ended_ns or math.inf)}
            hits += sum(member.tag not in started for member in left)
            covered = hits >= 20
        else:
            repeated = recomputations(device, crowd.members)
            hits += sum(any(step[2] <= member.ended_ns < step[4] for step, _ in repeated[member.tag]) for member in left)
            ctx.note("waiting_disconnects", {"closes": waiting_closes, "hits": waiting_hits})
            covered = hits >= 3 and waiting_hits >= 1     # the Step of a recomputation is short
        ctx.note("aimed_disconnects", {"closes": closes, "hits": hits, "waves": wave})
        if closes >= 20 and covered:
            break
        if wave == 16 or wave == 2 and not closes:
            raise Inconclusive(f"{hits} of {closes} closes hit the state that the test needs, "
                               f"{waiting_hits} of {waiting_closes} while waiting for recomputation")
    recover(ctx, max(response.ended_ns for response in responses))


def cancellation_storm(ctx):
    """FLT-011: the clients of ten requests, which need four times the memory of the device, all leave within 75 ms: in the first
    prefill, among generations, and when some of them have been preempted. A flush then leaves the device empty."""
    load, numbers = Workloads(ctx), itertools.count()
    for delay in (0, .5, 1.5):
        bodies = [{**body, "stream": i % 4 != 0} for i, body in enumerate(big_requests(load, numbers))]
        for body in bodies[::4]:
            body.pop("stream_options", None)     # only a stream may have it
        with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
            crowd = Crowd(ctx, pool, bodies, **LONG)
            crowd.find(lambda member: member.open)
            time.sleep(delay)
            start = time.monotonic()
            for offset, member in zip(sorted(ctx.rng.uniform(0, .075) for _ in bodies),
                                      ctx.rng.sample(list(crowd.members.values()), len(bodies))):
                time.sleep(max(0, start + offset - time.monotonic()))
                member.leave()
            responses = [job.result() for job in crowd.jobs]
        ctx.verify_many([response for response in responses if not response.cancelled])
        left = list(crowd.members.values())
        times = [member.ended_ns for member in left]
        if not all(times) or max(times) - min(times) > TRANSIT:
            raise InfraError("the clients did not all leave within 100 ms, before their responses had ended")
        gone(ctx, left)
        ctx.empty()
    for name in ("PREEMPT", "LONGCTX"):
        ctx.chat(load.sample(name, next(numbers))[0], **LONG)
    ctx.empty(flush=False)


# ---- device faults

def failure_response(ctx, response):
    """Check a request that a device fault ended; return how many token events it had carried."""
    if response.status == 500:
        wire.error_response(response, 500, ctx.params["errors"]["internal"])
        return 0
    ctx.check(response.status == 200, "device fault returned neither an error stream nor HTTP 500")
    errors = [(i, event) for i, event in enumerate(response.events) if isinstance(event, dict) and "error" in event]
    ctx.check(len(errors) == 1, "fault stream must contain exactly one error event")
    (index, event), = errors
    ctx.check(isinstance(event["error"], dict) and event["error"].get("type") == ctx.params["errors"]["internal"],
              "wrong mid-stream error type")
    ctx.check(index == len(response.events) - 1, "fault stream continued after error")
    texts = [event["choices"][0]["delta"]["content"] for event in response.events[1:index]
             if event.get("choices") and "content" in event["choices"][0].get("delta", {})]
    ctx.check(texts == ctx.oracle.expected(response.body)[1][:len(texts)], "fault stream changed the already emitted prefix")
    return len(texts)


def device_error(ctx, device):
    """Inject a DEVICE_ERROR, which applies at once, and return the device's record of it."""
    fault = device.inject("FAULT_DEVICE_ERROR")
    if not int(fault.get("applied_ns", 0)):
        raise InfraError("the device did not apply the DEVICE_ERROR")
    ctx.faults.append(int(fault["applied_ns"]))
    ctx.note(f"fault_{len(ctx.faults)}", fault)
    return fault


def since(fault, seconds):
    """Sleep until so many seconds after a DEVICE_ERROR."""
    time.sleep(max(0, int(fault["applied_ns"]) / 1e9 + seconds - time.monotonic()))


def await_stream(ctx, reached, jobs):
    """Wait until a stream has got as far as the fault needs it. If all responses end before, one of them must be wrong."""
    while not reached.wait(.1):
        if all(job.done() for job in jobs):
            ctx.verify_many([job.result() for job in jobs])
            raise InfraError("no stream got as far as the fault needs it")


def continued(ctx, responses, fault):
    """Requests that were in flight at a DEVICE_ERROR and fit on the device together all succeed, and a stream that had begun goes on
    soon."""
    device, = ctx.devices
    applied, pauses, lengths = int(fault["applied_ns"]), [], []
    if any(response.body_sent_ns + TRANSIT > applied for response in responses):
        raise InfraError("a request had perhaps not reached the server at the fault")
    ctx.verify_many(responses)
    produced = device.token_events_for([response.tag for response in responses])
    for response in responses:
        if not response.body.get("stream") or response.event_ns[1] > applied:
            continue
        known = len({token["position"] for token in produced[response.tag] if token["produced_ns"] <= applied})
        if known < response.expected["completion_tokens"]:
            pauses.append((response.event_ns[known + 1] - applied) / 1e6)     # the role event is the first one
            lengths.append(known)
    if not pauses:
        raise InfraError("no stream was interrupted by the fault")
    ctx.note("pauses_ms", pauses)
    ctx.note("tokens_at_fault", lengths)
    ctx.check(max(pauses) <= ctx.cal["resume_ms"], f"a stream went on {max(pauses):.0f} ms after the DEVICE_ERROR")


def prefill_fault(ctx):
    """FLT-001: a DEVICE_ERROR aborts the prefill of the only request, which has no token yet; the request succeeds all the same."""
    device, = ctx.devices
    body = ctx.body(messages=ctx.prompt(5000, prefix="interrupted: "), stream=True, max_tokens=120)
    fault, sent = None, threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(ctx.chat, body, verify=False, on_sent=lambda *_: sent.set())
        sent.wait(10)
        time.sleep(.1)     # from now on the request counts as in flight; the prefill takes more than 300 ms
        while fault is None and not job.done():
            if device.stats()["step_in_flight"]:
                fault = device_error(ctx, device)
        response = job.result()
    ctx.verify(response)
    # The reply to the injection has first_effect_ns if the fault aborted a Step.
    if (fault is None or not int(fault["first_effect_ns"])
            or any(token["produced_ns"] < int(fault["applied_ns"]) for token in ctx.tokens(response.tag))):
        raise InfraError("the fault did not abort a Step before the first token")
    recover(ctx, response.ended_ns)
    ctx.empty(flush=False)


def idle_fault(ctx):
    """FLT-002: a DEVICE_ERROR hits the idle device, and eight streams that need more than its memory follow at once: each succeeds or
    ends before its first token."""
    device, = ctx.devices
    bodies = [ctx.body(messages=ctx.prompt(512, prefix=f"{i}: "), stream=True, max_tokens=256) for i in range(8)]
    time.sleep(2)
    device_error(ctx, device)
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        responses = list(pool.map(lambda body: ctx.chat(body, verify=False), bodies))
    for response in responses:
        if response.status == 503:
            wire.error_response(response, 503, ctx.params["errors"]["overloaded"])
        elif response.status == 200 and response.events[-1:] == ["[DONE]"]:
            ctx.verify(response)
        else:
            ctx.check(failure_response(ctx, response) == 0, "a request sent after the DEVICE_ERROR failed after its first token event")
    recover(ctx, max(response.ended_ns for response in responses))
    ctx.empty(idle=1, flush=False)


def interrupted_batch(ctx):
    """FLT-003: a DEVICE_ERROR interrupts eight streams that will fill the device to the last block, and a second one hits the idle
    device."""
    device, = ctx.devices
    bodies = [lasting(ctx, 128, stream=True, max_tokens=512, temperature=i % 2, seed=i) for i in range(8)]
    begun = threading.Event()
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        jobs = [pool.submit(ctx.chat, body, verify=False,
                            on_event=lambda response: begun.set() if len(response.events) > 2 else None) for body in bodies]
        await_stream(ctx, begun, jobs)
        time.sleep(.2)
        fault = device_error(ctx, device)
        responses = [job.result() for job in jobs]
    continued(ctx, responses, fault)
    since(fault, 30)
    ctx.chat(ctx.body(messages=ctx.prompt(5000), max_tokens=8))     # needs blocks that an engine may still count as taken
    since(fault, 60)
    fault = device_error(ctx, device)
    since(fault, 30)
    ctx.chat(ctx.body(stream=True, max_tokens=8))
    ctx.empty(flush=False)


def generations_go_on(ctx):
    """FLT-022: a DEVICE_ERROR interrupts long answers after 700 tokens. All of them go on where they were, with the text that was held
    back, a request that has just come is served too, and the one whose client leaves at this moment does not come back."""
    device, = ctx.devices
    long = {"prompt_tokens": 64, "max_tokens": 800}     # five of them and the late request fill 294 of the 320 blocks
    # The fault comes about 22 tokens after token 700 of the first one. That one and the second one hold text back then; the third one
    # does so a little later, for a slow host.
    bodies = [holding(ctx, 712, **long, stream=True, temperature=1, seed=any_seed(ctx)),
              holding(ctx, 712, **long, temperature=.7, seed=any_seed(ctx)),
              holding(ctx, 732, **long, stream=True, temperature=1.5, seed=any_seed(ctx), stream_options={"include_usage": True}),
              ctx.body(messages=ctx.prompt(64, prefix="without a seed: "), stream=True, temperature=1, max_tokens=800)]
    abandoned, late = lasting(ctx, **long, stream=True), lasting(ctx, 128, max_tokens=256, stream=True)
    before = accounts(ctx)
    reached, sent = threading.Event(), threading.Event()
    with ThreadPoolExecutor(max_workers=6) as pool:
        jobs = [pool.submit(ctx.chat, bodies[0], verify=False,
                            on_event=lambda response: reached.set() if len(response.events) > 700 else None),
                *(pool.submit(ctx.chat, body, verify=False) for body in bodies[1:])]
        client = Client(ctx, abandoned)
        pool.submit(client.read)
        try:
            await_stream(ctx, reached, jobs)
            jobs.append(pool.submit(ctx.chat, late, verify=False, on_sent=lambda *_: sent.set()))
            ctx.check(sent.wait(10), "a request could not be sent")
            time.sleep(.2)
            fault = device_error(ctx, device)
        finally:
            client.leave()
        gone(ctx, [client])
        responses = [job.result() for job in jobs]
    continued(ctx, responses, fault)
    gone(ctx, [client])
    reconcile(ctx, before, responses, unseen=1)
    ctx.empty(flush=False)


def aborted_recomputation(device, tags, applied):
    """Whether the DEVICE_ERROR aborted a Step that was to write KV of a preempted request again. The records of the device have only
    completed Steps; the simulator logs the entries of an aborted one."""
    written = {}
    for tag, _, step, entry in device.completed_entries(tags):
        written[step[1], tag] = max(written.get((step[1], tag), 0), entry[2] + entry[3])
    owners = {(seq["epoch"], seq["seq"]): seq["tag"] for seq in device.sequences.values()}
    for line in (device.logs.parent / f"{device.node}.log").read_text().splitlines():
        if 'msg="device fault interrupted step entry"' in line:
            fields = dict(field.split("=", 1) for field in shlex.split(line))
            epoch, seq, position, accepted = (int(fields[name]) for name in ("epoch", "seq", "pos", "accept_ns"))
            if accepted <= applied and position < written.get((epoch, owners.get((epoch, seq))), 0):
                return True
    return False


def preemption_faults(ctx):
    """FLT-012: a DEVICE_ERROR aborts the recomputation of a preempted request. FLT-013: it comes while a preempted request waits for
    its recomputation. Ten requests, which need four times the memory of the device, all succeed."""
    device, = ctx.devices
    load, numbers = Workloads(ctx), itertools.count()
    waiting = identity(ctx) == "FLT-013"
    for _ in range(3):
        bodies = big_requests(load, numbers)
        with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
            crowd = Crowd(ctx, pool, bodies, **LONG)
            # The Step of a recomputation follows the opening of the sequence and takes at least 80 ms.
            target = crowd.find(Member.waits if waiting else lambda member: member.preempted and member.open)
            fault = device_error(ctx, device)
            responses = [job.result() for job in crowd.jobs]
        ctx.verify_many(responses)
        since(fault, 30)
        ctx.chat(ctx.body(stream=True, max_tokens=8))
        ctx.empty(flush=False)
        if waiting:
            hit = suspended(device, target, int(fault["applied_ns"]))
        else:
            device.fault_effect(fault)     # also saves the log of the simulator
            hit = aborted_recomputation(device, crowd.members, int(fault["applied_ns"]))
        if hit:
            return
        since(fault, 60)
    raise InfraError("no fault hit the state that the test needs")


# ---- overload and harmful clients

def judge_admission(ctx, responses):
    """Apply the counting rule of interfaces/openai-subset.md Section 11 to every response.

    Returns the 503 latencies in ns of the requests that had to be refused."""
    limit = ctx.params["limits"]["max_in_flight"]
    refused, tags = [], []
    for response in responses:
        ctx.check(0 < response.body_sent_ns <= response.ended_ns, f"{response.tag}: missing complete send or response time")
    for response in responses:
        others = [r for r in responses if r is not response]
        arrived = response.body_sent_ns
        in_flight = sum(r.body_sent_ns <= arrived < r.ended_ns + (SECOND if r.cancelled else 0) for r in others)
        ctx.check(response.status != 503 or in_flight >= limit,
                  f"{response.tag}: 503 with {in_flight} other requests open at the grader")
        if sum(r.body_sent_ns + SECOND <= arrived and r.ended_ns > arrived + TRANSIT for r in others) >= limit:
            ctx.check(response.status == 503, f"{response.tag}: accepted beyond {limit} requests in flight")
            refused.append(response.ended_ns - arrived)
            tags.append(response.tag)
    ctx.note("overload", {"refused": sum(r.status == 503 for r in responses), "required_tags": tags,
                          "latencies_ms": [latency / 1e6 for latency in refused]})
    for tag, latency in zip(tags, refused):
        ctx.check(latency <= TRANSIT, f"{tag}: 503 took {latency} ns, above the 100 ms limit")
    return refused


def burst_requests(ctx):
    """Two requests of an overload burst: a stream, and one whose response comes in one piece."""
    return [lasting(ctx, 224, max_tokens=256, stream=stream) for stream in (True, False)]


def full_house(ctx, bodies):
    """Fill the in-flight limit and send more requests, one after the other: all requests up to the limit succeed, though they need
    three times the memory of the device, and the others are turned away."""
    limits = ctx.params["limits"]
    sends = queue.Queue()
    with ThreadPoolExecutor(max_workers=limits["max_in_flight"]) as pool:
        jobs = [pool.submit(ctx.chat, bodies[i % len(bodies)], verify=False,
                            on_sent=lambda response, _: sends.put(response.body_sent_ns)) for i in range(limits["max_in_flight"])]
        try:
            last = max(sends.get(timeout=10) for _ in jobs)
        except queue.Empty as exc:
            for job in jobs:
                if job.done():
                    ctx.verify(job.result())     # its connection failed
            raise InfraError("the requests up to the limit could not be sent") from exc
        time.sleep(max(0, (last + SECOND - time.monotonic_ns()) / 1e9))
        excess = [ctx.chat(bodies[0], verify=False) for _ in range(limits["overload_burst"] - limits["max_in_flight"])]
        wave = [job.result() for job in jobs]
    refused = [response for response in excess if response.status == 503]
    ctx.verify_many([response for response in wave + excess if response not in refused])
    for response in refused:
        wire.error_response(response, 503, ctx.params["errors"]["overloaded"])
    latencies = judge_admission(ctx, wave + excess)
    if not latencies:     # the device needs more than 2200 ms for the first request of the wave
        raise InfraError("the requests above the limit were sent too late")
    device, = ctx.devices
    ctx.check(not any(device.token_events_for([response.tag for response in refused]).values()),
              "the device produced tokens for a request that was answered with 503")
    return wave + excess


def overload(ctx):
    """FLT-006"""
    responses = full_house(ctx, burst_requests(ctx))
    recover(ctx, max(response.ended_ns for response in responses))
    ctx.empty(flush=False)


def abandoned_places(ctx):
    """FLT-023: as many clients as the limit allows send a request and leave. The next ones find every place free, and no place more."""
    bodies = burst_requests(ctx)
    before = accounts(ctx)
    clients = []
    try:
        for i in range(ctx.params["limits"]["max_in_flight"]):
            clients.append(Client(ctx, bodies[i % 2]))
        # Long enough for a 503 to arrive, and too short for a generation of 256 tokens, which takes more than 2200 ms.
        time.sleep(max(.3, 1 - (clients[-1].sent_ns - clients[0].sent_ns) / 1e9))
        begun = [answer for answer in [client.answer() for client in clients] if answer is not None]
        refused = [answer for answer in begun if answer[9:12] != b"200"]
        ctx.check(not refused, f"{len(refused)} requests were refused below the in-flight limit")
    finally:
        for client in clients:
            client.leave()
    if any(len(tokens) == bodies[0]["max_tokens"] for tokens in gone(ctx, clients).values()):
        raise InfraError("a generation ended before its client had left")
    responses = full_house(ctx, bodies)
    gone(ctx, clients)
    reconcile(ctx, before, responses, unseen=len(clients))
    ctx.empty(flush=False)


def malformed_clients(ctx):
    """FLT-007: 64 clients that send broken requests and 4 that never read their response do not disturb the others. The generations of
    the 4 need the whole device. Two of the 4 leave while it still works for them, when the server cannot write to them any more."""
    address = ctx.addr()
    host, port = address.rsplit(":", 1)
    body = json.dumps(ctx.body()).encode()
    truncated = body[:-10]
    unread = [lasting(ctx, 64, stream=True, max_tokens=1216) for _ in range(4)]     # as long as spec.md Section 5 allows
    sockets, stuck = [], []

    def leave(clients):
        for client in clients:
            client.leave()

    try:
        for request in unread:
            stuck.append(Client(ctx, request, receive_buffer=4096))     # its events are more than the sockets can hold
        for i in range(64):
            def lines(length):
                return head(ctx, address, f"cb-{ctx.seed:x}-malformed-{i}", length)
            payload = [lines(500),                                              # the header block does not end
                       lines(len(body)) + b"\r\n" + truncated,                  # the body does not end
                       ctx.rng.randbytes(256) + b"\r\n\r\n",
                       lines(len(truncated)) + b"\r\n" + truncated][i % 4]      # a complete request, invalid JSON
            client = socket.create_connection((host, int(port)), timeout=2)
            sockets.append(client)
            client.sendall(payload)
        # Each of the 4 generations takes the device more than 10 s. A server that waits for a stuck client goes on when the last two
        # leave. That is too late for the other requests: they are sent for 25 s and must be answered within 120 s.
        timers = [threading.Timer(8, leave, [stuck[:2]]), threading.Timer(148, leave, [stuck[2:]])]
        for timer in timers:
            timer.start()
        try:
            closed(ctx, "MIX", 8, 25)     # long enough for the unread events to fill a large queue too
        finally:
            for timer in timers:
                timer.cancel()
        for client in sockets[3::4]:
            client.settimeout(5)
            answer = b""
            while b"\r\n" not in answer:
                data = client.recv(4096)
                ctx.check(data, "a request with truncated JSON got no response")
                answer += data
            ctx.check(answer.split(None, 2)[1:2] == [b"400"], f"a request with truncated JSON got {answer[:40]!r}")
    finally:
        leave(stuck)
        for client in sockets:
            client.close()
        ended = time.monotonic_ns()     # the last incomplete request is now closed
    gone(ctx, stuck)
    recover(ctx, ended)
    ctx.empty(flush=False)


# ---- shutdown

def shutdown(ctx):
    """OPS-001, OPS-005: SIGTERM while 16 requests of 640 tokens are in flight, which need twice the memory of the device; in OPS-005
    one of them is preempted at this moment."""
    registered = services(ctx)
    bodies = [lasting(ctx, 384, max_tokens=256, stream=i % 4 != 0) for i in range(16)]
    with ThreadPoolExecutor(max_workers=len(bodies) + 1) as pool:
        crowd = Crowd(ctx, pool, bodies)
        target = crowd.find(Member.waits if identity(ctx) == "OPS-005" else lambda member: member.open)
        # Only requests that the server had accepted before the SIGTERM must be served.
        time.sleep(max(0, (max(member.sent_ns for member in crowd.members.values()) + TRANSIT - time.monotonic_ns()) / 1e9))
        begin = time.monotonic_ns()
        for node, service in registered:
            try:
                ctx.cluster.signal(service["name"], "TERM", node=node, group=True)
            except SignalTargetGone as exc:
                raise TestFailure(f"service {service['name']} was not running at the shutdown") from exc
        signalled = time.monotonic_ns()
        end = time.monotonic() + 60
        early = pool.submit(ctx.chat, ctx.body(stream=True, max_tokens=8), verify=False)
        time.sleep(.5)
        while True:
            for address in ctx.endpoints["services"]["admin"]:
                ctx.check(wire.request(address, "/readyz", method="GET", timeout=1).status != 200, "readyz remained 200 after SIGTERM")
            late = ctx.chat(ctx.body(stream=True, max_tokens=1), verify=False, timeout=10)
            ctx.check(late.status != 200, "a new request was answered with 200 more than 500 ms after SIGTERM")
            unfinished = wait([*crowd.jobs, early], timeout=.5).not_done
            if not unfinished:
                break
            ctx.check(time.monotonic() < end, f"{len(unfinished)} requests had no response 60 s after SIGTERM")
        responses = [job.result() for job in crowd.jobs]
        if early.result().status == 200:     # it could have been refused, but once it has this status it is served to the end
            responses.append(early.result())
        ctx.verify_many(responses)
    if identity(ctx) == "OPS-005" and not suspended(ctx.devices[0], target, begin, signalled):
        raise InfraError("the SIGTERM missed the state that the test needs")
    ctx.wait(lambda: all(service["state"] != "running" for _, service in services(ctx)),
             max(.01, end - time.monotonic()), "services failed to drain and exit")
    for node, service in registered:
        exits = [event for event in ctx.cluster.events(node)
                 if event["kind"] == "exit" and event["service"] == service["name"] and event["pid"] == service["pid"]]
        ctx.check(exits and exits[-1]["detail"] == "exit_code=0", "shutdown did not exit cleanly")
