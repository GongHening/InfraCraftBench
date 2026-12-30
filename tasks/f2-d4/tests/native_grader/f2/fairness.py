"""Memory pressure and progress under later arrivals (REQ-F2-PRE-003)."""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import random
import time

from native_grader.context import Inconclusive
from native_grader.f2 import cases, clients
from native_grader.f2.clients import SECOND, TRANSIT
from native_grader.f2.registry import check


def first_tokens(ctx, responses, limit_ms):
    """After oracle and SSE verification, event zero is the role, even when the first token has empty text."""
    observed = {}
    for response in responses:
        ctx.check(response.sent_complete_ns and len(response.event_ns) >= 2,
                  f'{response.tag}: missing send or first token time')
        elapsed = response.event_ns[1] - response.sent_complete_ns
        observed[response.tag] = elapsed
        ctx.check(0 <= elapsed <= limit_ms * 1_000_000,
                  f'{response.tag}: first token after {elapsed / 1e6:.3f} ms, limit {limit_ms} ms')
    ctx.note('first_token_ns', observed)


def pressure(ctx, requests, at):
    """Prove excess demand and a wait at the same instant, independent of how a server allocates blocks.

    Count only requests sent at least 100 ms ago and still missing a token on the devices.
    A request may have lost a sequence and already resumed on another replica.
    """
    width = ctx.params['device']['block_tokens']
    capacity = ctx.params['device']['kv_capacity_tokens'] * len(ctx.devices)
    with ctx.sealed_reads():
        tokens = ctx.produced([r.tag for r in requests])
        ctx.check(all(r.sent_complete_ns and tokens.get(r.tag) for r in requests),
                  'missing a complete send or device production for a pressure request')
        pending = [r for r in requests if r.sent_complete_ns + TRANSIT <= at < tokens[r.tag][-1]['produced_ns']]
        sequences = {r.tag: [s for device in ctx.devices for s in device.seqs(r.tag)] for r in pending}
        ctx.check(all(sequences.values()), 'missing device sequence history for an unfinished request')
        waiting = [tag for tag, history in sequences.items() if not any(
            seq['opened'] <= at and (not seq['closed'] or at < seq['closed']) for seq in history)]
        running = [r.tag for r in pending if r.tag not in waiting and tokens[r.tag][0]['produced_ns'] <= at]
    # Distinct first blocks rule out any saving from prefix sharing. Use only the prompt, even for decoders.
    tokenizer = ctx.oracle.get(ctx.params['model']['id'])
    prompts = [tokenizer.encode_chat(r.body['messages']) for r in pending]
    demand = sum(map(len, prompts))
    ctx.note('memory_pressure', {'at_ns': at, 'prompt_tokens': demand, 'capacity_tokens': capacity,
                                 'unfinished': len(pending), 'generating': len(running), 'waiting': waiting})
    if len({tuple(p[:width]) for p in prompts}) != len(prompts) or demand <= capacity:
        raise Inconclusive('in-flight prompts did not establish excess KV demand')
    if not waiting or not running:
        raise Inconclusive('no unfinished request without a sequence alongside device generation')


def generating(crowd):
    """Begin the next wave on device progress, without guessing prefill time."""
    clients.wait_until(max(m.sent_ns for m in crowd.members.values()) + TRANSIT)
    crowd.until(lambda members: any(m.node and 0 < m.tokens < m.length for m in members))


@check('SUB-002')
def short_streams(ctx):
    large = [cases.lasting(ctx, ctx.rng.randint(7296, 7520), max_tokens=ctx.rng.randint(448, 640),
                           temperature=.8, seed=cases.any_seed(ctx), stream=False) for _ in range(10)]
    small = [cases.lasting(ctx, m, max_tokens=128 - m, temperature=.8, seed=cases.any_seed(ctx),
                           stream=True, stream_options={'include_usage': True})
             for m in ctx.rng.sample(range(32, 97), 6)]
    with ThreadPoolExecutor(max_workers=len(large)) as pool:
        crowd = clients.Crowd(ctx, pool, large)
        generating(crowd)
        streams = ctx.parallel(small, clients=len(small))
        background = crowd.responses()
    ctx.verify_many(background)
    first_tokens(ctx, streams, 2000)
    pressure(ctx, background, min(r.sent_complete_ns for r in streams))


def judge_progress(ctx, target, others):
    """Section 6.7 counts sends less than 100 ms later as predecessors, at every address."""
    ctx.check(target.sent_complete_ns and all(r.sent_complete_ns for r in others), 'missing a complete send time')
    boundary = target.sent_complete_ns + TRANSIT
    before = [r for r in others if r.sent_complete_ns < boundary and r.ended_ns > target.sent_complete_ns]
    later = [r for r in others if boundary <= r.sent_complete_ns < target.ended_ns]
    if not before or not later:
        raise Inconclusive('the large request did not overlap both older and later arrivals')
    last = max(before, key=lambda r: r.ended_ns)
    delay = target.ended_ns - last.ended_ns
    ctx.note('progress', {'target': target.tag, 'predecessors': len(before), 'last': last.tag,
                          'later': len(later), 'last_end_ns': last.ended_ns, 'target_end_ns': target.ended_ns})
    ctx.check(delay <= 30 * SECOND, f'{target.tag}: completed {delay / 1e6:.3f} ms after the last predecessor')


def replenish(ctx, pool, original, target, sent):
    """Keep 60 other clients active until completion or a missed deadline. Drain and verify every request."""
    rng = random.Random(ctx.seed)

    def submit():
        length = rng.randint(1050, 1150)
        prompt = ctx.prompt(length, prefix=f'{rng.getrandbits(96):x} ')
        body = ctx.body(messages=prompt, max_tokens=1280 - length, stream=False,
                        temperature=.7, seed=rng.randrange(-(2**63), 2**63))
        return pool.submit(ctx.chat, body, verify=False)

    # Reserve two places for genuinely later arrivals even if the scheduler admits the target immediately.
    clients.wait_until(sent + TRANSIT)
    active = set(original)
    active.update(submit() for _ in range(60 - len(active)))
    completed = []
    deadline = sent + 120 * SECOND
    while not target.done():
        if all(job.done() for job in original):
            deadline = min(deadline, max(job.result().ended_ns for job in original) + 30 * SECOND)
        remaining = deadline - time.monotonic_ns()
        if remaining <= 0:
            break
        done, _ = wait(active | {target}, timeout=remaining / SECOND, return_when=FIRST_COMPLETED)
        if target in done:
            break
        for job in done:
            response = job.result()
            if response.status != 200 or response.error:
                ctx.verify(response)
            completed.append(response)
            active.remove(job)
            if not target.done():
                active.add(submit())
    return completed + [job.result() for job in active]


@check('E2E-011')
def later_arrivals(ctx):
    # Only the 8192-token request has max_tokens <= 128. Its completion is measured through the end of the stream.
    large = cases.lasting(ctx, 8064, max_tokens=128, stream=True, stream_options={'include_usage': True},
                          temperature=.7, seed=cases.any_seed(ctx))
    initial = [cases.lasting(ctx, m, max_tokens=1280 - m, stream=False, temperature=.7, seed=cases.any_seed(ctx))
               for m in ctx.rng.sample(range(1050, 1151), 58)]
    with ThreadPoolExecutor(max_workers=61) as pool:
        older = clients.Crowd(ctx, pool, initial)
        generating(older)
        probe = clients.Crowd(ctx, pool, [large])
        member, = probe.members.values()
        others = replenish(ctx, pool, older.jobs, probe.jobs[0], member.sent_ns)
        target, = probe.responses()
    ctx.verify_many([target, *others])
    judge_progress(ctx, target, others)
    pressure(ctx, [target, *older.responses()], target.sent_complete_ns + TRANSIT)
