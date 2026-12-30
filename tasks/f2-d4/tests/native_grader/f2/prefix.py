"""Concurrent prefix reuse, including work done for clients that leave (REQ-F2-PFX-004)."""
from concurrent.futures import ThreadPoolExecutor
import time

from native_grader.context import Inconclusive, InfraError
from native_grader.f2 import cases, clients
from native_grader.f2.fairness import first_tokens
from native_grader.f2.registry import check


def requests(ctx, cancel):
    """Choose a fresh system prompt and different user turns. Keep the disconnect case below 4864 tokens."""
    size = ctx.rng.randint(3584, 4480) if cancel else ctx.rng.randint(5120, 6016)
    text = ctx.prompt(size, prefix=f'{ctx.rng.getrandbits(96):x} context ')[0]['content']
    for index in range(24):
        turn = ctx.prompt(ctx.rng.randint(48, 144), prefix=f'{index} {ctx.rng.getrandbits(64):x} ')
        messages = [{'role': 'system', 'content': text}, *turn]
        body = ctx.body(messages=messages, stream=True, max_tokens=ctx.rng.randint(112, 192),
                        temperature=.8, stream_options={'include_usage': True})
        # Keep every client in flight long enough to observe overlap on the device clock.
        for _ in range(32):
            body['seed'] = cases.any_seed(ctx)
            if cases.runs_on(ctx, body):
                yield body
                break
        else:
            raise InfraError('could not choose a full-length prefix generation')


def budget(ctx, bodies, cancel):
    """Measure the common token prefix including the chat template. Round only the physical block demand."""
    model = ctx.oracle.get(ctx.params['model']['id'])
    prompts = [model.encode_chat(body['messages']) for body in bodies]
    lengths = list(map(len, prompts))
    shared = next((i for i, tokens in enumerate(zip(*prompts)) if len(set(tokens)) > 1), min(lengths))
    width = ctx.params['device']['block_tokens']
    # Every prompt needs a private last token, even if all its tokens are shared.
    blocks = min(shared, min(lengths) - 1) // width
    needed = blocks + sum((m + body['max_tokens'] + width - 1) // width - blocks
                          for m, body in zip(lengths, bodies))
    if not (1024 <= shared and 2 <= len(bodies) <= 24 and max(lengths) <= (4864 if cancel else 6300)
            and needed * width <= ctx.params['device']['kv_capacity_tokens']):
        raise InfraError('prefix cohort outside the published workload or single-device KV capacity')
    limit = 4 * shared + sum(m - shared for m in lengths) + 16 * len(bodies)
    ctx.note('shared_prefix', {'tokens': shared, 'prompts': lengths, 'blocks': needed, 'limit': limit})
    return limit


def cancel_writers(ctx, crowd):
    """Close one active writer and some peers after all requests have arrived, even with a single prefill Step."""
    members = list(crowd.members.values())
    clients.wait_until(max(m.sent_ns for m in members) + clients.TRANSIT)
    while crowd.busy():
        readings = clients.accounting(ctx, [m.tag for m in members])
        candidates = []
        for member, *rows in zip(members, *readings):
            work = sum(int(row['prefill_tokens']) for row in rows)
            sampled = sum(int(row['tokens_produced']) for row in rows)
            if work and sampled < member.length and any(int(row['seqs_open']) for row in rows):
                candidates.append((work, member))
        if candidates:
            work, writer = max(candidates, key=lambda pair: pair[0])
            writer.leave()
            if writer.ended_ns:
                ctx.note('writer_close', {'tag': writer.tag, 'prefill_before_close': work, 'at_ns': writer.ended_ns})
                for member in ctx.rng.sample([m for m in members if m is not writer], 4):
                    member.leave()
                return writer.tag
        time.sleep(.02)
    return None


def prefill(ctx, records):
    """Read each device once per tag. The completed Step log independently accounts for the same work."""
    tags = [r.tag for r in records]
    model = ctx.oracle.get(ctx.params['model']['id'])
    lengths = {r.tag: len(model.encode_chat(r.body['messages'])) for r in records}
    totals = dict.fromkeys(tags, 0)
    for device, rows in zip(ctx.devices, clients.accounting(ctx, tags), strict=True):
        if [row['tag'] for row in rows] != tags:
            raise InfraError(f'{device.node}: incomplete tag accounting')
        logged = dict.fromkeys(tags, 0)
        for tag, _, _, entry in device.completed_entries(tags):
            _, _, start, count, flags = entry
            # OBS-005: labelling a prompt write as a decode would make it disappear from the budget.
            if start < lengths[tag]:
                ctx.check(flags & 1, f'{tag}: prompt write missing STEP_FLAG_PREFILL')
            if flags & 1:  # STEP_FLAG_PREFILL, including recomputation without sampling
                logged[tag] += count
        for row in rows:
            tag, work = row['tag'], int(row['prefill_tokens'])
            ctx.check(work == logged[tag], f'{device.node}: inconsistent prefill evidence for {tag}')
            totals[tag] += work
    return totals


def judge(ctx, records, limit, cancel, writer=None):
    kept = [r for r in records if not r.cancelled]
    closed = {r.tag: r for r in records if r.cancelled}
    tags = [r.tag for r in records]
    ctx.check(kept and len(set(tags)) == len(records) and all(r.sent_complete_ns for r in records),
              'missing survivors, distinct request tags or complete sends')
    if closed:
        # Include outstanding work up to the end of the public cancellation grace period.
        clients.wait_until(max(r.ended_ns for r in closed.values()) + clients.SECOND)
    with ctx.sealed_reads():
        ctx.verify_many(kept)
        events = ctx.produced(tags)
        charges = prefill(ctx, records)
    total = sum(charges.values())
    ctx.note('group_prefill', {'tokens': total, 'limit': limit, 'by_tag': charges, 'closed': sorted(closed)})
    ctx.check(all(charges[r.tag] > 0 for r in kept), 'a survivor had no device prefill for its last prompt token')
    if cancel:
        if writer not in closed or not charges[writer]:
            raise Inconclusive('no confirmed cancellation of a client with prefill work')
        # All generations were selected to run to max_tokens. A later socket close cannot interrupt one.
        interrupted = {tag for tag, r in closed.items()
                       if sum(e['produced_ns'] <= r.ended_ns for e in events[tag]) < r.body['max_tokens']}
        if writer not in interrupted:
            raise Inconclusive('the device finished before the writer was cancelled')
        if len(interrupted) < 2:
            raise Inconclusive('no other unfinished request was cancelled alongside the writer')
    else:
        ctx.check(not closed, 'unexpected cancellation during prefix sharing')
    # A common instant in flight proves there was no gap. A delayed HTTP read cannot manufacture this overlap.
    arrived = max(r.sent_complete_ns for r in records) + clients.TRANSIT
    if any(r.ended_ns < arrived for r in closed.values()) or any(
            events[r.tag][-1]['produced_ns'] <= arrived for r in kept):
        raise Inconclusive('the prefix cohort did not overlap on the device clock')
    first_tokens(ctx, kept, 5000)
    ctx.check(total <= limit, f'concurrent prompts charged {total} prefill tokens, limit {limit}')


def run(ctx, *, cancel):
    bodies = list(requests(ctx, cancel))
    limit = budget(ctx, bodies, cancel)
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        crowd = clients.Crowd(ctx, pool, bodies)
        writer = cancel_writers(ctx, crowd) if cancel else None
        records = crowd.responses()
    judge(ctx, records, limit, cancel, writer)


@check('COMP-016')
def concurrent(ctx):
    run(ctx, cancel=False)


@check('E2E-012')
def cancellations(ctx):
    run(ctx, cancel=True)
