"""Deterministic workload construction, trace replay and closed-loop clients.

The traces are pinned by the runtime manifest. A missing trace is an infrastructure
error; generated traffic is never substituted for a named trace workload.
"""
from concurrent.futures import ThreadPoolExecutor, wait
import csv
import datetime
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import threading
import time

import yaml

from native_grader.context import Inconclusive, InfraError
from native_grader.f2.wire import ConnectionPool, error_response


def trace_timestamp(value):
    """Preserve the fractional precision of Azure CSV timestamps."""
    try:
        stamp = Decimal(value)
    except InvalidOperation:
        match = re.fullmatch(r'(.{19})(\.\d+)?(Z|[+-]\d{2}:\d{2})?', value)
        if match is None:
            raise ValueError(f'invalid trace timestamp {value!r}') from None
        whole, fraction, zone = match.groups()
        second = datetime.datetime.fromisoformat(whole + (zone if zone and zone != 'Z' else '+00:00'))
        stamp = Decimal(second.timestamp()) + Decimal(fraction or '0')
    if not stamp.is_finite():
        raise ValueError(f'invalid trace timestamp {value!r}')
    return stamp


class Workloads:
    """The requests of the workload cards (task/workload), drawn from the seed of the check."""

    def __init__(self, ctx):
        self.ctx, self.rng = ctx, random.Random(ctx.seed)
        self.cards = {p.stem.removeprefix('WL-F2-'): yaml.safe_load(p.read_text())
                      for p in (ctx.pkg/'task/workload').glob('WL-F2-*.yaml')}
        self.sources, self.segments = {}, {}
        self.limit = ctx.params['model']['max_context']

    def log_uniform(self, lo, hi):
        return round(math.exp(self.rng.uniform(math.log(lo), math.log(hi))))

    def text(self, index):
        return f'{self.ctx.seed:x} {index:x} hello bonjour Welt мир 世界 日本 🌍 '

    def sample(self, name, index=0, row=None):
        """The request with this number of a workload, its tenant and extra headers."""
        ctx, rng, card = self.ctx, self.rng, self.cards[name]
        if name == 'LONGMIX':
            body, tenant, headers = self.sample('CONV', index, row)
            if rng.random() < ctx.cal['longmix_long_pct'] / 100:
                body['messages'] = ctx.prompt(ctx.cal['longmix_long_prompt_tokens'], prefix=self.text(index))
                body['max_tokens'] = rng.randint(128, 512)
            return body, tenant, headers
        tenant, request = 'bench', card['request']
        if name in ('CONV', 'CODE', 'PREFIX'):
            if row is None:
                rows = self.trace(name)
                row = rows[index % len(rows)]
            if name == 'PREFIX':
                n = max(1, min(int(row['output_length']), 1024))
                messages = self.shared_prompt(row)
                identity = hashlib.sha256(f'{ctx.seed}:{row["hash_ids"][0]}'.encode()).digest()[0] / 256
                tenant = 'acme' if identity < .5 else 'globex' if identity < .8 else 'initech'
            else:
                m = max(5, int(row['ContextTokens']))
                n = max(1, min(int(row['GeneratedTokens']), 1024 if name == 'CONV' else 4096))
                messages = ctx.prompt(m, prefix=self.text(index) if m >= 64 else '')
        elif name in ('PREEMPT', 'LONGCTX', 'EARLYSTOP'):
            lengths, bounds = request['prompt_tokens'], request['max_tokens']
            m = rng.randint(lengths['min'], lengths['max'])
            if isinstance(bounds, dict):
                n = rng.randint(bounds['min'], bounds['max'])
            else:   # LONGCTX draws the length of the whole context
                total = rng.randint(int(self.limit * .75), self.limit)
                maximum = ctx.params['limits']['max_tokens_max']
                if total - m > maximum:
                    m = rng.randint(max(lengths['min'], total - maximum), lengths['max'])
                n = total - m
            messages = ctx.prompt(m, prefix=self.text(index))
        elif name == 'MIX':
            m, n = self.log_uniform(4, 2000), self.log_uniform(1, 512)
            count = rng.randint(1, min(4, (m - 2) // 2))
            # Each message adds a role and an END token, in addition to BOS and the final assistant role.
            content_tokens = m - 2 - 2 * count
            messages = []
            for j in range(count):
                length = content_tokens if j == count - 1 else rng.randint(0, content_tokens)
                prefix = self.text(index * 4 + j) + 'a\u0301 𝄞 <|end|> <|assistant|> ' if length >= 96 else ''
                content = ctx.prompt(length + 4, prefix=prefix)[0]['content']
                messages.append({'role': 'user' if j == count - 1 else rng.choice(['system', 'user', 'assistant']),
                                 'content': content})
                content_tokens -= length
        else:
            raise InfraError(f'WL-F2-{name} has no requests of its own')
        body = ctx.body(messages=messages, max_tokens=n)
        stream = request['stream']
        body['stream'] = stream if type(stream) is bool else rng.random() < stream
        if body['stream'] and rng.random() < request['include_usage']:
            body['stream_options'] = {'include_usage': True}
        self.sampling(body, card['sampling'])
        stop = card['stop']
        if isinstance(stop.get('strings'), list) and rng.random() < stop['share']:
            body['stop'] = rng.sample(stop['strings'], rng.randint(1, min(2, len(stop['strings']))))
        if name == 'MIX':
            self.irregular(body, card, index)
        if name == 'EARLYSTOP':
            body = self.stopping(body)
        return body, tenant, []

    def sampling(self, body, shares):
        """Draw temperature, top_p and seed."""
        rng = self.rng
        if isinstance(shares, dict):
            temperatures = shares['temperature']
            body['temperature'] = rng.choices([x['value'] for x in temperatures], [x['share'] for x in temperatures])[0]
            if rng.random() < shares['top_p']['member_present']:
                body['top_p'] = rng.choice(shares['top_p']['values'])
            if body['temperature'] > 0 and rng.random() < shares['seed']['share_of_sampled_requests']:
                body['seed'] = rng.randrange(-(2**63), 2**63)
            return
        choice = rng.choices(shares, [s['share'] for s in shares])[0]
        body.update({k: v for k, v in choice.items() if k not in ('share', 'seed')})
        if 'seed' in choice:
            body['seed'] = rng.randrange(-(2**63), 2**63)

    def shared_prompt(self, row):
        """The prompt of an entry of the PREFIX trace: equal hash ids give equal text."""
        ctx = self.ctx
        m = max(5, min(int(row['input_length']), 7168))
        content, remaining = '', m - 4
        for identifier in row['hash_ids']:
            count = min(512, remaining)
            if not count:
                break
            key = (str(identifier), count)
            if key not in self.segments:
                digest = hashlib.sha256(f'{ctx.seed}:{identifier}'.encode()).hexdigest()
                prefix = f' tool {digest[:12]} ' if count >= 32 else ''
                self.segments[key] = ctx.prompt(count + 4, prefix=prefix)[0]['content']
            content += self.segments[key]
            remaining -= count
        if remaining:
            raise InfraError('the hash_ids of the trace do not cover the requested prompt')
        messages = [{'role': 'user', 'content': content}]
        # Every segment ends on a pre-token boundary, so the lengths of the segments add up.
        if len(ctx.oracle.get(ctx.params['model']['id']).encode_chat(messages)) != m:
            raise InfraError('prefix segment concatenation changed the tokenizer length')
        return messages

    def irregular(self, body, card, index):
        """The members of WL-F2-MIX that only some requests have."""
        ctx, rng = self.ctx, self.rng
        if rng.random() < card['request']['max_tokens']['member_absent']:
            body.pop('max_tokens')
        if rng.random() >= card['stop']['share_without']:
            candidates = ['END', '\n\n', '。', '界', ' the', '🌍', 'a\u0301']
            if rng.random() < .5 and (body['temperature'] == 0 or 'seed' in body):
                content = ctx.oracle.expected(body)[0]['text']
                candidates += [content[i:i+3] for i in range(max(0, len(content) - 2))
                               if '\0' not in content[i:i+3] and len(content[i:i+3].encode('utf-8')) <= 32]
            selected = rng.sample(candidates, rng.randint(1, min(ctx.params['limits']['max_stop_strings'], len(candidates))))
            body['stop'] = selected[0] if len(selected) == 1 and rng.random() < .5 else selected
        if rng.random() < card['ignored_members']['share']:
            body.update(user='workload-user', metadata={'case': index}, presence_penalty=0, frequency_penalty=0, n=1)
            body['messages'][0]['name'] = 'workload-name'

    def stopping(self, body):
        """The request with a stop string that ends its generation at completion token 16 to 64."""
        ctx, rng = self.ctx, self.rng
        for _ in range(100):
            events = ctx.oracle.expected({**body, 'max_tokens': 64})[1]
            if len(events) >= 16:
                text = ''.join(events[:rng.randint(16, len(events))])
                for width in range(3, min(32, len(text)) + 1):
                    candidate = text[-width:]
                    if '\0' not in candidate and len(candidate.encode()) <= 32:
                        trial = {**body, 'stop': candidate}
                        result = ctx.oracle.expected(trial)[0]
                        if 16 <= result['completion_tokens'] <= 64 and result['finish_reason'] == 'stop':
                            return trial
            body['seed'] = rng.randrange(2**63)
            body['temperature'] = .7
        raise InfraError('could not construct an EARLYSTOP request')

    def trace(self, name):
        filename = self.cards[name]['source']['file']
        if filename in self.sources:
            return self.sources[filename]
        root = Path(os.environ.get('CB_F2_TRACE_ROOT', str(self.ctx.cluster.runtime/'traces')))
        try:
            manifest = json.loads((root/'manifest.json').read_text())
            with (root / filename).open('rb') as stream:
                digest = hashlib.sha256()
                for block in iter(lambda: stream.read(1 << 20), b''):
                    digest.update(block)
            if digest.hexdigest() != manifest['files'][filename]:
                raise ValueError('trace hash differs from runtime manifest')
            with (root / filename).open() as stream:
                if filename.endswith('.jsonl'):
                    rows = [json.loads(line) for line in stream if line.strip()]
                else:
                    rows = list(csv.DictReader(stream))
        except (OSError, ValueError, KeyError) as exc:
            raise InfraError(f'{filename}: missing or invalid pinned trace: {exc}') from exc
        if name != 'PREFIX':
            maximum = 1024 if name == 'CONV' else 4096
            rows = [r for r in rows if max(5, int(r['ContextTokens'])) + max(1, min(int(r['GeneratedTokens']), maximum)) <= self.limit]
        if not rows:
            raise InfraError(f'{filename}: empty workload after filtering')
        self.sources[filename] = rows
        return rows

    def bin_times(self, rows):
        """The PREFIX trace has one time for each bin of 3 s: spread the entries of a bin over it, in trace order."""
        times, j = [], 0
        stamps = [float(row['timestamp']) / 1000 for row in rows]
        while j < len(stamps):
            k = j + 1
            while k < len(stamps) and stamps[k] == stamps[j]:
                k += 1
            start, end = stamps[j], stamps[k] if k < len(stamps) else stamps[j] + 3
            times.extend(start + u * (end - start) for u in sorted(self.rng.random() for _ in range(k - j)))
            j = k
        return times

    def schedule(self, name, rate, warmup, window, poisson=False):
        """An open-loop plan: (seconds after the start, request, tenant, headers) for each arrival."""
        if poisson:
            offsets = []
            at = self.rng.expovariate(rate)
            while at < warmup + window:
                offsets.append(at)
                at += self.rng.expovariate(rate)
            if not offsets:
                raise InfraError('Poisson window scheduled no requests')
            return [(at, *self.sample(name, i)) for i, at in enumerate(offsets)]
        source = self.trace('CONV' if name == 'LONGMIX' else name)
        count = max(2, round(rate * (warmup + window)))
        if count > len(source):
            raise InfraError(f'{name}: insufficient unique trace entries')
        start = self.rng.randrange(len(source) - count + 1)
        rows = source[start:start+count]
        try:
            times = self.bin_times(rows) if name == 'PREFIX' else [trace_timestamp(row['TIMESTAMP']) for row in rows]
        except (KeyError, ValueError) as exc:
            raise InfraError(f'{name}: invalid pinned trace timestamp: {exc}') from exc
        span = times[-1] - times[0]
        if span <= 0:
            raise InfraError('trace window has no timestamp span')
        offsets = [float(t - times[0]) * (count - 1) / float(span) / rate for t in times]
        return [(at, *self.sample(name, i, rows[i])) for i, at in enumerate(offsets)]


def judge_responses(ctx, responses, allow_errors=()):
    """Check the complete workload, including allowed refusals."""
    ctx.verify_many([response for response in responses if response.status not in allow_errors])
    for response in responses:
        if response.status in allow_errors:
            error_response(response, response.status, ctx.params['errors']['overloaded'])


def replay(ctx, name, *, rate, window, warmup=0, poisson=False, allow_errors=(), hook=None, scheduled=None):
    """Return the measured responses in plan order. Also retain the whole plan for a paired digest if requested."""
    if ctx.quick:
        warmup, window = 0, min(window, 5)
    schedule = Workloads(ctx).schedule(name, rate, warmup, window, poisson)
    pool = ConnectionPool()
    executor = ThreadPoolExecutor(max_workers=ctx.params['limits']['overload_burst'])
    futures = []
    started = time.monotonic_ns()
    deadline = started + int(schedule[-1][0] * 1e9) + int(ctx.cal['slo_drain_s'] * 1e9)
    wait_ms = ctx.cal['over_complete_ms'] if ctx.test['id'] == 'F2-D4-OPS-003' else 120_000

    def send(at, body, tenant, headers):
        response = ctx.chat(body, tenant=tenant, headers=headers, verify=False, pool=pool, timeout=600, wait_ms=wait_ms)
        response.scheduled_ns = started + int(at * 1e9)
        return response

    try:
        for at, body, tenant, headers in schedule:
            remaining = started / 1e9 + at - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            if hook:
                hook(at)
            futures.append(executor.submit(send, at, body, tenant, headers))
        _, pending = wait(futures, timeout=max(0, (deadline - time.monotonic_ns()) / 1e9))
        ctx.check(not pending, f'{len(pending)} scheduled requests did not finish by the drain deadline')
        responses = [future.result() for future in futures]
    finally:
        executor.shutdown(wait=True, cancel_futures=True)
        pool.close()
    ctx.check(len(responses) == len(schedule) and all(0 < response.ended_ns <= deadline for response in responses),
              'a scheduled request missed the drain deadline')
    judge_responses(ctx, responses, allow_errors)
    measured = [response for response in responses if response.scheduled_ns >= started + warmup * 1_000_000_000]
    ctx.note('workload', {'name': name, 'scheduled': len(schedule), 'measured': len(measured), 'warmup_s': warmup,
                          'window_s': window, 'start_ns': started, 'last_scheduled_ns': responses[-1].scheduled_ns})
    if scheduled is not None:
        scheduled.extend(responses)
    return measured


def closed(ctx, name, clients, seconds, *, hook=None, addresses=None, allow_errors=(), full_window=False):
    """Run the card on closed-loop clients. A prescribed address never receives an automatic retry elsewhere."""
    load = Workloads(ctx)
    bodies = [load.sample(name, i) for i in range(max(clients * 2, 64))]
    wait_ms = load.cards[name].get('response_wait_ms', 120_000)
    duration = min(seconds, 3) if ctx.quick and not full_window else seconds
    return closed_loop(ctx, clients, duration, lambda i: bodies[i % len(bodies)], wait_ms=wait_ms,
                       addresses=addresses, hook=hook, allow_errors=allow_errors)


def closed_loop(ctx, clients, seconds, sample, *, wait_ms=120_000, addresses=None, hook=None, allow_errors=()):
    """Count the run from its first completed send and let the clients drain after the last dispatch."""
    end = None
    lock = threading.Lock()
    # Keep-alive belongs to the client. Each request still draws an independent address.
    pools = [ConnectionPool() for _ in range(clients)]
    start = threading.Barrier(clients)

    def worker(index):
        nonlocal end
        pool = pools[index]
        records, choose = [], random.Random(f'{ctx.seed}:{index}').choice
        start.wait(timeout=30)
        while not records or time.monotonic_ns() < end:
            body, tenant, headers = sample(index)
            response = ctx.chat(body, tenant=tenant, headers=headers, address=choose(addresses) if addresses else None,
                                verify=False, pool=pool, timeout=600, wait_ms=wait_ms)
            if not records:
                if not response.sent_complete_ns:
                    ctx.verify(response)
                    raise InfraError('a closed-loop request has no completed send')
                with lock:
                    limit = response.sent_complete_ns + int(seconds * 1e9)
                    end = min(end, limit) if end is not None else limit
            records.append(response)
            index += clients
            if hook:
                hook(response)
        return records

    try:
        with ThreadPoolExecutor(max_workers=clients) as executor:
            records = [response for group in executor.map(worker, range(clients)) for response in group]
    finally:
        for pool in pools:
            pool.close()
    judge_responses(ctx, records, allow_errors)
    return records


def soak(ctx):
    """Run the SOAK card on dedicated connections, dropping a sample of the live clients every five seconds."""
    load = Workloads(ctx)
    card = load.cards['SOAK']
    duration, interval = card['duration_s'], card['cancellation']['every_s']
    workloads = [Path(row['workload']).stem.removeprefix('WL-F2-')
                 for row in card['components'] for _ in range(row['clients'])]
    streams = {}
    for name in sorted(set(workloads)):
        streams[name] = [load.sample(name, i) for i in range(64)]
    active, rounds = {}, []
    lock = threading.Lock()
    clock = []
    start = threading.Barrier(len(workloads) + 1, action=lambda: clock.append(time.monotonic()))

    def worker(index):
        name = workloads[index]
        bodies = streams[name]
        wait_ms = load.cards[name].get('response_wait_ms', 120_000)
        answers = []

        def register(response, close):
            with lock:
                active[index] = response, close

        start.wait(timeout=30)
        while time.monotonic() < clock[0] + duration:
            body, tenant, headers = bodies[(index + len(answers) * len(workloads)) % len(bodies)]
            try:
                answers.append(ctx.chat(body, tenant=tenant, headers=headers, verify=False, on_sent=register,
                                        wait_ms=wait_ms, timeout=wait_ms / 1000))
            finally:
                with lock:
                    active.pop(index, None)
        return answers

    with ThreadPoolExecutor(max_workers=len(workloads)) as pool:
        jobs = [pool.submit(worker, i) for i in range(len(workloads))]
        start.wait(timeout=30)
        for point in range(interval, duration, interval):
            time.sleep(max(0, clock[0] + point - time.monotonic()))
            with lock:
                live = sorted(i for i, (r, _) in active.items() if r.sent_complete_ns and not r.ended_ns)
                chosen = load.rng.sample(live, math.ceil(len(live) / 4))
                closed = {active[i][0].tag: at for i in chosen if (at := active[i][1]())}
            rounds.append({'second': point, 'in_flight': len(live), 'selected': len(chosen), 'closed_ns': closed})
        records = [response for job in jobs for response in job.result()]
    completed = [response for response in records if not response.cancelled]
    cancelled = {response.tag: response.ended_ns for response in records if response.cancelled}
    ctx.note('soak', {'clients': len(workloads), 'duration_s': duration, 'rounds': rounds,
                      'completed': len(completed), 'cancelled': len(cancelled)})
    ctx.verify_many(completed)
    if not completed or not all(item['closed_ns'] for item in rounds):
        raise Inconclusive('SOAK did not observe completions and disconnects in every cancellation round')
    if cancelled != {tag: at for item in rounds for tag, at in item['closed_ns'].items()}:
        raise InfraError('SOAK client close timestamps differ from the recorded cancellations')
    return records
