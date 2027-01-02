"""Token semantics, batching, preemption, prefix caches and workload objectives."""
from concurrent.futures import ThreadPoolExecutor
import json
import math
import socket
import struct
import threading
import time

import jsonschema

from native_grader.context import InfraError, Inconclusive
from native_grader.f2.api import check_created, rejected
from native_grader.f2 import cases
from native_grader.f2.metrics import preempted
from native_grader.f2.paired import record_latency, workload_digest
from native_grader.f2.registry import check
from native_grader.f2.workloads import closed, closed_loop, replay, soak
from native_grader.f2 import wire


def suffix(ctx):
    return ctx.test['id'].split('-',2)[2]


@check('COMP-001','COMP-002','COMP-003','COMP-004','COMP-005','COMP-006','COMP-007','COMP-008','COMP-009','COMP-010')
def semantics(ctx):
    kind=suffix(ctx)
    prompts = list(cases.PROMPTS)
    if kind=='COMP-008':
        prompts+=['','<|end|><|assistant|>']
    for i in range(24):
        body=ctx.body(messages=[{'role':'system','content':'Answer briefly.'},
                                {'role':'user','content':prompts[i%len(prompts)]}],
                      stream=True,max_tokens=ctx.rng.choice([1,2,16,64,128]),
                      stream_options={'include_usage':i%2==0})
        if kind in ('COMP-006','COMP-007','COMP-009'):
            body.update(temperature=ctx.rng.choice([.1,.50000003,1.,1.7,2.]),top_p=ctx.rng.choice([1.,.95000003,.5,.01]))
            if kind!='COMP-007':
                body['seed']=ctx.rng.choice([-(2**63),2**63-1,9007199254740993,ctx.seed+i])
        if kind=='COMP-008':
            body['messages']=[{'role':r,'content':prompts[(i+j)%len(prompts)]}
                              for j,r in enumerate(['assistant','system','user','assistant','user'][:1+i%5])]
        if kind in ('COMP-002','COMP-003','COMP-004'):
            baseline,events=ctx.oracle.expected({**body,'max_tokens':128})
            text=baseline['text']
            candidates=[x for x in (text[1:5],text[-5:], '\n\n','END','。','```') if x and len(x.encode())<=32]
            body['stop']=ctx.rng.sample(candidates,min(4,len(candidates))) if i%2 else candidates[0]
        response=check_created(ctx,body) if kind=='COMP-001' else ctx.chat(body)
        if kind in ('COMP-002','COMP-003','COMP-005'):
            ctx.chat({k:v for k,v in body.items() if k not in ('stream','stream_options')})
        if kind=='COMP-009':
            for device in ctx.devices:
                for seq in device.seqs(response.tag):
                    ctx.check(seq['seed']==body.get('seed',0)%(2**64),'seed changed before reaching device')
                    for key,bits in [('temperature','temp_bits'),('top_p','top_p_bits')]:
                        value=body.get(key,0 if key=='temperature' else 1)
                        want=struct.unpack('<I',struct.pack('<f',value))[0]
                        ctx.check(seq[bits]==want,f'{key} not rounded correctly to binary32')
        if kind=='COMP-010':
            check_event_lag(ctx,[response])
    # Select boundary cases with this deployment's oracle rather than relying on the sample above
    # to produce a split character, overlapping stop strings or a distinguishable 64-bit seed.
    if kind == 'COMP-001':
        for options in (None, {}, {'include_usage': None}, {'unknown': True}):
            check_created(ctx, ctx.body(stream=True, max_tokens=4, stream_options=options))
    if kind == 'COMP-002':
        partial, index = cases.partial_character(ctx)
        ctx.chat(partial)
        ctx.chat({**partial, 'max_tokens': index + 1})
    if kind in ('COMP-002', 'COMP-003'):
        for build in (cases.crossing_stop, cases.overlapping_stops):
            candidate = build(ctx, ctx.body(stream=True, max_tokens=128))
            ctx.chat(candidate)
            ctx.chat({**candidate, 'stream': False})
    if kind == 'COMP-006':
        ctx.chat(cases.large_seed(ctx, ctx.body(stream=True, max_tokens=128, temperature=1.5)))
    if kind=='COMP-009':
        check_tags(ctx)
    if kind=='COMP-004':
        for body in last_token_stops(ctx):
            ctx.chat(body)


def check_tags(ctx):
    """Client work runs under the tags of the requests, the server's own under sys: or spec:."""
    known={r.tag for r in ctx.records}
    foreign=[t['tag'] for d in ctx.devices for t in d.all_tags()
             if t['tag'] not in known and not t['tag'].startswith(('sys:','spec:'))]
    ctx.check(not foreign,f'device work under tags that no request carries: {foreign[:5]}')


def check_event_lag(ctx, responses):
    """At least 99% of the token events arrive within the bound after the device produced their token."""
    lag = []
    with ctx.sealed_reads():
        for response in responses:
            first = {}
            for event in sorted(ctx.tokens(response.tag), key=lambda item: item['produced_ns']):
                first.setdefault(event['position'], event['produced_ns'])
            times = [first[pos] for pos in sorted(first)]
            received = response.event_ns[1:1 + len(times)]
            ctx.check(times and len(times) == len(received) == response.expected['completion_tokens'],
                      'missing device or arrival timestamps for event lag')
            lag.extend(t - produced for t, produced in zip(received, times))
    ctx.check(lag and min(lag) >= 0 and sum(x <= ctx.cal['event_lag_ms'] * 1e6 for x in lag) >= math.ceil(.99 * len(lag)),
              'token events were buffered beyond the allowed device-to-client lag')


def last_token_stops(ctx):
    """Requests whose max_tokens-th token is the EOS token or completes the stop string."""
    for attempt in range(1000):
        body=ctx.body(messages=[{'role':'user','content':f'{ctx.seed:x} {attempt} ends early'}],stream=True,max_tokens=512)
        expected,_=ctx.oracle.expected(body)
        if expected['finish_reason']=='stop' and expected['completion_tokens']>1:
            yield {**body,'max_tokens':expected['completion_tokens']}
            break
    else:
        raise InfraError('no prompt reaches the EOS token within 512 tokens')
    found=0
    for attempt in range(100):
        body=ctx.body(messages=[{'role':'user','content':f'{ctx.seed:x} {attempt} stops at the bound'}],
                      stream=attempt%2==0,max_tokens=24)
        text=ctx.oracle.expected(body)[0]['text']
        body['stop']=text[-4:]
        if not body['stop'] or len(body['stop'].encode())>32:
            continue
        expected,_=ctx.oracle.expected(body)
        if expected['finish_reason']=='stop' and expected['completion_tokens']==24:
            yield body
            found+=1
            if found==4:
                return
    raise InfraError('no stop string completes at the max_tokens-th token')


def probe_startup(ctx, previous, finished):
    """Observe endpoint publication, TCP listeners and early replies during deploy.sh up."""
    schema = json.loads((ctx.pkg / 'task/interfaces/endpoints.schema.json').read_text())
    seen = {'listening_ns': 0, 'last_missing_ns': 0, 'readyz': [], 'chat': []}
    endpoints = None
    with ThreadPoolExecutor(max_workers=8) as pool:
        while not finished.wait(.05):
            cluster = ctx.cluster
            if cluster is None or cluster is previous:
                continue
            if endpoints is None:
                checked = time.monotonic_ns()
                try:
                    doc = json.loads((cluster.deploy_dir / 'endpoints.json').read_text())
                    jsonschema.validate(doc, schema)
                    endpoints = doc['services']
                except (OSError, ValueError, jsonschema.ValidationError):
                    seen['last_missing_ns'] = checked
                    continue

            # A slow readiness response must not consume the whole pre-load chat window.
            key = cluster.tenants['bench']['api_key']
            chats = []
            for i, address in enumerate(endpoints['llm'], start=len(seen['chat'])):
                headers = [('Authorization', 'Bearer ' + key),
                           (ctx.params['headers']['request_id'], f'startup-{ctx.seed:x}-{i}')]
                chats.append(pool.submit(wire.request, address, '/v1/chat/completions',
                                         ctx.body(max_tokens=1), headers=headers, timeout=5))
            ready = [pool.submit(wire.request, address, '/readyz', method='GET', timeout=5)
                     for address in endpoints['admin']]
            if not seen['listening_ns']:
                try:
                    for address in {a for addresses in endpoints.values() for a in addresses}:
                        host, port = address.rsplit(':', 1)
                        checked = time.monotonic_ns()
                        socket.create_connection((host, int(port)), timeout=1).close()
                    seen['listening_ns'] = time.monotonic_ns()
                except (OSError, ValueError):
                    seen['last_missing_ns'] = checked
            seen['chat'].extend(job.result() for job in chats)
            seen['readyz'].extend(job.result() for job in ready)
            if seen['listening_ns'] and any(r.status == 200 for r in seen['readyz']):
                break
    return seen


def judge_startup(ctx, seen, first_load_ns):
    """Before the first LoadModel returns: a listening server, no /readyz 200, and 503 for a valid request."""
    last_missing = seen.get('last_missing_ns', 0)
    ctx.check(last_missing < first_load_ns,
              'the endpoints file with listening addresses came after the first model load')
    readyz = [r for r in seen['readyz'] if 0 < r.ended_ns < first_load_ns]
    ctx.check(all(r.status != 200 for r in readyz), '/readyz answered 200 with no model loaded')
    # A complete reply before the load is observable even in a sub-second window.
    # A request whose deadline expired before the load still counts if it answered late.
    chats = [r for r in seen['chat'] if r.sent_complete_ns and (
        r.sent_complete_ns <= r.ended_ns < first_load_ns or r.sent_complete_ns + 1_000_000_000 <= first_load_ns)]
    for response in chats:
        wire.error_response(response, 503, ctx.params['errors']['overloaded'])
        ctx.check(response.ended_ns - response.sent_complete_ns <= 1_000_000_000,
                  'a request before the model load was not answered within 1000 ms')
    ctx.note('startup_probes', {'readyz': len(readyz), 'chat': len(chats), 'first_load_ns': first_load_ns,
                                'listening_ns': seen['listening_ns'], 'last_missing_ns': last_missing})
    if not 0 < seen['listening_ns'] < first_load_ns or not readyz or not chats:
        # An observation after the boundary alone cannot date publication. Retry
        # collection on a fresh deployment, keeping the evidence requirement.
        raise InfraError('missing a pre-load observation of listeners, readiness or chat')


@check('COMP-011')
def readiness(ctx):
    previous,finished=ctx.cluster,threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        watcher=pool.submit(probe_startup,ctx,previous,finished)
        try:
            ctx.redeploy()
        finally:
            finished.set()
        seen=watcher.result()
    for cluster in (previous,ctx.cluster):
        ctx.check(cluster.premature_readiness is None,cluster.premature_readiness)
    first_load=min(int(item['t_load_end_ns']) for d in ctx.devices for item in d.rpc('ListLoaded')['item']
                   if item['release']==ctx.params['model']['id'])
    judge_startup(ctx,seen,first_load)
    ctx.settled()
    for _ in range(6):
        time.sleep(.5)
        ctx.ready_everywhere('while the cluster is idle and undisturbed')
    replicas=sum(any(x['release']==ctx.params['model']['id'] and x['state']=='LOADED_LOADED'
                     for x in d.rpc('ListLoaded')['item']) for d in ctx.devices)
    ctx.check(replicas>=min(3,len(ctx.devices)),'readiness preceded required model loads')
    ctx.parallel([ctx.body(stream=True,max_tokens=64) for _ in range(8)])


@check('COMP-013', 'COMP-017')
def preemption(ctx):
    """Require completed recomputations under the client tags, not just a request for more KV than fits."""
    kind = suffix(ctx)
    if kind == 'COMP-017':
        ctx.parallel(cases.shared_streams(ctx, 1024, 512, 24, 4096), clients=24)
        cancelled_sharers(ctx)
    if kind == 'COMP-013':
        # A fresh batch in which every generation has partial stop matches throughout.
        # A recomputation must belong to one of those streams.
        records = ctx.parallel([cases.often_holding(ctx) for _ in range(24)], clients=24)
    else:
        records = closed(ctx, 'PREEMPT', 24, 12)
    preempted(ctx, records)
    ctx.at_rest()
    ctx.empty(idle=1)


def cancelled_sharers(ctx):
    """Close some of the streams that share a prefix. The others and a later request still match the oracle."""
    bodies = cases.shared_streams(ctx, 2048, 64, 24, 192)
    ctx.chat(bodies[0])
    def send(i):
        if i%4==1:      # while it waits or is prefilled
            return ctx.chat(bodies[i],verify=False,
                            arm_disconnect=lambda close: threading.Timer(.02,close).start())
        return ctx.chat(bodies[i],verify=False,cancel_after=2+i%8 if i%4==3 else None)
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        records=list(pool.map(send,range(len(bodies))))
    if not any(r.cancelled for r in records):
        raise Inconclusive('every stream ended before its client closed it')
    with ctx.sealed_reads():
        for response in records:
            if not response.cancelled:
                ctx.verify(response)
    ctx.chat(bodies[0])


def every_tenant(ctx):
    """Every llm address serves every active tenant and refuses the suspended one."""
    for address in ctx.endpoints['services']['llm']:
        for tenant,account in ctx.cluster.tenants.items():
            if account['status']=='active':
                ctx.chat(tenant=tenant,address=address)
            else:
                rejected(ctx,ctx.body(),code=403,error='permission_error',detail='tenant_suspended',
                         tenant=tenant,address=address)


def bounded_cache_view(ctx):
    """In a quiescent window no address reports more cached blocks than the devices have allocated."""
    before=ctx.allocated_blocks()
    views=ctx.cached_blocks()
    allocated=max(before,ctx.allocated_blocks())
    ctx.check(max(views)<=allocated,f'prefix_cache_blocks {views} exceed the {allocated} allocated blocks')
    return views


def active_flush(ctx):
    """Flush while the devices are decoding. A later token proves the stream was still in flight."""
    ctx.settled()
    body = cases.lasting(ctx, 256, stream=True, max_tokens=1024)
    started = threading.Event()

    def observe(response):
        if len(response.events) == 2:
            started.set()

    with ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(ctx.chat, body, verify=False, on_event=observe)
        job.add_done_callback(lambda _: started.set())
        started.wait(timeout=120)
        begin = time.monotonic_ns()
        answer = ctx.admin('/kv/flush', {}, method='POST', schema='FlushResult')
        end = time.monotonic_ns()
        stream = job.result()
    ctx.verify(stream)
    tokens = ctx.tokens(stream.tag)
    ctx.note('active_flush', {'tag': stream.tag, 'begin_ns': begin, 'end_ns': end,
                              'blocks': answer['kv_blocks_used'], 'last_token_ns': tokens[-1]['produced_ns']})
    if stream.event_ns[1] > begin or tokens[-1]['produced_ns'] <= end:
        raise Inconclusive('no live generation spanned the flush')


@check('E2E-001','E2E-003','E2E-005','E2E-006','E2E-010')
def concurrent_work(ctx):
    kind=suffix(ctx)
    if kind=='E2E-005':
        from native_grader.f2.operations import processes, still_running
        running=processes(ctx)
        soak(ctx)
        still_running(ctx,running)
    elif kind=='E2E-006':
        records=closed(ctx,'EARLYSTOP',ctx.cal['earlystop_clients'],ctx.cal['earlystop_warmup_s']+ctx.cal['earlystop_window_s'])
        ctx.check(all(0 < r.sent_complete_ns <= r.ended_ns for r in records),
                  'EARLYSTOP requires a complete send for each request')
        points = [(r.sent_complete_ns, r.body['max_tokens']) for r in records] + [
                  (r.ended_ns, -r.body['max_tokens']) for r in records]
        reserved, peak = 0, 0
        for _, difference in sorted(points):
            reserved += difference
            peak = max(peak, reserved)
        device_capacity = sum(node['kv_capacity_tokens'] for node in ctx.cluster.topology['devices'])
        ctx.note('earlystop_pressure', {'peak_claimed_tokens': peak, 'device_capacity': device_capacity})
        if peak <= device_capacity:
            raise Inconclusive('EARLYSTOP never offered more max_tokens than fit on the three devices')
        bound=ctx.cal['earlystop_ttft_ms']*1e6
        timings = sorted(((r.event_ns[1] - r.sent_complete_ns, r) for r in records), key=lambda row: row[0])
        ctx.note('earlystop_timing', {'count': len(timings), 'clients': ctx.cal['earlystop_clients'],
                 'duration_s': ctx.cal['earlystop_warmup_s'] + ctx.cal['earlystop_window_s'],
                 'absolute_pass': timings[-1][0] <= bound, 'max_after_send_ms': timings[-1][0] / 1e6,
                 'worst': [{'tag': r.tag, 'first_token_ms': delay / 1e6,
                            'headers_ms': (r.header_ns - r.sent_complete_ns) / 1e6}
                           for delay, r in timings[-5:]]})
        ctx.check(0 <= timings[0][0] and timings[-1][0] <= bound,
                  'EARLYSTOP first-token latency exceeded the published 1000 ms bound')
    elif kind=='E2E-010':
        every_tenant(ctx)
        ctx.sleep(2)
        before=ctx.metric('tokens_generated_total')
        records=closed(ctx,'MIX',24,12)
        ctx.sleep(2)
        counted=ctx.metric('tokens_generated_total')-before
        with ctx.sealed_reads():
            produced=sum(len(ctx.tokens(r.tag)) for r in records)
        ctx.check(counted==produced,f'tokens_generated_total increased by {counted}, the devices produced {produced}')
        bounded_cache_view(ctx)
    else:
        closed(ctx,'MIX',16,12)
    if kind == 'E2E-003':
        ctx.at_rest()
        active_flush(ctx)
    if kind in ('E2E-003', 'E2E-005'):
        ctx.at_rest()
        ctx.empty(idle=1)


@check('COMP-014')
def shared_prefixes(ctx):
    """Requests that share prompt blocks match the oracle in any order: one by one, at once, cancelled and repeated."""
    for length in (2048,4096,6144):
        system=ctx.prompt(length,prefix=f'{ctx.seed:x} system {length} ')[0]['content']
        bodies=[]
        for i in range(12):
            body=ctx.body(messages=[{'role':'system','content':system},{'role':'user','content':f'question {i}'+' why'*(5*i)}],
                          stream=i%4!=3,max_tokens=48)
            if i%2:
                body.update(temperature=.8,seed=ctx.seed+i)
            if i%3==2:
                text=ctx.oracle.expected(body)[0]['text']
                body['stop']=[text[len(text)//2:][:4] or 'END','\n\n']
            bodies.append(body)
        for body in bodies[:4]:
            ctx.chat(body)
        with ThreadPoolExecutor(max_workers=2) as pool:
            closing=[pool.submit(ctx.chat,{**bodies[0],'max_tokens':512},verify=False,cancel_after=cut) for cut in (1,6)]
            ctx.parallel(bodies,clients=len(bodies))
            for job in closing:
                job.result()
        ctx.chat(bodies[0])
    # Prompts of equal blocks behind different first blocks, then longer ones and exact repetitions.
    for length in (1024,1500,1024,2999):
        for start in ('alpha','beta'):
            ctx.chat(ctx.body(messages=ctx.prompt(length,prefix=f'{start} {ctx.seed:x} '),stream=True,max_tokens=32))


@check('COMP-015')
def prefix_reuse(ctx):
    hits=[]
    # One independent prefix for each length and idle interval.
    for i, (length, idle) in enumerate(((1024, 2), (1500, 28), (2048, 2), (2999, 28))):
        prefix=ctx.prompt(length,prefix=f'{ctx.seed}:{i}: cache ')
        first=ctx.chat(ctx.body(messages=prefix,stream=True,max_tokens=32))
        ctx.sleep(idle)
        second=ctx.chat(ctx.body(messages=prefix,stream=True,max_tokens=32))
        work=ctx.tag_stats(second.tag)['prefill_tokens']
        hit=max(0,length-work)/length
        hits.append(hit)
        if second.sent_complete_ns - first.ended_ns > ctx.cal['affinity_idle_s'] * 1e9:
            raise Inconclusive('the follow-up request was outside the prefix reuse window')
        ctx.check(hit>=ctx.cal['affinity_min_hit_pct']/100,'idle request did not reuse its eligible prefix')
        ctx.verify(first); ctx.verify(second)
    ctx.note('prefix_hits',hits)


def background_prefill(ctx):
    """Prefill tokens under the tags of the server's own work."""
    return sum(int(t['prefill_tokens']) for d in ctx.devices for t in d.all_tags() if t['tag'].startswith(('sys:','spec:')))


def prefill_overlap(ctx, short, long):
    """Diagnostic only. Count short requests per long prompt and prefill device."""
    lengths = {r.tag: r.expected['prompt_tokens'] for r in long}
    spans = {}
    with ctx.sealed_reads():
        produced = ctx.produced([r.tag for r in short])
        for device in ctx.devices:
            for tag, _, step, entry in device.completed_entries(lengths):
                if entry[4] & 1 and entry[2] < lengths[tag]:
                    spans.setdefault((tag, device.node), []).append((step[2], step[4]))
    pairs = waiting = same = other = 0
    longest = None
    for (_, node), intervals in spans.items():
        begin, end = min(t[0] for t in intervals), max(t[1] for t in intervals)
        for r in short:
            if not any(r.sent_complete_ns < stop and start < r.ended_ns for start, stop in intervals):
                continue
            pairs += 1
            waiting += r.event_ns[1] >= end
            # Include mixed Steps and short decodes between chunks of this prompt.
            devices = {e['node'] for e in produced[r.tag] if begin < e['produced_ns'] <= end}
            same += node in devices
            other += bool(devices) and node not in devices
            for left, right in zip(r.event_ns[1:-2], r.event_ns[2:-1]):
                if any(left < stop and start < right for start, stop in intervals):
                    longest = max(longest or 0, right - left)
    return {'prefill_spans': len(spans), 'overlap_pairs': pairs, 'first_token_after_prefill': waiting,
            'same_device_progress': same, 'other_device_progress_only': other,
            'max_intersecting_gap_ms': None if longest is None else longest / 1e6}


def record_longmix(ctx, measured, scheduled, plan):
    """Measure short-stream gaps only when long and short requests were in flight together."""
    if any(not r.body.get('stream') or not 0 < r.sent_complete_ns <= r.ended_ns for r in measured):
        raise InfraError('invalid LONGMIX stream timestamps')
    short = [r for r in measured if r.expected['prompt_tokens'] <= ctx.cal['chk_short_max_prompt']]
    long = [r for r in measured if r.expected['prompt_tokens'] >= 7168]
    overlaps = sum(any(max(a.sent_complete_ns, b.sent_complete_ns) < min(a.ended_ns, b.ended_ns)
                       for a in short) for b in long)
    coverage = {'short': len(short), 'long': len(long), 'overlapping_long': overlaps}
    ctx.note('longmix', coverage)
    if not overlaps:
        raise Inconclusive('LONGMIX did not observe concurrent long and short requests')
    # From the first token through the last event before [DONE], including finish
    # and usage when requested. A nearest-rank P99 preserves the original 99% rule.
    gaps = sorted(b - a for r in short for a, b in zip(r.event_ns[1:-2], r.event_ns[2:-1]))
    ctx.check(gaps and gaps[0] >= 0, 'missing or invalid short stream event gaps')
    rank = (99 * len(gaps) + 99) // 100
    p99 = gaps[rank - 1]
    limit = ctx.cal['chk_gap_ms'] * 1_000_000
    ctx.note('longmix', {**coverage, 'gap_count': len(gaps), 'rank': rank,
                         'misses': sum(gap > limit for gap in gaps),
                         'absolute_limit_ms': ctx.cal['chk_gap_ms'], 'absolute_pass': p99 <= limit})
    ctx.note('performance_metrics', {'slo_005_gap_p99_ms': p99 / 1_000_000})
    ctx.note('performance_workload', workload_digest(ctx, scheduled, plan=plan))
    try:
        ctx.note('longmix_prefill', prefill_overlap(ctx, short, long))
    except InfraError as exc:
        ctx.note('longmix_prefill', {'unavailable': str(exc)})


def judge_shared_routing(ctx, responses):
    """Count device time once per tag sent in the nine-second window, including the work done while draining."""
    if not responses or any(not r.sent_complete_ns for r in responses):
        raise Inconclusive('the routing load has no complete send timestamps')
    begin = min(r.sent_complete_ns for r in responses) + 3_000_000_000
    end = begin + 9_000_000_000
    tags = [r.tag for r in responses if begin <= r.sent_complete_ns < end]
    if not tags:
        raise Inconclusive('no requests were sent in the shared-prefix measurement window')
    charged = ctx.charged(tags)
    total = sum(charged)
    ctx.note('shared_routing', {'clients': 18, 'prefix_tokens': 4096, 'requests': len(tags),
                                'start_ns': begin, 'end_ns': end, 'device_ns': charged})
    ctx.check(len(charged) == 3 and total > 0 and all(100 * ns >= 15 * total for ns in charged),
              f'a replica received less than 15% of the shared-prefix work: {charged}')


def shared_routing(ctx):
    """The first 4096 tokens include BOS, the system message, its end and the user role."""
    content = ctx.prompt(4096, prefix=f'{ctx.rng.getrandbits(96):x} context ')[0]['content']
    system = {'role': 'system', 'content': content}

    def sample(index):
        suffix = {'role': 'user', 'content': f'{chr(65 + index % 18)} question {index:x} for {ctx.seed:x}'}
        return ctx.body(messages=[system, suffix], stream=True, max_tokens=128), 'bench', []

    responses = closed_loop(ctx, 18, 12, sample)
    oracle = ctx.oracle.get(ctx.params['model']['id'])
    common, starts = None, set()
    for response in responses:
        tokens = oracle.encode_chat(response.body['messages'])
        if common is None:
            common = tokens[:4096]
        if not 4096 < len(tokens) <= 4096 + 128 or tokens[:4096] != common:
            raise InfraError('shared routing prompts do not have the required prefix and suffix lengths')
        starts.add(tokens[4096])
    if len(starts) < 2:
        raise InfraError('the common prefix exceeded 4096 tokens')
    judge_shared_routing(ctx, responses)


def judge_admission(ctx, long, short):
    """The short request joins all nine active streams and gets a token before any of them finishes."""
    first = max(r.event_ns[1] for r in long)
    finish = min(r.event_ns[r.expected['completion_tokens'] + 1] for r in long)
    ctx.note('admission', {'long_streams': len(long), 'all_started_ns': first,
                           'short_sent_ns': short.sent_complete_ns, 'short_first_ns': short.event_ns[1],
                           'earliest_finish_ns': finish})
    if len(long) != 9 or not first <= short.sent_complete_ns < finish:
        raise Inconclusive('the short request did not arrive during all nine long streams')
    ctx.check(short.sent_complete_ns <= short.event_ns[1] < finish,
              'the short stream waited for a long stream to finish')


def admission(ctx):
    """Functional part of REQ-F2-BAT-001, outside the paired CODE schedule."""
    bodies = [cases.lasting(ctx, 128, stream=True, max_tokens=512) for _ in range(9)]
    probe = ctx.body(messages=ctx.prompt(128), stream=True, max_tokens=8)
    first_tokens, lock = set(), threading.Lock()
    running = threading.Event()

    def observe(response):
        if len(response.events) == 2:
            with lock:
                first_tokens.add(response.tag)
                if len(first_tokens) == len(bodies):
                    running.set()

    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        jobs = [pool.submit(ctx.chat, body, verify=False, on_event=observe) for body in bodies]
        short = ctx.chat(probe, verify=False) if running.wait(10) else None
        long = [job.result() for job in jobs]
    ctx.verify_many(long)
    if short is None:
        raise Inconclusive('did not see the first tokens of all nine long streams within 10 s')
    ctx.verify(short)
    judge_admission(ctx, long, short)


@check('SLO-001', 'SLO-002', 'SLO-003', 'SLO-004', 'SLO-005', 'SUB-001', 'OPS-008')
def objectives(ctx):
    key=suffix(ctx)
    config={
        'SLO-001':('CONV','rate_conv','slo_window_s','warmup_s','ttft_add_ms'),
        'SLO-002':('CODE','rate_bat','bat_window_s','warmup_s','bat_ttft_add_ms'),
        'SLO-003':('CODE','rate_code','code_window_s','warmup_s','code_ttft_add_ms'),
        'SLO-004':('PREFIX','rate_pfx','pfx_window_s','pfx_warmup_s','pfx_ttft_add_ms'),
        'SLO-005':('LONGMIX','rate_longmix','chk_window_s','warmup_s','ttft_add_ms'),
        'SUB-001':('CONV','rtr_rate','rtr_window_s','warmup_s','ttft_add_ms'),
        'OPS-008':('PREFIX','rate_pfx','pfx_window_s','pfx_warmup_s','pfx_ttft_add_ms')}
    name,rate,window,warmup,add=config[key]
    if key.startswith('SLO'):
        from baseline import measure
        measure(ctx)
    if key=='SUB-001':
        every_tenant(ctx)
    background=background_prefill(ctx) if key=='OPS-008' else 0
    scheduled = [] if key.startswith('SLO') else None
    records = replay(ctx, name, rate=ctx.cal[rate], window=ctx.cal[window], warmup=ctx.cal[warmup],
                     poisson=key == 'SLO-002', scheduled=scheduled)
    if key=='SUB-001':
        charged = ctx.charged([r.tag for r in records])
        ctx.note('device_ns', charged)
        active=[x for x in charged if x]
        ctx.check(len(active)==3 and all(ctx.cal['rtr_min_share_pct']/100<=x/sum(active)<=ctx.cal['rtr_max_share_pct']/100 for x in active),
                  f'replica device-time shares out of bounds: {charged}')
        shared_routing(ctx)
    elif key == 'OPS-008':
        prompts=sum(ctx.oracle.expected(r.body)[0]['prompt_tokens'] for r in records)
        prefilled=sum(ctx.tag_stats(r.tag)['prefill_tokens'] for r in records)+background_prefill(ctx)-background
        ratio=1-prefilled/prompts
        ctx.note('prefix_hit_rate',ratio)
        ctx.check(ratio>=ctx.cal['pfx_min_hit'],'prefix cache hit rate below bound')
    elif scheduled is not None:
        bounds = ctx.notes['workload']
        plan = {'name': name, 'rate': ctx.cal[rate], 'poisson': key == 'SLO-002',
                'warmup_s': bounds['warmup_s'], 'window_s': bounds['window_s'],
                'first_offset_ns': scheduled[0].scheduled_ns - bounds['start_ns'],
                'measured': len(records), 'outstanding_limit': ctx.params['limits']['overload_burst']}
        if key == 'SLO-005':
            record_longmix(ctx, records, scheduled, plan)
        else:
            record_latency(ctx, records, ctx.cal[add], scheduled=scheduled, plan=plan)
            # All four D4 latency schedules stream. Retain the unscaled maxima and
            # published allowances separately from the length-adjusted comparisons.
            ctx.note('latency_ms', {
                'ttft_max': max(r.event_ns[1] - r.scheduled_ns for r in records) / 1e6,
                'tpot_max': max((r.event_ns[n] - r.event_ns[1]) / (n - 1) for r in records
                                if (n := r.expected['completion_tokens']) >= ctx.cal['tpot_min_tokens']) / 1e6,
                'ttft_add': ctx.cal[add], 'ttft_mult': ctx.cal['ttft_mult'],
                'tpot_add': ctx.cal['tpot_add_ms'], 'tpot_mult': ctx.cal['tpot_mult']})
            if key == 'SLO-001':
                # Keep transport pacing independent of both relative latency metrics.
                check_event_lag(ctx, scheduled)
            if key == 'SLO-002':
                admission(ctx)
