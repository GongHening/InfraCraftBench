"""Token semantics, batching, preemption, prefix caches and workload objectives."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import math
import re
import socket
import statistics
import struct
import threading
import time

import jsonschema

from cbtools.grader.context import InfraError, Inconclusive
from cbtools.grader.f2.api import check_created, rejected
from cbtools.grader.f2.paired import record_latency, workload_digest
from cbtools.grader.f2.registry import check
from cbtools.grader.f2.workloads import Workloads, closed, replay, judge_slo, latency
from cbtools.grader.f2 import wire


def suffix(ctx):
    return ctx.test['id'].split('-',2)[2]


def tracing(ctx, records):
    collector=ctx.cluster.traces
    if collector is None:
        raise InfraError('F2-D6 trace collector was not provisioned')
    eligible=[r for r in records if r.expected.get('prompt_tokens',0)>=ctx.cal['pd_min_prompt_tokens']]
    sample=eligible[:200]
    if sample:
        ctx.sleep(max(0,(max(r.ended_ns for r in sample)+ctx.cal['otlp_export_ms']*1e6-time.monotonic_ns())/1e9))
    observed=[]
    parents=[]
    for r in sample:
        spans=[x['span'] for x in collector.for_tag(r.tag)
               if x['received_ns']<=r.ended_ns+ctx.cal['otlp_export_ms']*1e6]
        names={s.get('name') for s in spans}
        traces={s.get('traceId') for s in spans}
        well_formed=all(re.fullmatch('[0-9a-fA-F]{32}',s.get('traceId','')) and
                        re.fullmatch('[0-9a-fA-F]{16}',s.get('spanId','')) and
                        str(s.get('startTimeUnixNano','')).isdigit() and str(s.get('endTimeUnixNano','')).isdigit() and
                        0<int(s['startTimeUnixNano'])<=int(s['endTimeUnixNano']) for s in spans)
        gateways=[s for s in spans if s.get('name')=='gateway']
        first=min(spans,key=lambda s:int(s.get('startTimeUnixNano') or 0)) if well_formed and spans else None
        valid=well_formed and {'gateway','prefill','kv_transfer','decode'}<=names and len(traces)==1 and first in gateways
        observed.append({'tag':r.tag,'passed':bool(valid),'names':sorted(str(n) for n in names)})
        if r.traceparent:
            _,trace,parent,_=r.traceparent.split('-')
            parents.append({'tag':r.tag,'passed':bool(valid and any(s['traceId'].lower()==trace and
                            s.get('parentSpanId','').lower()==parent for s in gateways))})
    ctx.diagnostic('REQ-F2-OBS-002#s1',bool(observed) and all(x['passed'] for x in observed),
                   {'samples':observed,'collector_errors':collector.errors})
    ctx.diagnostic('REQ-F2-OBS-002#s2',bool(parents) and all(x['passed'] for x in parents),{'samples':parents})


@check('COMP-001','COMP-002','COMP-003','COMP-004','COMP-005','COMP-006','COMP-007','COMP-008','COMP-009','COMP-010')
def semantics(ctx):
    kind=suffix(ctx)
    prompts=['Hi','你好，世界。🙂','Привет мир','日本語と emoji 🧬','a\u0301\n```json\n{}\n```',' END the\n\n']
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
    if kind=='COMP-007':
        outputs={tuple(e['token'] for e in ctx.tokens(r.tag)) for r in ctx.records}
        ctx.check(len(outputs)>1,'unseeded sampling never changes')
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
    lag=[t-e['produced_ns'] for r in responses
         for t,e in zip(r.event_ns[1:],sorted(ctx.tokens(r.tag),key=lambda x:x['position']))]
    ctx.check(sum(x<=ctx.cal['event_lag_ms']*1e6 for x in lag)>=math.ceil(.99*len(lag)),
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
    """Follow `deploy.sh up`: when the endpoints file is valid, when its addresses accept TCP, and the first answers."""
    schema=json.loads((ctx.pkg/'task/interfaces/endpoints.schema.json').read_text())
    seen={'listening_ns':0,'readyz':[],'chat':[]}
    endpoints=None
    while not finished.wait(.05):
        cluster=ctx.cluster
        if cluster is None or cluster is previous:
            continue
        try:
            if endpoints is None:
                doc=json.loads((cluster.deploy_dir/'endpoints.json').read_text())
                jsonschema.validate(doc,schema)
                endpoints=doc['services']
            if not seen['listening_ns']:
                for address in {a for addresses in endpoints.values() for a in addresses}:
                    host,port=address.rsplit(':',1)
                    socket.create_connection((host,int(port)),timeout=1).close()
                seen['listening_ns']=time.monotonic_ns()
        except (OSError,ValueError,jsonschema.ValidationError):
            continue
        key=cluster.tenants['bench']['api_key']
        for address in endpoints['admin']:
            seen['readyz'].append(wire.request(address,'/readyz',method='GET',timeout=5))
        for address in endpoints['llm']:
            headers=[('Authorization','Bearer '+key),
                     (ctx.params['headers']['request_id'],f'startup-{ctx.seed:x}-{len(seen["chat"])}')]
            seen['chat'].append(wire.request(address,'/v1/chat/completions',ctx.body(max_tokens=1),headers=headers,timeout=5))
        if any(r.status==200 for r in seen['readyz']):
            break
    return seen


def judge_startup(ctx, seen, first_load_ns):
    """Before the first LoadModel returns: a listening server, no /readyz 200, and 503 for a valid request."""
    ctx.check(0<seen['listening_ns']<first_load_ns,
              'the endpoints file with listening addresses came after the first model load')
    readyz=[r for r in seen['readyz'] if r.ended_ns<first_load_ns]
    ctx.check(all(r.status!=200 for r in readyz),'/readyz answered 200 with no model loaded')
    chats=[r for r in seen['chat'] if r.sent_complete_ns and r.sent_complete_ns+1_000_000_000<=first_load_ns]
    for response in chats:
        wire.error_response(response,503,ctx.params['errors']['overloaded'])
        ctx.check(response.ended_ns-response.sent_complete_ns<=1_000_000_000,
                  'a request before the model load was not answered within 1000 ms')
    ctx.note('startup_probes',{'readyz':len(readyz),'chat':len(chats)})
    if not readyz or not chats:
        raise Inconclusive('no probe ran while no model was loaded')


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


def overlapping_writes(entries):
    """Count Steps that write a previously written position under a tag in the same epoch."""
    written = {}
    overlaps = {}
    for tag, incarnation, step, entry in sorted(entries, key=lambda row: row[2][4]):
        ranges = written.setdefault((tag, incarnation, step[1]), [])
        start, end = entry[2], entry[2] + entry[3]
        if any(start < high and end > low for low, high in ranges):
            overlaps[tag] = overlaps.get(tag, 0) + 1
        # Keep disjoint intervals. A restore may start away from zero or rewrite only a suffix.
        first = 0
        while first < len(ranges) and ranges[first][1] < start:
            first += 1
        last = first
        while last < len(ranges) and ranges[last][0] <= end:
            start = min(start, ranges[last][0])
            end = max(end, ranges[last][1])
            last += 1
        ranges[first:last] = [(start, end)]
    return overlaps


def preempt(ctx, *, clients=None, seconds=12):
    records = closed(ctx, 'PREEMPT', clients or (24 if ctx.depth >= 4 else 8), seconds)
    tags = {r.tag for r in records}
    counts = {}
    for device in ctx.devices:
        for tag, count in overlapping_writes(device.completed_entries(tags)).items():
            counts[tag] = counts.get(tag, 0) + count
    if not counts:
        raise Inconclusive('no completed device entry recomputed KV under a client tag')
    ctx.note('preemption', {'requests': len(records), 'resumed': len(counts), 'records_by_tag': counts})
    return records, [r for r in records if r.tag in counts]


@check('COMP-012','COMP-013','COMP-017','E2E-004','E2E-007')
def preemption(ctx):
    if ctx.depth>=4 and suffix(ctx)=='COMP-017':
        prefix=ctx.prompt(1024)[0]['content']
        ctx.parallel([ctx.body(messages=ctx.prompt(1536,prefix=prefix),stream=True,max_tokens=4096) for _ in range(24)],clients=24)
        cancelled_sharers(ctx)
    before=ctx.metric('preemptions_total') if suffix(ctx)=='E2E-007' else None
    records,resumed=preempt(ctx)
    if suffix(ctx)=='COMP-013':
        candidates=[]
        for r in resumed[:8]:
            expected,events=ctx.oracle.expected(r.body)
            text=''.join(events[:32])
            if len(text)>=4:
                candidates.append({**r.body,'stop':[text[-4:],'END','\n\n']})
        if not candidates:
            raise Inconclusive('preempted requests supplied no usable held-back stop prefix')
        ctx.parallel(candidates*3,clients=24 if ctx.depth>=4 else 8)
    if before is not None:
        measured=ctx.metric('preemptions_total')-before
        counts = ctx.notes['preemption']['records_by_tag']
        ctx.check(len(counts) <= measured <= sum(counts.values()),
                  f'preemption counter increased by {measured} for {len(counts)} requests and '
                  f'{sum(counts.values())} completed recomputation entries')
    ctx.empty(idle=1,flush=ctx.depth>=4)


def cancelled_sharers(ctx):
    """Close some of the streams that share a prefix. The others and a later request still match the oracle."""
    prefix=ctx.prompt(2048,prefix=f'shared {ctx.seed:x} ')[0]['content']
    bodies=[ctx.body(messages=ctx.prompt(2112,prefix=f'{prefix} {i}'),stream=True,max_tokens=192) for i in range(24)]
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


@check('E2E-001','E2E-003','E2E-005','E2E-006','E2E-010')
def concurrent_work(ctx):
    kind=suffix(ctx)
    if kind=='E2E-005':
        from cbtools.grader.f2.operations import processes, still_running
        running=processes(ctx)
        first=closed(ctx,'MIX',16,10)
        with ThreadPoolExecutor(max_workers=3) as pool:
            a=pool.submit(closed,ctx,'LONGCTX',6 if ctx.depth>=4 else 3,12)
            b=pool.submit(closed,ctx,'MIX',16,12)
            c=pool.submit(lambda: [ctx.chat(ctx.body(messages=ctx.prompt(2048),stream=True,max_tokens=1024),
                                            verify=False,cancel_after=1+2*i) for i in range(8)])
            a.result(); b.result(); c.result()
        ctx.sleep(1)
        ctx.flush()
        # The same requests from the same state: what the run has leaked shows as lost throughput.
        last=closed(ctx,'MIX',16,10)
        ctx.note('soak_intervals',{'first':len(first),'last':len(last)})
        ctx.check(len(last)>=ctx.cal['soak_min_pct']/100*len(first),
                  f'{len(last)} requests succeeded in the last interval, {len(first)} in the first')
        still_running(ctx,running)
    elif kind=='E2E-006':
        records=closed(ctx,'EARLYSTOP',ctx.cal['earlystop_clients'],ctx.cal['earlystop_warmup_s']+ctx.cal['earlystop_window_s'])
        points = [(r.initial_sent_ns, r.body['max_tokens']) for r in records] + [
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
        timings = sorted(((r.event_ns[1] - r.initial_sent_ns, r) for r in records), key=lambda row: row[0])
        # Retain the original per-request bound. The comparison with a completed
        # send is diagnostic, as is the number of requests a closed loop admits.
        sent_delays = [r.event_ns[1] - (r.first_attempt.get('sent_complete_ns') or r.sent_complete_ns)
                       for r in records]
        ctx.note('earlystop_timing', {'count': len(timings),
                 'clients': ctx.cal['earlystop_clients'],
                 'duration_s': ctx.cal['earlystop_warmup_s'] + ctx.cal['earlystop_window_s'],
                 'max_after_send_ms': max(sent_delays) / 1e6,
                 'absolute_pass': timings[-1][0] <= bound,
                 'max_first_token_ms': timings[-1][0] / 1e6,
                 'worst': [{'tag': response.tag, 'first_token_ms': delay / 1e6,
                            'headers_ms': (response.header_ns - response.initial_sent_ns) / 1e6,
                            'device_production_ms': [min(event['produced_ns'] for event in ctx.tokens(response.tag)) / 1e6
                                                     - response.initial_sent_ns / 1e6]}
                           for delay, response in timings[-5:]]})
        ctx.check(timings[-1][0] <= bound, 'EARLYSTOP first-token latency exceeded the published 1000 ms bound')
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
    if kind in ('E2E-003','E2E-005'):
        ctx.empty(idle=1,flush=ctx.depth>=4)


@check('E2E-002','COMP-018')
def metrics_accounting(ctx):
    if ctx.depth == 4 and suffix(ctx) == 'COMP-018':
        prefix_metrics_accounting(ctx)
        return
    ctx.sleep(2)
    before=reading(ctx)
    records=closed(ctx,'MIX',8,10)
    rejected(ctx,ctx.body(max_tokens=0))
    rejected(ctx,ctx.body(model='unknown'),code=404,detail='model_not_found')
    if ctx.depth>=4:
        rejected(ctx,ctx.body(),code=401,detail='invalid_api_key',tenant=None)
        rejected(ctx,ctx.body(),code=403,error='permission_error',detail='tenant_suspended',tenant='paused')
    ctx.sleep(2)
    for _ in range(5):
        allocated=ctx.allocated_blocks()
        after=reading(ctx)
        if allocated==ctx.allocated_blocks():
            break
        time.sleep(.5)      # the server released idle blocks between the two reads
    judge_metrics(ctx,records,before,after,allocated)
    if suffix(ctx)=='COMP-018':
        prefix_reuse(ctx)
    ctx.empty(idle=1,flush=ctx.depth>=4)


def reading(ctx):
    """Every sample of the listed metrics, added up over the addresses and named without the prefix."""
    prefix=ctx.params['observability']['metric_prefix']
    names=ctx.params['observability'].get('labels',{})
    total=Counter()
    for exposition in ctx.metrics():
        for name in ('tokens_generated_total','queue_depth','kv_blocks_used','ttft_seconds_count','ttft_seconds_sum',
                     'tpot_seconds_count','tpot_seconds_sum'):
            total[name]+=sum(value for _,value in exposition.series(prefix+name))
        for labels,value in exposition.series(prefix+'requests_total'):
            code=labels.get(names.get('code','code'))
            total['requests',code]+=value
            total['requests',code,labels.get(names.get('model','model'))]+=value
    return total


def judge_metrics(ctx,records,before,after,allocated):
    """Compare two quiescent windows with the responses of the interval between them (OBS-001, OBS-003)."""
    increase=Counter({key:after[key]-before[key] for key in {*before,*after}})
    codes=Counter(str(r.status) for r in ctx.records)
    counted={key[1]:value for key,value in increase.items() if type(key) is tuple and len(key)==2 and value}
    ctx.check(counted==codes,f'requests_total increased by {counted}, the grader received {dict(codes)}')
    model=ctx.params['model']['id']
    ctx.check(increase['requests','200',model]==codes['200'],'requests_total does not count 200 under the served model')
    produced=sum(ctx.tag_stats(r.tag)['tokens_produced'] for r in records)
    ctx.check(increase['tokens_generated_total']==produced,
              f"tokens_generated_total: {increase['tokens_generated_total']} differs from device accounting {produced}")
    ctx.check(after['queue_depth']==0,f"queue_depth is {after['queue_depth']} with no request in flight")
    ctx.check(after['kv_blocks_used']==allocated,
              f"kv_blocks_used is {after['kv_blocks_used']}, the devices report {allocated}")
    ttft,tpot=[],[]
    for r in records:
        if r.body.get('stream'):
            times=r.event_ns[1:1+r.expected['completion_tokens']]
        else:
            times=[e['produced_ns'] for e in sorted(ctx.tokens(r.tag),key=lambda e:e['position'])]
        ttft.append((times[0]-r.sent_complete_ns)/1e9)
        if len(times)>=2:
            tpot.append((times[-1]-times[0])/1e9/(len(times)-1))
    for name,values in (('ttft_seconds',ttft),('tpot_seconds',tpot)):
        count=increase[name+'_count']
        ctx.check(count==len(values),f'{name}_count increased by {count}, {len(values)} requests qualify')
        reported,measured=increase[name+'_sum']/count,statistics.fmean(values)
        ctx.note(name,{'reported_mean':reported,'measured_mean':measured})
        ctx.check(.5*measured<=reported<=1.5*measured,
                  f'mean {name} is {reported:.4f}, the grader measured {measured:.4f}')


def prefix_metrics_accounting(ctx):
    ctx.chat()
    ctx.empty()
    ctx.sleep(2)
    request_labels = {'model': ctx.params['model']['id'], 'code': '200'}
    request_before = ctx.metric('requests_total', **request_labels)
    token_before = ctx.metric('tokens_generated_total')
    hit_before = ctx.metric('prefix_cache_hit_tokens_total')

    # Pair fresh and warm requests, then revisit the early prefixes after writing
    # more distinct prompt blocks than the three devices can retain together.
    prompts = [ctx.prompt(6144, prefix=f'{ctx.seed:x}:{index:x} distinct prompt ')
               for index in range(20)]
    order = [index for index in range(8) for _ in range(2)] + list(range(8, 20)) + list(range(12))
    records = [ctx.chat(ctx.body(messages=prompts[index], stream=True, max_tokens=32)) for index in order]
    ctx.sleep(2)
    requests = ctx.metric('requests_total', **request_labels) - request_before
    tokens = ctx.metric('tokens_generated_total') - token_before
    hits = ctx.metric('prefix_cache_hit_tokens_total') - hit_before
    stats = [ctx.tag_stats(record.tag) for record in records]
    per_tag_hits = [record.expected['prompt_tokens'] - stat['prefill_tokens']
                    for record, stat in zip(records, stats)]
    expected_hits = sum(per_tag_hits)
    ctx.note('prefix_accounting', {'requests': requests, 'tokens': tokens, 'metric_hits': hits,
                                   'device_hits': expected_hits, 'per_tag_hits': per_tag_hits})

    ctx.check(requests == len(records), 'request metric does not count each completed response once')
    ctx.check(tokens == sum(stat['tokens_produced'] for stat in stats), 'token metric differs from device accounting')
    ctx.check(per_tag_hits[0] == 0, 'cold request did not write its full prompt as prefill')
    width = ctx.params['device']['block_tokens']
    for record, stat, reused in zip(records, stats, per_tag_hits):
        ctx.check(stat['decode_tokens'] == record.expected['completion_tokens'] - 1,
                  f'{record.tag}: device decode count differs from completion_tokens minus one')
        ctx.check(stat['prefill_tokens'] >= 1 and reused >= 0 and reused % width == 0,
                  f'{record.tag}: device prefill count does not account for uncached prompt tokens')
    ctx.check(expected_hits > 0, 'no device prefix hits in the accounting interval')
    ctx.check(hits == expected_hits, f'prefix hit metric increased by {hits}, device recorded {expected_hits}')
    ctx.empty()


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
    for i in range(20):
        length=[1024,1500,2048,2999][i%4]
        prefix=ctx.prompt(length,prefix=f'{ctx.seed}:{i}: cache ')
        first=ctx.chat(ctx.body(messages=prefix,stream=True,max_tokens=32))
        ctx.sleep(28 if i%2 else 2)
        second=ctx.chat(ctx.body(messages=prefix,stream=True,max_tokens=32))
        work=ctx.tag_stats(second.tag)['prefill_tokens']
        hit=max(0,length-work)/length
        hits.append(hit)
        if suffix(ctx)=='COMP-015':
            ctx.check(hit>=ctx.cal['affinity_min_hit_pct']/100,'idle request did not reuse its eligible prefix')
        ctx.verify(first); ctx.verify(second)
    ctx.note('prefix_hits',hits)


def background_prefill(ctx):
    """Prefill tokens under the tags of the server's own work."""
    return sum(int(t['prefill_tokens']) for d in ctx.devices for t in d.all_tags() if t['tag'].startswith(('sys:','spec:')))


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


@check('SLO-001','SLO-002','SLO-003','SLO-004','SLO-005','SLO-006','SLO-008','SUB-001','OPS-008')
def objectives(ctx):
    key=suffix(ctx)
    config={
        'SLO-001':('CONV','rate_conv','slo_window_s','warmup_s','ttft_add_ms'),
        'SLO-002':('CODE','rate_bat','bat_window_s','warmup_s','bat_ttft_add_ms'),
        'SLO-003':('CODE','rate_code','code_window_s','warmup_s','code_ttft_add_ms'),
        'SLO-004':('PREFIX','rate_pfx','pfx_window_s','pfx_warmup_s','pfx_ttft_add_ms'),
        'SLO-005':('LONGMIX','rate_longmix','chk_window_s','warmup_s','ttft_add_ms'),
        'SLO-006':('MULTI','rate_multi','multi_window_s','multi_warmup_s','multi_ttft_add_ms'),
        'SLO-008':('TRACE','rate_trace','trace_window_s','trace_warmup_s','trace_ttft_add_ms'),
        'SUB-001':('CONV','rtr_rate','rtr_window_s','warmup_s','ttft_add_ms'),
        'OPS-008':('PREFIX','rate_pfx','pfx_window_s','pfx_warmup_s','pfx_ttft_add_ms')}
    name,rate,window,warmup,add=config[key]
    pd=key=='SLO-008'
    if pd:
        ctx.cluster.set_serving(ctx,'disaggregated')
    if key.startswith('SLO'):
        from baseline import measure
        measure(ctx)
    if key=='SUB-001':
        every_tenant(ctx)
    background=background_prefill(ctx) if key=='OPS-008' else 0
    scheduled = [] if ctx.depth == 4 and key.startswith('SLO') else None
    records = replay(ctx, name, rate=ctx.cal[rate], window=ctx.cal[window], warmup=ctx.cal[warmup],
                     poisson=key == 'SLO-002', scheduled=scheduled)
    if pd:
        tracing(ctx,records)
    if key=='SUB-001':
        charged=[sum(int(d.tag_stats(r.tag).get('device_ns',0)) for r in records) for d in ctx.devices]
        active=[x for x in charged if x]
        ctx.check(len(active)==3 and all(ctx.cal['rtr_min_share_pct']/100<=x/sum(active)<=ctx.cal['rtr_max_share_pct']/100 for x in active),
                  f'replica device-time shares out of bounds: {charged}')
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
    elif key.startswith('SLO'):
        judge_slo(ctx,records,ctx.cal[add],pd)
        if key=='SLO-001':
            check_event_lag(ctx,ctx.records)
        if pd:
            work=sum(latency(ctx,r,ctx.cal[add],True)[1] for r in ctx.records)
            bounds=ctx.notes['workload']
            end=bounds['last_scheduled_ns']+int(ctx.cal['slo_drain_s']*1e9)
            ctx.sleep(max(0,(end-time.monotonic_ns())/1e9))
            for device in ctx.devices:
                device.sync()
            charged=sum(step[6] for d in ctx.devices for step in d.steps.values()
                        if bounds['start_ns']<=step[4]<=end)
            ctx.check(work>0,'empty cost denominator')
            ctx.note('cost_ratio',charged/work)
            ctx.check(charged/work<=ctx.cal['cost_max_ratio'],'device work cost ratio exceeds bound')
