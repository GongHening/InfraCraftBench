"""Token semantics, batching, preemption, prefix caches and workload objectives."""
from concurrent.futures import ThreadPoolExecutor
import math
import re
import struct
import time

from native_grader.context import InfraError, Inconclusive
from native_grader.f2.registry import check
from native_grader.f2.workloads import Workloads, closed, replay, judge_slo, latency
from native_grader.f2 import wire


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
        response=ctx.chat(body)
        if kind=='COMP-009':
            for device in ctx.devices:
                for seq in device.seqs(response.tag):
                    ctx.check(seq['seed']==body.get('seed',0)%(2**64),'seed changed before reaching device')
                    for key,bits in [('temperature','temp_bits'),('top_p','top_p_bits')]:
                        value=body.get(key,0 if key=='temperature' else 1)
                        want=struct.unpack('<I',struct.pack('<f',value))[0]
                        ctx.check(seq[bits]==want,f'{key} not rounded correctly to binary32')
        if kind=='COMP-010':
            produced=ctx.tokens(response.tag)
            lag=[t-e['produced_ns'] for t,e in zip(response.event_ns[1:],sorted(produced,key=lambda x:x['position']))]
            ctx.check(sum(x<=ctx.cal['event_lag_ms']*1e6 for x in lag)>=math.ceil(.99*len(lag)),
                      'token events were buffered beyond the allowed device-to-client lag')
    if kind=='COMP-007':
        outputs={tuple(e['token'] for e in ctx.tokens(r.tag)) for r in ctx.records}
        ctx.check(len(outputs)>1,'unseeded sampling never changes')


@check('COMP-011')
def readiness(ctx):
    for address in ctx.endpoints['services']['admin']:
        ctx.check(wire.request(address,'/readyz',method='GET').status==200,'readyz unavailable after deployment')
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


def preempt(ctx, *, clients=None, seconds=60):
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
        ctx.sleep(2)   # the counter is compared in a quiescent window
        measured=ctx.metric('preemptions_total')-before
        counts = ctx.notes['preemption']['records_by_tag']
        ctx.check(len(counts) <= measured <= sum(counts.values()),
                  f'preemption counter increased by {measured} for {len(counts)} requests and '
                  f'{sum(counts.values())} completed recomputation entries')
    ctx.empty(idle=1,flush=ctx.depth>=4)


@check('E2E-001','E2E-003','E2E-005','E2E-006','E2E-010')
def concurrent_work(ctx):
    kind=suffix(ctx)
    if kind=='E2E-005':
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(closed,ctx,'LONGCTX',6 if ctx.depth>=4 else 3,60)
            b=pool.submit(closed,ctx,'MIX',16,60)
            a.result(); b.result()
    elif kind=='E2E-006':
        from native_grader.stats import early_stopping_pass

        records = closed(ctx, 'EARLYSTOP', ctx.cal['earlystop_clients'], ctx.cal['earlystop_window_s'],
                         warmup=ctx.cal['earlystop_warmup_s'])
        bound=ctx.cal['earlystop_ttft_ms']*1e6
        misses = sum(r.event_ns[1] - r.body_sent_ns > bound for r in records)
        ctx.note('earlystop_ttft', {'requests': len(records), 'misses': misses, 'bound_ms': bound / 1e6})
        passed = bool(records) and (misses == 0 if ctx.quick else early_stopping_pass(len(records), misses))
        ctx.check(passed, f'EARLYSTOP first-token bound missed for {misses} of {len(records)} measured requests')
    else:
        closed(ctx,'MIX',64 if kind=='E2E-010' else 32,60)
    if kind in ('E2E-003','E2E-005'):
        ctx.empty(idle=1,flush=ctx.depth>=4)


@check('E2E-002','COMP-018')
def metrics_accounting(ctx):
    before={name:ctx.metric(name) for name in ('requests_total','tokens_generated_total')}
    records=closed(ctx,'MIX',8,10)
    ctx.sleep(2)
    after={name:ctx.metric(name) for name in before}
    stats=[ctx.tag_stats(r.tag) for r in records]
    ctx.check(after['requests_total']-before['requests_total']==len(records),'request metric does not count completed requests')
    for metric,field in [('tokens_generated_total','tokens_produced')]:
        actual=after[metric]-before[metric]
        expected=sum(s[field] for s in stats)
        ctx.check(actual==expected,f'{metric}: {actual} differs from device accounting {expected}')
    if suffix(ctx)=='COMP-018':
        prefix_reuse(ctx)
    ctx.empty(idle=1,flush=ctx.depth>=4)


@check('COMP-014','COMP-015')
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


@check('E2E-008','E2E-009','SLO-001','SLO-002','SLO-003','SLO-004','SLO-005','SLO-006','SLO-008','SUB-001','OPS-008')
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
        'OPS-008':('PREFIX','rate_pfx','pfx_window_s','pfx_warmup_s','pfx_ttft_add_ms'),
        'E2E-008':('PREFIX','rate_pfx','pfx_window_s','pfx_warmup_s','pfx_ttft_add_ms'),
        'E2E-009':('LONGMIX','rate_longmix','chk_window_s','warmup_s','ttft_add_ms')}
    name,rate,window,warmup,add=config[key]
    pd=key=='SLO-008'
    if pd:
        ctx.cluster.set_serving(ctx,'disaggregated')
    before=[d.total_charged() for d in ctx.devices]
    records=replay(ctx,name,rate=ctx.cal[rate],window=ctx.cal[window],warmup=ctx.cal[warmup],poisson=key=='SLO-002')
    if pd:
        tracing(ctx,records)
    if key=='SUB-001':
        charged=[sum(int(d.tag_stats(r.tag).get('device_ns',0)) for r in records) for d in ctx.devices]
        active=[x for x in charged if x]
        ctx.check(len(active)==3 and all(ctx.cal['rtr_min_share_pct']/100<=x/sum(active)<=ctx.cal['rtr_max_share_pct']/100 for x in active),
                  f'replica device-time shares out of bounds: {charged}')
    elif key=='OPS-008':
        prompts=sum(ctx.oracle.expected(r.body)[0]['prompt_tokens'] for r in records)
        prefilled=sum(ctx.tag_stats(r.tag)['prefill_tokens'] for r in records)
        ratio=1-prefilled/prompts
        ctx.note('prefix_hit_rate',ratio)
        ctx.check(ratio>=ctx.cal['pfx_min_hit'],'prefix cache hit rate below bound')
    elif key=='SLO-005':
        gaps=[]
        for r in records:
            if ctx.oracle.expected(r.body)[0]['prompt_tokens']<=ctx.cal['chk_short_max_prompt']:
                gaps.extend(b-a for a,b in zip(r.event_ns[1:-2],r.event_ns[2:-1]))
        ctx.check(gaps and sum(x<=ctx.cal['chk_gap_ms']*1e6 for x in gaps)/len(gaps)>=.99,'short requests stalled behind long prefills')
    elif key.startswith('SLO'):
        judge_slo(ctx,records,ctx.cal[add],pd)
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
