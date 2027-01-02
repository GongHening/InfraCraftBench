"""Token semantics, batching, preemption, prefix caches and workload objectives."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
import json
import re
import socket
import struct
import threading
import time

import jsonschema

from native_grader.context import InfraError, Inconclusive
from native_grader.f2.api import rejected
from native_grader.f2.registry import check
from native_grader.f2.workloads import Workloads, closed, replay, judge_slo, latency
from native_grader.f2 import wire


SEMANTIC_PROMPTS=['Hi','你好，世界。🙂','Привет мир','日本語と emoji 🧬','a\u0301\n```json\n{}\n```',' END the\n\n']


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
    prompts=SEMANTIC_PROMPTS
    sampling={'temperature':[.1,.50000003,1.,1.7,2.],'top_p':[1.,.95000003,.5,.01]}
    originals=[]
    for i in range(24):
        body=ctx.body(messages=[{'role':'system','content':'Answer briefly.'},
                                {'role':'user','content':prompts[i%len(prompts)]}],
                      stream=True,max_tokens=ctx.rng.choice([1,2,16,64,128]),
                      stream_options={'include_usage':i%2==0})
        if kind in ('COMP-006','COMP-007','COMP-009'):
            body.update({name:ctx.rng.choice(values) for name,values in sampling.items()})
            if kind!='COMP-007':
                body['seed']=ctx.rng.choice([-(2**63),2**63-1,9007199254740993,ctx.seed+i])
            else:
                # Repeat each input with just temperature, then just top_p
                # changed. The device seed remains the server's choice.
                group,index=divmod(i,len(prompts))
                if group==0:
                    originals.append(body)
                elif group in (1,2):
                    field='temperature' if group==1 else 'top_p'
                    original=originals[index]
                    body={**original,field:ctx.rng.choice([v for v in sampling[field] if v!=original[field]])}
        if kind=='COMP-008':
            body['messages']=[{'role':r,'content':prompts[(i+j)%len(prompts)]}
                              for j,r in enumerate(['assistant','system','user','assistant','user'][:1+i%5])]
        if ctx.depth==2 and kind=='COMP-001':
            body['stream_options']=[{'include_usage':True},{'include_usage':False},{'include_usage':None},{},None][i%5]
            if i%6==5:
                del body['stream_options']
        if ctx.depth==2 and kind=='COMP-006' and i%6==5:
            del body['temperature']   # absent means 0: greedy, whatever seed and top_p say
        if kind in ('COMP-002','COMP-003','COMP-004'):
            baseline,events=ctx.oracle.expected({**body,'max_tokens':128})
            text=baseline['text']
            candidates=[x for x in (text[1:5],text[-5:], '\n\n','END','。','```') if x and len(x.encode())<=32]
            body['stop']=ctx.rng.sample(candidates,min(4,len(candidates))) if i%2 else candidates[0]
        response=ctx.chat(body)
        if kind in ('COMP-007','COMP-009'):
            sequences=[seq for device in ctx.devices for seq in device.seqs(response.tag)]
            ctx.check(sequences,'no device sequence for the request tag')
            for seq in sequences:
                if 'seed' in body:
                    ctx.check(seq['seed']==body['seed']%(2**64),'seed changed before reaching device')
                for key,bits in [('temperature','temp_bits'),('top_p','top_p_bits')]:
                    value=body.get(key,0 if key=='temperature' else 1)
                    want=struct.unpack('<I',struct.pack('<f',value))[0]
                    ctx.check(seq[bits]==want,f'{key} not rounded correctly to binary32')
        if kind=='COMP-010':
            pacing(ctx,[response])
    if ctx.depth==2 and kind in ('COMP-001','COMP-002'):
        body,index=utf8_holdback_case(ctx)
        if kind=='COMP-002':
            response=ctx.chat(body)
            ctx.note('utf8_holdback',{'tag':response.tag,'token_index':index})
        final={**body,'max_tokens':index+1}
        _,events=ctx.oracle.expected(final)
        if not events[-1].endswith('\ufffd'):
            raise InfraError('oracle did not release a replacement character at the length boundary')
        ctx.chat(final)
    if ctx.depth==2 and kind in ('COMP-003','COMP-004'):
        stopped=cross_token_stop_case(ctx,ctx.body(stream=True,max_tokens=48,temperature=1.5,seed=ctx.seed))
        if kind=='COMP-003':
            ctx.chat(stopped)
            ctx.chat(overlapping_stops_case(ctx,ctx.body(stream=True,max_tokens=48,temperature=1.5,seed=ctx.seed)))
        expected,_=ctx.oracle.expected(stopped)
        ctx.chat({**stopped,'max_tokens':expected['completion_tokens']})
        if kind=='COMP-004':
            ended=eos_case(ctx,ctx.body(stream=True,max_tokens=512,temperature=1.0))
            ctx.chat(ended)
            expected,_=ctx.oracle.expected(ended)
            ctx.chat({**ended,'max_tokens':expected['completion_tokens']})
    if ctx.depth==2 and kind=='COMP-005':
        body,_=utf8_holdback_case(ctx)
        ctx.chat(body)


def pacing(ctx,responses):
    """At least 99% of the token events arrive at most 250 ms after the device produced their token."""
    lags=[lag for r in responses for lag in r.lag_ns]
    late=sum(lag>ctx.cal['event_lag_ms']*1e6 for lag in lags)
    ctx.note('token_lag',{'events':len(lags),'late':late,'max_ms':max(lags,default=0)/1e6})
    ctx.check(lags and (len(lags)-late)*100>=ctx.cal['event_lag_pct']*len(lags),
              f'{late} of {len(lags)} token events arrived more than {ctx.cal["event_lag_ms"]} ms after the device produced their token')


def utf8_holdback_case(ctx):
    """Select a stream whose oracle demonstrably holds an incomplete character."""
    tokenizer=ctx.oracle.get(ctx.params['model']['id'])._v.tok
    for _ in range(128):
        body=ctx.body(messages=[{'role':'user','content':ctx.rng.choice(SEMANTIC_PROMPTS)}],
                      stream=True,max_tokens=48,temperature=ctx.rng.choice((1.5,2.0)),
                      seed=ctx.rng.randrange(-(2**63),2**63),stream_options={'include_usage':True})
        expected,events=ctx.oracle.expected(body)
        # With no stop strings, a nonempty token byte sequence can release no text
        # only while the tokenizer is waiting for the rest of a UTF-8 character.
        index=next((i for i,(token,event) in enumerate(zip(expected['tokens'][:-1],events[:-1]))
                    if not event and tokenizer.token_bytes(token)),None)
        if index is not None:
            return body,index
    raise InfraError('oracle search did not find a stream that holds a partial UTF-8 character')


def cross_token_stop_case(ctx,body):
    """Choose a stop whose first occurrence crosses an output token boundary."""
    for prompt in SEMANTIC_PROMPTS:
        candidate={**body,'messages':[{'role':'user','content':prompt}]}
        expected,events=ctx.oracle.expected(candidate)
        offset=0
        for i,(left,right) in enumerate(zip(events[:-2],events[1:-1])):
            offset+=len(left)
            if left and right:
                stop=left[-1]+right[0]
                if '\0' not in stop and expected['text'].find(stop)==offset-1:
                    case={**candidate,'stop':[stop]}
                    stopped,_=ctx.oracle.expected(case)
                    if stopped['finish_reason']=='stop' and stopped['completion_tokens']==i+2:
                        return case
    raise InfraError('oracle search did not find a stop completing across two tokens')


def overlapping_stops_case(ctx,body):
    """Two stop strings that complete at the same token, the one that starts later listed first."""
    for prompt in SEMANTIC_PROMPTS:
        candidate={**body,'messages':[{'role':'user','content':prompt}]}
        text=ctx.oracle.expected(candidate)[0]['text']
        for end in range(3,len(text)):
            longer,shorter=text[end-3:end],text[end-2:end]
            if '\0' in longer or text.find(longer)!=end-3 or text.find(shorter)!=end-2:
                continue
            case={**candidate,'stop':[shorter,longer]}
            stopped,_=ctx.oracle.expected(case)
            if stopped['finish_reason']=='stop' and stopped['text']==text[:end-3]:
                return case
    raise InfraError('oracle search did not find two stop strings that complete together')


def eos_case(ctx,body):
    """Choose a seed whose generation ends with the EOS token before max_tokens."""
    for seed in range(4096):
        candidate={**body,'seed':seed}
        expected,_=ctx.oracle.expected(candidate)
        if expected['finish_reason']=='stop' and expected['completion_tokens']>=2:
            return candidate
    raise InfraError('oracle search did not find a generation that ends with EOS')


def high_seed_case(ctx,body):
    """Choose an int64 seed whose binary64 round-trip changes the oracle output."""
    for i in range(16):
        seed=2**53+2*i+1
        candidate={**body,'seed':seed}
        expected,_=ctx.oracle.expected(candidate)
        rounded,_=ctx.oracle.expected({**candidate,'seed':int(float(seed))})
        if expected['tokens']!=rounded['tokens']:
            return candidate
    raise InfraError('oracle search did not distinguish an exact seed from its binary64 round-trip')


def lasting(ctx,prompt_tokens,**members):
    """Choose a prompt whose generation runs to max_tokens: neither the EOS token nor a stop string ends it before."""
    for _ in range(32):
        body=ctx.body(messages=ctx.prompt(prompt_tokens,prefix=f'{ctx.rng.getrandbits(32):x}: '),**members)
        if ctx.oracle.expected(body)[0]['completion_tokens']==body['max_tokens']:
            return body
    raise InfraError('oracle search did not find a generation that runs to max_tokens')


def holding(ctx,tokens,prompt_tokens,**members):
    """Like lasting(), with four stop strings that never complete. They begin with consecutive pieces of the text after the given
    number of tokens, 120 bytes in all, so some text is held back after each of about 20 tokens."""
    for _ in range(32):
        body=lasting(ctx,prompt_tokens,**members)
        text=''.join(ctx.oracle.expected(body)[1][tokens:])
        stops=[]
        for _ in range(4):
            piece=text.encode()[:31].decode(errors='ignore')
            stops.append(piece+'\u0001')
            text=text[len(piece):]
        case={**body,'stop':stops}
        if '\0' not in ''.join(stops) and ctx.oracle.expected(case)[0]['completion_tokens']==body['max_tokens']:
            return case
    raise InfraError('oracle search did not find stop strings that only hold text back')


@check('COMP-011')
def readiness(ctx):
    for address in ctx.endpoints['services']['admin']:
        ctx.check(wire.request(address,'/readyz',method='GET').status==200,'readyz unavailable after deployment')
    replicas=sum(any(x['release']==ctx.params['model']['id'] and x['state']=='LOADED_LOADED'
                     for x in d.rpc('ListLoaded')['item']) for d in ctx.devices)
    ctx.check(replicas>=min(3,len(ctx.devices)),'readiness preceded required model loads')
    ctx.parallel([ctx.body(stream=True,max_tokens=64) for _ in range(8)])
    if ctx.depth==2:
        early=getattr(ctx.cluster,'premature_readiness',None)
        ctx.check(not early,early)
        observe_start(ctx)


def observe_start(ctx):
    """Redeploy and watch the server while the device loads the model."""
    previous,seen,stop=ctx.cluster,{},threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        watcher=pool.submit(watch_load,ctx,previous,stop,seen)
        try:
            ctx.redeploy()
        finally:
            stop.set()
        watcher.result()
    early=getattr(ctx.cluster,'premature_readiness',None)
    ctx.check(not early,early)
    judge_start(ctx,seen)


def load_end(ctx,device):
    """When the device finished loading the served model, None while it has not."""
    return next((int(item['t_load_end_ns']) for item in device.rpc('ListLoaded').get('item',[])
                 if item['release']==ctx.params['model']['id'] and item['state']=='LOADED_LOADED'),None)


def watch_load(ctx,previous,stop,seen):
    """Probe a starting deployment from its endpoints file to the end of the model load."""
    schema=json.loads((ctx.pkg/'task/interfaces/endpoints.schema.json').read_text())
    validator=jsonschema.Draft202012Validator(schema)
    while True:
        if stop.is_set():
            return
        time.sleep(.005)
        cluster=ctx.cluster
        if cluster in (None,previous) or not cluster.devices:
            continue
        checking=time.monotonic_ns()
        try:
            doc=json.loads((cluster.deploy_dir/'endpoints.json').read_text())
            if validator.is_valid(doc):
                services=doc['services']
                break
        except (FileNotFoundError,ValueError):
            pass   # a writer may publish the file without an atomic rename
        except OSError as exc:
            raise InfraError(f'could not observe endpoint publication: {exc}') from exc
        seen['last_missing_ns']=checking
    seen.update(file_ns=time.monotonic_ns(),refused=[],probes=[],load_end_ns=None)
    device,=cluster.devices

    def connect(address):
        host,port=address.rsplit(':',1)
        try:
            socket.create_connection((host,int(port)),timeout=5).close()
        except OSError as exc:
            return f'{address}: {exc}'

    # No minimum lead time is promised. Start chat immediately, without
    # waiting for a readiness response or for the other ports to connect.
    addresses={a for values in services.values() for a in values}
    with ThreadPoolExecutor(max_workers=min(8,len(addresses)+2)) as pool:
        ports=[]
        while seen['load_end_ns'] is None and not stop.is_set():
            chat=pool.submit(ctx.chat,ctx.body(max_tokens=1),verify=False,address=services['llm'][0],timeout=5)
            ready=pool.submit(wire.request,services['admin'][0],'/readyz',method='GET',timeout=5)
            if not ports:
                ports=[pool.submit(connect,address) for address in addresses]
            seen['probes'].append((ready.result(),chat.result()))
            time.sleep(.2)
            seen['load_end_ns']=load_end(ctx,device)
        seen['refused']=[error for job in ports if (error:=job.result())]


def judge_start(ctx,seen):
    if 'file_ns' not in seen:
        # redeploy() already validated the file. The observer missed the deployment.
        raise InfraError('the endpoint observer did not see the new deployment')
    ctx.check(not seen['refused'],f'the endpoints file lists addresses that accept no connection: {seen["refused"]}')
    loaded=seen['load_end_ns']
    if loaded is None:
        raise InfraError('the end of the model load was not observed')
    late=(seen['file_ns']-loaded)/1e6
    # A failed read after the load proves lateness. A delayed first
    # observation of a valid file alone cannot establish publication time.
    ctx.check(seen.get('last_missing_ns',0)<loaded,'no valid endpoints file at the end of the model load')
    for ready,_ in seen['probes']:
        ctx.check(ready.status!=200 or ready.ended_ns>=loaded,'readyz answered 200 before the model was loaded')
    # A request counts when its answer, or the 1000 ms that the server has for it, ended before the load did.
    chats=[c for _,c in seen['probes'] if c.ended_ns<loaded or (c.body_sent_ns and c.body_sent_ns+1_000_000_000<=loaded)]
    ctx.note('start',{'file_after_load_ms':late,'chats':len(chats),'load_end_ns':loaded,
                      'last_missing_ns':seen.get('last_missing_ns'),'file_seen_ns':seen['file_ns']})
    if not chats:
        raise InfraError(f'no eligible pre-load chat probe (endpoints first seen {late:.3f} ms relative to model load)')
    for chat in chats:
        ctx.check(chat.body_sent_ns and chat.ended_ns-chat.body_sent_ns<=1e9,
                  'a request before the model was loaded was not answered within 1000 ms')
        wire.error_response(chat,503,ctx.params['errors']['overloaded'])


def preempt(ctx,*,clients=None,seconds=60):
    records=closed(ctx,'PREEMPT',clients or (24 if ctx.depth>=4 else 8),seconds)
    resumed=[]
    for r in records:
        sequences=[s for d in ctx.devices for s in d.seqs(r.tag)]
        if len(sequences)>1:
            resumed.append(r)
    if not resumed:
        raise Inconclusive('no device-observed preemption in the prescribed load; preemption assertions have no premise')
    ctx.note('preemption',{'requests':len(records),'resumed':len(resumed),'tags':[r.tag for r in resumed]})
    return records,resumed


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
        measured=ctx.metric('preemptions_total')-before
        minimum=sum(max(0,len([s for d in ctx.devices for s in d.seqs(r.tag)])-1) for r in records)
        ctx.check(measured==minimum,f'preemption counter {measured} differs from device reopen count {minimum}')
    ctx.empty(idle=1,flush=ctx.depth>=4)


@check('E2E-003')
def flush_under_load(ctx):
    """Check streaming boundaries before testing flush and device cleanup under mixed load."""
    body, _ = utf8_holdback_case(ctx)
    for request in (body, cross_token_stop_case(ctx, body), high_seed_case(ctx, body)):
        ctx.chat(request)
    with ThreadPoolExecutor(max_workers=1) as pool:
        load=pool.submit(closed,ctx,'MIX',32,60)
        while not load.done():
            ctx.flush()
            wait([load],timeout=2)
        load.result()
    samples=Workloads(ctx)
    bodies=[samples.sample('MIX',i)[0] for i in range(32)]
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        responses=list(pool.map(lambda body:ctx.chat(body,verify=False),bodies))
    ctx.empty()   # before the comparison with the oracle, which takes time
    for response in responses:
        ctx.verify(response)
    ctx.sleep(10)
    ctx.empty(flush=False)


@check('E2E-005','E2E-006','E2E-010')
def concurrent_work(ctx):
    kind=suffix(ctx)
    if kind=='E2E-005':
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(closed,ctx,'LONGCTX',6 if ctx.depth>=4 else 3,60)
            b=pool.submit(closed,ctx,'MIX',16,60)
            a.result(); b.result()
    elif kind=='E2E-006':
        records=closed(ctx,'EARLYSTOP',ctx.cal['earlystop_clients'],ctx.cal['earlystop_warmup_s']+ctx.cal['earlystop_window_s'])
        bound=ctx.cal['earlystop_ttft_ms']*1e6
        ctx.check(all(r.event_ns[1]-r.sent_ns<=bound for r in records),'EARLYSTOP waited for full max_tokens reservation')
    else:
        closed(ctx,'MIX',64 if kind=='E2E-010' else 32,60)
    if kind in ('E2E-003','E2E-005'):
        ctx.empty(idle=1,flush=ctx.depth>=4)


@check('E2E-002')
def metrics_accuracy(ctx):
    """The metrics agree with the responses and the device, also about requests that were refused or given up."""
    before=accounts(ctx)
    records=[*closed(ctx,'MIX',8,10),ctx.chat(ctx.body(stream=False))]
    refused=[rejected(ctx,ctx.body(n=2)) for _ in range(2)]
    refused+=[rejected(ctx,ctx.body(model='missing-model'),code=404,detail='model_not_found') for _ in range(3)]
    given_up=[ctx.chat(lasting(ctx,64,stream=True,max_tokens=256),verify=False,cancel_after=events) for events in (2,10,18,26)]
    ctx.check(all(r.cancelled for r in given_up),'a stream ended before its client left')
    after=reconcile(ctx,before,records+refused+given_up)
    latency_means(ctx,records,before,after)
    ctx.empty()


def count_key(code,model):
    """The card fixes the model label only for status 200."""
    return str(code),model if str(code)=='200' else ''


def accounts(ctx):
    """One reading of the counters, together with the number of tokens that the device has produced for client requests."""
    prefix=ctx.params['observability']['metric_prefix']
    names=['tokens_generated_total',*(f'{name}_seconds_{field}' for name in ('ttft','tpot') for field in ('count','sum'))]
    reading={'responses':Counter(),**dict.fromkeys(names,0)}
    for exposition in ctx.metrics():
        # A counter with labels has no series before its first increase.
        for labels,value in exposition.series(prefix+'requests_total'):
            reading['responses'][count_key(labels.get('code'),labels.get('model'))]+=value
        for name in names:
            reading[name]+=sum(value for _,value in exposition.series(prefix+name))
    own=tuple(ctx.params['reserved']['tag_prefixes'])   # work of the server that serves no request
    reading['produced']=sum(int(tag['tokens_produced']) for device in ctx.devices for tag in device.tags()
                            if not tag['tag'].startswith(own))
    return reading


def reconcile(ctx,before,responses,unseen=0):
    """Compare the metrics of a quiescent window with the responses and the device since an earlier reading; return the new one.

    The clients of `unseen` more requests left without looking at the response: the server may have counted each of them or not."""
    ctx.sleep(2)
    after=accounts(ctx)
    extra=Counter(after['responses'])
    extra.subtract(before['responses'])
    extra.subtract(Counter(count_key(r.status,r.body['model']) for r in responses))
    ctx.check(min(extra.values())>=0 and sum(extra.values())<=unseen,
              f'requests_total differs from the responses by { {key:n for key,n in extra.items() if n} }, {unseen} clients left unseen')
    counted,produced=(after[key]-before[key] for key in ('tokens_generated_total','produced'))
    ctx.check(counted==produced,f'tokens_generated_total grew by {counted}, the device produced {produced} tokens')
    succeeded=[r for r in responses if r.status==200 and not r.cancelled]
    for name,requests in (('ttft',len(succeeded)),('tpot',sum(r.expected['completion_tokens']>1 for r in succeeded))):
        count=after[f'{name}_seconds_count']-before[f'{name}_seconds_count']
        ctx.check(count==requests,f'{name}_seconds counted {count} requests instead of {requests}')
    ctx.check(ctx.metric('queue_depth')==0,'queue_depth is not 0 in a quiescent window')
    def blocks():
        held=sum(int(d.stats()['kv_blocks_allocated']) for d in ctx.devices)
        return ctx.metric('kv_blocks_used')==held
    ctx.check(blocks() or blocks(),'kv_blocks_used differs from the kv_blocks_allocated of the device in a quiescent window')
    return after


def latency_means(ctx,responses,before,after):
    """The histograms saw the latencies that the grader measured: their means differ by less than one half."""
    observed={'ttft':[],'tpot':[]}
    for response in responses:
        count=response.expected['completion_tokens']
        if response.body.get('stream'):
            first,last=response.event_ns[1],response.event_ns[count]
        else:
            emitted=sorted(ctx.tokens(response.tag),key=lambda token:token['position'])
            first,last=emitted[0]['produced_ns'],emitted[-1]['produced_ns']
        observed['ttft'].append((first-response.body_sent_ns)/1e9)
        if count>1:
            observed['tpot'].append((last-first)/(count-1)/1e9)
    for name,samples in observed.items():
        count,total=(after[f'{name}_seconds_{field}']-before[f'{name}_seconds_{field}'] for field in ('count','sum'))
        expected,actual=sum(samples)/len(samples),total/count
        ctx.note(f'{name}_seconds',{'mean':actual,'observed_mean':expected,'count':int(count)})
        ctx.check(.5*expected<=actual<=1.5*expected,f'{name}_seconds has a mean of {actual:.6f} s, observed {expected:.6f} s')


@check('COMP-018')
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
        if key=='SLO-001' and ctx.depth==2:
            pacing(ctx,ctx.records)   # the whole run, warm-up included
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
