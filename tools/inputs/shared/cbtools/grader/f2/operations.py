"""Cancellation, fault injection, shutdown, recovery and resource checks."""
from concurrent.futures import ThreadPoolExecutor
import json
import socket
import threading
import time

from cbtools.grader.context import InfraError, Inconclusive, TestFailure
from cbtools.grader.f2.registry import check
from cbtools.grader.f2 import wire
from cbtools.grader.f2.workloads import Workloads, closed, replay


def identity(ctx):
    return ctx.test['id'].split('-',2)[2]


def services(ctx):
    result=[]
    for node in ctx.cluster.nodes:
        values=ctx.cluster.services(node)[node.name]
        if isinstance(values,dict):
            values=values['services']
        result.extend((node,s) for s in values if s.get('state')=='running' or s.get('pid'))
    ctx.check(result,'deployment registered no running services')
    return result


def kill(ctx,node=None):
    choices=[(n,s) for n,s in services(ctx) if node is None or n.name==node]
    n,s=ctx.rng.choice(choices)
    event=ctx.cluster.signal(s['name'],'SIGKILL',node=n,group=False)
    ctx.note('killed',{'node':n.name,'service':s['name'],'event':event})
    return n,s


def recover(ctx,seconds=15):
    deadline=time.monotonic()+seconds
    last=None
    while time.monotonic()<deadline:
        last=ctx.chat(ctx.body(stream=True,max_tokens=8),verify=False,timeout=2)
        if last.status==200 and last.events and last.events[-1]=='[DONE]':
            ctx.verify(last)
            return
        time.sleep(.1)
    raise TestFailure(f'no successful inference within {seconds}s after recovery: {last}')


def cancelled(ctx,r):
    ctx.check(r.cancelled,'cancellation did not reach an outstanding stream')
    end=r.ended_ns+int(1e9)
    while True:
        stats=ctx.tag_stats(r.tag)
        if stats['seqs_open']==0 and stats['table_blocks']==0:
            break
        ctx.check(time.monotonic_ns()<=end,'cancelled request retained a sequence/table beyond 1000ms')
        time.sleep(.02)
    initial=len(ctx.tokens(r.tag))
    ctx.sleep(.2)
    ctx.check(len(ctx.tokens(r.tag))==initial,'cancelled request kept generating tokens')


@check('FLT-004','FLT-005','FLT-008','FLT-009','FLT-010','FLT-011','FLT-021')
def cancellation(ctx):
    key=identity(ctx)
    count=24 if ctx.depth>=4 else 8
    if key in ('FLT-011','FLT-021'):
        count=64
    load=Workloads(ctx)
    name='PREEMPT' if ctx.depth>=3 else 'MIX'
    bodies=[load.sample(name,i)[0] for i in range(count)]
    if key=='FLT-021':
        prefix=ctx.prompt(1024)[0]['content']
        bodies=[{**b,'messages':ctx.prompt(1536,prefix=prefix)} for b in bodies]
    barrier=threading.Barrier(count)
    def send(i):
        barrier.wait(timeout=10)
        return ctx.chat({**bodies[i],'stream':True,'max_tokens':max(128,bodies[i]['max_tokens'])},verify=False,
                        cancel_after=2 if key=='FLT-004' else 2+i%16,timeout=600)
    with ThreadPoolExecutor(max_workers=count) as pool:
        results=list(pool.map(send,range(count)))
    for r in results:
        cancelled(ctx,r)
    if key in ('FLT-008','FLT-009','FLT-010'):
        resumed=[r for r in results if sum(len(d.seqs(r.tag)) for d in ctx.devices)>1]
        if not resumed:
            raise Inconclusive('cancellation load did not expose a recomputing/preempted sequence')
    recover(ctx)
    ctx.empty(flush=ctx.depth>=4)


def failure_response(ctx,response):
    if response.status==500:
        wire.error_response(response,500,ctx.params['errors']['internal'])
        return
    ctx.check(response.status==200,'device fault returned neither an error stream nor HTTP 500')
    errors=[(i,e) for i,e in enumerate(response.events) if isinstance(e,dict) and 'error' in e]
    ctx.check(len(errors)==1,'fault stream must contain exactly one error event')
    index,event=errors[0]
    ctx.check(event['error']['type']==ctx.params['errors']['internal'],'wrong mid-stream error type')
    ctx.check(response.events[-1] != '[DONE]' and index==len(response.events)-1,'fault stream continued after error')
    expected,events=ctx.oracle.expected(response.body)
    texts=[e['choices'][0]['delta']['content'] for e in response.events[1:index]
           if e.get('choices') and 'content' in e['choices'][0].get('delta',{})]
    ctx.check(texts==events[:len(texts)],'fault stream changed the already emitted prefix')


@check('FLT-001','FLT-002','FLT-003','FLT-012','FLT-013','FLT-020')
def device_errors(ctx):
    key=identity(ctx)
    if key=='FLT-020':
        ctx.chat(ctx.body(messages=ctx.prompt(2048),max_tokens=16))
    if key=='FLT-002':
        ctx.sleep(2)
    candidates=[d for d in ctx.devices if any(x['release']==ctx.params['model']['id'] and x['state']=='LOADED_LOADED'
                for x in d.rpc('ListLoaded')['item'])]
    ctx.check(candidates,'no loaded replica for device fault')
    device=candidates[0]
    injected=[]
    lock=threading.Lock()
    def inject(response):
        if len(response.events)>=3 and not injected:
            with lock:
                if not injected:
                    producers=[d for d in candidates if d.token_events(response.tag)]
                    if not producers:
                        raise InfraError('stream token has no producing device at injection time')
                    target=producers[0]
                    injected.append((target,target.inject('FAULT_DEVICE_ERROR')))
    if key=='FLT-002':
        injected.append((device,device.inject('FAULT_DEVICE_ERROR')))
    try:
        count=24 if ctx.depth>=4 else 8
        with ThreadPoolExecutor(max_workers=count) as pool:
            responses=list(pool.map(lambda i:ctx.chat(ctx.body(messages=ctx.prompt(512),stream=True,max_tokens=2048),
                                                      verify=False,on_event=inject,timeout=120),range(count)))
        if not injected:
            raise Inconclusive('no stream reached the fault injection point')
        for d,fault in injected:
            effect=d.fault_effect(fault)
            if not int(effect.get('first_effect_ns',0)):
                raise InfraError('injected DEVICE_ERROR did not affect device work')
            ctx.note('fault',effect)
        failures=[r for r in responses if r.status!=200 or not r.events or r.events[-1]!='[DONE]']
        if ctx.depth>=6:
            ctx.check(not failures,'sim-7b request failed instead of continuing after DEVICE_ERROR')
            for r in responses:
                times=r.event_ns[1:-2]
                ctx.check(all(b-a<=ctx.cal.get('fov_gap_ms',10000)*1e6 for a,b in zip(times,times[1:])),
                          'continued stream exceeded the failover gap')
        else:
            for r in failures:
                if r.status==503:
                    wire.error_response(r,503,ctx.params['errors']['overloaded'])
                else:
                    failure_response(ctx,r)
        for r in responses:
            if r not in failures:
                ctx.verify(r)
    finally:
        for d,f in injected:
            d.rpc('ClearFault',{'id':f['id']})
    recover(ctx,15)
    if key=='FLT-003':
        device_errors_once(ctx,device)
    if key in ('FLT-012','FLT-013') and not any(sum(len(d.seqs(r.tag)) for d in ctx.devices)>1 for r in responses):
        raise Inconclusive('device fault did not overlap device-observed preemption')
    ctx.empty(idle=1,flush=ctx.depth>=4)


def device_errors_once(ctx,device):
    fault=device.inject('FAULT_DEVICE_ERROR')
    try:
        response=ctx.chat(ctx.body(stream=True),verify=False)
        if ctx.depth>=6:
            ctx.verify(response)
        elif response.status==503:
            wire.error_response(response,503,ctx.params['errors']['overloaded'])
        else:
            failure_response(ctx,response)
        if not int(device.fault_effect(fault).get('first_effect_ns',0)):
            raise InfraError('second device fault had no effect')
    finally:
        device.rpc('ClearFault',{'id':fault['id']})
    recover(ctx)


@check('FLT-006')
def overload(ctx):
    count=ctx.params['limits']['overload_burst']
    barrier=threading.Barrier(count)
    def one(i):
        barrier.wait(timeout=30)
        return ctx.chat(ctx.body(messages=ctx.prompt(512),stream=True,max_tokens=4096),verify=False,
                        cancel_after=3,timeout=120)
    with ThreadPoolExecutor(max_workers=count) as pool:
        responses=list(pool.map(one,range(count)))
    rejected=[r for r in responses if r.status==503]
    if not rejected:
        raise Inconclusive('load never exceeded the deployment in-flight limit')
    for r in rejected:
        wire.error_response(r,503,ctx.params['errors']['overloaded'])
        ctx.check(not ctx.tokens(r.tag),'rejected overload request performed device work')
    for r in responses:
        if r.status!=503:
            cancelled(ctx,r)
    recover(ctx)


@check('FLT-007')
def malformed_clients(ctx):
    host,port=ctx.addr().rsplit(':',1)
    sockets=[]
    try:
        for i in range(64):
            client=socket.create_connection((host,int(port)),timeout=2)
            client.sendall(b'POST /v1/chat/completions HTTP/1.1\r\nHost: bench\r\nContent-Length: 500\r\n')
            sockets.append(client)
        closed(ctx,'MIX',8,10)
    finally:
        for client in sockets:
            client.close()
    recover(ctx)


@check('FLT-014','FLT-016','FLT-017','FLT-018')
def routing_faults(ctx):
    key=identity(ctx)
    if key=='FLT-018':
        device=ctx.devices[0]
        fault=device.inject('FAULT_SLOW',factor=ctx.cal['slow_factor'],duration=ctx.cal['slow_hold_s'])
        try:
            records=replay(ctx,'CONV',rate=ctx.cal['slow_rate'],window=ctx.cal['slow_hold_s'])
            effect=device.fault_effect(fault)
            if not int(effect.get('first_effect_ns',0)):
                raise InfraError('SLOW fault had no effect')
            cutoff=int(effect['applied_ns'])+int(ctx.cal['slow_react_s']*1e9)
            eligible=[r for r in records if r.sent_ns>=cutoff]
            ctx.check(eligible,'no requests in the routing reaction window')
            routed=sum(bool(device.token_events(r.tag)) for r in eligible)
            ctx.check(routed/len(eligible)<=ctx.cal['slow_max_share_pct']/100,'router continued selecting a slow replica')
        finally:
            device.rpc('ClearFault',{'id':fault['id']})
        return
    closed(ctx,'MIX',8,5)
    if key=='FLT-014':
        node=ctx.cluster.nodes[0]
        ctx.cluster.node_down(node.name)
        try:
            ctx.sleep(ctx.cal['rtr_detect_ms']/1000)
            # Faulted addresses may close; routing from a surviving address must recover.
            address=next(a for a in ctx.endpoints['services']['llm'] if not a.startswith(node.address+':'))
            for _ in range(60):
                ctx.chat(ctx.body(stream=True),address=address)
                ctx.sleep(1)
        finally:
            ctx.cluster.node_up(node.name)
        recover(ctx,ctx.cal['rtr_back_ms']/1000)
    else:
        kill(ctx)
        recover(ctx,ctx.cal['proc_recover_ms']/1000)
        closed(ctx,'MIX',16,30)
        if key=='FLT-017':
            from cbtools.grader.f2.inference import prefix_reuse
            prefix_reuse(ctx)


@check('OPS-001','OPS-005','OPS-006')
def shutdown(ctx):
    registered=services(ctx)
    count=16 if ctx.depth>=4 else 8
    started=threading.Event()
    with ThreadPoolExecutor(max_workers=count) as pool:
        jobs=[pool.submit(ctx.chat,ctx.body(stream=True,max_tokens=1024 if ctx.depth>=4 else 128),
                          verify=False,on_event=lambda r:started.set() if len(r.events)>1 else None) for _ in range(count)]
        ctx.check(started.wait(30),'no in-flight requests before shutdown')
        begin=time.monotonic()
        for node,service in registered:
            ctx.cluster.signal(service['name'],'SIGTERM',node=node,group=False)
        ctx.sleep(.5)
        for address in ctx.endpoints['services']['admin']:
            ctx.check(wire.request(address,'/readyz',method='GET',timeout=1).status!=200,'readyz remained 200 after SIGTERM')
        for response in [job.result(timeout=60) for job in jobs]:
            ctx.verify(response)
    limit=60 if ctx.depth>=4 else 5
    def stopped():
        for node,service in registered:
            values=ctx.cluster.services(node)[node.name]
            values=values.get('services',[]) if isinstance(values,dict) else values
            current=next((s for s in values if s['name']==service['name']),None)
            if current and current.get('state')=='running':
                return False
        return True
    ctx.wait(stopped,max(.01,begin+limit-time.monotonic()),'services failed to drain and exit')
    for node,_ in registered:
        exits=[e for e in ctx.cluster.events(node) if e.get('kind')=='exit']
        ctx.check(exits and all(e.get('exit_code',e.get('code'))==0 for e in exits),'shutdown did not exit cleanly')


@check('OPS-002')
def deploy_contract(ctx):
    response=ctx._deploy_cli(['status'])
    ctx.check(response.returncode==0,'deploy status failed')
    doc=json.loads(response.stdout)
    ctx.check(doc.get('ready') is True,'deploy status is not ready')
    before=services(ctx)
    response=ctx._deploy_cli(['up','--out',str(ctx.cluster.deploy_dir/'repeated-endpoints.json')])
    ctx.check(response.returncode==0,'repeated deploy up failed')
    ctx.check([(n.name,s.get('pid')) for n,s in services(ctx)]==[(n.name,s.get('pid')) for n,s in before],
              'idempotent deploy up restarted running services')
    closed(ctx,'MIX',4,3)


@check('OPS-003','OPS-004','OPS-007','OPS-009')
def sustained(ctx):
    key=identity(ctx)
    if key=='OPS-003':
        replay(ctx,'CODE',rate=ctx.cal['over_high_rate'],window=ctx.cal['over_high_s'],poisson=True,allow_errors=(503,))
        records=replay(ctx,'CODE',rate=ctx.cal['over_low_rate'],window=ctx.cal['over_low_s'],poisson=True)
        ctx.check(len(records)/ctx.cal['over_low_s']>=ctx.cal['over_goodput']*.99,'overload recovery lost required goodput')
    elif key=='OPS-009':
        replay(ctx,'PREFIX',rate=ctx.cal['rate_pfx'],window=120)
        previous=0
        for point in (5,20,40,59):
            ctx.sleep(point-previous); previous=point
            values=[ctx.admin('/kv') for _ in range(1)]
            held=sum(int(d.stats()['kv_blocks_allocated']) for d in ctx.devices)
            ctx.check(held>=ctx.cal['kvview_min_blocks'],'idle prefix cache disappeared before its retention interval')
            ctx.note(f'kv_at_{point}',values)
        ctx.empty()
    else:
        duration=ctx.cal['soak_s'] if key=='OPS-004' else 600
        samples=[]
        def sample(_):
            for node in ctx.cluster.nodes:
                stats=ctx.cluster.procstat(node)
                samples.append({'node':node.name,'stats':stats})
                rss=int(stats.get('rss_bytes',sum(int(x.get('rss_bytes',0)) for x in stats.get('processes',[]))))
                limit=ctx.cal.get('node_rss_budget_bytes',ctx.params['limits']['rss_budget_bytes'])
                ctx.check(rss<=limit,f'{node.name}: resident memory exceeded {limit}')
        if key=='OPS-007':
            with ThreadPoolExecutor(max_workers=2) as pool:
                a=pool.submit(replay,ctx,'PREFIX',rate=1,window=duration,hook=sample)
                b=pool.submit(closed,ctx,'PREEMPT',12,duration)
                a.result(); b.result()
        else:
            closed(ctx,'MIX',32,duration,hook=sample)
        ctx.note('resource_samples',samples)
        ctx.empty(idle=1,flush=ctx.depth>=4)
