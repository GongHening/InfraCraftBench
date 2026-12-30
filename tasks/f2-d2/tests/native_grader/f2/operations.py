"""Cancellation, fault injection, shutdown, recovery and resource checks."""
from concurrent.futures import ThreadPoolExecutor
import json
import queue
import socket
import subprocess
import threading
import time
import uuid

from native_grader import results
from native_grader.context import InfraError, Inconclusive, TestFailure
from native_grader.f2.registry import check
from native_grader.f2 import wire
from native_grader.f2.workloads import Workloads, closed, replay
from cbtools.runtime.namespace import SignalTargetGone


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


def survived(ctx,since_ms):
    """No service exited or was restarted while the scenario ran."""
    ended=[e for node in ctx.cluster.nodes for e in ctx.cluster.events(node)
           if e.get('kind') in ('exit','restart') and e['time_ms']>=since_ms]
    ctx.check(not ended,f'a service exited or was restarted during the test: {ended[:1]}')


def kill(ctx,node=None):
    choices=[(n,s) for n,s in services(ctx) if node is None or n.name==node]
    n,s=ctx.rng.choice(choices)
    event=ctx.cluster.signal(s['name'],'KILL',node=n,group=False)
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
        sampled=time.monotonic_ns()   # before the call: a slow answer must not make an early sample late
        stats=ctx.tag_stats(r.tag)
        if stats['seqs_open']==0 and stats['table_blocks']==0:
            break
        ctx.check(sampled<=end,'cancelled request retained a sequence/table beyond 1000ms')
        time.sleep(.02)
    initial=len(ctx.tokens(r.tag))
    ctx.sleep(.2)
    ctx.check(len(ctx.tokens(r.tag))==initial,'cancelled request kept generating tokens')


def disconnect_before_first_event(ctx):
    """Keep long requests on the device while a third client sends its body and closes."""
    for i in range(32):
        body=ctx.body(messages=ctx.prompt(7800,prefix=f'Queued probe {i}:'),stream=True,max_tokens=392)
        expected,_=ctx.oracle.expected(body)
        if expected['completion_tokens']==392:
            break
    else:
        raise InfraError('could not construct a sustained stream for the queued disconnect')
    tag=f'cb-{ctx.seed:x}-queued-{uuid.uuid4().hex}'
    address=ctx.addr()
    host,port=address.rsplit(':',1)
    header=ctx.params['headers']['request_id']
    payload=json.dumps(body).encode()
    request=(f'POST /v1/chat/completions HTTP/1.1\r\nHost: {address}\r\n'
             f'{header}: {tag}\r\nContent-Type: application/json\r\n'
             f'Content-Length: {len(payload)}\r\n\r\n').encode()+payload
    started=[threading.Event() for _ in range(2)]
    with ThreadPoolExecutor(max_workers=len(started)) as pool:
        active=[pool.submit(ctx.chat,body,address=address,verify=False,timeout=60,
                           on_event=lambda r, event=event: event.set() if len(r.events)>1 else None)
                for event in started]
        if not all(event.wait(15) for event in started):
            for job in active:
                if job.done():
                    ctx.verify(job.result())
            raise Inconclusive('background load did not enter streaming before the disconnect')
        with socket.create_connection((host,int(port)),timeout=5) as client:
            client.sendall(request)
            deadline=time.monotonic()+1
            while time.monotonic()<deadline and all(not job.done() for job in active):
                counters=ctx.tag_stats(tag)
                if counters['tokens_produced']:
                    raise Inconclusive('the disconnect probe emitted a token before it could be closed')
                seqs_open=counters['seqs_open']
                queue_depth=ctx.metric('queue_depth') if not seqs_open else None
                if seqs_open or queue_depth>0:
                    break
                time.sleep(.005)
            else:
                raise Inconclusive('no independent evidence that the disconnect probe reached the queue or prefill')
            client.shutdown(socket.SHUT_RDWR)
        disconnected=time.monotonic_ns()
        ctx.note('early_disconnect',{'tag':tag,'closed_ns':disconnected,
                                    'seqs_open_at_observation':seqs_open,'queue_depth':queue_depth})
        for job in active:
            ctx.verify(job.result())
    recover(ctx)
    ctx.sleep(1)
    cutoff=disconnected+1_000_000_000
    ctx.check(not any(token['produced_ns']>cutoff for token in ctx.tokens(tag)),
              'request disconnected before its first event generated a token after 1000 ms')
    ctx.check(ctx.tag_stats(tag)['seqs_open']==0,
              'request disconnected before its first event retained a sequence')


@check('FLT-004','FLT-005','FLT-008','FLT-009','FLT-010','FLT-011','FLT-021')
def cancellation(ctx):
    key=identity(ctx)
    if ctx.depth==2 and key=='FLT-005' and ctx.run_index==0:
        disconnect_before_first_event(ctx)
    count=24 if ctx.depth>=4 else 8
    if key in ('FLT-011','FLT-021'):
        count=64
    load=Workloads(ctx)
    name='PREEMPT' if ctx.depth>=3 else 'MIX'
    bodies=[]
    next_sample=0
    for i in range(count):
        cancel_at=2 if key=='FLT-004' else 2+i%16
        for _ in range(32):
            body=load.sample(name,next_sample)[0]
            next_sample+=1
            maximum=body.get('max_tokens',ctx.params['limits']['max_tokens_default'])
            body={**body,'stream':True,'max_tokens':max(128,maximum)}
            if key=='FLT-005':
                if body.get('temperature',0)>0 and 'seed' not in body:
                    body['seed']=ctx.rng.randrange(-(2**63),2**63)
                expected,_=ctx.oracle.expected({**body,'max_tokens':cancel_at})
                # The role is the first event. A request must still be active at the selected content event.
                if expected['completion_tokens']<cancel_at:
                    continue
            bodies.append((body,cancel_at))
            break
        else:
            raise Inconclusive(f'could not construct a stream that reaches staged cancellation {cancel_at}')
    if key=='FLT-021':
        prefix=ctx.prompt(1024)[0]['content']
        bodies=[({**body,'messages':ctx.prompt(1536,prefix=prefix)},cancel_at) for body,cancel_at in bodies]
    barrier=threading.Barrier(count)
    def send(i):
        barrier.wait(timeout=10)
        body,cancel_at=bodies[i]
        return ctx.chat(body,verify=False,cancel_after=cancel_at,timeout=600)
    with ThreadPoolExecutor(max_workers=count) as pool:
        results=list(pool.map(send,range(count)))
    for r in results:
        cancelled(ctx,r)
    if key in ('FLT-008','FLT-009','FLT-010'):
        resumed=[r for r in results if sum(len(d.seqs(r.tag)) for d in ctx.devices)>1]
        if not resumed:
            raise Inconclusive('cancellation load did not expose a recomputing/preempted sequence')
    recover(ctx)
    ctx.empty()


def failure_response(ctx,response):
    """Check a request that a device fault ended; return how many token events it had carried."""
    if response.status==500:
        wire.error_response(response,500,ctx.params['errors']['internal'])
        return 0
    ctx.check(response.status==200,'device fault returned neither an error stream nor HTTP 500')
    errors=[(i,e) for i,e in enumerate(response.events) if isinstance(e,dict) and 'error' in e]
    ctx.check(len(errors)==1,'fault stream must contain exactly one error event')
    index,event=errors[0]
    ctx.check(isinstance(event['error'],dict) and event['error'].get('type')==ctx.params['errors']['internal'],
              'wrong mid-stream error type')
    ctx.check(response.events[-1] != '[DONE]' and index==len(response.events)-1,'fault stream continued after error')
    expected,events=ctx.oracle.expected(response.body)
    texts=[e['choices'][0]['delta']['content'] for e in response.events[1:index]
           if e.get('choices') and 'content' in e['choices'][0].get('delta',{})]
    ctx.check(texts==events[:len(texts)],'fault stream changed the already emitted prefix')
    return len(texts)


def verify_after_fault_deadline(ctx,applied_ns):
    remaining=(applied_ns+30_000_000_000-time.monotonic_ns())/1e9
    ctx.sleep(max(0,remaining))
    ctx.chat(ctx.body(stream=True,max_tokens=8))


def prefill_fault(ctx,device):
    """Fault a device Step before the tested request has produced its first token."""
    # A completed larger request lets implementations that retain a block reserve
    # exercise its invalidation during the following, smaller prefill.
    ctx.chat(ctx.body(messages=ctx.prompt(6000),max_tokens=8))
    header=ctx.params['headers']['request_id']
    tag=f'cb-{ctx.seed:x}-prefill-{uuid.uuid4().hex}'
    body=ctx.body(messages=ctx.prompt(2048),stream=True,max_tokens=192)
    before=device.rpc('GetAdminStats')
    fault=None
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(ctx.chat,body,headers=[(header,tag)],verify=False,timeout=60)
        try:
            deadline=time.monotonic()+15
            while not future.done() and time.monotonic()<deadline:
                stats=device.stats()
                if stats.get('step_in_flight'):
                    fault=device.inject('FAULT_DEVICE_ERROR')
                    break
                time.sleep(.002)
            response=future.result()
            if fault is None:
                ctx.verify(response)
                raise InfraError('could not inject a fault while the prefill Step was in flight')
            effect=device.fault_effect(fault)
            applied=int(effect.get('applied_ns',0))
            after=device.rpc('GetAdminStats')
            if (not applied or int(after.get('ops_aborted_fault',0))<=int(before.get('ops_aborted_fault',0))
                    or not device.seqs(tag)
                    or any(token['produced_ns']<applied for token in device.token_events(tag))):
                raise InfraError('device evidence did not establish a Step aborted before the first token')
            ctx.note('prefill_fault',{'fault':effect,'ops_aborted_fault_before':before.get('ops_aborted_fault',0),
                                     'ops_aborted_fault_after':after['ops_aborted_fault'],
                                     'warmup_blocks':before['device'].get('kv_blocks_allocated',0)})
            if response.status==200 and response.events and response.events[-1]=='[DONE]':
                ctx.verify(response)
            else:
                failure_response(ctx,response)
        finally:
            if fault is not None:
                device.rpc('ClearFault',{'id':fault['id']})
    verify_after_fault_deadline(ctx,applied)
    ctx.empty(idle=1)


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
    if ctx.depth==2 and key=='FLT-001' and ctx.run_index==0:
        prefill_fault(ctx,device)
        return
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
            for r in responses:
                ctx.verify(r)
            raise Inconclusive('no stream reached the fault injection point')
        for d,fault in injected:
            effect=d.fault_effect(fault)
            if not int(effect.get('applied_ns',0)):
                raise InfraError('device did not apply the injected DEVICE_ERROR')
            # FLT-002 faults an idle device. An engine that sees FAULTED in GetStats
            # can Reset before any request reaches the device's error path.
            if key != 'FLT-002' and not int(effect.get('first_effect_ns',0)):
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
                    # 100 ms: the request had certainly arrived before the fault, so it is not a new one.
                    ctx.check(ctx.depth>2 or key=='FLT-002' or r.body_sent_ns+1e8>=int(injected[0][1]['applied_ns']),
                              'a request in flight at the DEVICE_ERROR was answered with 503')
                    wire.error_response(r,503,ctx.params['errors']['overloaded'])
                else:
                    carried=failure_response(ctx,r)
                    ctx.check(ctx.depth>2 or key!='FLT-002' or carried==0,
                              'a request sent after the DEVICE_ERROR failed after its first token event')
        for r in responses:
            if r not in failures:
                ctx.verify(r)
    finally:
        for d,f in injected:
            d.rpc('ClearFault',{'id':f['id']})
    recover(ctx,15)
    if key=='FLT-003':
        if ctx.depth==2:
            ctx.chat(ctx.body(messages=ctx.prompt(6000),max_tokens=8))
        elapsed = (time.monotonic_ns() - int(injected[0][1]['applied_ns'])) / 1e9
        ctx.sleep(max(0, 60 - elapsed))
        device_errors_once(ctx,device)
    if key in ('FLT-012','FLT-013') and not any(sum(len(d.seqs(r.tag)) for d in ctx.devices)>1 for r in responses):
        raise Inconclusive('device fault did not overlap device-observed preemption')
    ctx.empty(idle=1)


def device_errors_once(ctx,device):
    fault=device.inject('FAULT_DEVICE_ERROR')
    try:
        if ctx.depth==2:
            applied=int(fault.get('applied_ns',0))
            if not applied:
                raise InfraError('device did not apply the second DEVICE_ERROR')
            ctx.note('second_fault',fault)
            verify_after_fault_deadline(ctx,applied)
        else:
            response=ctx.chat(ctx.body(stream=True),verify=False)
            if ctx.depth>=6 or (response.status==200 and response.events and response.events[-1]=='[DONE]'):
                ctx.verify(response)
            elif response.status==503:
                wire.error_response(response,503,ctx.params['errors']['overloaded'])
            else:
                failure_response(ctx,response)
        effect=device.fault_effect(fault)
        if not int(effect.get('applied_ns',0)):
            raise InfraError('device did not apply the second DEVICE_ERROR')
        ctx.note('second_fault',effect)
    finally:
        device.rpc('ClearFault',{'id':fault['id']})
    recover(ctx)


@check('FLT-006')
def overload(ctx):
    limits=ctx.params['limits']
    limit=limits['max_in_flight']
    overflow=min(8,limits['overload_burst']-limit)
    if overflow<=0:
        raise InfraError('the configured burst cannot exceed the in-flight limit')
    for i in range(32):
        body=ctx.body(messages=ctx.prompt(224,prefix=f'Overload probe {i}:'),stream=True,max_tokens=256)
        expected,_=ctx.oracle.expected(body)
        if expected['prompt_tokens']<=256 and expected['completion_tokens']==256:
            break
    else:
        raise InfraError('could not construct a sustained stream within the overload workload limits')
    address=ctx.addr()
    initial_sends=queue.Queue()
    with ThreadPoolExecutor(max_workers=limit+overflow) as pool:
        initial=[pool.submit(ctx.chat,body,verify=False,address=address,on_sent=initial_sends.put,
                             timeout=120) for _ in range(limit)]
        try:
            last_sent=max(initial_sends.get(timeout=10) for _ in initial)
        except queue.Empty as exc:
            raise InfraError('overload driver did not send the first wave') from exc
        time.sleep(max(0,(last_sent+1_000_000_000-time.monotonic_ns())/1e9))
        excess_sends=[[] for _ in range(overflow)]
        excess=[pool.submit(ctx.chat,body,verify=False,address=address,on_sent=sent.append,
                            timeout=120) for sent in excess_sends]
        initial_results=[f.result() for f in initial]
        excess_results=[f.result() for f in excess]
    open_until=min(r.ended_ns for r in initial_results)
    for response in initial_results:
        ctx.verify(response,provenance=False)
    eligible=[(response,sent[0]) for response,sent in zip(excess_results,excess_sends)
              if sent and sent[0]+100_000_000<open_until]
    ctx.note('overload',{'below_limit':limit,'at_limit':len(eligible)})
    if not eligible:
        raise Inconclusive('the first wave did not stay open through any excess request admission deadline')
    for response,sent in eligible:
        wire.error_response(response,503,ctx.params['errors']['overloaded'])
        ctx.check(response.header_ns-sent<=100_000_000,'overload rejection exceeded 100 ms')
        ctx.check(not ctx.tokens(response.tag),'rejected overload request performed device work')
    recover(ctx)


@check('FLT-007')
def malformed_clients(ctx):
    address=ctx.addr()
    host,port=address.rsplit(':',1)
    header=ctx.params['headers']['request_id']
    def head(i,length):
        return (f'POST /v1/chat/completions HTTP/1.1\r\nHost: {address}\r\n{header}: cb-{ctx.seed:x}-malformed-{i}\r\n'
                f'Content-Type: application/json\r\nContent-Length: {length}\r\n').encode()
    body=json.dumps(ctx.body()).encode()
    truncated=body[:-10]
    sockets=[]
    try:
        for i in range(64):
            payload=[head(i,500),                                              # the header block does not end
                     head(i,len(body))+b'\r\n'+truncated,                      # the body does not end
                     ctx.rng.randbytes(256)+b'\r\n\r\n',
                     head(i,len(truncated))+b'\r\n'+truncated][i%4]            # a complete request, invalid JSON
            client=socket.create_connection((host,int(port)),timeout=2)
            sockets.append(client)
            client.sendall(payload)
        closed(ctx,'MIX',8,10)
        for client in sockets[3::4]:
            client.settimeout(5)
            answer=b''
            while b'\r\n' not in answer:
                data=client.recv(4096)
                ctx.check(data,'a request with truncated JSON got no response')
                answer+=data
            ctx.check(answer.split(None,2)[1:2]==[b'400'],f'a request with truncated JSON got {answer[:40]!r}')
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
            from native_grader.f2.inference import prefix_reuse
            prefix_reuse(ctx)


@check('OPS-001','OPS-005','OPS-006')
def shutdown(ctx):
    registered=services(ctx)
    count=16 if ctx.depth>=4 else 8
    started,sent=threading.Event(),threading.Semaphore(0)
    with ThreadPoolExecutor(max_workers=count) as pool:
        jobs=[pool.submit(ctx.chat,ctx.body(stream=True,max_tokens=1024 if ctx.depth>=4 else 128),
                          verify=False,on_sent=lambda _:sent.release(),
                          on_event=lambda r:started.set() if len(r.events)>1 else None) for _ in range(count)]
        ctx.check(started.wait(30),'no in-flight requests before shutdown')
        # Only requests that the server had accepted before the SIGTERM must be served.
        ctx.check(all(sent.acquire(timeout=30) for _ in jobs),'a request before the shutdown could not be sent')
        time.sleep(.1)
        begin=time.monotonic()
        for node,service in registered:
            try:
                ctx.cluster.signal(service['name'],'TERM',node=node,group=True)
            except SignalTargetGone as exc:
                raise TestFailure(f'service {service["name"]} was not running at the shutdown') from exc
        ctx.sleep(.5)
        for address in ctx.endpoints['services']['admin']:
            ctx.check(wire.request(address,'/readyz',method='GET',timeout=1).status!=200,'readyz remained 200 after SIGTERM')
        if ctx.depth==2:
            late=ctx.chat(ctx.body(stream=True,max_tokens=1),verify=False,timeout=10)
            ctx.check(late.status!=200,'a new request was answered with 200 more than 500 ms after SIGTERM')
        for response in [job.result(timeout=60) for job in jobs]:
            ctx.verify(response)
    limit=60
    def stopped():
        for node,service in registered:
            values=ctx.cluster.services(node)[node.name]
            values=values.get('services',[]) if isinstance(values,dict) else values
            current=next((s for s in values if s['name']==service['name']),None)
            if current and current.get('state')=='running':
                return False
        return True
    ctx.wait(stopped,max(.01,begin+limit-time.monotonic()),'services failed to drain and exit')
    for node,service in registered:
        exits=[e for e in ctx.cluster.events(node)
               if e.get('kind')=='exit' and e.get('service')==service['name'] and e.get('pid')==service['pid']]
        ctx.check(exits and exits[-1].get('detail')=='exit_code=0','shutdown did not exit cleanly')


@check('OPS-002')
def deploy_contract(ctx):
    if ctx.depth==2:
        ctx.check(ctx.first_deploy_error is None,f'the first deployment failed: {ctx.first_deploy_error}')
        ctx.check((ctx.cluster.app_dir/'selftest.sh').is_file(),'selftest.sh is missing')
        _,error=results.load_status(ctx.cluster.app_dir/'STATUS.yaml',ctx.pkg/'task/interfaces/status.schema.json')
        ctx.check(error is None,error)
    def cli(command):
        try:
            return ctx._deploy_cli([command])
        except subprocess.TimeoutExpired as exc:
            raise TestFailure(f'deploy.sh {command} exceeded {exc.timeout:.0f} s') from exc
    response=cli('status')
    ctx.check(response.returncode==0,'deploy status failed')
    try:
        doc=json.loads(response.stdout)
    except (ValueError,RecursionError) as exc:
        raise TestFailure(f'deploy status printed no JSON: {exc}') from exc
    ctx.check(isinstance(doc,dict) and doc.get('ready') is True,'deploy status is not ready')
    closed(ctx,'MIX',4,3)
    for _ in range(2):
        response=cli('down')
        ctx.check(response.returncode==0,'deploy down failed')
        for node in ctx.cluster.nodes:
            registered = ctx.cluster.services(node)[node.name]
            ctx.check(all(s['state'] != 'running' for s in registered),'deploy down left a service running')
    ctx.check(cli('status').returncode!=0,'deploy status reported ready after down')
    ctx.redeploy()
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
        ctx.empty(idle=1)
