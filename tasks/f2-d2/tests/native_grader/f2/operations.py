"""Cancellation, fault injection, shutdown, recovery and resource checks."""
from concurrent.futures import ThreadPoolExecutor, wait
import itertools
import json
import queue
import socket
import subprocess
import threading
import time
import uuid

from native_grader import results
from native_grader.context import InfraError, Inconclusive, TestFailure
from native_grader.f2.inference import accounts, holding, lasting, reconcile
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
    event=ctx.cluster.signal(s['name'],'SIGKILL',node=n,group=False)
    ctx.note('killed',{'node':n.name,'service':s['name'],'event':event})
    return n,s


def recover(ctx,seconds=15,*,ended_ns=None):
    """Time the whole response against both the probe and the incident deadlines."""
    start=time.monotonic_ns() if ended_ns is None else ended_ns
    deadline=start+int(seconds*1e9)
    attempts=[]
    ctx.note('recovery',{'affected_ended_ns':start,'deadline_ns':deadline,'attempts':attempts})
    while (now:=time.monotonic_ns())<deadline:
        until=min(deadline,now+2_000_000_000)
        last=ctx.chat(ctx.body(stream=True,max_tokens=8),verify=False,timeout=(until-now)/1e9,deadline_ns=until)
        attempts.append({'tag':last.tag,'sent_ns':last.sent_ns,'ended_ns':last.ended_ns,'deadline_ns':until})
        if (last.status==200 and not last.error and not last.cancelled and last.events and last.events[-1]=='[DONE]'
                and start<=now<=last.sent_ns<=last.ended_ns<=until):
            ctx.verify(last)
            return
        time.sleep(min(.1,max(0,(deadline-time.monotonic_ns())/1e9)))
    raise TestFailure(f'no successful inference within {seconds}s of the last affected request ({len(attempts)} probes)')


def head(ctx,address,tag,length):
    """The request line and the header lines of a chat completion request, without the empty line that ends them."""
    return (f'POST /v1/chat/completions HTTP/1.1\r\nHost: {address}\r\n{ctx.params["headers"]["request_id"]}: {tag}\r\n'
            f'Content-Type: application/json\r\nContent-Length: {length}\r\n').encode()


class Client:
    """A chat completion request over a plain connection: the check decides whether the response is read and when the client leaves."""

    def __init__(self,ctx,body,*,receive_buffer=None):
        address=ctx.addr()
        host,port=address.rsplit(':',1)
        payload=json.dumps(body).encode()
        self.tag,self.ended_ns=f'cb-{ctx.seed:x}-{uuid.uuid4().hex}',0
        self.connection=socket.socket()
        if receive_buffer:
            self.connection.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,receive_buffer)
        self.connection.settimeout(10)
        self.connection.connect((host,int(port)))
        self.connection.sendall(head(ctx,address,self.tag,len(payload))+b'\r\n'+payload)
        self.sent_ns=time.monotonic_ns()

    def answer(self):
        """The first bytes of the response: None while it has not begun, b'' if the server closed the connection instead."""
        self.connection.setblocking(False)
        try:
            return self.connection.recv(64,socket.MSG_PEEK)
        except BlockingIOError:
            return None

    def leave(self):
        """Close the connection, whatever has arrived."""
        if self.ended_ns:
            return
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass   # the server has closed the connection
        self.connection.close()
        self.ended_ns=time.monotonic_ns()


def no_open_sequences(ctx,clients):
    """Take a live snapshot one second after a client or group of clients leaves."""
    device,=ctx.devices
    tags=[client.tag for client in clients]
    time.sleep(max(0,(max(client.ended_ns for client in clients)+1_000_000_000-time.monotonic_ns())/1e9))
    held=[row['tag'] for row in device.rpc('GetTagStats',{'tag':tags})['tag'] if int(row['seqs_open'])]
    ctx.check(not held,f'{len(held)} of {len(tags)} requests held a sequence 1000 ms after their client had left')


def gone(ctx,clients):
    """Check each client's sequence and token deadlines and return the tokens by tag."""
    no_open_sequences(ctx,clients)
    device,=ctx.devices
    tags=[client.tag for client in clients]
    produced=device.productions(tags)
    deadlines={client.tag:client.ended_ns+1_000_000_000 for client in clients}
    # productions() also seals the sequence records. A fault or Reset closes
    # sequences without a CloseSeq record, so keep the live snapshot above.
    retained={seq['tag'] for seq in device.sequences.values() if seq['tag'] in deadlines
              and (seq['opened']>=deadlines[seq['tag']] or (seq['closed'] or 0)>deadlines[seq['tag']])}
    ctx.check(not retained,f'{len(retained)} requests held a sequence beyond their own 1000 ms deadline')
    late=[tag for tag in tags if any(token['produced_ns']>deadlines[tag] for token in produced[tag])]
    ctx.check(not late,f'{len(late)} of {len(tags)} requests got a token later than 1000 ms after their client had left')
    return produced


@check('FLT-004','FLT-005')
def disconnects(ctx):
    """FLT-004: all eight clients of a batch leave at the second event. FLT-005: the first client leaves in the middle of its
    prefill and eight more leave one after the other, while the streams next to them go on."""
    stages,early,staying=[2]*8,[],[]
    if identity(ctx)=='FLT-005':
        stages=range(2,10)
        staying=[lasting(ctx,512,stream=True,max_tokens=512) for _ in range(4)]
    load,samples,leaving=Workloads(ctx),itertools.count(),[]
    for stage in stages:
        for _ in range(32):
            body={**load.sample('MIX',next(samples))[0],'stream':True}
            body['max_tokens']=max(128,body.get('max_tokens',ctx.params['limits']['max_tokens_default']))
            if body['temperature']>0:
                body.setdefault('seed',ctx.rng.randrange(-(2**63),2**63))
            # The role event is the first one, so a generation of `stage` tokens still runs at the event with that number.
            if ctx.oracle.expected({**body,'max_tokens':stage})[0]['completion_tokens']==stage:
                break
        else:
            raise InfraError(f'WL-F2-MIX gave no stream of {stage} tokens')
        leaving.append((body,stage))
    if staying:
        early.append(Client(ctx,ctx.body(messages=ctx.prompt(7800),stream=True,max_tokens=392)))
        time.sleep(.1)   # the prefill takes more than 500 ms
        early[0].leave()
    barrier=threading.Barrier(len(leaving)+len(staying))
    def send(body,cancel_after=None):
        barrier.wait(timeout=10)
        response=ctx.chat(body,verify=False,cancel_after=cancel_after)
        if staying and response.cancelled:
            no_open_sequences(ctx,[response])
        return response
    with ThreadPoolExecutor(max_workers=barrier.parties+len(early)) as pool:
        snapshots=[pool.submit(no_open_sequences,ctx,[client]) for client in early]
        neighbours=[pool.submit(send,body) for body in staying]
        left=[job.result() for job in [pool.submit(send,*case) for case in leaving]]
        for response in left:
            ctx.check(response.cancelled,f'a stream ended before its client left: {response.status} {response.error or ""}')
        for job in snapshots:
            job.result()
        if not staying:
            no_open_sequences(ctx,left)
        stayed=[job.result() for job in neighbours]
    recover(ctx,ended_ns=max(r.ended_ns for r in early+left+stayed))
    for response in stayed:
        ctx.verify(response)
    gone(ctx,early+left)   # none of them came back when the device had room again
    ctx.empty()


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


@check('FLT-008','FLT-009','FLT-010','FLT-011','FLT-021')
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


def device_error(ctx,device):
    """Inject a DEVICE_ERROR, which applies at once, and return the device's record of it."""
    fault=device.inject('FAULT_DEVICE_ERROR')
    if not int(fault.get('applied_ns',0)):
        raise InfraError('the device did not apply the DEVICE_ERROR')
    ctx.faults.append(int(fault['applied_ns']))
    ctx.note(f'fault_{len(ctx.faults)}',fault)
    return fault


def since(fault,seconds):
    """Sleep until so many seconds after a DEVICE_ERROR."""
    time.sleep(max(0,int(fault['applied_ns'])/1e9+seconds-time.monotonic()))


def await_stream(ctx,reached,jobs):
    """Wait until a stream has got as far as the fault needs it. If all responses end before, one of them must be wrong."""
    while not reached.wait(.1):
        if all(job.done() for job in jobs):
            for job in jobs:
                ctx.verify(job.result())
            raise InfraError('no stream got as far as the fault needs it')


def continued(ctx,responses,fault):
    """Judge requests that were in flight at a DEVICE_ERROR: all succeed, and a stream that had begun soon goes on."""
    applied,pauses,lengths=int(fault['applied_ns']),[],[]
    for response in responses:
        if response.body_sent_ns+100_000_000>applied:
            raise InfraError('a request had perhaps not reached the server at the fault')
        ctx.verify(response)
        if not response.body.get('stream') or response.event_ns[1]>applied:
            continue
        first={}
        for token in ctx.tokens(response.tag):
            first[token['position']]=min(token['produced_ns'],first.get(token['position'],token['produced_ns']))
        known=sum(at<=applied for at in first.values())
        if known<response.expected['completion_tokens']:
            pauses.append((response.event_ns[known+1]-applied)/1e6)
            lengths.append(known)
    if not pauses:
        raise InfraError('no stream was interrupted by the fault')
    ctx.note('pauses_ms',pauses)
    ctx.note('tokens_at_fault',lengths)
    ctx.check(max(pauses)<=ctx.cal['resume_ms'],f'a stream went on {max(pauses):.0f} ms after the DEVICE_ERROR')


@check('FLT-001')
def prefill_fault(ctx):
    """A DEVICE_ERROR aborts the prefill of the only request, which has no token yet; the request succeeds all the same."""
    device,=ctx.devices
    # An engine may keep the blocks of this request in a reserve, which the fault makes worthless.
    ctx.chat(ctx.body(messages=ctx.prompt(7800),max_tokens=8))
    body=ctx.body(messages=ctx.prompt(6000,prefix='interrupted: '),stream=True,max_tokens=192)
    fault,sent=None,threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        job=pool.submit(ctx.chat,body,verify=False,on_sent=lambda _:sent.set())
        sent.wait(10)
        time.sleep(.1)   # from now on the request counts as in flight; the prefill of 6000 tokens takes more than 400 ms
        while fault is None and not job.done():
            if device.stats()['step_in_flight']:
                fault=device_error(ctx,device)
        response=job.result()
    ctx.verify(response)
    # The reply to the injection has first_effect_ns if the fault aborted a Step.
    if (fault is None or not int(fault['first_effect_ns'])
            or any(token['produced_ns']<int(fault['applied_ns']) for token in ctx.tokens(response.tag))):
        raise InfraError('the fault did not abort a Step before the first token')
    since(fault,30)
    ctx.chat(ctx.body(stream=True,max_tokens=8))
    ctx.empty()


@check('FLT-002')
def idle_fault(ctx):
    """A DEVICE_ERROR hits the idle device and eight streams follow it at once: each succeeds or ends before its first token."""
    device,=ctx.devices
    bodies=[ctx.body(messages=ctx.prompt(512,prefix=f'{i}: '),stream=True,max_tokens=256) for i in range(8)]
    ctx.sleep(2)
    device_error(ctx,device)
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        responses=list(pool.map(lambda body:ctx.chat(body,verify=False),bodies))
    recover(ctx,ended_ns=max(r.ended_ns for r in responses))
    for response in responses:
        if response.status==503:
            wire.error_response(response,503,ctx.params['errors']['overloaded'])
        elif response.status==200 and response.events and response.events[-1]=='[DONE]':
            ctx.verify(response)
        else:
            ctx.check(failure_response(ctx,response)==0,'a request sent after the DEVICE_ERROR failed after its first token event')
    ctx.empty(idle=1)


@check('FLT-003')
def interrupted_batch(ctx):
    """A DEVICE_ERROR interrupts eight streams that fill most of the device, and a second one hits the idle device."""
    device,=ctx.devices
    bodies=[lasting(ctx,512,stream=True,max_tokens=2048,temperature=i%2,seed=i) for i in range(8)]
    begun=threading.Event()
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        jobs=[pool.submit(ctx.chat,body,verify=False,on_event=lambda r:begun.set() if len(r.events)>2 else None) for body in bodies]
        await_stream(ctx,begun,jobs)
        time.sleep(.2)
        fault=device_error(ctx,device)
        responses=[job.result() for job in jobs]
    continued(ctx,responses,fault)
    since(fault,30)
    ctx.chat(ctx.body(messages=ctx.prompt(6000),max_tokens=8))   # needs blocks that an engine may still count as taken
    since(fault,60)
    fault=device_error(ctx,device)
    since(fault,30)
    ctx.chat(ctx.body(stream=True,max_tokens=8))
    ctx.empty()


@check('FLT-022')
def generations_go_on(ctx):
    """A DEVICE_ERROR interrupts long answers after 800 tokens. All of them go on where they were, with the text that was held
    back, a request that waits is served after them, and the one whose client leaves at this moment does not come back."""
    device,=ctx.devices
    long=dict(prompt_tokens=2000,max_tokens=1200)   # six of them and the waiting request need 1235 of the 1344 blocks
    seed=lambda:ctx.rng.randrange(2**63)
    # The fault comes about 15 tokens after token 800 of the first one. That one and the second one hold text back then; the
    # third one does so a little later, for a slow host.
    bodies=[holding(ctx,808,**long,stream=True,temperature=1,seed=seed()),
            holding(ctx,808,**long,temperature=.7,seed=seed()),
            holding(ctx,828,**long,stream=True,temperature=1.5,seed=seed()),
            lasting(ctx,**long,stream=True,stream_options={'include_usage':True}),
            ctx.body(messages=ctx.prompt(2000,prefix='without a seed: '),stream=True,temperature=1,max_tokens=1200)]
    abandoned,waiting=lasting(ctx,**long,stream=True),lasting(ctx,300,max_tokens=256,stream=True)
    before=accounts(ctx)
    begun,reached,sent=threading.Event(),threading.Event(),threading.Event()
    completed=[]
    with ThreadPoolExecutor(max_workers=8) as pool:
        # The long requests arrive while this one runs, so an engine with static batches takes all of them into one.
        opening=pool.submit(ctx.chat,ctx.body(stream=True,max_tokens=128),verify=False,
                            on_event=lambda r:begun.set() if len(r.events)>1 else None)
        await_stream(ctx,begun,[opening])
        jobs=[pool.submit(ctx.chat,bodies[0],verify=False,on_event=lambda r:reached.set() if len(r.events)>800 else None),
              *(pool.submit(ctx.chat,body,verify=False) for body in bodies[1:])]
        def target():
            interrupt=wire.Interrupt()
            sent.clear()
            job=pool.submit(ctx.chat,abandoned,verify=False,interrupt=interrupt,on_sent=lambda _:sent.set())
            ctx.check(sent.wait(10),'the stream for cancellation could not be sent')
            return job,interrupt
        victim,interrupt=target()
        try:
            await_stream(ctx,reached,jobs)
            sent.clear()
            jobs.append(pool.submit(ctx.chat,waiting,verify=False,on_sent=lambda _:sent.set()))
            ctx.check(sent.wait(10),'a request could not be sent')
            time.sleep(.2)
            # The scheduler may have served this client first. Count its full
            # response and leave a fresh request outstanding for cancellation.
            if victim.done():
                completed.append(victim.result())
                victim,interrupt=target()
                time.sleep(.1)
            fault=device_error(ctx,device)
        finally:
            interrupt.close()
        client=victim.result()
        if not client.cancelled:
            ctx.verify(client)
            raise InfraError('the cancellation target finished while the device fault was applied')
        produced=gone(ctx,[client])[client.tag]
        positions={event['position'] for event in produced if event['produced_ns']<=client.ended_ns}
        if (client.events and client.events[-1]=='[DONE]') or len(positions)>=abandoned['max_tokens']:
            raise InfraError('the device finished the target generation at the cancellation boundary')
        responses=[job.result() for job in jobs]
    continued(ctx,responses,fault)
    gone(ctx,[client])
    ctx.verify(opening.result())
    for response in completed:
        ctx.verify(response)
    observed=[opening.result(),*responses,*completed]
    if client.status:
        observed.append(client)
    reconcile(ctx,before,observed,unseen=int(not client.status))
    ctx.empty()


@check('FLT-012','FLT-013','FLT-020')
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


def full_house(ctx,bodies,*,probe_recovery=False):
    """Fill the in-flight limit and send eight requests more: all requests up to the limit succeed, the others are turned away."""
    limit=ctx.params['limits']['max_in_flight']
    sends=queue.Queue()
    with ThreadPoolExecutor(max_workers=limit+8) as pool:
        wave=[pool.submit(ctx.chat,bodies[i%len(bodies)],verify=False,on_sent=sends.put) for i in range(limit)]
        try:
            last=max(sends.get(timeout=10) for _ in wave)
        except queue.Empty as exc:
            for job in wave:
                if job.done():
                    ctx.verify(job.result())   # its connection failed
            raise InfraError('the requests up to the limit could not be sent') from exc
        time.sleep(max(0,(last+1_000_000_000-time.monotonic_ns())/1e9))
        excess=[pool.submit(ctx.chat,bodies[0],verify=False) for _ in range(8)]
        wave,excess=[job.result() for job in wave],[job.result() for job in excess]
    if probe_recovery:
        recover(ctx,ended_ns=max(r.ended_ns for r in wave+excess))
    device,=ctx.devices
    produced=device.productions([r.tag for r in wave+excess])
    for response in wave:
        ctx.verify(response,productions=produced)
    # A request is judged against the limit if the whole wave was still open 100 ms after it had been sent.
    open_until=min(response.ended_ns for response in wave)
    refused=[response for response in excess if response.body_sent_ns+100_000_000<open_until]
    ctx.note('overload',{'below_limit':len(wave),'at_limit':len(refused)})
    if not refused:   # the device needs more than 2200 ms for the first request of the wave
        raise InfraError('the requests above the limit were sent too late')
    for response in excess:
        if response.status==503 or response in refused:
            wire.error_response(response,503,ctx.params['errors']['overloaded'])
            ctx.check(not produced[response.tag],'the device worked for a request that was answered with 503')
        else:
            ctx.verify(response,productions=produced)
    for response in refused:
        ctx.check(response.ended_ns-response.body_sent_ns<=100_000_000,'a request above the limit waited more than 100 ms for its 503')
    return wave+excess


def burst_requests(ctx):
    """Two requests of an overload burst: a stream, and one whose response comes in one piece."""
    return [lasting(ctx,224,max_tokens=256,stream=stream) for stream in (True,False)]


@check('FLT-006')
def overload(ctx):
    full_house(ctx,burst_requests(ctx),probe_recovery=True)


@check('FLT-023')
def abandoned_places(ctx):
    """As many clients as the limit allows send a request and leave. The next ones find every place free, and no place more."""
    bodies=burst_requests(ctx)
    before=accounts(ctx)
    clients=[]
    try:
        for i in range(ctx.params['limits']['max_in_flight']):
            clients.append(Client(ctx,bodies[i%2]))
        # Long enough for a 503 to arrive, and too short for a generation of 256 tokens, which takes more than 2200 ms.
        time.sleep(max(.3,1-(clients[-1].sent_ns-clients[0].sent_ns)/1e9))
        begun=[answer for answer in [client.answer() for client in clients] if answer is not None]
        refused=[answer for answer in begun if answer[9:12]!=b'200']
        ctx.check(not refused,f'{len(refused)} requests were refused below the in-flight limit')
    finally:
        for client in clients:
            client.leave()
    if any(len(tokens)==bodies[0]['max_tokens'] for tokens in gone(ctx,clients).values()):
        raise InfraError('a generation ended before its client had left')
    responses=full_house(ctx,bodies)
    gone(ctx,clients)
    reconcile(ctx,before,responses,unseen=len(clients))
    ctx.empty()


@check('FLT-007')
def malformed_clients(ctx):
    """64 clients that send broken requests and 4 that never read their response do not disturb the others. Two of the 4 leave
    while the device still works for them, when the server can no longer write to them."""
    address=ctx.addr()
    host,port=address.rsplit(':',1)
    body=json.dumps(ctx.body()).encode()
    truncated=body[:-10]
    unread=[lasting(ctx,64,stream=True,max_tokens=1984) for _ in range(4)]   # as long as spec.md Section 5 allows
    sockets,stuck=[],[]
    def leave(clients):
        for client in clients:
            client.leave()
    try:
        for request in unread:
            stuck.append(Client(ctx,request,receive_buffer=4096))   # its events are more than the sockets can hold
        for i in range(64):
            lines=lambda length:head(ctx,address,f'cb-{ctx.seed:x}-malformed-{i}',length)
            payload=[lines(500),                                                 # the header block does not end
                     lines(len(body))+b'\r\n'+truncated,                         # the body does not end
                     ctx.rng.randbytes(256)+b'\r\n\r\n',
                     lines(len(truncated))+b'\r\n'+truncated][i%4]               # a complete request, invalid JSON
            client=socket.create_connection((host,int(port)),timeout=2)
            sockets.append(client)
            client.sendall(payload)
        # Each of the 4 generations takes the device more than 17 s. A server that waits for a stuck client goes on when the last
        # two leave. That is too late for the other requests: they are sent for 25 s and must be answered within 120 s.
        timers=[threading.Timer(8,leave,[stuck[:2]]),threading.Timer(148,leave,[stuck[2:]])]
        for timer in timers:
            timer.start()
        try:
            closed(ctx,'MIX',8,25)   # long enough for the unread events to fill a large queue too
        finally:
            for timer in timers:
                timer.cancel()
        for client in sockets[3::4]:
            client.settimeout(5)
            answer=b''
            while b'\r\n' not in answer:
                data=client.recv(4096)
                ctx.check(data,'a request with truncated JSON got no response')
                answer+=data
            ctx.check(answer.split(None,2)[1:2]==[b'400'],f'a request with truncated JSON got {answer[:40]!r}')
    finally:
        leave(stuck)
        for client in sockets:
            client.close()
        ended_ns=time.monotonic_ns()
    gone(ctx,stuck)
    recover(ctx,ended_ns=ended_ns)
    ctx.empty()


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


@check('OPS-001')
def drain(ctx):
    """SIGTERM while the largest load that the requirement names is in flight: 16 requests of 1280 tokens, half of them streams."""
    registered=services(ctx)
    bodies=[ctx.body(messages=ctx.prompt(256,prefix=f'drain {i}: '),max_tokens=1024,stream=i%2==0) for i in range(16)]
    started,sent=threading.Event(),threading.Semaphore(0)
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        jobs=[pool.submit(ctx.chat,body,verify=False,on_sent=lambda _:sent.release(),
                          on_event=lambda r:started.set() if len(r.events)>1 else None) for body in bodies]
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
        late=ctx.chat(ctx.body(stream=True,max_tokens=1),verify=False,timeout=10)
        ctx.check(late.status!=200,'a new request was answered with 200 more than 500 ms after SIGTERM')
        unfinished=wait(jobs,timeout=max(0,begin+60-time.monotonic())).not_done
        ctx.check(not unfinished,f'{len(unfinished)} of {len(jobs)} accepted requests had no response 60 s after SIGTERM')
        for job in jobs:
            ctx.verify(job.result())
    def stopped():
        for node,service in registered:
            values=ctx.cluster.services(node)[node.name]
            values=values.get('services',[]) if isinstance(values,dict) else values
            current=next((s for s in values if s['name']==service['name']),None)
            if current and current.get('state')=='running':
                return False
        return True
    ctx.wait(stopped,max(.01,begin+60-time.monotonic()),'services failed to drain and exit')
    for node,service in registered:
        exits=[e for e in ctx.cluster.events(node)
               if e.get('kind')=='exit' and e.get('service')==service['name'] and e.get('pid')==service['pid']]
        ctx.check(exits and exits[-1].get('detail')=='exit_code=0','shutdown did not exit cleanly')


@check('OPS-005','OPS-006')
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
        ctx.empty(idle=1,flush=ctx.depth>=4)
