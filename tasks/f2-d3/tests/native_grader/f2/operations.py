"""Cancellation, fault injection, shutdown, recovery and resource checks."""
from concurrent.futures import ThreadPoolExecutor
import json
import shlex
import socket
import threading
import time

from native_grader.context import InfraError, Inconclusive, TestFailure
from native_grader.f2.registry import check
from native_grader.f2 import wire
from native_grader.f2.workloads import Workloads, closed, replay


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
    time.sleep(max(0,(end-time.monotonic_ns())/1e9))
    stats=ctx.tag_stats(r.tag)
    ctx.check(stats['seqs_open']==0 and stats['table_blocks']==0,
              'cancelled request retained a sequence/table beyond 1000ms')
    ctx.sleep(.2)
    ctx.check(all(e['produced_ns']<=end for e in ctx.tokens(r.tag)),
              'the device produced a token of a cancelled request more than 1000 ms after the disconnect')


def cancellation_storm(ctx):
    """Close running and queued chats from a single client clock."""
    load = Workloads(ctx)
    bodies = [load.sample(name, index)[0]
              for name, count in (('PREEMPT', 8), ('LONGCTX', 2))
              for index in range(count)]
    ready = threading.Barrier(len(bodies) + 1)
    sent = {}

    def send(index, body):
        request = {**body, 'stream': index % 4 != 0}
        if not request['stream']:
            request.pop('stream_options', None)

        def register(response, close):
            sent[index] = (response.tag, close)
            ready.wait(timeout=10)
        return ctx.chat(request, verify=False, timeout=30, on_sent=register)

    offsets = sorted((ctx.rng.uniform(0, .075), index) for index in range(len(bodies)))
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        futures = [pool.submit(send, index, body) for index, body in enumerate(bodies)]
        try:
            ready.wait(timeout=10)
        except threading.BrokenBarrierError as exc:
            raise InfraError('cancel storm did not establish all client connections') from exc
        until = time.monotonic() + 5
        while not any(int(device.stats()['seqs_open']) for device in ctx.devices):
            if time.monotonic() >= until:
                raise Inconclusive('cancel storm did not observe device work')
            time.sleep(.005)
        start = time.monotonic()
        ended = {}
        for offset, index in offsets:
            time.sleep(max(0, start + offset - time.monotonic()))
            tag, close = sent[index]
            ended[tag] = close()
        results = [future.result() for future in futures]

    if not all(r.cancelled for r in results) or max(ended.values()) - min(ended.values()) > 100_000_000:
        raise Inconclusive('cancel storm did not close every live connection within 100 ms')
    deadline = max(ended.values()) + 1_000_000_000
    time.sleep(max(0, (deadline - time.monotonic_ns()) / 1e9))
    ctx.empty()
    for device in ctx.devices:
        for tag, _, step, _ in device.completed_entries(ended):
            ctx.check(step[2] <= ended[tag] + 1_000_000_000,
                      f'{tag}: device work started more than 1000 ms after disconnect')
    ctx.note('cancel_storm', {'closed': len(ended), 'span_ns': max(ended.values()) - min(ended.values())})
    for name in ('PREEMPT', 'LONGCTX'):
        body, _, _ = load.sample(name, len(bodies))
        ctx.chat(body, timeout=600)
    ctx.empty()


def preemption_cancellation(ctx, key):
    """Aim disconnects at live device states and classify them against sealed entries."""
    load = Workloads(ctx)
    device, = ctx.devices
    attempts = landed = 0
    queue_only = key == 'FLT-009'

    def missing():
        # A close that missed the aimed state, because it changed in between, is aimed again.
        return max(20 - attempts, (3 if key == 'FLT-008' and not queue_only else 20) - landed)

    observed_preemption = False
    for wave in range(16):
        quota = attempts + missing()
        bodies = [load.sample(name, wave * 10 + index)[0]
                  for name, count in (('PREEMPT', 8), ('LONGCTX', 2))
                  for index in range(count)]
        ready = threading.Barrier(len(bodies) + 1)
        clients = {}
        ended = {}
        tokens_by_tag = {}
        last_progress = {}
        had_sequence = set()
        dropped = set()

        def send(body):
            def register(response, close):
                clients[response.tag] = (response.body_sent_ns, close)
                ready.wait(timeout=10)
            return ctx.chat({**body, 'stream': True}, verify=False, timeout=600, on_sent=register)

        with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
            jobs = [pool.submit(send, body) for body in bodies]
            try:
                ready.wait(timeout=10)
            except threading.BrokenBarrierError as exc:
                raise InfraError('cancellation workload did not send all clients') from exc
            tags = list(clients)
            while attempts < quota and not all(job.done() for job in jobs):
                stats = device.rpc('GetTagStats', {'tag': tags})['tag']
                now = time.monotonic_ns()
                active = any(int(item.get('seqs_open', 0)) for item in stats)
                for item in stats:
                    tag = item['tag']
                    opened = int(item.get('seqs_open', 0))
                    tokens = int(item.get('tokens_produced', 0))
                    if tag not in last_progress or tokens != tokens_by_tag[tag]:
                        last_progress[tag] = now
                        tokens_by_tag[tag] = tokens
                    if opened:
                        had_sequence.add(tag)
                    elif tag in had_sequence:
                        dropped.add(tag)
                    sent_ns, close = clients[tag]
                    if tag in ended or attempts == quota:
                        continue
                    if queue_only:
                        aim = active and tag not in had_sequence and now - sent_ns >= 200_000_000
                    elif key == 'FLT-010':
                        aim = tag in dropped and not opened and tokens > 0 and now - last_progress[tag] >= 200_000_000
                    else:
                        aim = (tag in dropped and opened and
                               device.stats().get('step_in_flight', False))
                    if aim and (closed_ns := close()):
                        ended[tag] = closed_ns
                        attempts += 1
                time.sleep(.001)
            responses = [job.result() for job in jobs]

        for response in responses:
            if response.tag in ended:
                ctx.check(response.cancelled, 'transport did not close the selected live chat')
            else:
                ctx.verify(response)
        entries = device.completed_entries(clients)
        by_tag = {}
        for tag, _, step, entry in entries:
            by_tag.setdefault(tag, []).append((step, entry))
        observed_preemption |= any(len({(step[1], entry[1]) for step, entry in rows}) > 1
                                   for rows in by_tag.values())
        for tag, closed_ns in ended.items():
            rows = sorted(by_tag.get(tag, ()), key=lambda row: row[0][2])
            ctx.check(all(step[2] <= closed_ns + 1_000_000_000 for step, _ in rows),
                      f'{tag}: device work started more than 1000 ms after disconnect')
            if queue_only:
                landed += not any(step[2] <= closed_ns for step, _ in rows)
            elif key == 'FLT-010':
                sequences = device.seqs(tag)
                landed += (any(seq['closed'] and seq['closed'] <= closed_ns for seq in sequences)
                           and not any(seq['opened'] <= closed_ns < (seq['closed'] or float('inf'))
                                       for seq in sequences))
            else:
                written = {}
                for step, entry in rows:
                    epoch, seq, pos, size = step[1], *entry[1:4]
                    if step[2] <= closed_ns < step[4] and any(
                        prior_epoch == epoch and prior_seq != seq and pos < end
                        for (prior_epoch, prior_seq), end in written.items()
                    ):
                        landed += 1
                        break
                    written[epoch, seq] = max(written.get((epoch, seq), 0), pos + size)
        ctx.empty(idle=1, flush=False)
        if missing() <= 0:
            break
        if wave == 1 and not attempts and not observed_preemption:
            queue_only = True

    target = 'waiting for memory' if queue_only else key
    ctx.note('cancel_targeting', {'attempted': attempts, 'landed': landed, 'target': target})
    if missing() > 0:
        raise Inconclusive(f'{key}: {landed} qualified closes from {attempts} attempted disconnects')
    if key == 'FLT-009':
        cancellation_storm(ctx)
    else:
        recover(ctx)


@check('FLT-004','FLT-005','FLT-008','FLT-009','FLT-010','FLT-011','FLT-021')
def cancellation(ctx):
    key=identity(ctx)
    if ctx.depth == 3:
        if key == 'FLT-011':
            return cancellation_storm(ctx)
        if key in ('FLT-008', 'FLT-009', 'FLT-010'):
            return preemption_cancellation(ctx, key)
    count=24 if ctx.depth>=4 else 8
    if key in ('FLT-011','FLT-021'):
        count=64
    load=Workloads(ctx)
    name='PREEMPT' if ctx.depth>=3 else 'MIX'
    bodies=[]
    for i in range(count*8):
        body=load.sample(name,i)[0]
        # The close needs a stream that is still open: an early EOS would end it first.
        if ctx.depth!=3 or ctx.oracle.expected(body)[0]['completion_tokens']>=64:
            bodies.append(body)
        if len(bodies)==count:
            break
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


def preemption_faults(ctx, key):
    """Inject on an observed preemption and prove the target with trusted simulator records."""
    load = Workloads(ctx)
    bodies = [load.sample(name, index)[0]
              for name, count in (('PREEMPT', 8), ('LONGCTX', 2))
              for index in range(count)]
    device, = ctx.devices
    before_services = {(node.name, svc['name']): svc['pid'] for node, svc in services(ctx)}
    ready = threading.Barrier(len(bodies) + 1)
    clients = set()

    def send(body):
        def register(response, _close):
            clients.add(response.tag)
            ready.wait(timeout=10)
        return ctx.chat({**body, 'stream': True}, verify=False, timeout=600, on_sent=register)

    opened = set()
    dropped = set()
    fault = None
    target = ''
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        jobs = [pool.submit(send, body) for body in bodies]
        try:
            ready.wait(timeout=10)
        except threading.BrokenBarrierError as exc:
            raise InfraError('preemption fault workload did not send all clients') from exc
        until = time.monotonic() + 180
        while not all(job.done() for job in jobs) and time.monotonic() < until:
            stats = device.rpc('GetTagStats', {'tag': sorted(clients)})['tag']
            for row in stats:
                tag = row['tag']
                open_now = int(row.get('seqs_open', 0)) > 0
                sampled = int(row.get('tokens_produced', 0)) > 0
                if open_now and sampled:
                    opened.add(tag)
                if not open_now and tag in opened:
                    dropped.add(tag)
                if tag not in dropped:
                    continue
                aim = not open_now if key == 'FLT-013' else open_now and device.stats().get('step_in_flight', False)
                if aim:
                    target = tag
                    fault = device.inject('FAULT_DEVICE_ERROR')
                    break
            if fault is not None:
                break
            time.sleep(.001)
        responses = [job.result() for job in jobs]

    if fault is None:
        raise Inconclusive(f'{key}: load exposed no eligible live preemption target')
    effect = device.fault_effect(fault)
    if not int(effect.get('first_effect_ns', 0)):
        raise InfraError('injected DEVICE_ERROR did not affect device work')
    applied = int(effect['applied_ns'])
    if key == 'FLT-012':
        # The interrupted Step has no completed-entry record by design.
        entries = device.completed_entries(clients)
        tags_by_handle = {(seq['epoch'], seq['seq']): seq['tag'] for seq in device.sequences.values()}
        aborted = []
        log_path = device.logs.parent / f'{device.node}.log'
        with log_path.open() as stream:
            for line in stream:
                if 'msg="device fault interrupted step entry"' not in line:
                    continue
                event = dict(field.split('=', 1) for field in shlex.split(line))
                interrupted = {name: int(event[name]) for name in ('epoch', 'seq', 'pos', 'n_in', 'accept_ns')}
                if interrupted['accept_ns'] <= applied:
                    aborted.append(interrupted)
        # A concurrent client may be the one whose verified rewrite is interrupted.
        proven = next((
            tag for row in aborted for tag, _, old, entry in entries
            if tag == tags_by_handle.get((row['epoch'], row['seq']))
            and old[1] == row['epoch'] and entry[1] != row['seq']
            and entry[2] < row['pos'] + row['n_in'] and row['pos'] < entry[2] + entry[3]
            and old[4] <= row['accept_ns']
        ), None)
        if proven is None:
            raise InfraError('fault did not interrupt a verified KV recomputation')
    else:
        sequences = device.seqs(target)
        response = next(response for response in responses if response.tag == target)
        suspended = (any(seq['closed'] and seq['closed'] <= applied for seq in sequences)
                     and not any(seq['opened'] <= applied < (seq['closed'] or float('inf'))
                                 for seq in sequences))
        still_running = response.ended_ns > applied and (
            '[DONE]' not in response.events or any(seq['opened'] > applied for seq in sequences))
        if not suspended or not still_running:
            raise InfraError('fault did not overlap the selected tag waiting for recomputation')
        proven = target
    ctx.note('fault', effect)
    ctx.note('fault_target', {'aimed_tag': target, 'proven_tag': proven, 'kind': key})

    for response in responses:
        if response.status == 200 and response.events and response.events[-1] == '[DONE]':
            ctx.verify(response)
        else:
            failure_response(ctx, response)
    time.sleep(max(0, (applied + 30_000_000_000 - time.monotonic_ns()) / 1e9))
    ctx.chat(ctx.body(stream=True, max_tokens=8))
    after_services = {(node.name, svc['name']): svc['pid'] for node, svc in services(ctx)}
    ctx.check(before_services == after_services, 'service exited or restarted after the preemption fault')
    ctx.check(device.fault_effect(fault).get('ended_by') == 'FAULT_END_RESET',
              'server restored readiness without an observed device Reset')
    ctx.empty(idle=60)


@check('FLT-001','FLT-002','FLT-003','FLT-012','FLT-013','FLT-020')
def device_errors(ctx):
    key=identity(ctx)
    if ctx.depth == 3 and key in ('FLT-012', 'FLT-013'):
        return preemption_faults(ctx, key)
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
    if key=='FLT-003':
        first = ctx.notes['fault']
        first_ns = int(first['applied_ns'])
        ctx.sleep(max(0, (first_ns + 30_000_000_000 - time.monotonic_ns()) / 1e9))
        first_probe = ctx.chat(ctx.body(stream=True, max_tokens=8))
        ctx.sleep(max(0, (first_ns + 60_000_000_000 - time.monotonic_ns()) / 1e9))
        second = device_errors_once(ctx, candidates)
        second_ns = int(second['applied_ns'])
        if not ctx.quick and second_ns - first_ns < 60_000_000_000:
            raise InfraError('device fault injections were less than 60 seconds apart')
        ctx.note('fault_pair', [first, second])
        ctx.sleep(max(0, (second_ns + 30_000_000_000 - time.monotonic_ns()) / 1e9))
        second_probe = ctx.chat(ctx.body(stream=True, max_tokens=8))
        ctx.empty(idle=60)
        ctx.note('fault_recovery', {
            'probes': [{'tag': probe.tag, 'sent_ns': probe.body_sent_ns, 'ended_ns': probe.ended_ns}
                       for probe in (first_probe, second_probe)],
            'empty_observed_ns': time.monotonic_ns(),
        })
        return
    recover(ctx,15)
    if key in ('FLT-012','FLT-013') and not any(sum(len(d.seqs(r.tag)) for d in ctx.devices)>1 for r in responses):
        raise Inconclusive('device fault did not overlap device-observed preemption')
    ctx.empty(idle=1,flush=ctx.depth>=4)


def device_errors_once(ctx, candidates):
    injected = []

    def inject(response):
        if len(response.events) >= 3 and not injected:
            target = next((device for device in candidates
                           if int(device.tag_stats(response.tag)['tokens_produced'])), None)
            if target:
                injected.append((target, target.inject('FAULT_DEVICE_ERROR')))

    try:
        response = ctx.chat(ctx.body(messages=ctx.prompt(512), stream=True, max_tokens=2048),
                            verify=False, on_event=inject)
        if not injected:
            raise InfraError('second stream did not expose a live fault target')
        if ctx.depth>=6 or (response.status == 200 and response.events[-1:] == ['[DONE]']):
            ctx.verify(response)
        elif response.status==503:
            wire.error_response(response,503,ctx.params['errors']['overloaded'])
        else:
            failure_response(ctx,response)
        target, fault = injected[0]
        effect = target.fault_effect(fault)
        if not int(effect.get('first_effect_ns', 0)):
            raise InfraError('second device fault had no effect')
        return effect
    finally:
        for target, fault in injected:
            target.rpc('ClearFault', {'id': fault['id']})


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
            from native_grader.f2.inference import prefix_reuse
            prefix_reuse(ctx)


@check('OPS-001','OPS-005','OPS-006')
def shutdown(ctx):
    registered=services(ctx)
    d3 = ctx.depth == 3
    target_preemption = d3 and identity(ctx) == 'OPS-005'
    count=16 if ctx.depth>=3 else 8
    started=threading.Event()
    clients = {}
    ready = threading.Barrier(count + 1)
    messages = [ctx.prompt(384, prefix=f'shutdown {index} ') for index in range(count)] if d3 else None
    target_tag = ''

    def send(index):
        if not d3:
            return ctx.chat(ctx.body(stream=True, max_tokens=1024 if ctx.depth >= 4 else 128),
                            verify=False, on_event=lambda r: started.set() if len(r.events) > 1 else None)

        def register(response, _close):
            clients[index] = response
            ready.wait(timeout=10)
        # 16 x (384 + 256) tokens exceeds the D3 device's 5120-token KV capacity.
        body = ctx.body(messages=messages[index], max_tokens=256, stream=index % 4 != 0)
        return ctx.chat(body, verify=False, timeout=60, on_sent=register)

    with ThreadPoolExecutor(max_workers=count) as pool:
        jobs = [pool.submit(send, index) for index in range(count)]
        if d3:
            try:
                ready.wait(timeout=10)
            except threading.BrokenBarrierError as exc:
                raise InfraError('shutdown workload did not send all clients') from exc
            device, = ctx.devices
            by_tag = {response.tag: jobs[index] for index, response in clients.items()}
            seen = set()
            aim = None
            until = time.monotonic() + 30
            while time.monotonic() < until and not all(job.done() for job in jobs):
                stats = device.rpc('GetTagStats', {'tag': sorted(by_tag)})['tag']
                open_tags = {row['tag'] for row in stats if int(row.get('seqs_open', 0))}
                seen.update(open_tags)
                if open_tags and not target_preemption:
                    aim = 'running requests'
                    break
                paused = [row['tag'] for row in stats if row['tag'] in seen and row['tag'] not in open_tags
                          and int(row.get('tokens_produced', 0)) and not by_tag[row['tag']].done()]
                if paused and open_tags:
                    aim = 'preempted request'
                    target_tag = min(paused)
                    break
                waiting = [tag for tag in by_tag if tag not in seen and not by_tag[tag].done()]
                if waiting and open_tags and any(job.done() for job in jobs):
                    aim = 'queue wait'
                    target_tag = min(waiting)
                    break
                time.sleep(.005)
            if aim is None:
                raise Inconclusive('shutdown did not observe the requested in-flight state')
            ctx.note('shutdown_target', aim)
        else:
            ctx.check(started.wait(30),'no in-flight requests before shutdown')
        begin_ns = time.monotonic_ns()
        begin = begin_ns / 1e9
        for node,service in registered:
            ctx.cluster.signal(service['name'],'TERM',node=node,group=True)
        ctx.sleep(.5)
        for address in ctx.endpoints['services']['admin']:
            ctx.check(wire.request(address,'/readyz',method='GET',timeout=1).status!=200,'readyz remained 200 after SIGTERM')
        if d3:
            probe = ctx.chat(ctx.body(stream=True, max_tokens=1), verify=False, timeout=1)
            ctx.check(probe.status != 200, 'new chat was accepted after the SIGTERM grace for readiness')
        for response in [job.result(timeout=60) for job in jobs]:
            ctx.verify(response)
    if target_tag:
        if aim == 'preempted request':
            sequences = device.seqs(target_tag)
            qualified = (any(seq['closed'] and seq['closed'] <= begin_ns for seq in sequences)
                         and not any(seq['opened'] <= begin_ns < (seq['closed'] or float('inf'))
                                     for seq in sequences))
        else:
            qualified = not any(step[2] <= begin_ns for _, _, step, _ in device.completed_entries({target_tag}))
        if not qualified:
            raise InfraError('shutdown signal missed the observed target scheduling state')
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


def preemption_soak(ctx):
    """Run the specified mixed clients and close selected streaming connections during load."""
    load = Workloads(ctx)
    clients = [name for name, count in (('MIX', 8), ('PREEMPT', 4), ('LONGCTX', 1)) for _ in range(count)]
    bodies = {name: [load.sample(name, index) for index in range(64)] for name in dict.fromkeys(clients)}
    duration = min(ctx.cal['soak_s'], 5) if ctx.quick else ctx.cal['soak_s']
    interval = min(duration, ctx.cal['soak_interval_s'])
    start_ns = time.monotonic_ns()
    finish_ns = start_ns + duration * 1_000_000_000
    live = {}
    lock = threading.Lock()
    resources = []
    disconnects = []

    def drive(index, name):
        records = []
        while time.monotonic_ns() < finish_ns:
            body, tenant, headers = bodies[name][(index + len(records) * len(clients)) % len(bodies[name])]

            def register(response, close):
                if response.body['stream']:
                    with lock:
                        live[index] = (response.tag, close)

            try:
                records.append(ctx.chat(body, tenant=tenant, headers=headers, verify=False,
                                        timeout=600 if name != 'MIX' else 120, on_sent=register))
            finally:
                with lock:
                    live.pop(index, None)
        return records

    def wait_until(ns):
        time.sleep(max(0, (ns - time.monotonic_ns()) / 1e9))

    with ThreadPoolExecutor(max_workers=len(clients)) as pool:
        workers = [pool.submit(drive, index, name) for index, name in enumerate(clients)]
        for tick in range(0, duration, 60):
            wait_until(start_ns + tick * 1_000_000_000)
            if tick:
                with lock:
                    candidates = [live[index] for index in sorted(live)]
                selected = ctx.rng.sample(candidates, round(len(candidates) / 4))
                schedule = sorted((ctx.rng.randrange(1_000_000, 100_000_000), tag, close)
                                  for tag, close in selected)
                for delay, tag, close in schedule:
                    wait_until(start_ns + tick * 1_000_000_000 + delay)
                    if ended_ns := close():
                        disconnects.append((tag, ended_ns))
            for node in ctx.cluster.nodes:
                stat = ctx.cluster.procstat(node)
                rss = int(stat.get('rss_bytes', sum(int(p.get('rss_bytes', 0)) for p in stat.get('processes', []))))
                resources.append({'tick_s': tick, 'node': node.name, 'rss_bytes': rss})
                ctx.check(rss <= ctx.params['limits']['rss_budget_bytes'],
                          f'{node.name}: resident memory exceeded its budget during the soak')
        records = [response for worker in workers for response in worker.result()]

    counts = [0] * ((duration + interval - 1) // interval)
    completed = [response for response in records if not response.cancelled]
    ctx.verify_many(completed)
    for response in completed:
        bucket = (response.ended_ns - start_ns) // (interval * 1_000_000_000)
        if 0 <= bucket < len(counts):
            counts[bucket] += 1
    ctx.note('soak', {'interval_counts': counts, 'cancelled': len(disconnects), 'resource_samples': resources})
    if not ctx.quick and not disconnects:
        raise Inconclusive('soak never closed a selected in-flight stream')
    ctx.check(counts[0] and all(count * 100 >= counts[0] * ctx.cal['soak_min_pct'] for count in counts),
              f'soak successful-throughput intervals fell below the floor: {counts}')
    wait_until(max(response.ended_ns for response in records) + (2 if ctx.quick else 60) * 1_000_000_000)
    ctx.empty()


@check('OPS-003','OPS-004','OPS-007','OPS-009')
def sustained(ctx):
    key=identity(ctx)
    if key=='OPS-003' and ctx.depth == 3:
        high_rate, low_rate = ctx.cal['over_high_rate'], ctx.cal['over_low_rate']
        high_s, low_s = ctx.cal['over_high_s'], ctx.cal['over_low_s']
        if ctx.quick:
            high_s, low_s = min(high_s, 5), min(low_s, 5)
        records = replay(ctx, 'OVER', rate=high_rate, window=high_s + low_s, allow_errors=(503,),
                         phases=((high_rate, high_s), (low_rate, low_s)),
                         response_wait=ctx.cal['over_complete_ms'] / 1000)
        start_ns = records[0].scheduled_ns
        cutoff = start_ns + high_s * 1_000_000_000
        success = sum(r.status == 200 and r.body_sent_ns < cutoff for r in records)
        ctx.note('overload_goodput', {'successes': success, 'window_s': high_s, 'requests_per_s': success / high_s})
        ctx.empty(idle=1, flush=False)
    elif key=='OPS-003':
        replay(ctx,'CODE',rate=ctx.cal['over_high_rate'],window=ctx.cal['over_high_s'],poisson=True,allow_errors=(503,))
        records=replay(ctx,'CODE',rate=ctx.cal['over_low_rate'],window=ctx.cal['over_low_s'],poisson=True)
        ctx.check(len(records)/ctx.cal['over_low_s']>=ctx.cal['over_goodput']*.99,'overload recovery lost required goodput')
    elif key=='OPS-004' and ctx.depth == 3:
        preemption_soak(ctx)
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
