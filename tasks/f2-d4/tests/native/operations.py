"""Cancellation, fault injection, shutdown, recovery and resource checks."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import socket
import statistics
import subprocess
from queue import Empty, Queue
import threading
import time

import jsonschema

from cbtools.grader.context import InfraError, Inconclusive, TestFailure
from cbtools.grader.f2.api import rejected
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


def processes(ctx):
    """The main process of every running service."""
    return {(node.name,s['name']):s['pid'] for node,s in services(ctx)}


def still_running(ctx,before):
    after=processes(ctx)
    changed=[f'{node}/{name}' for (node,name),pid in before.items() if after.get((node,name))!=pid]
    ctx.check(not changed,f'server processes exited or were restarted: {changed}')


def enduring_stream(ctx,prompt_tokens,max_tokens):
    """A streaming request whose oracle output reaches max_tokens."""
    for attempt in range(64):
        body=ctx.body(messages=ctx.prompt(prompt_tokens,prefix=f'{ctx.seed:x} {attempt} '),stream=True,max_tokens=max_tokens)
        if ctx.oracle.expected(body)[0]['completion_tokens']==max_tokens:
            return body
    raise InfraError('every candidate stream reaches the EOS token early')


def kill(ctx,node=None):
    # Without a node: a service of the last node, which holds the processes that drive no device.
    choices=[(n,s) for n,s in services(ctx) if n.name==(node or ctx.cluster.nodes[-1].name)] or services(ctx)
    n,s=choices[ctx.run_index % len(choices)]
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


def cancelled(ctx, response, *, closed_ns=None):
    ctx.check(response.cancelled, 'cancellation did not reach an outstanding stream')
    deadline = (response.ended_ns if closed_ns is None else closed_ns) + int(1e9)
    while True:
        stats = ctx.tag_stats(response.tag)
        if stats['seqs_open'] == 0 and stats['table_blocks'] == 0:
            break
        ctx.check(time.monotonic_ns() <= deadline, 'cancelled request retained a sequence/table beyond 1000ms')
        time.sleep(.02)
    ctx.sleep(max(0, (deadline - time.monotonic_ns()) / 1e9))
    check_cancelled_steps(ctx, [response.tag], deadline)


def check_cancelled_steps(ctx, tags, deadline):
    for device in ctx.devices:
        late = [tag for tag, _, step, _ in device.completed_entries(tags) if step[2] > deadline]
        ctx.check(not late, f'{device.node}: cancelled requests entered a device step beyond 1000ms')


def verify_post_fault_recovery(ctx, effect):
    injected_ns = int(effect['applied_ns'])
    schedule = (1, 15, 30, 31)
    dispatch_slack_ns = 250_000_000

    def request_after(delay):
        due_ns = injected_ns + int(delay * 1e9)
        while (remaining_ns := due_ns - time.monotonic_ns()) > 0:
            ctx.sleep(remaining_ns / 1e9)
        response = ctx.chat(ctx.body(stream=True, max_tokens=8), verify=False, timeout=30)
        proof = {'offset_s': delay, 'due_ns': due_ns, 'ended_ns': response.ended_ns,
                 'status': response.status, 'tag': response.tag, 'error': response.error, 'oracle_match': False}
        for key in ('sent_ns', 'sent_complete_ns', 'endpoint', 'send_error_ns', 'send_error'):
            proof[key] = response.first_attempt.get(key, getattr(response, key))
        if response.first_attempt:
            proof['retry_endpoint'] = response.endpoint
            proof['retry_sent_ns'] = response.sent_ns
        return response, proof

    with ThreadPoolExecutor(max_workers=len(schedule)) as pool:
        messages = list(pool.map(request_after, schedule))
    ctx.note('post_fault_recovery', [proof for _, proof in messages])
    for _, proof in messages:
        start_slip = proof['sent_ns'] - proof['due_ns']
        proof['dispatch_slip_ns'] = start_slip
        if proof['sent_complete_ns']:
            proof['send_slip_ns'] = proof['sent_complete_ns'] - proof['due_ns']
            proof['collector_qualified'] = 0 <= start_slip <= proof['send_slip_ns'] <= dispatch_slack_ns
        elif proof['send_error_ns'] and proof['endpoint']:
            proof['send_error_slip_ns'] = proof['send_error_ns'] - proof['due_ns']
            proof['collector_qualified'] = (
                proof['send_error'] in {'ConnectionRefusedError', 'ConnectionResetError', 'BrokenPipeError'}
                and 0 <= start_slip <= proof['send_error_slip_ns'] <= dispatch_slack_ns)
        else:
            proof['collector_qualified'] = False
    if not all(proof['collector_qualified'] for _, proof in messages):
        raise Inconclusive('collector lacked a timed full send or transport refusal within 250ms')

    for response, proof in messages:
        if not response.sent_complete_ns:
            raise TestFailure(f"{response.endpoint} returned {response.send_error} during "
                              f"the +{proof['offset_s']}s scheduled request send")
        if proof['offset_s'] >= 30 or (
                response.status == 200 and response.events[-1:] == ['[DONE]']):
            expected = ctx.verify(response)
            proof.update(oracle_match=True, tokens=expected['completion_tokens'], text=expected['text'])
        elif response.status == 503 and not response.events:
            wire.error_response(response, 503, ctx.params['errors']['overloaded'])
        else:
            failure_response(ctx, response)


@contextmanager
def recomputation_observer(device, tag, before, deadline):
    remaining = max(.001, deadline - time.monotonic())
    command = [str(device.control.with_name('f2-phase-watch')), '--socket', str(device.admin),
               '--tag', tag, '--prefill', str(before['prefill_tokens']),
               '--sampled', str(before['tokens_produced']), '--timeout', f'{remaining:.3f}s']
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            if not (line := process.stdout.readline()):
                raise InfraError(f'device observation connection failed: {process.stderr.read().strip()}')
            if json.loads(line) != {'ready': True}:
                raise InfraError('device observer did not acknowledge its connection')
            yield process
        finally:
            if process.poll() is None:
                process.terminate()


def prove_recompute_disconnect(ctx, device, observation):
    tag = observation['tag']
    previous_end = observation['previous_end_ns']
    closed_at = observation['disconnect_ns']
    with device.sealed_reads():
        attempts = {row['seq'] for row in device.seqs(tag) if previous_end < row['opened'] <= closed_at}
        prefill = [step for step, entry in device.tag_entries(tag)
                   if entry[1] in attempts and entry[4] & 3 == 3 and step[4] <= closed_at]
        sampled = [row['produced_ns'] for row in device.token_events(tag) if row['seq'] in attempts]
    observation['verified_recompute_steps'] = [step[0] for step in prefill]
    observation['first_new_token_ns'] = min(sampled, default=None)
    if not prefill or (sampled and min(sampled) <= closed_at):
        raise Inconclusive('disconnect did not demonstrate recomputation before the next sampled token')


def live_phase(ctx, phase, *, device_fault=False, storm=False):
    """Observe pressure, then interrupt an affected live request at its boundary."""
    ctx.faulted = device_fault
    count = 24 if phase in ("running", "shared") else 36
    if phase == 'waiting':
        # Leave some clients for a second wave. An eager scheduler may open
        # every sequence in the initial burst before pressure becomes visible.
        count = 60
    tags = [f'phase-{ctx.seed:x}-{i}' for i in range(count)]
    if phase == 'shared':
        common = ctx.prompt(2048, prefix=f'common prompt {ctx.seed:x} ')
        ctx.chat(ctx.body(messages=common, stream=True, max_tokens=12))
        bodies = [ctx.body(messages=common, stream=True, max_tokens=512) for _ in tags]
    elif phase == 'waiting':
        bodies = [ctx.body(messages=ctx.prompt(4096 + 128*(i % 7), prefix=f'{tag} '),
                           stream=True, max_tokens=3072) for i, tag in enumerate(tags)]
    else:
        bodies = [ctx.body(messages=ctx.prompt(2048 + 128*(i % 7), prefix=f'{tag} '),
                           stream=True, max_tokens=2688) for i, tag in enumerate(tags)]
    if storm and phase != 'running':
        # CAN-002 also covers clients of non-streaming requests that close together with the others.
        for body in bodies[3::4]:
            body['stream'] = False
    armed = Queue()
    aborts = {}
    initial = 36 if phase == 'waiting' else count
    start = threading.Barrier(initial)
    observed = None
    fault = None
    selected = None
    closed_at = {}
    resume_tag = None
    recovery_probe = device_fault and phase == 'preempted'
    client_timeout = ctx.test['timeout_s'] if recovery_probe else 50
    client_deadline = time.monotonic() + client_timeout

    def send(i):
        if i < initial:
            start.wait(timeout=10)
        return ctx.chat(bodies[i], headers=[(ctx.params['headers']['request_id'], tags[i])],
                        verify=False, timeout=client_timeout,
                        arm_disconnect=lambda fn: armed.put((i, fn)))

    with ThreadPoolExecutor(max_workers=count) as pool:
        jobs = [pool.submit(send, i) for i in range(initial)]
        deadline = time.monotonic() + 24
        second_wave = time.monotonic() + 2
        try:
            while time.monotonic() < deadline and selected is None:
                while True:
                    try:
                        i, abort = armed.get_nowait()
                    except Empty:
                        break
                    aborts[i] = abort
                histories = {tag: [] for tag in tags}
                stats = {}
                for device in ctx.devices:
                    stats[device.node] = device.stats()
                    device.sync()
                    for sequence in device.sequences.values():
                        if sequence['tag'] in histories:
                            histories[sequence['tag']].append((device, sequence.copy()))
                if storm and (len(aborts) != count or not any(
                        seq['closed'] is None for history in histories.values() for _, seq in history)):
                    time.sleep(.025)
                    continue
                pressured = bool(stats) and all(int(stat['kv_blocks_allocated']) >=
                                int(ctx.params['device']['kv_capacity_tokens']) /
                                ctx.params['device']['block_tokens'] * .80 for stat in stats.values())
                if len(jobs) < count and (pressured or time.monotonic() >= second_wave):
                    jobs.extend(pool.submit(send, i) for i in range(initial, count))
                    continue
                for i, abort in aborts.items():
                    if jobs[i].done() or (resume_tag is not None and i != resume_tag):
                        continue
                    history = histories[tags[i]]
                    active = [(d, seq) for d, seq in history if seq['closed'] is None]
                    retired = [(d, seq) for d, seq in history if seq['closed'] is not None]
                    if phase == 'running' and active:
                        target = None
                    elif phase == 'shared' and active:
                        target = active[-1][0]
                        live = [tag for tag, spans in histories.items() if any(
                                d is target and seq['closed'] is None for d, seq in spans)
                                and target._events.get(tag)]
                        if len(live) < 2:
                            continue
                        work = target.rpc('GetTagStats', {'tag': live})['tag']
                        sharing = [item for item in work if int(item['prefill_tokens']) <= 256]
                        if len(sharing) < 2:
                            continue
                        ctx.note('shared_live_prefix', {'node': target.node, 'requests': sharing})
                    elif phase == 'waiting' and not history and pressured:
                        target = None
                    elif phase == 'preempted' and not active and retired:
                        target = retired[-1][0]
                    elif phase == 'recomputing' and retired and not active and resume_tag is None:
                        # Release competing allocations after observing real preemption.
                        # Poll only the selected tag while the accelerator rewrites its prefix.
                        target, previous = retired[-1]
                        entries = target.tag_entries(tags[i])
                        if not any(entry[1] == previous['seq'] and entry[3] > 0 for _, entry in entries):
                            continue
                        before = target.tag_stats(tags[i])
                        # Wait for a preempted decoding request. A request preempted
                        # during its first prefill can reuse enough cached blocks
                        # to sample its first token on the very next Step.
                        if int(before['seqs_open']) or not int(before['tokens_produced']):
                            continue
                        resume_tag = i
                        competing = []
                        for index in aborts:
                            history = histories[tags[index]]
                            if index != i and not jobs[index].done() and (
                                    not history or any(d is target for d, _ in history)):
                                competing.append(index)
                        ctx.note('recomputation_setup', {'tag': tags[i], 'node': target.node,
                                 'released': [tags[index] for index in competing],
                                 'preempted': previous, 'before': before})
                        if not device_fault:
                            with recomputation_observer(target, tags[i], before, deadline) as observer:
                                for index in competing:
                                    aborts[index]()
                                line = observer.stdout.readline()
                                if not line:
                                    ctx.note('recomputation_observer_exit', observer.stderr.read().strip())
                                    break
                                witnessed = json.loads(line)
                                if witnessed['missed']:
                                    ctx.note('recomputation_token_after_window', witnessed['live'])
                                    break
                                observed_ns = time.monotonic_ns()
                                abort()
                                observed = {'phase': phase, 'tag': tags[i], 'node': target.node,
                                            'time_ns': observed_ns, 'disconnect_ns': time.monotonic_ns(),
                                            'previous_end_ns': previous['closed'],
                                            'before': before, 'live': witnessed['live']}
                                selected = i
                            break
                        for index in competing:
                            aborts[index]()
                        while time.monotonic() < deadline and not jobs[i].done():
                            probe = target.tag_stats(tags[i])
                            if int(probe['seqs_open']) and (
                                    int(probe['prefill_tokens']) > int(before['prefill_tokens']) and
                                    int(probe['tokens_produced']) == int(before['tokens_produced'])):
                                observed = {'phase': phase, 'tag': tags[i], 'node': target.node,
                                            'time_ns': time.monotonic_ns(), 'before': before, 'live': probe}
                                selected = i
                                fault = (target, target.inject('FAULT_DEVICE_ERROR'))
                                break
                            if int(probe['tokens_produced']) > int(before['tokens_produced']):
                                ctx.note('recomputation_token_after_window', probe)
                                break
                            time.sleep(.005)
                        break
                    elif phase == 'recomputing' and device_fault and active and retired:
                        target, sequence = active[-1]
                        produced_for_attempt = any(event['seq'] == sequence['seq']
                                                  for event in target._events.get(tags[i], []))
                        if produced_for_attempt:
                            continue
                    else:
                        continue
                    observed = {'phase': phase, 'tag': tags[i], 'time_ns': time.monotonic_ns(),
                                'sequences': [dict(seq, node=d.node) for d, seq in history],
                                'device_stats': stats}
                    selected = i
                    if device_fault:
                        fault = (target, target.inject('FAULT_DEVICE_ERROR'))
                    elif storm:
                        for index, stop_request in aborts.items():
                            if not jobs[index].done():
                                stop_request()
                                closed_at[index] = time.monotonic_ns()
                    else:
                        abort()
                        if phase == 'waiting':
                            observed['disconnect_ns'] = time.monotonic_ns()
                            # Device logs were read sequentially. Reject a
                            # candidate admitted between its read and the cut.
                            if any(seq['opened'] <= observed['disconnect_ns']
                                   for d in ctx.devices for seq in d.seqs(tags[i])):
                                selected = None
                                break
                    break
                time.sleep(.025)
            if selected is None:
                raise Inconclusive(f'bounded device workload did not witness {phase}')
            ctx.note('phase_observation', observed)
            if device_fault:
                target, event = fault
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    effect = target.fault_effect(event)
                    if int(effect.get('first_effect_ns', 0)):
                        break
                    time.sleep(.025)
                if not int(effect.get('first_effect_ns', 0)):
                    raise InfraError('device fault had no effect on accelerator work')
                ctx.note('fault', effect)
                if recovery_probe:
                    verify_post_fault_recovery(ctx, effect)
                stream_wait = max(.001, client_deadline - time.monotonic()) if recovery_probe else 30
                affected = jobs[selected].result(timeout=stream_wait)
                ctx.note('affected_stream', {'tag': affected.tag, 'status': affected.status,
                         'sent_ns': affected.sent_ns, 'ended_ns': affected.ended_ns,
                         'error': affected.error, 'event_count': len(affected.events)})
                if affected.status == 200 and affected.events[-1:] == ['[DONE]']:
                    ctx.verify(affected)
                elif affected.status == 503 and not affected.events:
                    # An unadmitted request may be rejected while its replica is faulted.
                    if observed['phase'] == 'recomputing':
                        raise TestFailure('an admitted recomputation returned HTTP 503 after device error')
                    wire.error_response(affected, 503, ctx.params['errors']['overloaded'])
                else:
                    failure_response(ctx, affected)
            elif storm:
                ctx.check(len(closed_at) > 1, 'disconnect burst did not include multiple outstanding requests')
                first, last = min(closed_at.values()), max(closed_at.values())
                ctx.check(last - first <= int(.1e9), 'client disconnects spanned more than 100ms')
                for i in closed_at:
                    ctx.check(jobs[i].result(timeout=3).cancelled, 'disconnect did not interrupt the stream')
                deadline = last + int(1e9)
                ctx.sleep(max(0, (deadline - time.monotonic_ns()) / 1e9))
                ctx.empty()
                check_cancelled_steps(ctx, [tags[i] for i in closed_at if bodies[i]['stream']], deadline)
                ctx.note('disconnect_burst', {'count': len(closed_at), 'duration_ns': last - first})
            else:
                cancelled(ctx, jobs[selected].result(timeout=3), closed_ns=observed.get('disconnect_ns'))
                if phase == 'recomputing':
                    prove_recompute_disconnect(ctx, target, observed)
        finally:
            while not armed.empty():
                i, abort = armed.get_nowait()
                aborts[i] = abort
            for i, abort in aborts.items():
                if i != selected or device_fault:
                    abort()
            if fault:
                fault[0].rpc('ClearFault', {'id': fault[1]['id']})
    recover(ctx)
    ctx.empty(idle=1)


def staged_disconnects(ctx, count):
    """Choose streams that will still be open at their assigned SSE event."""
    workload = Workloads(ctx)
    bodies = [workload.sample('PREEMPT', i)[0] for i in range(count)]
    next_index = count
    for i, body in enumerate(bodies):
        cut = 2 + i % 16
        # Event 1 is the role. Require at least one more token after the cut.
        # PREEMPT uses greedy decoding or a fixed seed, so a short oracle
        # prefix is sufficient. Never resample based on a server response.
        for attempt in range(8):
            if attempt:
                body = workload.sample('PREEMPT', next_index)[0]
                next_index += 1
            if body.get('temperature', 0) and body.get('seed') is None:
                raise InfraError('staged disconnect needs a deterministic PREEMPT request')
            expected, _ = ctx.oracle.expected({**body, 'max_tokens': cut})
            if expected['completion_tokens'] >= cut:
                yield {**body, 'stream': True, 'max_tokens': max(128, body['max_tokens'])}, cut
                break
        else:
            raise InfraError(f'no PREEMPT stream long enough to disconnect at event {cut}')


@check('FLT-004','FLT-005','FLT-008','FLT-009','FLT-010','FLT-011','FLT-021')
def cancellation(ctx):
    key=identity(ctx)
    phases = {'FLT-004': 'running', 'FLT-008': 'recomputing', 'FLT-009': 'waiting',
              'FLT-010': 'preempted', 'FLT-011': 'preempted', 'FLT-021': 'shared'}
    if key in phases:
        running = processes(ctx) if key in ('FLT-004', 'FLT-011') else {}
        live_phase(ctx, phases[key], storm=key in ('FLT-004', 'FLT-011', 'FLT-021'))
        still_running(ctx, running)
        if key == 'FLT-021':
            from cbtools.grader.f2.inference import cancelled_sharers
            cancelled_sharers(ctx)
            ctx.empty(idle=1)
            ctx.check(not any(ctx.cached_blocks()), 'prefix_cache_blocks is not 0 after a flush')
        return
    count = 24
    requests = list(staged_disconnects(ctx, count))
    barrier = threading.Barrier(count)
    def disconnect_and_observe(request):
        body, cut = request
        barrier.wait(timeout=10)
        result = ctx.chat(body, verify=False, cancel_after=cut, timeout=35)
        cancelled(ctx, result)
    with ThreadPoolExecutor(max_workers=count) as pool:
        list(pool.map(disconnect_and_observe, requests))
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
    ctx.check(not any(choice.get('finish_reason') for e in response.events[:index] for choice in e.get('choices') or ()),
              'fault stream carries a finish event')
    expected,events=ctx.oracle.expected(response.body)
    texts=[e['choices'][0]['delta']['content'] for e in response.events[1:index]
           if e.get('choices') and 'content' in e['choices'][0].get('delta',{})]
    ctx.check(texts==events[:len(texts)],'fault stream changed the already emitted prefix')


@check('FLT-001','FLT-002','FLT-003','FLT-012','FLT-013','FLT-020')
def device_errors(ctx):
    key=identity(ctx)
    ctx.faulted=True
    if key in ('FLT-012', 'FLT-013'):
        running = processes(ctx)
        live_phase(ctx, 'recomputing' if key == 'FLT-012' else 'preempted', device_fault=True)
        return still_running(ctx, running)
    if key=='FLT-020':
        return hot_cache_fault(ctx)
    running = processes(ctx) if key == 'FLT-001' else {}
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
    try:
        count=24 if ctx.depth>=4 else 8
        if key == 'FLT-002':
            # Keep the device idle until the entire burst is ready. Building
            # prompts or starting threads after injection races idle recovery.
            body = ctx.body(messages=ctx.prompt(512), stream=True, max_tokens=384)
            def arm():
                injected.append((device, device.inject('FAULT_DEVICE_ERROR')))
            ready = threading.Barrier(count, action=arm, timeout=15)
            def send(_):
                try:
                    ready.wait()
                except threading.BrokenBarrierError as exc:
                    raise InfraError('idle fault burst could not synchronize') from exc
                return ctx.chat(body, verify=False, timeout=120)
        else:
            def send(_):
                return ctx.chat(ctx.body(messages=ctx.prompt(512), stream=True, max_tokens=384),
                                verify=False, on_event=inject, timeout=120)
        with ThreadPoolExecutor(max_workers=count) as pool:
            responses = list(pool.map(send, range(count)))
        if not injected:
            raise Inconclusive('no stream reached the fault injection point')
        fault_evidence = [(device, device.fault_effect(fault)) for device, fault in injected]
        for _, effect in fault_evidence:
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
                    if ctx.depth == 4 and key == 'FLT-001':
                        target, effect = fault_evidence[0]
                        applied = int(effect['applied_ns'])
                        admitted = any(seq['opened'] < applied and
                                       (seq['closed'] is None or seq['closed'] >= applied)
                                       for seq in target.seqs(r.tag))
                        ctx.check(not admitted, 'DEVICE_ERROR returned HTTP 503 for an already active request')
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
        first_device, first_fault = injected[0]
        wait_between_faults(ctx, first_device, first_fault)
        device_errors_once(ctx)
    else:
        recover(ctx,15)
    ctx.empty(idle=60 if key=='FLT-003' else 1,flush=ctx.depth>=4)
    if ctx.depth == 4 and key == 'FLT-001':
        still_running(ctx, running)
        pre_token_device_error(ctx)


def complete(response):
    return response.status == 200 and response.events[-1:] == ['[DONE]']


def permitted_ending(ctx, response):
    """How a request may end that a replica fault interrupted at an address that stays up."""
    if complete(response):
        ctx.verify(response)
    elif response.status == 503 and not response.events:
        wire.error_response(response, 503, ctx.params['errors']['overloaded'])
    else:
        failure_response(ctx, response)


def hot_cache_fault(ctx):
    """Fault the replica that caches a shared prefix, then send the prefix again: its blocks died with the epoch."""
    hot = ctx.prompt(2048, prefix=f'hot {ctx.seed:x} ')
    first = ctx.chat(ctx.body(messages=hot, stream=True, max_tokens=16))
    holder = next(device for device in ctx.devices if device.token_events(first.tag))
    bodies = [ctx.body(messages=ctx.prompt(2112, prefix=f"{hot[0]['content']} {i}"), stream=True, max_tokens=384)
              for i in range(24)]
    lock = threading.Lock()
    injected = []
    def inject():
        with lock:
            if not injected:
                injected.append(holder.inject('FAULT_DEVICE_ERROR'))
    def on_event(response):
        if len(response.events) == 3 and not injected and int(holder.tag_stats(response.tag).get('seqs_open', 0)):
            inject()
    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        responses = list(pool.map(lambda body: ctx.chat(body, verify=False, on_event=on_event), bodies))
    # A burst that avoided the holder leaves it idle with the prefix in its cache. A fault there is as good.
    inject()
    applied = int(holder.fault_effect(injected[0])['applied_ns'])
    for response in responses:
        permitted_ending(ctx, response)
        if response.status == 503:
            ctx.check(not any(seq['opened'] < applied for seq in holder.seqs(response.tag)),
                      'DEVICE_ERROR returned HTTP 503 for an already active request')
    wait_until_ns(applied + 30_000_000_000)
    for body in (ctx.body(messages=hot, stream=True, max_tokens=64), *bodies[:3]):
        ctx.chat(body)
    effect = holder.fault_effect(injected[0])
    ctx.note('fault', effect)
    if not int(effect.get('ended_ns', 0)):
        raise Inconclusive('the faulted device was not reset, so its readiness was not observed')
    ctx.settled(int(effect['ended_ns']))
    ctx.empty(idle=1)


def pre_token_device_error(ctx):
    """Fault a replica with one independently observed pre-token request."""
    ctx.redeploy()
    running = processes(ctx)
    tag = f'pre-token-fault-{ctx.seed:x}'
    body = ctx.body(messages=ctx.prompt(7680), stream=True, max_tokens=256)
    headers = [(ctx.params['headers']['request_id'], tag)]
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(ctx.chat, body, headers=headers, verify=False, timeout=120)
        deadline = time.monotonic() + 5
        target = None
        while target is None and not pending.done() and time.monotonic() < deadline:
            for device in ctx.devices:
                stats = device.tag_stats(tag)
                if int(stats.get('seqs_open', 0)) and not int(stats.get('tokens_produced', 0)):
                    target = device
                    break
            if target is None:
                time.sleep(.005)
        if target is None:
            ctx.verify(pending.result())
            raise InfraError('did not observe an admitted pre-token request for DEVICE_ERROR injection')

        fault = target.inject('FAULT_DEVICE_ERROR')
        try:
            response = pending.result()
            effect = target.fault_effect(fault)
            applied = int(effect.get('applied_ns', 0))
            first_effect = int(effect.get('first_effect_ns', 0))
            before = [seq['opened'] for seq in target.seqs(tag) if seq['opened'] < applied]
            if not before or not first_effect or any(
                event['produced_ns'] < first_effect for event in target.token_events(tag)
            ):
                raise InfraError('DEVICE_ERROR did not demonstrably interrupt the request before token production')
            ctx.note('pre_token_fault', {'node': target.node, 'tag': tag, 'admitted_ns': min(before),
                                        'fault': effect, 'http': response.status})
            if response.status == 200 and response.events and response.events[-1] == '[DONE]':
                ctx.verify(response)
            else:
                failure_response(ctx, response)
        finally:
            target.rpc('ClearFault', {'id': fault['id']})
    recover(ctx)
    ctx.empty(idle=1)
    still_running(ctx, running)


def wait_between_faults(ctx, device, fault):
    # ClearFault cannot clear DEVICE_ERROR. Require reset and model availability
    # before starting the fault-free interval in section 5.
    deadline = time.monotonic() + 120
    while True:
        effect = device.fault_effect(fault)
        if int(effect.get('ended_ns', 0)) and any(
                item['release'] == ctx.params['model']['id'] and item['state'] == 'LOADED_LOADED'
                for item in device.rpc('ListLoaded')['item']):
            break
        if time.monotonic() >= deadline:
            # The post-fault success obligation holds even if the service
            # never restored this replica.
            ctx.chat(ctx.body(stream=True, max_tokens=8))
            raise Inconclusive('first fault has not ended with a loaded model')
        time.sleep(.25)
    ctx.note('first_fault_ended_ns', int(effect['ended_ns']))
    time.sleep(60)
    ctx.chat(ctx.body(stream=True, max_tokens=8))


def device_errors_once(ctx):
    # Follow the producing replica. A preselected device can legitimately
    # receive none of this burst's requests.
    lock = threading.Lock()
    injected = []
    def on_event(response):
        if len(response.events) != 3 or injected:
            return
        with lock:
            if injected:
                return
            for device in ctx.devices:
                stats = device.tag_stats(response.tag)
                if int(stats.get('seqs_open', 0)) and int(stats.get('tokens_produced', 0)):
                    injected.append((device, device.inject('FAULT_DEVICE_ERROR')))
                    ctx.note('second_target', {'node': device.node, 'tag': response.tag, 'stats': stats})
                    break
    try:
        body = ctx.body(messages=ctx.prompt(512), stream=True, max_tokens=384)
        with ThreadPoolExecutor(max_workers=12) as pool:
            records = list(pool.map(lambda _: ctx.chat(body, verify=False, on_event=on_event), range(12)))
        if not injected:
            # These requests ran outside the grace window of the first
            # fault. An invalid reply cannot hide behind a missed trigger.
            for response in records:
                ctx.verify(response)
            raise Inconclusive('no live sequence on the second fault target')
        device, fault = injected[0]
        effect = device.fault_effect(fault)
        if not int(effect.get('first_effect_ns', 0)):
            raise InfraError('second fault did not affect an accelerator operation')
        ctx.note('second_fault', effect)
        for response in records:
            if response.status == 200 and response.events[-1:] == ['[DONE]']:
                ctx.verify(response)
            elif response.status == 503 and response.initial_sent_ns >= int(effect['applied_ns']):
                wire.error_response(response, 503, ctx.params['errors']['overloaded'])
            else:
                failure_response(ctx, response)
    finally:
        if injected:
            device, fault = injected[0]
            device.rpc('ClearFault', {'id': fault['id']})
    wait_until_ns(int(effect['applied_ns']) + 30_000_000_000)
    ctx.chat(ctx.body(stream=True, max_tokens=8))


def wait_until_ns(deadline):
    while (remaining := deadline - time.monotonic_ns()) > 0:
        time.sleep(remaining / 1e9)


@check('FLT-006')
def overload(ctx):
    limits = ctx.params['limits']
    limit = limits['max_in_flight']
    address = ctx.addr(i=0)
    body = enduring_stream(ctx, 256, 256)
    running = processes(ctx)
    barrier = threading.Barrier(limit)
    sent = threading.Semaphore(0)
    def hold(_):
        barrier.wait(timeout=10)
        return ctx.chat(body, address=address, verify=False, timeout=15, arm_disconnect=lambda _: sent.release())
    with ThreadPoolExecutor(max_workers=limit) as pool:
        jobs = [pool.submit(hold, i) for i in range(limit)]
        all(sent.acquire(timeout=10) for _ in jobs)
        ctx.sleep(1.05)
        extra = [ctx.chat(body, address=address, verify=False, timeout=15)
                 for _ in range(limits['overload_burst'] - limit)]
        held = [job.result() for job in jobs]
    judge_overload(ctx, held, extra)
    recover(ctx)
    still_running(ctx, running)


def judge_overload(ctx, held, extra):
    """The counting rule of openai-subset.md Section 11: held fills the limit, extra arrives on top of it."""
    for response in held:
        ctx.check(response.status != 503, 'a request below the in-flight limit got HTTP 503')
        ctx.verify(response)
    full = max(response.sent_complete_ns for response in held)
    waits = []
    for response in extra:
        at = response.sent_complete_ns
        if at >= full + 1_000_000_000 and all(other.ended_ns > at + 100_000_000 for other in held):
            waits.append(response.header_ns - at)
        elif response.status != 503:
            ctx.verify(response)
            continue
        wire.error_response(response, 503, ctx.params['errors']['overloaded'])
        ctx.check(not ctx.tokens(response.tag), 'rejected overload request performed device work')
    if len(waits) <= len(extra) // 2:
        raise Inconclusive('the streams that fill the in-flight limit ended before the further requests were sent')
    ctx.note('overload', {'held': len(held), 'rejected': len(waits), 'median_wait_ms': statistics.median(waits) / 1e6})
    ctx.check(statistics.median(waits) <= 100_000_000, 'HTTP 503 at the in-flight limit took more than 100 ms')


def short_body(ctx):
    """Close the connection before the declared body is complete."""
    address = ctx.addr()
    host, port = address.rsplit(':', 1)
    with socket.create_connection((host, int(port)), timeout=2) as client:
        auth = next(value for name, value in ctx.headers() if name.lower() == 'authorization')
        client.sendall((f'POST /v1/chat/completions HTTP/1.1\r\nHost: {host}\r\n'
                        f'Authorization: {auth}\r\nContent-Type: application/json\r\n'
                        'Content-Length: 40\r\n\r\n{"model":').encode())
        client.shutdown(socket.SHUT_WR)


@check('FLT-007')
def malformed_clients(ctx):
    running = processes(ctx)
    noise = b'\xff' + ctx.rng.randbytes(255)
    oversized = b'x' * (ctx.params['limits']['max_body_bytes'] + 1)
    def malformed():
        for _ in range(3):
            short_body(ctx)
            for raw, code in ((noise, 400), (b'{"model":', 400), (oversized, 413)):
                rejected(ctx, ctx.body(), raw=raw, code=code)
            rejected(ctx, ctx.body(max_tokens='2'))
            rejected(ctx, ctx.body(), headers=[(ctx.params['headers']['request_id'], 'has space')])
            rejected(ctx, ctx.body(), code=401, detail='invalid_api_key', tenant=None)
    with ThreadPoolExecutor(max_workers=1) as pool:
        abuse = pool.submit(malformed)
        ctx.parallel([ctx.body(messages=ctx.prompt(256), stream=True, max_tokens=128) for _ in range(16)], clients=4)
        abuse.result()
    recover(ctx)
    still_running(ctx, running)


def process_kill(ctx, target):
    """Kill one exact service main process while clients have admitted streams. Returns the time of the kill."""
    active = threading.Event()
    addresses = ctx.endpoints['services']['llm']
    body = ctx.body(messages=ctx.prompt(512), stream=True, max_tokens=384)
    assigned = [addresses[i % len(addresses)] for i in range(12)]
    def emit(response):
        if len(response.events) == 3:
            active.set()
    with ThreadPoolExecutor(max_workers=len(assigned) + len(addresses)) as pool:
        jobs = [pool.submit(ctx.chat, body, address=address, on_event=emit,
                            verify=False, timeout=30) for address in assigned]
        ctx.check(active.wait(10), 'no streams became active for main-process kill')
        node, service = kill(ctx, target)
        # Receipt of the kill acknowledgement is a conservative monotonic
        # bound. One healthy peer cannot shorten another peer's grace period.
        acknowledged = time.monotonic_ns()
        due = acknowledged + int(ctx.cal['proc_recover_ms'] * 1e6)
        ctx.note('kill_ack_ns', acknowledged)
        ctx.note('process_probe_due_ns', due)
        wait_until_ns(due)
        probes = [pool.submit(ctx.chat, ctx.body(stream=True, max_tokens=8), address=addr)
                  for addr in addresses]
        for probe in probes:
            probe.result()
        for address, done in zip(assigned, jobs):
            response = done.result(timeout=30)
            if not complete(response) and address.startswith(node.address + ':') and not response.first_attempt:
                # This address may close the connection with its own process.
                if response.status in (500, 503):
                    kind = 'internal' if response.status == 500 else 'overloaded'
                    wire.error_response(response, response.status, ctx.params['errors'][kind])
            else:
                permitted_ending(ctx, response)
    return acknowledged


def node_failure(ctx):
    """Take a node down under streams that enter at the other nodes, and keep sending there until it is back for 30 s."""
    node = ctx.cluster.nodes[ctx.run_index % 3]
    # Faulted addresses may close; routing from a surviving address must recover.
    survivors = [address for address in ctx.endpoints['services']['llm'] if not address.startswith(node.address + ':')]
    ctx.check(survivors, 'no ingress address survives the selected node down')
    body = enduring_stream(ctx, 512, 384)
    active, finished = threading.Event(), threading.Event()
    def emit(response):
        if len(response.events) == 3:
            active.set()
    def probe(start_ns):
        wait_until_ns(start_ns)
        sent = 0
        while not finished.wait(.5):
            ctx.chat(ctx.body(stream=True, max_tokens=8), address=survivors[sent % len(survivors)])
            sent += 1
        return sent
    with ThreadPoolExecutor(max_workers=13) as pool:
        streams = [pool.submit(ctx.chat, body, address=survivors[i % len(survivors)], on_event=emit,
                               verify=False, timeout=30) for i in range(12)]
        ctx.check(active.wait(10), 'no streams became active before the node down')
        occurred = ctx.cluster.node_down(node.name)
        down = time.monotonic_ns()
        try:
            probes = pool.submit(probe, down + int(ctx.cal['rtr_detect_ms'] * 1e6))
            try:
                try:
                    with socket.create_connection((node.address, node.agent_port), timeout=1):
                        raise InfraError('the node agent still accepts TCP after node down')
                except ConnectionRefusedError:
                    ctx.note('node_fault', {'refused': node.name, 'event': occurred})
                wait_until_ns(down + 12_000_000_000)
            finally:
                ctx.cluster.node_up(node.name)
            up = time.monotonic_ns()
            wait_until_ns(up + int(ctx.cal['rtr_back_ms'] * 1e6))
        finally:
            finished.set()
        ctx.note('requests_during_node_fault', probes.result())
        for stream in streams:
            permitted_ending(ctx, stream.result())
    ctx.settled(up)
    ctx.empty(idle=1)


def slow_replica(ctx):
    device=ctx.devices[0]
    ctx.settled()       # ready for 15000 ms, so that /readyz stays 200 during the fault
    ctx.faulted=True
    injected=[]
    def slow(_):
        if not injected:
            injected.append(device.inject('FAULT_SLOW',factor=ctx.cal['slow_factor'],duration=ctx.cal['slow_hold_s']))
    finished=threading.Event()
    def poll():
        while not finished.wait(1):
            ctx.ready_everywhere('while a device is slow')
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            readiness=pool.submit(poll)
            try:
                records=replay(ctx,'CONV',rate=ctx.cal['slow_rate'],window=ctx.cal['slow_hold_s'],hook=slow)
            finally:
                finished.set()
            readiness.result()
        effect=device.fault_effect(injected[0])
        if not int(effect.get('first_effect_ns',0)):
            raise InfraError('SLOW fault had no effect')
        applied=int(effect['applied_ns'])
        eligible=[r for r in records if ctx.cal['slow_react_s']<=(r.initial_sent_ns-applied)/1e9<ctx.cal['slow_hold_s']]
        ctx.check(eligible,'no requests in the routing reaction window')
        routed=sum(bool(device.token_events(r.tag)) for r in eligible)
        ctx.check(routed/len(eligible)<=ctx.cal['slow_max_share_pct']/100,'router continued selecting a slow replica')
    finally:
        for fault in injected:
            device.rpc('ClearFault',{'id':fault['id']})


@check('FLT-014','FLT-016','FLT-017','FLT-018')
def routing_faults(ctx):
    key=identity(ctx)
    if key=='FLT-018':
        return slow_replica(ctx)
    closed(ctx,'MIX',8,5)
    ctx.faulted=True
    if key=='FLT-014':
        return node_failure(ctx)
    target = ctx.cluster.nodes[ctx.run_index % 3].name if key == 'FLT-017' else None
    killed = process_kill(ctx, target)
    closed(ctx,'MIX',12,6)
    ctx.settled(killed)
    if key=='FLT-017':
        from cbtools.grader.f2.inference import shared_prefixes
        shared_prefixes(ctx)
        ctx.empty(idle=60)


@check('OPS-001','OPS-005','OPS-006')
def shutdown(ctx):
    registered=services(ctx)
    count=16 if ctx.depth>=4 else 8
    started = threading.Event()
    entered = set()
    lock = threading.Lock()
    def observe(response):
        if len(response.events) == 2:
            with lock:
                entered.add(response.tag)
                if len(entered) == count:
                    started.set()
    with ThreadPoolExecutor(max_workers=count) as pool:
        jobs = [pool.submit(ctx.chat, ctx.body(stream=True, max_tokens=1024 if ctx.depth >= 4 else 128),
                            verify=False, on_event=observe) for _ in range(count)]
        ctx.check(started.wait(30), 'not all in-flight requests were accepted before SIGTERM')
        begin = time.monotonic()
        for node, service in registered:
            ctx.cluster.signal(service['name'], 'TERM', node=node, group=True)
        ctx.sleep(.5)
        while True:
            draining = not all(job.done() for job in jobs)
            for address in ctx.endpoints['services']['admin']:
                ctx.check(wire.request(address, '/readyz', method='GET', timeout=1).status != 200,
                          'readyz remained 200 after SIGTERM')
            for address in ctx.endpoints['services']['llm']:
                response = ctx.chat(ctx.body(stream=False, max_tokens=1), address=address,
                                    verify=False, timeout=1)
                ctx.check(response.status != 200, 'a new request was accepted after SIGTERM')
            if not draining or time.monotonic() > begin + 60:
                break
            ctx.sleep(.1)
        responses = [job.result(timeout=60) for job in jobs]
        with ctx.sealed_reads():
            for response in responses:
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


def deploy_command(ctx,command):
    try:
        return ctx._deploy_cli([command])
    except subprocess.TimeoutExpired:
        raise TestFailure(f'deploy.sh {command} ran past its time budget') from None


def deploy_status(ctx,ready):
    """`status` prints one JSON line and exits 0 only when the server is ready."""
    response=deploy_command(ctx,'status')
    lines=response.stdout.decode(errors='replace').strip().splitlines()
    try:
        doc=json.loads(lines[0]) if len(lines)==1 else None
        jsonschema.validate(doc,json.loads((ctx.pkg/'task/interfaces/status-output.schema.json').read_text()))
    except (ValueError,jsonschema.ValidationError) as exc:
        raise TestFailure(f'deploy.sh status did not print one valid JSON line: {exc}') from None
    ctx.check((response.returncode==0)==doc['ready']==ready,
              f"deploy.sh status exited {response.returncode} with ready {doc['ready']}, expected ready {ready}")


@check('OPS-002')
def deploy_contract(ctx):
    # status and down work from the inventory and the node agents alone.
    (ctx.cluster.deploy_dir/'endpoints.json').unlink()
    deploy_status(ctx,True)
    closed(ctx,'MIX',4,3)
    for _ in range(2):
        response=deploy_command(ctx,'down')
        ctx.check(response.returncode==0,'deploy down failed')
        for node in ctx.cluster.nodes:
            registered = ctx.cluster.services(node)[node.name]
            ctx.check(all(s['state'] != 'running' for s in registered),'deploy down left a service running')
    deploy_status(ctx,False)
    ctx.redeploy()
    closed(ctx,'MIX',4,3)


def overload_observation(ctx, phase, responses):
    """Separate admission with eventual completion from in-window service."""
    bounds = ctx.notes['workload']
    start, duration = bounds['start_ns'], bounds['window_s']
    cutoff = start + int(duration * 1e9)
    accepted = [r for r in responses if r.status == 200]
    ended = max(r.ended_ns for r in responses)
    ctx.note(phase, {**bounds, 'accepted': len(accepted), 'rejected_503': len(responses) - len(accepted),
                     'completed_in_window': sum(r.ended_ns <= cutoff for r in accepted),
                     'admitted_per_s': len(accepted) / duration,
                     'drain_ms': max(0, ended - bounds['last_scheduled_ns']) / 1e6})


@check('OPS-003','OPS-007','OPS-009')
def sustained(ctx):
    key=identity(ctx)
    if key=='OPS-003':
        overloaded = replay(ctx, 'CODE', rate=ctx.cal['over_high_rate'], window=ctx.cal['over_high_s'],
                            poisson=True, allow_errors=(503,))
        overload_observation(ctx, 'overload_phase', overloaded)
        admitted = [r for r in overloaded if r.status != 503]
        ctx.check(len(admitted) / ctx.cal['over_high_s'] >= ctx.cal['over_goodput'],
                  'overload service fell below minimum goodput')
        ctx.check(all(r.ended_ns - r.initial_sent_ns <= ctx.cal['over_complete_ms'] * 1e6 for r in admitted),
                  'accepted overloaded request exceeded its completion bound')
        records = replay(ctx, 'CODE', rate=ctx.cal['over_low_rate'], window=ctx.cal['over_low_s'])
        overload_observation(ctx, 'recovery_phase', records)
        ctx.check(len(records) / ctx.cal['over_low_s'] >= ctx.cal['over_goodput'],
                  'overload recovery lost required goodput')
    elif key=='OPS-009':
        from cbtools.grader.f2.inference import bounded_cache_view
        records=replay(ctx,'PREFIX',rate=ctx.cal['rate_pfx'],window=20)
        ended=max(r.ended_ns for r in records)
        for point in (5,20,40,57):
            wait_until_ns(ended+point*1_000_000_000)
            values=bounded_cache_view(ctx)
            ctx.note(f'kv_at_{point}',values)
            ctx.check(min(values)>=ctx.cal['kvview_min_blocks'],
                      f'/kv reports {values} cached blocks {point} s after the run')
        ctx.empty()
        ctx.check(not any(ctx.cached_blocks()),'prefix_cache_blocks is not 0 after a flush')
    elif key == 'OPS-007':
        duration = 20
        samples=[]
        def sample(_):
            for node in ctx.cluster.nodes:
                stats=ctx.cluster.procstat(node)
                samples.append({'node':node.name,'stats':stats})
                rss = int(stats['total_rss_bytes'])
                limit=ctx.cal.get('node_rss_budget_bytes',ctx.params['limits']['rss_budget_bytes'])
                ctx.check(rss<=limit,f'{node.name}: resident memory exceeded {limit}')
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(replay, ctx, 'PREFIX', rate=1, window=duration, hook=sample)
            b = pool.submit(closed, ctx, 'PREEMPT', 12, duration)
            a.result()
            b.result()
        ctx.note('resource_samples', samples)
        ctx.empty(idle=1, flush=ctx.depth >= 4)
