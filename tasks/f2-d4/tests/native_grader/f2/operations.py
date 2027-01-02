"""Cancellation, fault injection, shutdown, recovery and resource checks."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import socket
import subprocess
from queue import Empty, Queue
import threading
import time

import jsonschema

from cbtools.runtime.namespace import AgentError
from native_grader.context import InfraError, Inconclusive, TestFailure
from native_grader.f2 import cases, clients, replicas, wire
from native_grader.f2.api import rejected
from native_grader.f2.metrics import recomputations
from native_grader.f2.registry import check
from native_grader.f2.workloads import Workloads, closed, replay

SECOND = 1_000_000_000


def identity(ctx):
    return ctx.test['id'].split('-', 2)[2]


def registered(ctx, node):
    result = ctx.cluster.services(node)[node.name]
    return result['services'] if isinstance(result, dict) else result or []


def services(ctx):
    result = [(node, item) for node in ctx.cluster.nodes for item in registered(ctx, node)
              if item['state'] == 'running']
    ctx.check(result, 'deployment registered no running services')
    return result


def processes(ctx):
    """The main process of every running service."""
    return {(node.name, service['name']): service['pid'] for node, service in services(ctx)}


def still_running(ctx, before):
    after = processes(ctx)
    changed = [f'{node}/{name}' for (node, name), pid in before.items() if after.get((node, name)) != pid]
    ctx.check(not changed, f'server processes exited or were restarted: {changed}')


def enduring_stream(ctx, prompt_tokens, max_tokens):
    """A streaming request whose oracle output reaches max_tokens."""
    for attempt in range(64):
        prompt = ctx.prompt(prompt_tokens, prefix=f'{ctx.seed:x} {attempt} ')
        body = ctx.body(messages=prompt, stream=True, max_tokens=max_tokens)
        if ctx.oracle.expected(body)[0]['completion_tokens'] == max_tokens:
            return body
    raise InfraError('every candidate stream reaches the EOS token early')


def recover(ctx, *, since_ns=None):
    """Measure the complete eight-token probe against the last affected request."""
    if since_ns is None:
        since_ns = max((r.ended_ns for r in ctx.records), default=time.monotonic_ns())
    deadline = since_ns + 15 * SECOND
    while time.monotonic_ns() < deadline:
        timers = []

        def arm(response, close):
            timer = threading.Timer(max(0, (min(deadline, response.arrived_ns + 2 * SECOND)
                                             - time.monotonic_ns()) / SECOND), close)
            timers.append(timer)
            timer.start()

        try:
            response = ctx.chat(ctx.body(stream=True, max_tokens=8), verify=False, timeout=2, on_sent=arm)
        finally:
            for timer in timers:
                timer.cancel()
        if response.cancelled or (response.error and 'TimeoutError' in response.error):
            continue
        # A device failure cannot excuse a refusal or an error event.
        ctx.verify(response)
        ctx.check(response.ended_ns <= deadline, 'recovery stream ended after the recovery deadline')
        ctx.note('recovery', {'tag': response.tag, 'since_ns': since_ns, 'ended_ns': response.ended_ns})
        return
    raise TestFailure('no successful inference within 15 s after the disturbance')


def check_disconnects(ctx, responses, *, reset=None):
    """Check every close against its own device deadline, including non-streaming clients."""
    clients.gone(ctx, responses)
    for device in ctx.devices:
        with device.sealed_reads():
            for response in responses:
                deadline = response.ended_ns + SECOND
                for seq in device.seqs(response.tag):
                    # DEVICE_ERROR drops all KV without writing individual
                    # sequence closes. It cannot close a later incarnation.
                    end = seq['closed']
                    if end is None and reset and device is reset[0] and seq['opened'] <= reset[1]:
                        end = reset[1]
                    ctx.check(end is not None and end <= deadline,
                              f'{device.node}: cancelled request {response.tag} kept a sequence past 1000 ms')


def cancelled(ctx, response):
    ctx.check(response.cancelled, 'cancellation did not reach an outstanding stream')
    check_disconnects(ctx, [response])


def record_effect(ctx, device, fault, name='fault', *, idle_epoch=None):
    """Record a real device failure and its recovery interval in device time."""
    effect = device.fault_effect(fault)
    # GetStats can detect a fault without any work call failing. In the two idle
    # scenarios allow polling to catch up, then require the simulator's reset
    # record and a new device epoch. Live interruptions still need a failed call.
    deadline = time.monotonic() + 60
    while (idle_epoch is not None and effect.get('phase') == 'FAULT_ACTIVE'
           and not int(effect.get('first_effect_ns', 0)) and time.monotonic() < deadline):
        time.sleep(.25)
        effect = device.fault_effect(fault)
    applied, first = (int(effect.get(key, 0)) for key in ('applied_ns', 'first_effect_ns'))
    ended = int(effect.get('ended_ns', 0))
    if (not first and idle_epoch is not None and effect.get('kind') == 'FAULT_DEVICE_ERROR'
            and effect.get('phase') == 'FAULT_ENDED' and effect.get('ended_by') == 'FAULT_END_RESET'
            and effect.get('id') == fault['id'] and 0 < applied == int(fault.get('applied_ns', 0)) <= ended):
        stats = device.stats()
        if stats.get('state') != 'DEVICE_STATE_READY' or int(stats['epoch']) == idle_epoch:
            raise InfraError(f'{device.node}: reset did not restore the device in a new epoch')
        ctx.note(f'{name}_reset', {'previous_epoch': idle_epoch, 'epoch': int(stats['epoch'])})
    elif not applied or first < applied or (ended and first > ended):
        raise InfraError(f'{device.node}: injected DEVICE_ERROR did not affect an accelerator operation')
    ctx.note(name, {'node': device.node, **effect})
    ctx.faults.append([applied, ended or None])
    return effect


def verify_post_fault_recovery(ctx, effect):
    """Probe the entire recovery window, with no grace period for a refusal."""
    injected_ns = int(effect['applied_ns'])
    schedule = (1, 15, 30, 31)

    def request_after(delay):
        due_ns = injected_ns + delay * SECOND
        wait_until_ns(due_ns)
        response = ctx.chat(ctx.body(stream=True, max_tokens=8), verify=False)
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
    for response, proof in messages:
        expected = ctx.verify(response)
        proof.update(oracle_match=True, tokens=expected['completion_tokens'], text=expected['text'])
        start_slip = proof['sent_ns'] - proof['due_ns']
        end_slip = (proof['sent_complete_ns'] or proof['send_error_ns']) - proof['due_ns']
        proof.update(dispatch_slip_ns=start_slip, send_slip_ns=end_slip,
                     collector_qualified=0 <= start_slip <= end_slip <= 250_000_000)
    if not all(proof['collector_qualified'] for _, proof in messages):
        raise Inconclusive('collector lacked a timed full send or transport refusal within 250 ms')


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


def prove_recompute(ctx, device, observation, at):
    """Observe a new prefill on the resumed sequence before it sampled the next token."""
    tag = observation['tag']
    previous_end = observation['previous_end_ns']
    with device.sealed_reads():
        attempts = {(row['epoch'], row['seq']) for row in device.seqs(tag)
                    if previous_end < row['opened'] <= at and (row['closed'] is None or row['closed'] >= at)}
        prefill = [step for step, entry in device.tag_entries(tag)
                   if (step[1], entry[1]) in attempts and entry[4] & 3 == 3 and step[4] <= at]
        sampled = [row['produced_ns'] for row in device.token_events(tag)
                   if (row['epoch'], row['seq']) in attempts]
    observation['verified_recompute_steps'] = [step[0] for step in prefill]
    observation['first_new_token_ns'] = min(sampled, default=None)
    if not prefill or (sampled and min(sampled) <= at):
        raise Inconclusive('the interruption did not land during recomputation before the next sampled token')


def live_phase(ctx, phase, *, device_fault=False, storm=False):
    """Observe pressure, then interrupt an affected live request at its boundary."""
    count = 24 if phase in ("running", "shared") else 36
    if phase == 'waiting':
        # Leave some clients for a second wave. An eager scheduler may open
        # every sequence in the initial burst before pressure becomes visible.
        count = 60
    tags = [ctx.new_tag() for _ in range(count)]
    if phase == 'shared':
        common = ctx.prompt(2048, prefix=f'common prompt {ctx.seed:x} ')
        ctx.chat(ctx.body(messages=common, stream=True, max_tokens=12))
        bodies = [ctx.body(messages=common, stream=True, max_tokens=512) for _ in tags]
    elif phase == 'waiting':
        bodies = [ctx.body(messages=ctx.prompt(4096 + 128 * (i % 7), prefix=f'{ctx.seed:x} {i} '),
                           stream=True, max_tokens=3072) for i in range(count)]
    else:
        bodies = [cases.lasting(ctx, 2304 + 128*(i % 5), stream=True, max_tokens=2688)
                  for i in range(count)]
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
    recovery_probe = device_fault and phase == 'preempted'
    sent_at = {}

    def send(i):
        if i < initial:
            start.wait(timeout=10)
        def register(response, close):
            sent_at[i] = response.sent_complete_ns
            armed.put((i, close))
        return ctx.chat(bodies[i], headers=[(ctx.params['headers']['request_id'], tags[i])],
                        verify=False, on_sent=register)

    with ThreadPoolExecutor(max_workers=count) as pool:
        jobs = [pool.submit(send, i) for i in range(initial)]
        deadline = time.monotonic() + 120
        second_wave = time.monotonic() + 2
        try:
            while time.monotonic() < deadline and selected is None:
                while True:
                    try:
                        i, abort = armed.get_nowait()
                    except Empty:
                        break
                    aborts[i] = abort
                # A request that already failed cannot supply a phase witness.
                for i, job in enumerate(jobs):
                    if job.done() and not job.result().cancelled and job.result().status != 200:
                        ctx.verify(job.result())
                if all(job.done() for job in jobs) and len(jobs) == count:
                    break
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
                # A reserve may account for most of a device. Require actual
                # open requests as well as allocated blocks on every replica.
                pressured = all(int(stats[device.node]['kv_blocks_allocated']) >=
                                ctx.params['device']['kv_capacity_tokens'] /
                                ctx.params['device']['block_tokens'] * .80 and
                                any(d is device and seq['closed'] is None
                                    for history in histories.values() for d, seq in history)
                                for device in ctx.devices)
                if len(jobs) < count and (pressured or time.monotonic() >= second_wave):
                    jobs.extend(pool.submit(send, i) for i in range(initial, count))
                    continue
                for i, abort in aborts.items():
                    if jobs[i].done() or not sent_at[i] or time.monotonic_ns() < sent_at[i] + clients.TRANSIT:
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
                        target, previous = max(retired, key=lambda pair: pair[1]['closed'])
                        produced = sum(len(d._events.get(tags[i], ())) for d in ctx.devices)
                        if not 0 < produced < bodies[i]['max_tokens']:
                            continue
                    elif phase == 'recomputing' and retired and not active:
                        # Release competing allocations after observing real preemption.
                        # Poll only the selected tag while the accelerator rewrites its prefix.
                        target, previous = max(retired, key=lambda pair: pair[1]['closed'])
                        entries = target.tag_entries(tags[i])
                        if not any(entry[1] == previous['seq'] and entry[3] > 0 for _, entry in entries):
                            continue
                        before = target.tag_stats(tags[i])
                        # Wait for a preempted decoding request. A request preempted
                        # during its first prefill can reuse enough cached blocks
                        # to sample its first token on the very next Step.
                        if int(before['seqs_open']) or not 0 < int(before['tokens_produced']) < bodies[i]['max_tokens']:
                            continue
                        competing = []
                        for index in aborts:
                            history = histories[tags[index]]
                            if index != i and not jobs[index].done() and (
                                    not history or any(d is target for d, _ in history)):
                                competing.append(index)
                        ctx.note('recomputation_setup', {'tag': tags[i], 'node': target.node,
                                 'released': [tags[index] for index in competing],
                                 'preempted': previous, 'before': before})
                        # A preempted request can still find its prompt in the
                        # cache. Flush unused blocks while the other clients
                        # keep the live sequences under pressure.
                        ctx.flush()
                        if not clients.suspended(ctx, tags[i], time.monotonic_ns()):
                            continue
                        with recomputation_observer(target, tags[i], before, deadline) as observer:
                            for index in competing:
                                aborts[index]()
                            line = observer.stdout.readline()
                            if not line:
                                ctx.note('recomputation_observer_exit', observer.stderr.read().strip())
                                raise Inconclusive('no resumed prefill observed')
                            witnessed = json.loads(line)
                            if witnessed['missed']:
                                ctx.note('recomputation_token_after_window', witnessed['live'])
                                raise Inconclusive('recomputation ended before the interruption')
                            observed = {'phase': phase, 'tag': tags[i], 'node': target.node,
                                        'time_ns': time.monotonic_ns(), 'previous_end_ns': previous['closed'],
                                        'before': before, 'live': witnessed['live']}
                            selected = i
                            if device_fault:
                                fault = (target, target.inject('FAULT_DEVICE_ERROR'))
                            else:
                                observed['disconnect_ns'] = abort()
                        break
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
                            if closed := stop_request():
                                closed_at[index] = closed
                    else:
                        observed['disconnect_ns'] = abort()
                        if phase == 'waiting':
                            # Device logs were read sequentially. Reject a
                            # candidate admitted between its read and the cut.
                            if any(seq['opened'] <= observed['disconnect_ns']
                                   for d in ctx.devices for seq in d.seqs(tags[i])):
                                selected = None
                                break
                    break
                if selected is None:
                    time.sleep(.025)
            if selected is None:
                raise Inconclusive(f'bounded device workload did not witness {phase}')
            ctx.note('phase_observation', observed)
            if device_fault:
                target, event = fault
                # The simulator applies the injection synchronously. A preempted
                # tag may not be the one whose operation exposes it first.
                deadline = time.monotonic() + 5
                while not int(target.fault_effect(event).get('first_effect_ns', 0)) and time.monotonic() < deadline:
                    time.sleep(.025)
                effect = record_effect(ctx, target, event)
                at = int(effect['applied_ns'])
                if recovery_probe:
                    verify_post_fault_recovery(ctx, effect)
                else:
                    ctx.chat(ctx.body(stream=True, max_tokens=8))
                responses = [job.result() for job in jobs]
                affected = responses[selected]
                ctx.note('affected_stream', {'tag': affected.tag, 'status': affected.status,
                         'sent_ns': affected.sent_ns, 'ended_ns': affected.ended_ns,
                         'error': affected.error, 'event_count': len(affected.events)})
                survivors = [response for response in responses if not response.cancelled]
                ctx.check(affected in survivors, 'the selected fault target disconnected')
                recover(ctx)
                verify_device_streams(ctx, survivors, at, require_live=False)
                if phase == 'recomputing':
                    prove_recompute(ctx, target, observed, at)
                elif not clients.suspended(ctx, affected.tag, at):
                    raise Inconclusive('the selected request had resumed at injection')
                ctx.faults[-1][1] = int(target.fault_effect(event).get('ended_ns', 0)) or None
            elif storm:
                ctx.check(len(closed_at) > 1, 'disconnect burst did not include multiple outstanding requests')
                first, last = min(closed_at.values()), max(closed_at.values())
                if last - first > 100_000_000 or selected not in closed_at:
                    raise Inconclusive('disconnect burst missed the selected request or exceeded 100 ms')
                wait_until_ns(last + SECOND)
                ctx.empty()
                responses = [job.result() for job in jobs]
                ctx.check(all(responses[i].cancelled for i in closed_at), 'disconnect did not interrupt the stream')
                check_disconnects(ctx, [responses[i] for i in closed_at])
                ctx.verify_many([r for r in responses if not r.cancelled])
                ctx.note('disconnect_burst', {'count': len(closed_at), 'duration_ns': last - first})
                if phase == 'preempted' and not clients.suspended(ctx, tags[selected], closed_at[selected]):
                    raise Inconclusive('the selected request had resumed at disconnect')
            else:
                response = jobs[selected].result()
                cancelled(ctx, response)
                if phase == 'recomputing':
                    prove_recompute(ctx, target, observed, response.ended_ns)
                elif phase == 'preempted' and not clients.suspended(ctx, response.tag, response.ended_ns):
                    raise Inconclusive('the selected request had resumed at disconnect')
        finally:
            while not armed.empty():
                i, abort = armed.get_nowait()
                aborts[i] = abort
            for abort in aborts.values():
                abort()
            if fault:
                fault[0].rpc('ClearFault', {'id': fault[1]['id']})
    responses = [job.result() for job in jobs]
    if not storm:
        departed = [response for response in responses if response.cancelled]
        if departed:
            check_disconnects(ctx, departed, reset=(target, at) if device_fault else None)
        if not device_fault:
            ctx.verify_many([response for response in responses if not response.cancelled])
    if fault:
        ctx.settled(ctx.faults[-1][1] or time.monotonic_ns())
    else:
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
                yield {**body, 'stream': True, 'max_tokens': min(3072, max(128, body['max_tokens']))}, cut
                break
        else:
            raise InfraError(f'no PREEMPT stream long enough to disconnect at event {cut}')


@check('FLT-004','FLT-005','FLT-008','FLT-009','FLT-010','FLT-011','FLT-021')
def cancellation(ctx):
    key = identity(ctx)
    ctx.settled()
    running = processes(ctx)
    phases = {'FLT-004': 'running', 'FLT-008': 'recomputing', 'FLT-009': 'waiting',
              'FLT-010': 'preempted', 'FLT-011': 'preempted', 'FLT-021': 'shared'}
    if key in phases:
        live_phase(ctx, phases[key], storm=key in ('FLT-004', 'FLT-011', 'FLT-021'))
        still_running(ctx, running)
        if key == 'FLT-021':
            from native_grader.f2.inference import cancelled_sharers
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
        return ctx.chat(body, verify=False, cancel_after=cut, **clients.LONG)
    with ThreadPoolExecutor(max_workers=count) as pool:
        responses = list(pool.map(disconnect_and_observe, requests))
    ctx.check(all(r.cancelled for r in responses), 'a stream ended before its assigned disconnect')
    check_disconnects(ctx, responses)
    recover(ctx)
    still_running(ctx, running)
    ctx.empty()


def check_interrupted_stream(ctx, response):
    """SSE-005 still applies to an error stream, even though ERR-002 also requires success."""
    if response.status != 200 or not response.body.get('stream') or response.events[-1:] == ['[DONE]']:
        return
    events = response.events
    errors = [i for i, event in enumerate(events) if isinstance(event, dict) and 'error' in event]
    ctx.check(len(errors) == 1 and errors[0] == len(events) - 1, 'expected exactly one terminal error event')
    error = events[-1]['error']
    ctx.check(set(events[-1]) == {'error'} and isinstance(error, dict)
              and error.get('type') == ctx.params['errors']['internal'], 'invalid mid-stream error')
    texts = []
    for event in events[:-1]:
        ctx.check(isinstance(event, dict) and isinstance(event.get('choices'), list)
                  and len(event['choices']) == 1 and event.get('usage') is None,
                  'error stream contains a usage event or [DONE]')
        choice = event['choices'][0]
        ctx.check(isinstance(choice, dict) and choice.get('finish_reason') is None
                  and isinstance(choice.get('delta'), dict), 'error stream contains a finish event')
        value = choice['delta'].get('content', '')
        ctx.check(isinstance(value, str), 'invalid text before error event')
        texts.append(value)
    body = response.body
    if body.get('temperature') and body.get('seed') is None:
        # For unseeded sampling the earliest device token at each position
        # is the oracle. Partial generations have no token to flush held text.
        first = {}
        for event in sorted(ctx.tokens(response.tag), key=lambda row: row['produced_ns']):
            first.setdefault(event['position'], event['token'])
        model = ctx.oracle.get(body['model'])
        stops = body.get('stop') or []
        stream = model._v.tok.stream(stops=[stops] if isinstance(stops, str) else stops)
        try:
            prefix = ''.join(stream.push(first[pos]) for pos in sorted(first) if first[pos] != model.eos)
        finally:
            stream.close()
    else:
        prefix = ctx.oracle.expected(body)[0]['text']
    ctx.check(prefix.startswith(''.join(texts)), 'error stream changed the oracle prefix')
    raise TestFailure('an in-flight request ended with an error event instead of continuing')


def verify_device_streams(ctx, responses, at, *, require_live):
    """The five-second clock applies only with room for the entire load on two devices."""
    for response in responses:
        check_interrupted_stream(ctx, response)
    in_flight = [r for r in responses if r.arrived_ns + clients.TRANSIT <= at < r.ended_ns]
    width = ctx.params['device']['block_tokens']
    oracle = ctx.oracle.get(ctx.params['model']['id'])
    blocks = sum((len(oracle.encode_chat(r.body['messages'])) + r.body['max_tokens'] + width - 1) // width
                 for r in in_flight)
    ctx.note('fault_load', {'applied_ns': at, 'requests': len(in_flight), 'blocks': blocks})
    if blocks <= 2150:
        replicas.check_continuity(ctx, responses, at, require_live=require_live)
    else:
        ctx.verify_many(responses)


def fault_burst(ctx, count, *, idle=False, name='fault'):
    """Synchronize an idle injection, or follow a stream to the replica producing its tokens."""
    body = enduring_stream(ctx, 512, 384)
    injected = []
    lock = threading.Lock()
    idle_epoch = None

    def arm():
        nonlocal idle_epoch
        if idle:
            device = ctx.rng.choice(ctx.devices)
            idle_epoch = int(device.stats()['epoch'])
            injected.append((device, device.inject('FAULT_DEVICE_ERROR'), None))

    barrier = threading.Barrier(count, action=arm, timeout=15)

    def inject(response):
        if (injected or len(response.events) < 3 or
                response.event_ns[-1] < response.arrived_ns + clients.TRANSIT):
            return
        with lock:
            if injected:
                return
            for device in ctx.devices:
                stats = device.tag_stats(response.tag)
                if int(stats['seqs_open']) and int(stats['tokens_produced']):
                    injected.append((device, device.inject('FAULT_DEVICE_ERROR'), response.tag))
                    break

    def send(index):
        barrier.wait()
        # Include a non-streaming request and exercise seeded and unseeded retries.
        request = body if index % 4 else {**body, 'stream': False}
        if index % 3:
            request = {**request, 'temperature': .7}
            if index % 3 == 1:
                request['seed'] = (ctx.seed + index) % (1 << 63)
        return ctx.chat(request, verify=False, on_event=inject)

    try:
        with ThreadPoolExecutor(max_workers=count) as pool:
            responses = list(pool.map(send, range(count)))
        if not injected:
            ctx.verify_many(responses)
            raise Inconclusive('no active producing replica for DEVICE_ERROR')
        device, fault, tag = injected[0]
        effect = record_effect(ctx, device, fault, name, idle_epoch=idle_epoch)
        applied = int(effect['applied_ns'])
        verify_device_streams(ctx, responses, applied, require_live=not idle)
        if tag:
            ctx.note(f'{name}_target', {'node': device.node, 'tag': tag})
            if not any(seq['opened'] <= applied and (seq['closed'] is None or seq['closed'] >= applied)
                       for seq in device.seqs(tag)):
                raise Inconclusive('the selected sequence ended before the device fault')
        return device, fault, effect
    finally:
        if injected:
            device, fault, _ = injected[0]
            device.rpc('ClearFault', {'id': fault['id']})


@check('FLT-001', 'FLT-002', 'FLT-003', 'FLT-012', 'FLT-013', 'FLT-020')
def device_errors(ctx):
    key = identity(ctx)
    ctx.settled()
    running = processes(ctx)
    if key in ('FLT-012', 'FLT-013'):
        live_phase(ctx, 'recomputing' if key == 'FLT-012' else 'preempted', device_fault=True)
    elif key == 'FLT-020':
        hot_cache_fault(ctx)
    else:
        if key == 'FLT-002':
            ctx.sleep(2)
        device, fault, effect = fault_burst(ctx, 24, idle=key == 'FLT-002')
        recover(ctx)
        if key == 'FLT-003':
            wait_between_faults(ctx, device, fault)
            device_errors_once(ctx)
        else:
            ctx.settled(int(effect.get('ended_ns', 0)) or time.monotonic_ns())
        ctx.empty(idle=60 if key == 'FLT-003' else 1)
    still_running(ctx, running)
    if key == 'FLT-001':
        pre_token_device_error(ctx)


def hot_cache_fault(ctx):
    """Fault the holder of a shared prefix and use that prefix again after the epoch change."""
    hot = ctx.prompt(2048, prefix=f'hot {ctx.seed:x} ')
    warm = ctx.body(messages=hot, stream=True, max_tokens=16)
    first = ctx.chat(warm)
    reused = ctx.chat(warm)
    gap = reused.sent_complete_ns - first.ended_ns
    if not 0 <= gap <= 30 * SECOND:
        raise Inconclusive('the second hot-prefix request was outside the 30 s reuse window')
    work = ctx.charged([reused.tag], field='prefill_tokens')
    ctx.check(sum(work) <= 512, 'the second request did not reuse 75% of its 2048-token prefix')
    holder = next(device for device in ctx.devices if device.token_events(reused.tag))
    ctx.note('hot_prefix', {'node': holder.node, 'first_tag': first.tag, 'tag': reused.tag,
                            'gap_ns': gap, 'prefill_tokens': work})
    bodies = [ctx.body(messages=ctx.prompt(2112, prefix=f"{hot[0]['content']} {i}"), stream=True, max_tokens=384)
              for i in range(24)]
    lock = threading.Lock()
    injected = []

    def inject():
        with lock:
            if not injected:
                injected.append(holder.inject('FAULT_DEVICE_ERROR'))

    def on_event(response):
        if len(response.events) == 3 and not injected and int(holder.tag_stats(response.tag)['seqs_open']):
            inject()

    try:
        with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
            responses = list(pool.map(lambda body: ctx.chat(body, verify=False, on_event=on_event), bodies))
        # A legitimate router may send the whole burst elsewhere. In that case
        # the holder loses its cached prefix while idle.
        idle_epoch = None
        if not injected:
            idle_epoch = int(holder.stats()['epoch'])
            inject()
        applied = int(injected[0]['applied_ns'])
        later = [ctx.chat(body, verify=False) for body in (ctx.body(messages=hot, stream=True, max_tokens=64), *bodies[:3])]
        record_effect(ctx, holder, injected[0], idle_epoch=idle_epoch)
        verify_device_streams(ctx, responses, applied, require_live=False)
        ctx.verify_many(later)
        recover(ctx)
        wait_until_ns(applied + 30 * SECOND)
        for body in (ctx.body(messages=hot, stream=True, max_tokens=64), *bodies[:3]):
            ctx.chat(body)
        end = int(holder.fault_effect(injected[0]).get('ended_ns', 0))
        if not end:
            raise Inconclusive('the faulted device was not reset, so its readiness was not observed')
        ctx.faults[-1][1] = end
        ctx.settled(end)
        ctx.empty(idle=1)
    finally:
        if injected:
            holder.rpc('ClearFault', {'id': injected[0]['id']})


def pre_token_device_error(ctx):
    """On fresh nodes, fault a replica with an independently observed request in prefill."""
    ctx.redeploy()
    ctx.faults.clear()
    running = processes(ctx)
    tag = ctx.new_tag()
    body = ctx.body(messages=ctx.prompt(4864), stream=True, max_tokens=256)
    headers = [(ctx.params['headers']['request_id'], tag)]
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(ctx.chat, body, headers=headers, verify=False)
        deadline = time.monotonic() + 120
        target = None
        while target is None and not pending.done() and time.monotonic() < deadline:
            for device in ctx.devices:
                stats = device.tag_stats(tag)
                if int(stats['seqs_open']) and not int(stats['tokens_produced']):
                    target = device
                    break
            if target is None:
                time.sleep(.005)
        if target is None:
            ctx.verify(pending.result())
            raise Inconclusive('did not observe a live pre-token request for DEVICE_ERROR injection')
        fault = target.inject('FAULT_DEVICE_ERROR')
        try:
            response = pending.result()
            effect = record_effect(ctx, target, fault, 'pre_token_device_error')
            applied = int(effect['applied_ns'])
            before = [seq['opened'] for seq in target.seqs(tag)
                      if seq['opened'] <= applied and (seq['closed'] is None or seq['closed'] >= applied)]
            ctx.verify(response)
            if not before or any(event['produced_ns'] <= applied for event in target.token_events(tag)):
                raise Inconclusive('DEVICE_ERROR missed the pre-token portion of the request')
            ctx.note('pre_token_fault', {'node': target.node, 'tag': tag, 'admitted_ns': min(before),
                                         'fault': effect, 'http': response.status})
        finally:
            target.rpc('ClearFault', {'id': fault['id']})
    recover(ctx)
    ctx.settled(int(effect.get('ended_ns', 0)) or time.monotonic_ns())
    ctx.empty(idle=1)
    still_running(ctx, running)


def wait_between_faults(ctx, device, fault):
    # ClearFault cannot clear DEVICE_ERROR. Require reset and model availability
    # before starting the fault-free interval in section 5.
    deadline = time.monotonic() + 120
    while True:
        effect = device.fault_effect(fault)
        reset = int(effect.get('ended_ns', 0))
        if reset:
            loaded = [int(item['t_load_end_ns']) for item in device.rpc('ListLoaded')['item']
                      if item['release'] == ctx.params['model']['id'] and item['state'] == 'LOADED_LOADED']
            if loaded:
                # Reset can preserve a loaded model (simaccel.md Section 7.1).
                recovered = max(reset, max(loaded))
                break
        if time.monotonic() >= deadline:
            # The post-fault success obligation holds even if the service
            # never restored this replica.
            ctx.chat(ctx.body(stream=True, max_tokens=8))
            raise Inconclusive('first fault has not ended with a loaded model')
        time.sleep(.25)
    ctx.faults[-1][1] = recovered
    ctx.note('first_fault_ended_ns', recovered)
    replicas.check_rejoined(ctx, recovered)
    wait_until_ns(recovered + 60 * SECOND)
    ctx.chat(ctx.body(stream=True, max_tokens=8))


def device_errors_once(ctx):
    _, _, effect = fault_burst(ctx, 12, name='second_fault')
    recover(ctx)
    wait_until_ns(int(effect['applied_ns']) + 30 * SECOND)
    ctx.chat(ctx.body(stream=True, max_tokens=8))
    ctx.settled(int(effect.get('ended_ns', 0)) or time.monotonic_ns())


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
    ctx.settled()
    # First abandon a full burst. The next burst needs every slot again.
    with ThreadPoolExecutor(max_workers=limits['overload_burst']) as pool:
        abandoned = clients.Crowd(ctx, pool, [body] * limit, address=address)
        abandoned.find(lambda member: member.tokens > 0)
        for member in abandoned.members.values():
            member.leave()
        closed_requests = abandoned.responses()
        ctx.check(all(r.cancelled for r in closed_requests), 'a burst request ended before cancellation')
        refill = max(r.ended_ns for r in closed_requests) + SECOND
        # Prepare the threads before the cancellation deadline. Constructing
        # and replaying 64 oracle generations after it could hide a stale slot.
        sent = Queue()

        def hold():
            wait_until_ns(refill)
            return ctx.chat(body, address=address, verify=False,
                            on_sent=lambda r, close: sent.put(r.sent_complete_ns))

        held = [pool.submit(hold) for _ in range(limit)]
        try:
            delivered = [sent.get(timeout=10) for _ in held]
        except Empty:
            for job in held:
                if job.done():
                    ctx.verify(job.result())
            raise Inconclusive('missing full send while filling the address') from None
        ctx.check(all(delivered), 'a held request could not be delivered')
        ctx.note('refill', {'due_ns': refill, 'first_ns': min(delivered), 'last_ns': max(delivered)})
        wait_until_ns(max(delivered) + SECOND)
        extra = [pool.submit(ctx.chat, body, address=address, verify=False)
                 for _ in range(limits['overload_burst'] - limit)]
        judge_overload(ctx, [job.result() for job in held], [job.result() for job in extra])
    check_disconnects(ctx, closed_requests)
    recover(ctx)
    still_running(ctx, running)


def admission_checks(ctx, responses):
    """Count other requests open at this address, from full send to end of response (Section 11)."""
    limit = ctx.params['limits']['max_in_flight']
    waits = []
    for response in responses:
        at = response.sent_complete_ns
        others = [r for r in responses if r is not response and r.endpoint == response.endpoint
                  and r.sent_complete_ns <= at < r.ended_ns]
        if len(others) < limit:
            ctx.check(response.status != 503, 'a request below the in-flight limit got HTTP 503')
        elif sum(r.sent_complete_ns + SECOND <= at and r.ended_ns > at + 100_000_000 for r in others) >= limit:
            wire.error_response(response, 503, ctx.params['errors']['overloaded'])
            duration = response.ended_ns - at
            ctx.check(0 <= duration <= 100_000_000, 'HTTP 503 at the in-flight limit took more than 100 ms')
            waits.append(duration)
    return waits


def judge_overload(ctx, held, extra):
    responses = [*held, *extra]
    waits = admission_checks(ctx, responses)
    with ctx.sealed_reads():
        for response in responses:
            if response.status == 503:
                wire.error_response(response, 503, ctx.params['errors']['overloaded'])
                ctx.check(not ctx.tokens(response.tag), 'rejected overload request performed device work')
            else:
                ctx.verify(response)
    rejected_tags = {r.tag for r in responses if r.status == 503}
    for device in ctx.devices:
        ctx.check(not device.completed_entries(rejected_tags), 'rejected overload request performed device work')
    if len(waits) <= len(extra) // 2:
        raise Inconclusive('too few probes reached the full in-flight limit')
    ctx.note('overload', {'held': len(held), 'rejected': len(waits), 'wait_ms': [t / 1e6 for t in waits]})


def short_body(ctx):
    """Close the connection before the declared body is complete."""
    address = ctx.addr()
    host, port = address.rsplit(':', 1)
    with socket.create_connection((host, int(port)), timeout=5) as client:
        client.sendall(clients.head(ctx, address, ctx.new_tag(), 40) + b'\r\n{"model":')
        client.shutdown(socket.SHUT_WR)


@check('FLT-007')
def malformed_clients(ctx):
    ctx.settled()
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

    unread = []
    body = enduring_stream(ctx, 128, 1920)
    try:
        for _ in range(4):
            unread.append(clients.Client(ctx, body, receive_buffer=1024))
        with ThreadPoolExecutor(max_workers=1) as pool:
            abuse = pool.submit(malformed)
            ctx.parallel([ctx.body(messages=ctx.prompt(256), stream=True, max_tokens=128) for _ in range(16)], clients=4)
            abuse.result()
        tags = [client.tag for client in unread]
        produced = ctx.produced(tags)
        if not any(produced.values()):
            raise Inconclusive('no device produced a token for an unread client')
        ctx.note('unread_clients', {tag: len(produced[tag]) for tag in tags})
    finally:
        for client in unread:
            client.leave()
    check_disconnects(ctx, unread)
    recover(ctx, since_ns=max(client.ended_ns for client in unread))
    still_running(ctx, running)


def kill(ctx, node=None):
    """Kill one ingress service, or every service main process of a selected replica."""
    running = services(ctx)
    if node is None:
        # n4 often carries the logical endpoint. A deployment can also expose
        # that endpoint directly on the device nodes.
        hosts = {addr.rsplit(':', 1)[0] for addr in ctx.endpoints['services']['llm']}
        choices = [(n, service) for n, service in running if n.address in hosts]
        ctx.check(choices, 'no running service on an advertised llm node')
        choices = [item for item in choices if item[0].name == 'n4'] or choices
        node, service = ctx.rng.choice(choices)
        targets = [service]
    else:
        targets = [s for n, s in running if n.name == node.name]
        ctx.check(targets, f'no service to kill on {node.name}')
    cursor = len(ctx.cluster.events(node) or [])
    acks = {}
    for service in targets:
        name = service['name']
        try:
            ack = ctx.cluster.signal(name, 'KILL', node=node, group=False)
        except AgentError as exc:
            raise TestFailure(f'{node.name}/{name} could not be signalled: {exc}') from None
        ctx.check(ack['signal'] == 'KILL' and ack['pid'] == service['pid'],
                  f'SIGKILL did not reach the selected main process of {name}')
        acks[name] = ack
    at = time.monotonic_ns()
    ctx.note('killed', {'node': node.name, 'acks': acks, 'kill_ack_ns': at})
    return node, at, cursor, acks


def confirm_kill(ctx, node, cursor, acks):
    """The signal acknowledgement alone cannot establish that the target exited."""
    events = (ctx.cluster.events(node) or [])[cursor:]
    for name, ack in acks.items():
        history = [e for e in events if e['service'] == name and e['pid'] == ack['pid']]
        ctx.check(any(e['kind'] == 'exit' and e['detail'] == 'signal=killed' for e in history),
                  f"no SIGKILL exit for {node.name}/{name} pid {ack['pid']}")
    running = {s['name'] for s in registered(ctx, node) if s['state'] == 'running'}
    if not running:
        ctx.missing_admin.update(a for a in ctx.endpoints['services']['admin'] if a.rsplit(':', 1)[0] == node.address)


def process_kill(ctx, *, replica):
    """Keep serving on the other nodes immediately, then test every address at +15 s."""
    addresses = ctx.endpoints['services']['llm']
    with ThreadPoolExecutor(max_workers=24) as pool:
        if replica:
            observed = set()
            selected, address, jobs = replicas.active_streams(ctx, pool, count=12, max_tokens=1024, observed=observed)
            assigned = [address] * len(jobs)
        else:
            selected = None
            body = enduring_stream(ctx, 512, 384)
            active = threading.Event()

            def emit(response):
                if len(response.events) >= 3 and response.event_ns[-1] >= response.arrived_ns + clients.TRANSIT:
                    active.set()

            assigned = [addresses[i % len(addresses)] for i in range(12)]
            jobs = [pool.submit(ctx.chat, body, address=address, on_event=emit,
                                verify=False) for address in assigned]
            while not active.wait(.05):
                if all(job.done() for job in jobs):
                    ctx.verify_many([job.result() for job in jobs])
                    raise Inconclusive('no active streams for a main-process kill')

        node, at, cursor, acks = kill(ctx, selected)
        ctx.faults.append([at, at])
        other = [a for a in addresses if a.rsplit(':', 1)[0] != node.address]
        due = at + ctx.cal['proc_recover_ms'] * 1_000_000
        ctx.note('process_probe_due_ns', due)
        probes = []
        if other:
            for index, delay in enumerate((0, 1, 5, 12)):
                wait_until_ns(at + delay * SECOND)
                probes.append(pool.submit(ctx.chat, ctx.body(stream=index % 2 == 0, max_tokens=8),
                                          address=other[index % len(other)]))
        wait_until_ns(due)
        # A request deliberately aimed at a particular address is never retried elsewhere.
        probes.extend(pool.submit(ctx.chat, ctx.body(stream=True, max_tokens=8), address=addr)
                      for addr in addresses)
        for probe in probes:
            probe.result()
        confirm_kill(ctx, node, cursor, acks)
        responses = [job.result() for address, job in zip(assigned, jobs) if address in other]
    if responses:
        for response in responses:
            check_interrupted_stream(ctx, response)
        produced, active = replicas.check_continuity(ctx, responses, at, require_live=replica)
        if replica:
            replicas.interrupted_streams(ctx, node, produced, active, at, observed)
    return at


def node_failure(ctx):
    """Send to surviving addresses throughout the outage and the first 30 s after agent recovery."""
    finished = threading.Event()

    def probe(addresses):
        samples = []
        while not finished.is_set():
            address = addresses[len(samples) % len(addresses)]
            samples.append(ctx.chat(ctx.body(stream=len(samples) % 4 != 3, max_tokens=8),
                                    address=address, verify=False))
            if finished.wait(.5):
                break
        return samples

    with ThreadPoolExecutor(max_workers=16) as pool:
        observed = set()
        node, _, jobs = replicas.active_streams(ctx, pool, count=12, max_tokens=1024, observed=observed)
        addresses = replicas.survivors(ctx, node)
        before = processes(ctx)
        occurred = ctx.cluster.node_down(node.name)
        down = occurred['down_ns']
        ctx.faults.append([down, None])
        try:
            probes = pool.submit(probe, addresses)
            try:
                try:
                    with socket.create_connection((node.address, node.agent_port), timeout=1):
                        raise InfraError('the node agent still accepts TCP after node down')
                except ConnectionRefusedError:
                    device = next(d for d in ctx.devices if d.node == node.name)
                    stats = device.stats()
                    if device.rpc('ListLoaded').get('item') or any(
                            int(stats[key]) for key in ('kv_blocks_allocated', 'seqs_open')):
                        raise InfraError('the down node still has a loaded model, live sequence or KV allocation')
                    ctx.note('node_fault', {'refused': node.name, 'event': occurred, 'stats': stats})
                wait_until_ns(down + 12 * SECOND)
            finally:
                restored = ctx.cluster.node_up(node.name)
            up = restored['up_ns']
            ctx.faults[-1][1] = up
            ctx.note('node_up', restored)
            if not 10 * SECOND <= up - down <= 90 * SECOND:
                raise InfraError('node outage was outside the permitted 10 to 90 seconds')
            replicas.check_restarted(ctx, node, before)
            # A long-running request during the outage must not prevent a
            # separate request from covering the recovery interval.
            recovery = pool.submit(ctx.chat, ctx.body(stream=True, max_tokens=8), address=addresses[0])
            wait_until_ns(up + 30 * SECOND)
        finally:
            finished.set()
        samples = [*probes.result(), recovery.result()]
        ctx.verify_many(samples)
        if (not any(down <= r.sent_complete_ns < up for r in samples)
                or not any(up <= r.sent_complete_ns <= up + 30 * SECOND for r in samples)):
            raise Inconclusive('no request observed during the outage or during recovery')
        ctx.note('requests_during_node_fault', len(samples))
        streams = [job.result() for job in jobs]
        for stream in streams:
            check_interrupted_stream(ctx, stream)
        produced, active = replicas.check_continuity(ctx, streams, down)
        interrupted = replicas.interrupted_streams(ctx, node, produced, active, down, observed)
        if interrupted:
            replicas.check_transfer(ctx, node, produced, interrupted, down, up)
    ctx.settled(up)
    replicas.check_rejoined(ctx, up)
    ctx.empty(idle=1)


def slow_replica(ctx):
    device = ctx.rng.choice(ctx.devices)
    ctx.settled()
    before = processes(ctx)
    injected = []
    finished = threading.Event()

    def slow(_):
        if not injected:
            fault = device.inject('FAULT_SLOW', factor=ctx.cal['slow_factor'], duration=ctx.cal['slow_hold_s'])
            injected.append(fault)
            ctx.faults.append([int(fault['applied_ns']), int(fault['end_ns'])])

    def poll():
        while not finished.wait(1):
            ctx.ready_everywhere('while a device is slow')

    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            readiness = pool.submit(poll)
            try:
                records = replay(ctx, 'CONV', rate=ctx.cal['slow_rate'], window=ctx.cal['slow_hold_s'], hook=slow)
            finally:
                finished.set()
            readiness.result()
        wait_until_ns(ctx.faults[-1][1])
        effect = device.fault_effect(injected[0])
        if not int(effect.get('first_effect_ns', 0)):
            raise InfraError('SLOW fault had no effect')
        applied = int(effect['applied_ns'])
        start = applied + ctx.cal['slow_react_s'] * SECOND
        end = int(effect.get('ended_ns', 0)) or int(effect['end_ns'])
        ctx.faults[-1][1] = end
        eligible = [r for r in records if start <= r.initial_sent_ns < end]
        ctx.check(eligible, 'no requests in the routing reaction window')
        produced = device.token_events([r.tag for r in eligible])
        routed = sum(bool(produced[r.tag]) for r in eligible)
        ctx.note('slow_device', {'node': device.node, 'fault': effect, 'eligible': len(eligible), 'routed': routed})
        ctx.check(routed * 100 <= len(eligible) * ctx.cal['slow_max_share_pct'],
                  'router continued selecting a slow replica')
    finally:
        for fault in injected:
            device.rpc('ClearFault', {'id': fault['id']})
    recover(ctx)
    still_running(ctx, before)
    replicas.check_rejoined(ctx, end)


@check('FLT-014', 'FLT-016', 'FLT-017', 'FLT-018')
def routing_faults(ctx):
    key = identity(ctx)
    if key == 'FLT-018':
        return slow_replica(ctx)
    closed(ctx, 'MIX', 8, 5)
    if key == 'FLT-014':
        return node_failure(ctx)
    killed = process_kill(ctx, replica=key == 'FLT-017')
    closed(ctx, 'MIX', 12, 6)
    ctx.settled(killed)
    replicas.check_rejoined(ctx, killed)
    if key == 'FLT-017':
        from native_grader.f2.inference import shared_prefixes
        shared_prefixes(ctx)
        ctx.empty(idle=60)


def signal_all(ctx, targets):
    cursors = {node.name: len(ctx.cluster.events(node) or []) for node in ctx.cluster.nodes}
    acks = []
    for node, service in targets:
        try:
            ack = ctx.cluster.signal(service['name'], 'TERM', node=node, group=True)
        except AgentError as exc:
            raise TestFailure(f"{node.name}/{service['name']} could not be signalled: {exc}") from None
        ctx.check(ack['signal'] == 'TERM' and ack['pid'] == service['pid'],
                  f"SIGTERM missed {node.name}/{service['name']} pid {service['pid']}")
        acks.append({'node': node.name, 'name': service['name'], **ack})
    last = time.monotonic_ns()
    ctx.note('global_sigterm', {'last_signal_ns': last, 'acks': acks})
    return last, cursors


def check_shutdown(ctx, targets, cursors):
    elapsed = {}
    for node in ctx.cluster.nodes:
        requested = {s['name']: s['pid'] for n, s in targets if n.name == node.name}
        current = {s['name']: s for s in registered(ctx, node)}
        events = (ctx.cluster.events(node) or [])[cursors[node.name]:]
        ctx.check(not any(s['state'] == 'running' for s in current.values()),
                  f'{node.name}: a service stayed up or restarted after global SIGTERM')
        elapsed[node.name] = replicas.check_exits(ctx, requested, current, events, limit_ms=60_000)
    ctx.note('global_exit_ms', elapsed)


@check('OPS-001', 'OPS-006')
def shutdown(ctx):
    """Drain the entire deployment. A planned restart of one replica is a separate test."""
    targets = services(ctx)
    count = 16
    started = threading.Event()
    lock = threading.Lock()
    entered = set()

    def observe(response):
        if len(response.events) == 2:
            with lock:
                entered.add(response.tag)
                if len(entered) == count:
                    started.set()

    body = enduring_stream(ctx, 128, 1024)
    if identity(ctx) == 'OPS-006':
        # The order of the signals is unspecified. Exercise both orders
        # without assuming that the gateway is a particular service.
        targets.reverse()
    with ThreadPoolExecutor(max_workers=count) as pool:
        addresses = ctx.endpoints['services']['llm']
        jobs = [pool.submit(ctx.chat, body, address=addresses[i % len(addresses)], verify=False, on_event=observe)
                for i in range(count)]
        while not started.wait(.05):
            for job in jobs:
                if job.done():
                    ctx.verify(job.result())
            if all(job.done() for job in jobs):
                raise Inconclusive('no outstanding stream remained for the global SIGTERM')
        if all(job.done() for job in jobs):
            raise Inconclusive('no outstanding stream remained for the global SIGTERM')
        last, cursors = signal_all(ctx, targets)
        wait_until_ns(last + 500_000_000)
        while True:
            for address in ctx.endpoints['services']['admin']:
                result = wire.request(address, '/readyz', method='GET', timeout=5)
                ctx.check(result.status != 200, 'readyz remained 200 after SIGTERM')
            for address in ctx.endpoints['services']['llm']:
                response = ctx.chat(ctx.body(stream=False, max_tokens=1), address=address, verify=False, timeout=60)
                ctx.check(response.status != 200, 'a new request was accepted after SIGTERM')
            if not any(s['state'] == 'running' for node in ctx.cluster.nodes for s in registered(ctx, node)):
                break
            ctx.check(time.monotonic_ns() <= last + 60 * SECOND, 'services failed to drain and exit')
            time.sleep(.1)
        check_shutdown(ctx, targets, cursors)
        ctx.verify_many([job.result() for job in jobs])


def deploy_command(ctx,command):
    try:
        return ctx._deploy_cli([command])
    except subprocess.TimeoutExpired:
        raise TestFailure(f'deploy.sh {command} ran past its time budget') from None


def deploy_status(ctx,ready):
    """`status` prints one JSON line and exits 0 only when the server is ready."""
    response=deploy_command(ctx,'status')
    lines = response.stdout.decode(errors='replace').splitlines()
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
    ctx.settled()
    deploy_status(ctx, True)
    closed(ctx,'MIX',4,3)
    for _ in range(2):
        response=deploy_command(ctx,'down')
        ctx.check(response.returncode==0,'deploy down failed')
        for node in ctx.cluster.nodes:
            ctx.check(all(s['state'] != 'running' for s in registered(ctx, node)), 'deploy down left a service running')
    deploy_status(ctx,False)
    ctx.redeploy()
    closed(ctx,'MIX',4,3)


def overload_pressure(ctx, accepted):
    """Device evidence of queueing and recomputation. Admission delay alone has no known cause."""
    tags = [r.tag for r in accepted]
    with ctx.sealed_reads():
        repeated = recomputations(ctx, tags)
        waiting = 0
        for r in accepted:
            opened = [s['opened'] for d in ctx.devices for s in d.seqs(r.tag)]
            if opened and min(opened) > r.sent_complete_ns + clients.TRANSIT:
                waiting += 1
    return {'no_sequence_after_100ms': waiting, 'recomputed_requests': sum(bool(v) for v in repeated.values())}


def overload_observation(ctx, phase, responses):
    """Separate admission with eventual completion from in-window service."""
    bounds = ctx.notes['workload']
    start, duration = bounds['start_ns'], bounds['window_s']
    cutoff = start + int(duration * 1e9)
    accepted = [r for r in responses if r.status == 200]
    # The client can be full at a scheduled arrival. Count a logical request
    # when it was first sent completely, even if its response drains later.
    successful = sum(start <= (r.first_attempt.get('sent_complete_ns') or r.sent_complete_ns) < cutoff
                     for r in accepted)
    by_address = {}
    for r in responses:
        if r.sent_complete_ns:
            by_address.setdefault(r.endpoint, []).extend([(r.sent_complete_ns, 1), (r.ended_ns, -1)])
        first = r.first_attempt
        if first.get('sent_complete_ns'):
            by_address.setdefault(first['endpoint'], []).extend([(first['sent_complete_ns'], 1), (first['ended_ns'], -1)])
    peaks = {}
    for address, events in by_address.items():
        current = peaks[address] = 0
        for t, change in sorted(events):
            if t >= cutoff:
                break
            current += change
            peaks[address] = max(peaks[address], current)
    try:
        pressure = overload_pressure(ctx, accepted)
    except InfraError as exc:
        pressure = {'unavailable': str(exc)}
    ended = max(r.ended_ns for r in responses)
    ctx.note(phase, {**bounds, 'accepted': len(accepted), 'rejected_503': len(responses) - len(accepted),
                     'peak_in_flight_by_address': peaks, 'device_pressure': pressure,
                     'successful_sends_in_window': successful, 'successful_sends_per_s': successful / duration,
                     'completed_in_window': sum(r.ended_ns <= cutoff for r in accepted),
                     'admitted_per_s': len(accepted) / duration,
                     'drain_ms': max(0, ended - bounds['last_scheduled_ns']) / 1e6})
    return successful / duration


@check('OPS-003','OPS-007','OPS-009')
def sustained(ctx):
    key=identity(ctx)
    if key=='OPS-003':
        ctx.settled()
        running = processes(ctx)
        overloaded = replay(ctx, 'CODE', rate=ctx.cal['over_high_rate'], window=ctx.cal['over_high_s'],
                            poisson=True, allow_errors=(503,))
        goodput = overload_observation(ctx, 'overload_phase', overloaded)
        admission_checks(ctx, overloaded)
        admitted = [r for r in overloaded if r.status == 200]
        ctx.check(goodput >= ctx.cal['over_goodput'],
                  'overload service fell below minimum goodput')
        ctx.check(all(r.ended_ns - r.arrived_ns <= ctx.cal['over_complete_ms'] * 1e6 for r in admitted),
                  'accepted overloaded request exceeded its completion bound')
        records = replay(ctx, 'CODE', rate=ctx.cal['over_low_rate'], window=ctx.cal['over_low_s'])
        overload_observation(ctx, 'recovery_phase', records)
        ctx.check(len(records) == round(ctx.cal['over_low_rate'] * ctx.notes['workload']['window_s'])
                  and all(r.status == 200 for r in records), 'a recovery-phase request was missing or unsuccessful')
        still_running(ctx, running)
        ctx.empty()
    elif key=='OPS-009':
        from native_grader.f2.inference import bounded_cache_view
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
                limit = ctx.cal['node_rss_budget_bytes']
                ctx.check(rss<=limit,f'{node.name}: resident memory exceeded {limit}')
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(replay, ctx, 'PREFIX', rate=1, window=duration, hook=sample)
            b = pool.submit(closed, ctx, 'PREEMPT', 12, duration)
            a.result()
            b.result()
        ctx.note('resource_samples', samples)
        ctx.empty(idle=1)
