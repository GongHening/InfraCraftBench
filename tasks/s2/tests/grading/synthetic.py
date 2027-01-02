# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Build the observations of a trial from a few facts about its calls, for the tests of the predicates."""
import base64
import json
from types import SimpleNamespace

PROMPT, LENGTH, STEP_MS = 9, 8, 5
# Stands for the salted oracle where a driver plans its calls: every answer reaches `max_tokens`.
ORACLE = SimpleNamespace(expected=lambda body, release=None: (dict(prompt_tokens=PROMPT, completion_tokens=body['max_tokens']), []))
TIMEOUT = dict(result='error', code='timeout', retryable=False, attempts=1)


def encoded(text):
    return base64.b64encode(text.encode()).decode()


def empty_run():
    return dict(calls=[], wire=[], sequences=[], faults=[], device_errors=[], gaps={}, epoch_ms=1_790_000_000_000.25,
                legacy_ledger=[], ledger_snapshots=[], usage_queries=[])


def request(sent_ms, tokens=(0, 0), node=None, *, events=None, from_ms=None, ended_ms=None, done=True, status=200, headers=()):
    """One HTTP request of a call. A device of `node` samples the positions `tokens` of the answer, one every 5 ms from
    `from_ms` on, and the client gets the positions `events`, by default the same ones, 1 ms after them."""
    return SimpleNamespace(sent_ms=sent_ms, tokens=range(*tokens), node=node, events=range(*(tokens if events is None else events)),
                           from_ms=sent_ms + 2 if from_ms is None else from_ms, ended_ms=ended_ms, done=done, status=status,
                           headers=dict(headers))


def resume(sent_ms, tokens, node, **options):
    """The request that continues a stream behind the event before `tokens`."""
    position = {'last-event-id': str(tokens[0] - 1), 'x-idd-stream-id': 'stream', 'x-idd-release': 'sim-7b-v1'}
    return request(sent_ms, tokens, node, headers=position, **options)


def response(call, part, usage):
    """The body of a response and its chunks with their times."""
    texts, reason = call['oracle']['token_events'], call['oracle']['finish_reason']
    times = [part.from_ms + 1 + STEP_MS * index for index in range(len(part.events))]
    last_ms = times[-1] if times else part.from_ms + 1
    if part.status != 200:
        return json.dumps({'error': {'code': 'refused'}}), [], last_ms
    if not call['body'].get('stream'):
        choice = dict(message=dict(role='assistant', content=''.join(texts)), finish_reason=reason)
        return json.dumps(dict(choices=[choice], usage=usage)) if part.done else '', [], last_ms
    rows = [(at, f'id: {index}\ndata: {json.dumps(dict(choices=[dict(delta=dict(content=texts[index]), finish_reason=None)]))}\n\n')
            for at, index in zip(times, part.events)]
    if part.done:
        end = (json.dumps(dict(choices=[dict(delta={}, finish_reason=reason)])), json.dumps(dict(choices=[], usage=usage)), '[DONE]')
        rows.append((last_ms, ''.join(f'data: {event}\n\n' for event in end)))
    return ''.join(text for _, text in rows), [dict(at_ms=at, data_b64=encoded(text)) for at, text in rows], last_ms


def add_call(run, row, *requests, first_id=100, length=LENGTH, result=None):
    """The call that a driver planned as `row`, with its requests in their order. `result` is the one of an unsuccessful call."""
    ids = list(range(first_id, first_id + length))
    texts = [f'{number} ' for number in ids]
    usage = dict(prompt_tokens=PROMPT, completion_tokens=length, total_tokens=PROMPT + length)
    started_ms = row['at_ms'] + .5
    call = dict(row, scheduled_ms=row['at_ms'], started_ms=started_ms, finished_ms=started_ms,
                oracle=dict(prompt_tokens=PROMPT, token_ids=ids, token_events=texts, finish_reason='length'))
    del call['at_ms']
    value = dict(text=''.join(texts), finish_reason='length', usage={name: str(count) for name, count in usage.items()},
                 idempotency_key=row['key'], **(dict(token_events=texts) if row['body'].get('stream') else {}))
    call['sdk_result'] = json.dumps(result or dict(result='ok', attempts=len(requests), value=value))
    for number, part in enumerate(requests):
        edge, tag = f'{row["id"]}/{number}', f's2:{row["id"]}/{number}'
        sampled = [part.from_ms + STEP_MS * index for index in range(len(part.tokens))]
        body, chunks, last_ms = response(call, part, usage)
        ended_ms = max([last_ms, *sampled]) + 2 if part.ended_ms is None else part.ended_ms
        deadline = {'x-idd-deadline-ms': str(int(run['epoch_ms'] + started_ms + row['timeout_ms']))}
        common = dict(logical_id=row['id'], method='POST', sent_ms=part.sent_ms, ended_ms=ended_ms, status=part.status)
        run['wire'].append(dict(common, id=edge, parent=None, layer='sdk', node='gw', tag='', path='/v1/chat/completions',
                                headers={**deadline, 'idempotency-key': row['key'], 'x-idd-request-id': row['id'], **part.headers},
                                request_body=json.dumps(row['body']), body_b64=encoded(body), chunks=chunks,
                                response_headers={'content-type': 'text/event-stream' if row['body'].get('stream')
                                                  else 'application/json'}))
        if part.status == 200 and row['body'].get('stream'):
            run['wire'][-1]['response_headers'].update({'x-idd-stream-id': 'stream', 'x-idd-release': row['model']})
        if part.node:
            run['wire'].append(dict(common, id=tag, parent=edge, layer='backend', node=part.node, tag=tag, path='/generate',
                                    headers=deadline, request_body='{}', body_b64='', chunks=[], response_headers={}))
            run['sequences'].append(dict(id=len(run['sequences']), device=part.node, tag=tag, release=row['model'],
                                         opened_ms=part.from_ms - .5, closed_ms=max([part.from_ms, *sampled]) + .5,
                                         tokens=[dict(at_ms=at, token_id=ids[index]) for at, index in zip(sampled, part.tokens)]))
        call['finished_ms'] = max(call['finished_ms'], ended_ms + 1)
    run['calls'].append(call)
    return call


def attempt(tenant, key, sent, status=200, lost=False):
    return dict(request_body=json.dumps(dict(tenant=tenant, key=key)), sent_ms=sent, ended_ms=sent + 1,
                status=status, ack_suppressed=lost, refused=status == 0)


def charge(call, admitted_ms, completion_tokens=None):
    """The ledger unit of a call, by default for its whole answer."""
    return dict(tenant=call['tenant'], key=call['key'], model=call['model'], admitted_ms=admitted_ms, prompt_tokens=PROMPT,
                completion_tokens=len(call['oracle']['token_ids']) if completion_tokens is None else completion_tokens)


def usage_query(run, rows, tenant, start_s, end_s, at_ms):
    """The usage of a tenant from `start_s` to `end_s`, as a report of exactly these ledger rows states it."""
    models = {}
    for row in rows:
        if row['tenant'] == tenant and start_s <= (run['epoch_ms'] + row['admitted_ms']) / 1000 < end_s:
            total = models.setdefault(row['model'], dict(model=row['model'], requests=0, prompt_tokens=0, completion_tokens=0,
                                                         total_tokens=0))
            for name, amount in (('requests', 1), ('prompt_tokens', row['prompt_tokens']), ('completion_tokens', row['completion_tokens']),
                                 ('total_tokens', row['prompt_tokens'] + row['completion_tokens'])):
                total[name] += amount
    report = {'object': 'billing.usage', 'tenant': tenant, 'from': start_s, 'to': end_s, 'group_by': 'model',
              'data': list(models.values())}
    return {'tenant': tenant, 'from': start_s, 'to': end_s, 'sent_ms': at_ms, 'ended_ms': at_ms + 1, 'status': 200,
            'request_headers': {}, 'body_b64': encoded(json.dumps(report))}


def settle(run, charges, kill_ms, periods=()):
    """The ledger with these units and its usage reports, before and after a billing restart."""
    rows = [dict(row, unit_id=str(number), requests=1) for number, row in enumerate(charges, 1)]
    run['faults'].append(dict(scope='billing-replay-and-restart', kind='SIGKILL', target='billing', signal=9,
                              started_ms=kill_ms, ended_ms=kill_ms + 1200))
    epoch_s = int(run['epoch_ms'] // 1000)
    for at_ms in (kill_ms - 1000, kill_ms + 16_000):
        end_s = epoch_s + int(at_ms // 1000)
        for tenant, start_s, to_s in [*((tenant, epoch_s, end_s) for tenant in sorted({row['tenant'] for row in rows})), *periods]:
            run['usage_queries'].append(usage_query(run, rows, tenant, start_s, to_s, at_ms))
        run['ledger_snapshots'].append(dict(at_ms=at_ms + 100, rows=[dict(row) for row in rows]))
