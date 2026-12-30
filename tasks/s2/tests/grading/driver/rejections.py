"""Verify an unavailable continuation prerequisite against the HTTP journal."""
import base64
import hashlib
import json

PHASE = 'sole-v2-continuation'
MODEL = 'sim-7b-v2'


def rejected_streams(out, seed, facts):
    """Return sanitized receipts only for a complete cohort of model rejections.

    The barrier signal, SDK output and device snapshots alone cannot establish
    this. Match the independent proxy's actual requests to the planned bodies
    and credentials, then check every upstream response.
    """
    folder = out / 'subtrials' / PHASE
    fixture = folder / 'prefix-unavailable.json'
    wire = facts['wire_capture']
    if (wire['errors'] or wire['dropped'] or not abs(facts['clock_offset_error_ms']) <= 5
            or not fixture.is_file()
            or (folder / 'faults.json').exists() or (folder / 'service-kill.json').exists()):
        return None
    scheduled = json.loads(fixture.read_bytes())
    rows = scheduled['rows']
    auth = scheduled['authorization_sha256']
    expected = {}
    if len(rows) != 20:
        return None
    for index, row in enumerate(rows):
        identifier = f'{PHASE}-{seed}-{index}'
        if (row['id'] != identifier or row['key'] != identifier or row['phase'] != PHASE
                or row['sdk'] != ('python', 'typescript')[index % 2]
                or row['body']['model'] != MODEL or row['body']['stream'] is not True):
            return None
        expected[identifier] = row

    matched = {}
    records = 0
    digest = hashlib.sha256()
    prefix = (PHASE + '-').encode()
    with (out / 'incident-wire.jsonl').open('rb') as stream:
        for records, line in enumerate(stream, 1):
            digest.update(line)
            # logical_id is emitted verbatim by the trusted JSON writer.
            if prefix not in line:
                continue
            edge = json.loads(line)
            identifier = edge['logical_id']
            if edge['layer'] != 'sdk' or identifier not in expected:
                continue
            row = expected[identifier]
            headers = edge['headers']
            deadline = headers['x-idd-deadline-ms']
            # Only a well-formed request still within its SDK deadline can
            # establish rejection of the required model. Use the same clock
            # tolerance as the completed trial's deadline predicate.
            if (headers['x-idd-class'] != row['traffic_class']
                    or headers['x-idd-retry-remaining'] not in ('0', '1')
                    or not deadline.isascii() or not deadline.isdecimal()
                    or not edge['sent_ms'] <= edge['ended_ms']
                    or not (facts['epoch_ms'] + edge['ended_ms'] < int(deadline)
                            <= facts['epoch_ms'] + edge['sent_ms'] + row['timeout_ms'] + 5)):
                return None
            if (identifier in matched or edge['method'] != 'POST' or edge['path'] != '/v1/chat/completions'
                    or hashlib.sha256(headers['authorization'].encode()).hexdigest() != auth[row['tenant']]
                    or headers.get('idempotency-key') != identifier or headers.get('x-idd-request-id') != identifier
                    or json.loads(edge['request_body']) != row['body'] or edge['status'] != 404):
                return None
            # The status names the unknown model. The public API leaves the code in the error object open.
            error = json.loads(base64.b64decode(edge['body_b64'], validate=True))['error']
            if not isinstance(error, dict):
                return None
            matched[identifier] = {'id': identifier, 'sdk': row['sdk'], 'wire_id': edge['id'],
                                   'line': records, 'status': edge['status'], 'code': error.get('code')}
    with (out / 'settlement-wire.jsonl').open('rb') as stream:
        records += sum(1 for _ in stream)
    if (matched.keys() != expected.keys() or records != wire['records']
            or len({receipt['wire_id'] for receipt in matched.values()}) != len(expected)):
        return None
    return {'phase': PHASE, 'model': MODEL, 'wire_sha256': digest.hexdigest(),
            'requests': [matched[key] for key in expected]}
