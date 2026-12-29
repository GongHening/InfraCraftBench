"""Reconcile private device counters with sequence, token and Step audit records."""
from collections import defaultdict
import json
import math
import struct
import time

from facility import shell, write


SEQ_HEADER = struct.Struct('<8sIIIIQ')
SEQ_RECORD = struct.Struct('<QQQQQQIIIHH')


def model_profiles(device, oracle, out):
    result = shell(device.control, '--socket', device.public,
                   '--service', 'simaccel.v0.SimAccel', '--method', 'GetDeviceInfo')
    info = json.loads(result.stdout)
    if info['status']['code'] != 'OK':
        raise RuntimeError(f'{device.node}: GetDeviceInfo did not succeed')
    write(out / f'{device.node}-device-info.json', info)
    return {
        oracle.release_ids(release)[0]: (release, profile['latency'])
        for profile in info['available']
        for release in [f"{profile['model_id']}-{profile['version']}"]
    }


def idle(device, timeout, *, open_sequences=False):
    """Whether the device stops working within the timeout. Sequences may stay open if the caller allows it."""
    deadline = time.monotonic() + timeout
    while True:
        state = device.stats()
        if not state['step_in_flight'] and (open_sequences or not state['seqs_open']):
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(.25)


def snapshot(device, out, label):
    at_ns = time.monotonic_ns()
    stats = device.rpc('GetAdminStats')
    offset, total = 0, 0
    while True:
        page = device.rpc('ListTagStats', {'first_tag_id': offset, 'limit': 10000})
        write(out / f'{device.node}-{label}-tags-{offset}.json', page)
        total += sum(int(tag['tokens_produced']) for tag in page['tag'])
        next_offset = int(page['next_tag_id'])
        if next_offset == int(page['tags_total']):
            break
        if next_offset <= offset:
            raise RuntimeError(f'{device.node}: tag counter did not advance')
        offset = next_offset
    opens = next(row for row in stats['rpc'] if row['rpc'] == 'OpenSeq')
    write(out / f'{device.node}-{label}-stats.json', stats)
    return total, int(opens['calls']) - int(opens['errors']), at_ns


def sequence_releases(device):
    releases = {}
    for path in device._offsets:
        if not path.startswith('seq-'):
            continue
        with (device.logs / path).open('rb') as raw:
            magic, version, record_size, _, incarnation, _ = SEQ_HEADER.unpack(raw.read(SEQ_HEADER.size))
            if (magic, version, record_size) != (b'SIMASEQ1', 1, SEQ_RECORD.size):
                raise ValueError(f'{device.node}: unexpected sequence log layout')
            while block := raw.read(SEQ_RECORD.size):
                opened, handle, epoch, _, release, adapter, _, _, _, kind, flags = SEQ_RECORD.unpack(block)
                if kind != 1:
                    continue
                identity = incarnation, epoch, handle
                values = opened, release, adapter
                if flags == 1:
                    if releases.get(identity) != values:
                        raise ValueError(f'{device.node}: rewrite without matching original OpenSeq')
                elif flags != 0 or identity in releases:
                    raise ValueError(f'{device.node}: duplicate or unsupported OpenSeq record')
                else:
                    releases[identity] = values
    return releases


def fp32(bits):
    return struct.unpack('<f', struct.pack('<I', bits))[0]


def step_shape(entries):
    prefill_tokens = pairs = decode_seqs = context_tokens = 0
    for _, _, position, length, flags in entries:
        if flags & 1:
            prefill_tokens += length
            pairs += length * position + length * (length + 1) // 2
            context_tokens += position
        else:
            decode_seqs += 1
            context_tokens += position + 1
    return prefill_tokens, pairs, decode_seqs, context_tokens


def normalized_step(node, step, entries, profile, origin_ns):
    step_id, _, accepted, _, released, logged_ns, charged_ns = step[:7]
    n_entries = step[-5]  # The trailing fields are n_entries, n_sampled, tables_built, flags, queue_wait_ns.
    if len(entries) != n_entries:
        raise ValueError(f'{node}: Step entry count does not match the audit')
    prefill, pairs, decode, ctx = step_shape(entries)
    modeled = (profile['c0_ns'] + profile['c1_ns_per_token'] * prefill
               + profile['c2_ns_per_pair'] * pairs + profile['c3_ns_per_seq'] * decode
               + profile['c4_ns_per_ctx'] * ctx)
    unscaled_ns = max(1, math.floor(modeled + .5))
    if unscaled_ns != logged_ns:
        raise ValueError(f'{node}: reconstructed Step latency differs from the native audit')
    return {'device': node, 'id': step_id, 'started_ms': (accepted - origin_ns) / 1e6,
            'ended_ms': (released - origin_ns) / 1e6, 'charged_ns': charged_ns,
            'unscaled_model_ns': unscaled_ns, 'input_tokens': prefill, 'decode_sequences': decode,
            'context_tokens': ctx, 'attention_pairs': pairs}


def native_observations(device, audit_file, origin_ns, before_ns):
    """Use daemon-owned reset clocks and associate failed calls with raw OpenSeq tags."""
    resets, errors, unattributed = {}, [], []
    opened_before = opened_after = open_calls = 0
    by_handle = defaultdict(list)
    by_epoch = defaultdict(set)
    for (incarnation, epoch, handle), sequence in device.sequences.items():
        by_handle[handle].append(sequence)
        by_epoch[epoch].add(incarnation)

    with audit_file.open() as stream:
        for line in stream:
            raw = json.loads(line)
            at_ns = raw['at_ns']
            if raw['kind'] == 'open':
                handles = raw['sequences']
                for handle in handles:
                    if not any(seq['epoch'] == raw['new_epoch'] and seq['opened'] <= at_ns
                               for seq in by_handle[handle]):
                        raise ValueError(f'{device.node}: OpenSeq response missing from the binary observations')
                count = len(handles)
                if at_ns < origin_ns:
                    opened_before += count
                else:
                    opened_after += count
                open_calls += at_ns >= before_ns
                continue
            if at_ns < origin_ns:
                continue
            if raw['kind'] == 'reset':
                for incarnation in by_epoch.get(raw['old_epoch'], ()):
                    identity = incarnation, raw['old_epoch']
                    if identity in resets:
                        raise ValueError(f'{device.node}: repeated reset of one native epoch')
                    resets[identity] = at_ns
                continue
            if raw['kind'] != 'rpc-error':
                raise ValueError(f'{device.node}: unsupported private native audit record')
            tags = {tag for tag in raw.get('tags', ()) if tag}
            for handle in raw.get('sequences', ()):
                previous = [seq for seq in by_handle[handle] if seq['opened'] <= at_ns]
                if previous:
                    tags.add(max(previous, key=lambda seq: seq['opened'])['tag'] or '')
                else:
                    unattributed.append({'handle': handle, **raw})
            if not tags and not raw.get('sequences'):
                unattributed.append(raw)
            for tag in sorted(tags):
                errors.append({'tag': tag, 'at_ms': (at_ns - origin_ns) / 1e6,
                               'code': raw['code'], 'reason': raw.get('reason', 0)})
    return resets, errors, unattributed, opened_before, opened_after, open_calls


def normalize(device, profiles, origin_ns, before, after, audit_file=None, position_tags=()):
    """The private native audit supplements the rotating binary evidence."""
    device.sync()
    health = device.rpc('GetLogStatus')
    dropped = int(health['records_dropped_total'])
    releases = sequence_releases(device)
    if audit_file is None:
        resets, errors, unattributed = {}, [], []
        opened_start, opened_end = before[1], after[1]
    else:
        resets, errors, unattributed, opened_start, new_opens, open_calls = native_observations(
            device, audit_file, origin_ns, before[2])
        if after[1] - before[1] != open_calls:
            raise ValueError(f'{device.node}: native OpenSeq RPC count disagrees with the private audit')
        opened_end = opened_start + new_opens

    def ms(ns):
        return (ns - origin_ns) / 1e6

    events = defaultdict(list)
    generated_after = 0  # tokens since the `before` counters were read
    for tagged_events in device._events.values():
        for event in tagged_events:
            identity = event['incarnation'], event['epoch'], event['seq']
            if identity not in device.sequences:
                raise ValueError(f'{device.node}: token without an open sequence')
            generated_after += event['produced_ns'] >= before[2]
            if event['produced_ns'] >= origin_ns:
                events[identity].append(event)

    sequences = []
    # Join the token audit to native Step input positions. A continuation
    # can start sampling midway through the output, so its local ordinal
    # is not its absolute position. Limit the extra channel to watched tags.
    sampled = {}
    position_tags = set(position_tags)
    for identity, opened in device.sequences.items():
        started, release_id, adapter = releases[identity]
        if started < origin_ns:
            continue  # work of the platform itself, before the first call of the trial
        if adapter:
            raise ValueError(f'{device.node}: S2 does not use a model adapter')
        tokens = events[identity]
        if any(event['model_release'] != release_id for event in tokens):
            raise ValueError(f'{device.node}: token release differs from OpenSeq')
        closed = opened['closed']
        if closed is None:
            closed = resets.get(identity[:2])
        sequences.append({
            'id': identity[2], 'device': device.node, 'incarnation': identity[0], 'epoch': identity[1],
            'tag': opened['tag'] or '', 'opened_ms': ms(started),
            'closed_ms': ms(closed) if closed is not None else None, 'release': profiles[release_id][0],
            'seed': str(opened['seed'] if opened['seed'] < 2**63 else opened['seed'] - 2**64),
            'temperature': fp32(opened['temp_bits']), 'top_p': fp32(opened['top_p_bits']),
            'tokens': [{'at_ms': ms(event['produced_ns']), 'token_id': event['token'],
                        'step_id': event['step_id']} for event in tokens],
        })

        if opened['tag'] in position_tags:
            for token, raw in zip(sequences[-1]['tokens'], tokens):
                key = identity[0], identity[1], token['step_id'], identity[2]
                if key in sampled:
                    raise ValueError(f'{device.node}: multiple samples for one Step entry')
                sampled[key] = token, raw['position'], raw['produced_ns']

    entries = defaultdict(list)
    for incarnation, entry in device.entries:
        entries[incarnation, entry[0]].append(entry)
    steps = []
    for key, step in device.steps.items():
        _, epoch, accepted = step[:3]
        if accepted < origin_ns:
            continue
        batch = entries.pop(key)
        if sampled:
            for step_id, handle, pos, length, flags in batch:
                match = sampled.pop((key[0], epoch, step_id, handle), None)
                if match is not None:
                    token, position, produced = match
                    if flags & 2 or length < 1:
                        raise ValueError(f'{device.node}: sampled token from NO_SAMPLE or empty entry')
                    # The token log carries pos_last and t_produced_ns.
                    # Both must agree with the entry and its Step release.
                    if position != pos + length - 1 or produced != step[4]:
                        raise ValueError(f'{device.node}: native token and Step disagree')
                    token['pos_last'] = position
        model_ids = {releases[key[0], epoch, entry[1]][1] for entry in batch}
        if len(model_ids) != 1:
            raise ValueError(f'{device.node}: unexpected mixed model Step')
        _, profile = profiles[model_ids.pop()]
        steps.append(normalized_step(device.node, step, batch, profile, origin_ns))
    if sampled:
        raise ValueError(f'{device.node}: no native Step position for a watched sample')
    generated = sum(len(row['tokens']) for row in sequences)
    if (after[0] - before[0] != generated_after
            or opened_end - opened_start != len(sequences)):
        raise ValueError(f'{device.node}: native counters disagree with normalized device audit')
    counters = {'device': device.node, 'generated_start': after[0] - generated, 'generated_end': after[0],
                'opened_start': opened_start, 'opened_end': opened_end, 'log_dropped': dropped}
    result = {'sequences': sequences, 'steps': steps, 'counters': counters}
    if audit_file is not None:
        result.update(native_errors=errors, unattributed_native_calls=unattributed)
    return result
